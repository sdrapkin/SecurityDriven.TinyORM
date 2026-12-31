using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using System.Reflection.Emit;
using System.Runtime.CompilerServices;
using System.Threading;

namespace SecurityDriven.TinyORM
{
	using Utils;

	public sealed class Snapshot
	{
		static readonly Dictionary<string, int> s_emptyNameToIndex = new Dictionary<string, int>(0, StringComparer.Ordinal);
		static readonly Snapshot s_empty = new Snapshot(Array.Empty<string>(), Array.Empty<object>(), s_emptyNameToIndex);

		static readonly MethodInfo s_objectEqualsMethod = ILGen.ObjectType.GetMethod(nameof(object.Equals), BindingFlags.Static | BindingFlags.Public, null, [ILGen.ObjectType, ILGen.ObjectType], null);
		static readonly MethodInfo s_stringEqualsMethod = typeof(string).GetMethod(nameof(string.Equals), BindingFlags.Static | BindingFlags.Public, null, [typeof(string), typeof(string)], null);
		static readonly MethodInfo s_normalizeDbNullMethod = GetHelper(nameof(NormalizeDbNull));
		static readonly MethodInfo s_valuesEqualMethod = GetHelper(nameof(ValuesEqual));
		static readonly MethodInfo s_equalsByteArraysMethod = GetHelper(nameof(EqualsByteArrays));
		static readonly MethodInfo s_equalsBoxedValueMethod = GetHelper(nameof(EqualsBoxedValue));
		static readonly MethodInfo s_equalsBoxedNullableMethod = GetHelper(nameof(EqualsBoxedNullable));
		static readonly MethodInfo s_diffCollectorAddMethod = typeof(DiffCollector).GetMethod(nameof(DiffCollector.Add), BindingFlags.Instance | BindingFlags.Public);

		static readonly ConcurrentDictionary<Type, RuntimeSnapshotPlan> s_runtimePlans = new(Util.FastTypeComparer.Instance);
		static readonly Func<Type, RuntimeSnapshotPlan> s_createRuntimePlan = static t => new RuntimeSnapshotPlan(t);

		[ThreadStatic] static RuntimeSnapshotPlan t_lastRuntimePlan;

		readonly string[] names;
		readonly object[] values;
		readonly Dictionary<string, int> nameToIndex;

		static MethodInfo GetHelper(string name) => typeof(Snapshot).GetMethod(name, BindingFlags.Static | BindingFlags.NonPublic);

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		Snapshot(string[] names, object[] values, Dictionary<string, int> nameToIndex)
		{
			this.names = names;
			this.values = values;
			this.nameToIndex = nameToIndex;
		}//ctor

		/// <summary>Creates a Snapshot of "rowStore", which can then be compared (diff'ed) against another object, RowStore, or Snapshot.</summary>
		public static Snapshot Create(RowStore rowStore)
		{
			var rowValues = rowStore.RowValues;
			if (rowValues == null) return s_empty;

			var schema = (ResultSetSchema)rowValues[rowValues.Length - 1];
			var fieldNames = schema.FieldNames;
			var fieldMap = schema.FieldMap;
			int fieldCount = fieldNames.Length;

			if (fieldCount == 0) return s_empty;

			if (fieldMap.Count == fieldCount)
			{
				var snapshotValues = new object[fieldCount];
				if ((uint)snapshotValues.Length >= (uint)rowValues.Length) ThrowIndexOutOfRangeException();

				for (int i = 0; i < snapshotValues.Length; ++i)
				{
					var val = rowValues[i];
					snapshotValues[i] = object.ReferenceEquals(val, DBNull.Value) ? null : val;
				}//for
				return new Snapshot(fieldNames, snapshotValues, fieldMap);
			}

			return CreateFromDuplicateColumnRowStore(rowValues, fieldMap);
		}// Create(RowStore)

		[DoesNotReturn]
		[MethodImpl(MethodImplOptions.NoInlining)]
		static void ThrowIndexOutOfRangeException() => throw new IndexOutOfRangeException();

		[MethodImpl(MethodImplOptions.NoInlining)]
		static Snapshot CreateFromDuplicateColumnRowStore(object[] rowValues, Dictionary<string, int> fieldMap)
		{
			int uniqueCount = fieldMap.Count;
			var uniqueNames = new string[uniqueCount];
			var snapshotValues = new object[uniqueCount];
			var uniqueMap = new Dictionary<string, int>(uniqueCount, StringComparer.Ordinal);

			int i = 0;
			foreach (var kvp in fieldMap)
			{
				uniqueNames[i] = kvp.Key;
				var val = rowValues[kvp.Value];
				snapshotValues[i] = object.ReferenceEquals(val, DBNull.Value) ? null : val;
				uniqueMap.Add(kvp.Key, i);
				++i;
			}//foreach

			return new Snapshot(uniqueNames, snapshotValues, uniqueMap);
		}// CreateFromDuplicateColumnRowStore()

		/// <summary>Creates a Snapshot of "obj", which can then be compared (diff'ed) against another object or another Snapshot.</summary>
		public static Snapshot Create<T>(T obj) where T : class
		{
			ArgumentNullException.ThrowIfNull(obj);

			if (typeof(T) != typeof(object) && obj.GetType() == typeof(T))
			{
				var names = SnapshotPlan<T>.Names;
				if (names.Length == 0) return s_empty;

				return new Snapshot(names, SnapshotPlan<T>.CaptureValues(obj), SnapshotPlan<T>.NameToIndex);
			}

			return CreateRuntime(obj);
		}// Create<T>()

		[MethodImpl(MethodImplOptions.NoInlining)]
		static Snapshot CreateRuntime(object obj)
		{
			if (obj is RowStore rowStore) return Create(rowStore);

			var runtimePlan = GetRuntimePlan(obj.GetType());
			if (runtimePlan.Names.Length == 0) return s_empty;

			return new Snapshot(runtimePlan.Names, runtimePlan.CaptureValues(obj), runtimePlan.NameToIndex);
		}// CreateRuntime()

		/// <summary>Returns a predicate for changed property names (those that name-match to another "snapshot" but have different values), or a "Snapshot.NoDifference" predicate.</summary>
		public Predicate<string> Diff(Snapshot snapshot)
		{
			ArgumentNullException.ThrowIfNull(snapshot);
			if (object.ReferenceEquals(this, snapshot)) return NoDifference;

			var thisValues = this.values;
			var otherValues = snapshot.values;
			if (thisValues.Length == 0 || otherValues.Length == 0) return NoDifference;

			DiffCollector diff = default;

			if (object.ReferenceEquals(this.names, snapshot.names))
			{
				var sharedNames = this.names;
				int len = thisValues.Length;
				if (otherValues.Length == len && sharedNames.Length == len)
				{
					for (int i = 0; i < thisValues.Length; ++i)
					{
						if (!ValuesEqual(thisValues[i], otherValues[i]))
						{
							diff.Add(sharedNames[i]);
						}
					}//for
					return diff.ToPredicate();
				}
			}

			// Iterate the smaller snapshot and probe the larger snapshot's index map
			var (smallNames, smallValues, largeMap, largeValues) = thisValues.Length <= otherValues.Length
				? (this.names, thisValues, snapshot.nameToIndex, otherValues)
				: (snapshot.names, otherValues, this.nameToIndex, thisValues);

			if (smallNames.Length == smallValues.Length)
			{
				for (int i = 0; i < smallNames.Length; ++i)
				{
					string key = smallNames[i];
					if (largeMap.TryGetValue(key, out int otherIndex) && !ValuesEqual(smallValues[i], largeValues[otherIndex]))
					{
						diff.Add(key);
					}
				}//for
			}

			return diff.ToPredicate();
		}// Diff(snapshot)

		/// <summary>Returns a predicate for changed property names (those that name-match to "rowStore" but have different values), or a "Snapshot.NoDifference" predicate.</summary>
		public Predicate<string> Diff(RowStore rowStore)
		{
			var rowValues = rowStore.RowValues;
			var thisValues = this.values;
			if (rowValues == null || thisValues.Length == 0) return NoDifference;

			var schema = (ResultSetSchema)rowValues[rowValues.Length - 1];
			DiffCollector diff = default;

			if (object.ReferenceEquals(this.names, schema.FieldNames))
			{
				var sharedNames = this.names;
				if ((uint)thisValues.Length < (uint)rowValues.Length && sharedNames.Length == thisValues.Length)
				{
					for (int i = 0; i < thisValues.Length; ++i)
					{
						var val = rowValues[i];
						if (object.ReferenceEquals(val, DBNull.Value)) val = null;

						if (!ValuesEqual(val, thisValues[i]))
						{
							diff.Add(sharedNames[i]);
						}
					}//for
					return diff.ToPredicate();
				}
			}

			var fieldMap = schema.FieldMap;
			if (thisValues.Length <= fieldMap.Count)
			{
				var thisNames = this.names;
				if (thisNames.Length == thisValues.Length)
				{
					for (int i = 0; i < thisValues.Length; ++i)
					{
						string key = thisNames[i];
						if (fieldMap.TryGetValue(key, out int colIndex))
						{
							var val = rowValues[colIndex];
							if (object.ReferenceEquals(val, DBNull.Value)) val = null;

							if (!ValuesEqual(val, thisValues[i]))
							{
								diff.Add(key);
							}
						}
					}//for
					return diff.ToPredicate();
				}
			}

			var thisMap = this.nameToIndex;
			foreach (var kvp in fieldMap)
			{
				if (thisMap.TryGetValue(kvp.Key, out int thisIndex))
				{
					var val = rowValues[kvp.Value];
					if (object.ReferenceEquals(val, DBNull.Value)) val = null;

					if (!ValuesEqual(val, thisValues[thisIndex]))
					{
						diff.Add(kvp.Key);
					}
				}
			}//foreach

			return diff.ToPredicate();
		}// Diff(RowStore)

		/// <summary>Returns a predicate for changed property names (those that name-match to "obj" but have different values), or a "Snapshot.NoDifference" predicate.</summary>
		public Predicate<string> Diff<T>(T obj) where T : class
		{
			ArgumentNullException.ThrowIfNull(obj);

			var thisValues = this.values;
			if (thisValues.Length == 0) return NoDifference;

			if (typeof(T) != typeof(object) && obj.GetType() == typeof(T))
			{
				var typeNames = SnapshotPlan<T>.Names;
				if (typeNames.Length == 0) return NoDifference;

				if (object.ReferenceEquals(this.names, typeNames))
				{
					// Zero-boxing fused DynamicMethod diff for same-type snapshot
					DiffCollector diff = default;
					SnapshotPlan<T>.DiffSameSchema(obj, thisValues, ref diff);
					return diff.ToPredicate();
				}

				return DiffByGetters(this.nameToIndex, thisValues, SnapshotPlan<T>.Getters, obj);
			}

			return DiffRuntime(obj, thisValues);
		}// Diff<T>()

		[MethodImpl(MethodImplOptions.NoInlining)]
		Predicate<string> DiffRuntime(object obj, object[] thisValues)
		{
			if (obj is RowStore rowStore) return Diff(rowStore);

			var runtimePlan = GetRuntimePlan(obj.GetType());
			if (runtimePlan.Names.Length == 0) return NoDifference;

			if (object.ReferenceEquals(this.names, runtimePlan.Names))
			{
				DiffCollector diff = default;
				runtimePlan.DiffSameSchema(obj, thisValues, ref diff);
				return diff.ToPredicate();
			}

			return DiffByGetters(this.nameToIndex, thisValues, runtimePlan.Getters, obj);
		}// DiffRuntime()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static RuntimeSnapshotPlan GetRuntimePlan(Type runtimeType)
		{
			var last = t_lastRuntimePlan;
			if (last != null && object.ReferenceEquals(last.RuntimeType, runtimeType))
			{
				return last;
			}

			return GetRuntimePlanSlow(runtimeType);
		}// GetRuntimePlan()

		[MethodImpl(MethodImplOptions.NoInlining)]
		static RuntimeSnapshotPlan GetRuntimePlanSlow(Type runtimeType)
		{
			if (!s_runtimePlans.TryGetValue(runtimeType, out var plan))
			{
				plan = s_runtimePlans.GetOrAdd(runtimeType, s_createRuntimePlan);
			}

			t_lastRuntimePlan = plan;
			return plan;
		}// GetRuntimePlanSlow()

		[MethodImpl(MethodImplOptions.NoInlining)]
		static Predicate<string> DiffByGetters<TObj>(
			Dictionary<string, int> thisMap,
			object[] thisValues,
			PropertyGetter<TObj>[] getters,
			TObj obj) where TObj : class
		{
			DiffCollector diff = default;
			for (int i = 0; i < getters.Length; ++i)
			{
				ref readonly var g = ref getters[i];
				if (thisMap.TryGetValue(g.Name, out int thisIndex))
				{
					var val = g.Getter(obj);
					if (object.ReferenceEquals(val, DBNull.Value)) val = null;

					if (!ValuesEqual(val, thisValues[thisIndex]))
					{
						diff.Add(g.Name);
					}
				}
			}//for

			return diff.ToPredicate();
		}// DiffByGetters<TObj>()

		/// <summary>Represents a predicate that Snapshot.Diff() returns when no differences are found.</summary>
		public static readonly Predicate<string> NoDifference = static _ => false;

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static object NormalizeDbNull(object value) => object.ReferenceEquals(value, DBNull.Value) ? null : value;

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static bool ValuesEqual(object a, object b)
		{
			if (object.Equals(a, b)) return true;
			return a is byte[] ba && b is byte[] bb && ba.AsSpan().SequenceEqual(bb);
		}// ValuesEqual()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static bool EqualsByteArrays(byte[] a, byte[] b) =>
			object.ReferenceEquals(a, b) || (a != null && b != null && a.AsSpan().SequenceEqual(b));

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static bool EqualsBoxedValue<TValue>(object snapshotValue, TValue currentValue) where TValue : struct =>
			snapshotValue is TValue prev && EqualityComparer<TValue>.Default.Equals(prev, currentValue);

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static bool EqualsBoxedNullable<TValue>(object snapshotValue, TValue? currentValue) where TValue : struct
		{
			if (!currentValue.HasValue) return snapshotValue == null;
			return snapshotValue is TValue prev && EqualityComparer<TValue>.Default.Equals(prev, currentValue.GetValueOrDefault());
		}// EqualsBoxedNullable<TValue>()

		#region TypeSchema, SnapshotPlan<T> & RuntimeSnapshotPlan
		delegate void DiffSameSchemaDelegate<T>(T obj, object[] snapshotValues, ref DiffCollector diff) where T : class;

		sealed class TypeSchema
		{
			static readonly ConcurrentDictionary<Type, TypeSchema> s_cache = new(Util.FastTypeComparer.Instance);
			static readonly Func<Type, TypeSchema> s_factory = static t => new TypeSchema(t);

			public readonly PropertyInfo[] Properties;
			public readonly string[] Names;
			public readonly Dictionary<string, int> NameToIndex;

			public static TypeSchema Get(Type type) => s_cache.GetOrAdd(type, s_factory);

			TypeSchema(Type type)
			{
				var props = ReflectionHelper_Shared.GetDistinctProperties(type, forSetter: false);
				this.Properties = props;
				int count = props.Length;
				if (count == 0)
				{
					this.Names = Array.Empty<string>();
					this.NameToIndex = s_emptyNameToIndex;
					return;
				}

				var names = new string[count];
				var nameToIndex = new Dictionary<string, int>(count, StringComparer.Ordinal);
				for (int i = 0; i < count; ++i)
				{
					string name = props[i].Name;
					names[i] = name;
					nameToIndex.Add(name, i);
				}//for

				this.Names = names;
				this.NameToIndex = nameToIndex;
			}//ctor
		}// class TypeSchema

		static class SnapshotPlan<T> where T : class
		{
			public static readonly string[] Names;
			public static readonly Dictionary<string, int> NameToIndex;
			public static readonly Func<T, object[]> CaptureValues;
			public static readonly DiffSameSchemaDelegate<T> DiffSameSchema;

			static PropertyGetter<T>[] s_getters;
			public static PropertyGetter<T>[] Getters => Volatile.Read(ref s_getters) ?? GetOrCreateGetters();

			[MethodImpl(MethodImplOptions.NoInlining)]
			static PropertyGetter<T>[] GetOrCreateGetters()
			{
				var created = ReflectionHelper_Shared.GetPropertyGetterArray<T>(typeof(T));
				return Interlocked.CompareExchange(ref s_getters, created, null) ?? created;
			}// GetOrCreateGetters()

			static SnapshotPlan()
			{
				var type = typeof(T);
				var schema = TypeSchema.Get(type);
				Names = schema.Names;
				NameToIndex = schema.NameToIndex;

				if (schema.Properties.Length == 0)
				{
					CaptureValues = static _ => Array.Empty<object>();
					DiffSameSchema = static (T _, object[] _, ref DiffCollector _) => { };
					return;
				}

				CaptureValues = EmitCaptureValues<T>(type, schema.Properties, castArg0FromObject: false);
				DiffSameSchema = EmitDiffSameSchema<T>(type, schema.Properties, castArg0FromObject: false);
			}//cctor
		}// class SnapshotPlan<T>

		sealed class RuntimeSnapshotPlan
		{
			public readonly Type RuntimeType;
			public readonly string[] Names;
			public readonly Dictionary<string, int> NameToIndex;
			public readonly Func<object, object[]> CaptureValues;
			public readonly DiffSameSchemaDelegate<object> DiffSameSchema;

			PropertyGetter<object>[] getters;
			public PropertyGetter<object>[] Getters => Volatile.Read(ref this.getters) ?? GetOrCreateGetters();

			[MethodImpl(MethodImplOptions.NoInlining)]
			PropertyGetter<object>[] GetOrCreateGetters()
			{
				var created = ReflectionHelper_Shared.GetPropertyGetterArray<object>(this.RuntimeType);
				return Interlocked.CompareExchange(ref this.getters, created, null) ?? created;
			}// GetOrCreateGetters()

			public RuntimeSnapshotPlan(Type runtimeType)
			{
				this.RuntimeType = runtimeType;
				var schema = TypeSchema.Get(runtimeType);
				this.Names = schema.Names;
				this.NameToIndex = schema.NameToIndex;

				if (schema.Properties.Length == 0)
				{
					this.CaptureValues = static _ => Array.Empty<object>();
					this.DiffSameSchema = static (object _, object[] _, ref DiffCollector _) => { };
					return;
				}

				this.CaptureValues = EmitCaptureValues<object>(runtimeType, schema.Properties, castArg0FromObject: true);
				this.DiffSameSchema = EmitDiffSameSchema<object>(runtimeType, schema.Properties, castArg0FromObject: true);
			}//ctor
		}// class RuntimeSnapshotPlan

		static Func<TObj, object[]> EmitCaptureValues<TObj>(Type runtimeType, PropertyInfo[] props, bool castArg0FromObject) where TObj : class
		{
			int count = props.Length;
			var dm = new DynamicMethod(
				name: "TinyORM_SnapCapture_" + runtimeType.Name,
				returnType: typeof(object[]),
				parameterTypes: [typeof(TObj)],
				m: typeof(Snapshot).Module,
				skipVisibility: true);

			var il = dm.GetILGenerator();
			var arrLocal = il.DeclareLocal(typeof(object[]));
			LocalBuilder typedLocal = null;
			bool isValueType = runtimeType.IsValueType;

			if (castArg0FromObject)
			{
				typedLocal = il.DeclareLocal(runtimeType);
				il.Emit(OpCodes.Ldarg_0);
				il.Emit(isValueType ? OpCodes.Unbox_Any : OpCodes.Castclass, runtimeType);
				EmitStloc(il, typedLocal);
			}

			ILGen.EmitLdcI4(il, count);
			il.Emit(OpCodes.Newarr, ILGen.ObjectType);
			EmitStloc(il, arrLocal);

			for (int i = 0; i < count; ++i)
			{
				var p = props[i];
				var propType = p.PropertyType;
				var getMethod = p.GetGetMethod(nonPublic: true);

				EmitLdloc(il, arrLocal);
				ILGen.EmitLdcI4(il, i);
				if (typedLocal != null)
					EmitLoadLocalOrAddr(il, typedLocal, isValueType);
				else
					il.Emit(OpCodes.Ldarg_0);
				ILGen.EmitInstanceCall(il, getMethod, targetKnownNonNull: true);

				if (propType.IsValueType)
				{
					il.Emit(OpCodes.Box, propType);
				}
				else if (propType.IsAssignableFrom(typeof(DBNull)))
				{
					il.Emit(OpCodes.Call, s_normalizeDbNullMethod);
				}

				il.Emit(OpCodes.Stelem_Ref);
			}//for

			EmitLdloc(il, arrLocal);
			il.Emit(OpCodes.Ret);
			return dm.CreateDelegate<Func<TObj, object[]>>();
		}// EmitCaptureValues<TObj>()

		static DiffSameSchemaDelegate<TObj> EmitDiffSameSchema<TObj>(Type runtimeType, PropertyInfo[] props, bool castArg0FromObject) where TObj : class
		{
			var dm = new DynamicMethod(
				name: "TinyORM_SnapDiff_" + runtimeType.Name,
				returnType: typeof(void),
				parameterTypes: [typeof(TObj), typeof(object[]), typeof(DiffCollector).MakeByRefType()],
				m: typeof(Snapshot).Module,
				skipVisibility: true);

			var il = dm.GetILGenerator();
			LocalBuilder typedLocal = null;
			bool isValueType = runtimeType.IsValueType;

			if (castArg0FromObject)
			{
				typedLocal = il.DeclareLocal(runtimeType);
				il.Emit(OpCodes.Ldarg_0);
				il.Emit(isValueType ? OpCodes.Unbox_Any : OpCodes.Castclass, runtimeType);
				EmitStloc(il, typedLocal);
			}

			int count = props.Length;
			// Proves snapshotValues != null and snapshotValues.Length >= count once so RyuJIT eliminates N-1 bounds checks
			if (count > 1)
			{
				il.Emit(OpCodes.Ldarg_1);
				ILGen.EmitLdcI4(il, count - 1);
				il.Emit(OpCodes.Ldelem_Ref);
				il.Emit(OpCodes.Pop);
			}

			for (int i = 0; i < count; ++i)
			{
				var p = props[i];
				var propType = p.PropertyType;
				var getMethod = p.GetGetMethod(nonPublic: true);

				// Load snapshotValues[i] and obj.Prop
				il.Emit(OpCodes.Ldarg_1);
				ILGen.EmitLdcI4(il, i);
				il.Emit(OpCodes.Ldelem_Ref);

				if (propType == typeof(string))
				{
					il.Emit(OpCodes.Castclass, typeof(string));
				}
				else if (propType == typeof(byte[]))
				{
					il.Emit(OpCodes.Castclass, typeof(byte[]));
				}

				if (typedLocal != null)
					EmitLoadLocalOrAddr(il, typedLocal, isValueType);
				else
					il.Emit(OpCodes.Ldarg_0);
				ILGen.EmitInstanceCall(il, getMethod, targetKnownNonNull: true);

				if (propType == typeof(string))
				{
					il.Emit(OpCodes.Call, s_stringEqualsMethod);
				}
				else if (propType == typeof(byte[]))
				{
					il.Emit(OpCodes.Call, s_equalsByteArraysMethod);
				}
				else if (propType.IsValueType)
				{
					var nullableUnderlying = Nullable.GetUnderlyingType(propType);
					if (nullableUnderlying != null)
					{
						il.Emit(OpCodes.Call, s_equalsBoxedNullableMethod.MakeGenericMethod(nullableUnderlying));
					}
					else
					{
						il.Emit(OpCodes.Call, s_equalsBoxedValueMethod.MakeGenericMethod(propType));
					}
				}
				else
				{
					if (propType.IsAssignableFrom(typeof(DBNull)))
					{
						il.Emit(OpCodes.Call, s_normalizeDbNullMethod);
					}
					il.Emit(OpCodes.Call, propType.IsAssignableFrom(typeof(byte[])) ? s_valuesEqualMethod : s_objectEqualsMethod);
				}

				var equalLabel = il.DefineLabel();
				il.Emit(OpCodes.Brtrue_S, equalLabel);

				il.Emit(OpCodes.Ldarg_2);
				il.Emit(OpCodes.Ldstr, p.Name);
				il.Emit(OpCodes.Call, s_diffCollectorAddMethod);

				il.MarkLabel(equalLabel);
			}//for

			il.Emit(OpCodes.Ret);
			return dm.CreateDelegate<DiffSameSchemaDelegate<TObj>>();
		}// EmitDiffSameSchema<TObj>()

		static void EmitLoadLocalOrAddr(ILGenerator il, LocalBuilder local, bool byRef)
		{
			if (!byRef)
			{
				EmitLdloc(il, local);
				return;
			}

			int idx = local.LocalIndex;
			if (idx <= 255) il.Emit(OpCodes.Ldloca_S, (byte)idx);
			else il.Emit(OpCodes.Ldloca, local);
		}// EmitLoadLocalOrAddr()

		static void EmitLdloc(ILGenerator il, LocalBuilder local)
		{
			int idx = local.LocalIndex;
			switch (idx)
			{
				case 0: il.Emit(OpCodes.Ldloc_0); break;
				case 1: il.Emit(OpCodes.Ldloc_1); break;
				case 2: il.Emit(OpCodes.Ldloc_2); break;
				case 3: il.Emit(OpCodes.Ldloc_3); break;
				case <= 255: il.Emit(OpCodes.Ldloc_S, (byte)idx); break;
				default: il.Emit(OpCodes.Ldloc, local); break;
			}
		}// EmitLdloc()

		static void EmitStloc(ILGenerator il, LocalBuilder local)
		{
			int idx = local.LocalIndex;
			switch (idx)
			{
				case 0: il.Emit(OpCodes.Stloc_0); break;
				case 1: il.Emit(OpCodes.Stloc_1); break;
				case 2: il.Emit(OpCodes.Stloc_2); break;
				case 3: il.Emit(OpCodes.Stloc_3); break;
				case <= 255: il.Emit(OpCodes.Stloc_S, (byte)idx); break;
				default: il.Emit(OpCodes.Stloc, local); break;
			}
		}// EmitStloc()
		#endregion

		#region DiffCollector
		struct DiffCollector
		{
			int count;
			string diff0;
			string diff1;
			HashSet<string> diffSet;

			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			public void Add(string key)
			{
				int c = this.count;
				if (c == 0)
				{
					this.diff0 = key;
					this.count = 1;
				}
				else if (c == 1)
				{
					this.diff1 = key;
					this.count = 2;
				}
				else
				{
					AddToSet(key);
				}
			}// Add()

			[MethodImpl(MethodImplOptions.NoInlining)]
			void AddToSet(string key)
			{
				if (this.diffSet == null)
				{
					this.diffSet = new HashSet<string>(4, StringComparer.Ordinal) { this.diff0, this.diff1 };
				}
				this.diffSet.Add(key);
				this.count = 3;
			}// AddToSet()

			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			public readonly Predicate<string> ToPredicate()
			{
				int c = this.count;
				if (c == 0) return NoDifference;
				if (c == 1)
				{
					string d0 = this.diff0;
					return propertyName => string.Equals(propertyName, d0);
				}
				if (c == 2)
				{
					string d0 = this.diff0;
					string d1 = this.diff1;
					return propertyName => string.Equals(propertyName, d0) || string.Equals(propertyName, d1);
				}
				return this.diffSet.Contains;
			}// ToPredicate()
		}// struct DiffCollector
		#endregion
	}// class Snapshot
}//ns