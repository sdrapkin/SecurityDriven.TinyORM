using Microsoft.Data.SqlTypes;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Data.SqlTypes;
using System.IO;
using System.Reflection;
using System.Reflection.Emit;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Threading;
using System.Xml;

namespace SecurityDriven.TinyORM
{
	using Utils;

	internal sealed class RowValuesPlan<T>(
		string[] fieldNames,
		Func<object[], T> createAndPopulate,
		Action<object[], T> populate,
		bool allPropertiesMatched,
		bool hasDuplicateColumns) where T : class
	{
		public readonly string[] FieldNames = fieldNames;
		public readonly Func<object[], T> CreateAndPopulate = createAndPopulate;
		public readonly bool AllPropertiesMatched = allPropertiesMatched;
		readonly bool hasDuplicateColumns = hasDuplicateColumns;

		Action<object[], T> populate = populate;
		Func<object[], T> createAndPopulateChecked;
		Action<object[], T> populateChecked;
		string[] missingProperties;

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public Action<object[], T> GetPopulator() =>
			Volatile.Read(ref this.populate) ?? GetOrCreatePopulator();

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public Func<object[], T> GetCheckedCreateAndPopulate() =>
			!this.hasDuplicateColumns
				? this.CreateAndPopulate
				: Volatile.Read(ref this.createAndPopulateChecked) ?? GetOrCreateCheckedCreateAndPopulate();

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public Action<object[], T> GetCheckedPopulator() =>
			!this.hasDuplicateColumns
				? GetPopulator()
				: Volatile.Read(ref this.populateChecked) ?? GetOrCreateCheckedPopulator();

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public string[] GetMissingProperties(ResultSetSchema schema) =>
			Volatile.Read(ref this.missingProperties) ?? BuildMissingProperties(schema);

		[MethodImpl(MethodImplOptions.NoInlining)]
		Action<object[], T> GetOrCreatePopulator()
		{
			var created = RowValuesMaterializer.EmitPopulator<T>(this.FieldNames, firstColumnOnly: false);
			return Interlocked.CompareExchange(ref this.populate, created, null) ?? created;
		}// GetOrCreatePopulator()

		[MethodImpl(MethodImplOptions.NoInlining)]
		Func<object[], T> GetOrCreateCheckedCreateAndPopulate()
		{
			var created = RowValuesMaterializer.EmitCreateAndPopulate<T>(this.FieldNames, firstColumnOnly: true);
			return Interlocked.CompareExchange(ref this.createAndPopulateChecked, created, null) ?? created;
		}// GetOrCreateCheckedCreateAndPopulate()

		[MethodImpl(MethodImplOptions.NoInlining)]
		Action<object[], T> GetOrCreateCheckedPopulator()
		{
			var created = RowValuesMaterializer.EmitPopulator<T>(this.FieldNames, firstColumnOnly: true);
			return Interlocked.CompareExchange(ref this.populateChecked, created, null) ?? created;
		}// GetOrCreateCheckedPopulator()

		[MethodImpl(MethodImplOptions.NoInlining)]
		string[] BuildMissingProperties(ResultSetSchema schema)
		{
			var props = RowValuesMaterializer.GetSettableProperties<T>();
			var fieldMap = schema.FieldMap;
			List<string> missing = null;

			foreach (var name in props.Keys)
			{
				if (!fieldMap.ContainsKey(name))
				{
					missing ??= new List<string>(4);
					missing.Add(name);
				}
			}//foreach

			var result = missing != null ? missing.ToArray() : Array.Empty<string>();
			return Interlocked.CompareExchange(ref this.missingProperties, result, null) ?? result;
		}// BuildMissingProperties()
	}// class RowValuesPlan<T>

	internal static class RowValuesMaterializer
	{
		const int MAX_LINEAR_ENTRIES = 8;
		const int MAX_OVERFLOW_ENTRIES = 256;

		static readonly XmlReaderSettings s_xmlAutoSettings = new() { ConformanceLevel = ConformanceLevel.Auto };

		static readonly MethodInfo s_convertToDateOnly = GetConverter(nameof(ConvertToDateOnly));
		static readonly MethodInfo s_convertToTimeOnly = GetConverter(nameof(ConvertToTimeOnly));
		static readonly MethodInfo s_convertToChar = GetConverter(nameof(ConvertToChar));
		static readonly MethodInfo s_convertToSqlJson = GetConverter(nameof(ConvertToSqlJson));
		static readonly MethodInfo s_convertToJsonDocument = GetConverter(nameof(ConvertToJsonDocument));
		static readonly MethodInfo s_convertToSqlXml = GetConverter(nameof(ConvertToSqlXml));
		static readonly MethodInfo s_convertToSqlBytes = GetConverter(nameof(ConvertToSqlBytes));
		static readonly MethodInfo s_convertToSqlChars = GetConverter(nameof(ConvertToSqlChars));

		static MethodInfo GetConverter(string name) =>
			typeof(RowValuesMaterializer).GetMethod(name, BindingFlags.Static | BindingFlags.NonPublic);

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static DateOnly ConvertToDateOnly(object value) =>
			value is DateTime dt ? DateOnly.FromDateTime(dt) : (DateOnly)value;

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static TimeOnly ConvertToTimeOnly(object value) =>
			value is TimeSpan ts ? TimeOnly.FromTimeSpan(ts) : (TimeOnly)value;

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static char ConvertToChar(object value) =>
			value is string s ? (s.Length > 0 ? s[0] : '\0') : (char)value;

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static SqlJson ConvertToSqlJson(object value) =>
			value is string s ? new SqlJson(s) : (SqlJson)value;

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static JsonDocument ConvertToJsonDocument(object value) =>
			value is string s ? JsonDocument.Parse(s) : (JsonDocument)value;

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static SqlXml ConvertToSqlXml(object value) =>
			value is string s ? new SqlXml(XmlReader.Create(new StringReader(s), s_xmlAutoSettings)) : (SqlXml)value;

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static SqlBytes ConvertToSqlBytes(object value) =>
			value is byte[] b ? new SqlBytes(b) : (SqlBytes)value;

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static SqlChars ConvertToSqlChars(object value) =>
			value is string s ? new SqlChars(s.ToCharArray()) : (value is char[] c ? new SqlChars(c) : (SqlChars)value);

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static Dictionary<string, PropertyInfo> GetSettableProperties<T>() where T : class =>
			TypeCache<T>.SettableProperties;

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static RowValuesPlan<T> GetPlan<T>(string[] fieldNames, bool hasDuplicateColumns) where T : class =>
			TypeCache<T>.GetPlan(fieldNames, hasDuplicateColumns);

		#region Per-Type Cache
		static class TypeCache<T> where T : class
		{
			static readonly Lock s_syncLock = new();
			public static readonly Dictionary<string, PropertyInfo> SettableProperties = BuildSettableProperties();
			public static readonly ConstructorInfo DefaultCtor =
				typeof(T).GetConstructor(BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic, null, Type.EmptyTypes, null);

			static RowValuesPlan<T>[] s_linearEntries = Array.Empty<RowValuesPlan<T>>();
			static ConcurrentDictionary<FieldNamesKey, RowValuesPlan<T>> s_overflow;

			static Dictionary<string, PropertyInfo> BuildSettableProperties()
			{
				var props = ReflectionHelper_Shared.GetDistinctProperties(typeof(T), forSetter: true);
				var map = new Dictionary<string, PropertyInfo>(props.Length, StringComparer.Ordinal);
				for (int i = 0; i < props.Length; ++i)
				{
					map.Add(props[i].Name, props[i]);
				}//for
				return map;
			}// BuildSettableProperties()

			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			public static RowValuesPlan<T> GetPlan(string[] fieldNames, bool hasDuplicateColumns)
			{
				var entries = Volatile.Read(ref s_linearEntries);
				for (int i = 0; i < entries.Length; ++i)
				{
					var entry = entries[i];
					if (FieldNamesKey.Equals(entry.FieldNames, fieldNames))
					{
						return entry;
					}
				}//for

				return GetOrAddSlow(fieldNames, hasDuplicateColumns);
			}// GetPlan()

			[MethodImpl(MethodImplOptions.NoInlining)]
			static RowValuesPlan<T> GetOrAddSlow(string[] fieldNames, bool hasDuplicateColumns)
			{
				var key = new FieldNamesKey(fieldNames);
				var overflow = Volatile.Read(ref s_overflow);
				if (overflow != null && overflow.TryGetValue(key, out var existingOverflow))
				{
					return existingOverflow;
				}

				lock (s_syncLock)
				{
					var entries = s_linearEntries;
					for (int i = 0; i < entries.Length; ++i)
					{
						var entry = entries[i];
						if (FieldNamesKey.Equals(entry.FieldNames, fieldNames))
						{
							return entry;
						}
					}//for

					overflow = s_overflow;
					if (overflow != null && overflow.TryGetValue(key, out existingOverflow))
					{
						return existingOverflow;
					}

					bool allPropertiesMatched = !hasDuplicateColumns && AreAllPropertiesPresent(fieldNames);

					Func<object[], T> createAndPopulate = null;
					Action<object[], T> populate = null;

					if (DefaultCtor != null)
					{
						createAndPopulate = EmitCreateAndPopulate<T>(fieldNames, firstColumnOnly: false);
					}
					else
					{
						populate = EmitPopulator<T>(fieldNames, firstColumnOnly: false);
					}

					var created = new RowValuesPlan<T>(fieldNames, createAndPopulate, populate, allPropertiesMatched, hasDuplicateColumns);

					if (entries.Length < MAX_LINEAR_ENTRIES)
					{
						var nextEntries = new RowValuesPlan<T>[entries.Length + 1];
						if (entries.Length > 0) Array.Copy(entries, nextEntries, entries.Length);
						nextEntries[entries.Length] = created;
						Volatile.Write(ref s_linearEntries, nextEntries);
					}
					else if (overflow == null || overflow.Count >= MAX_OVERFLOW_ENTRIES)
					{
						overflow = new ConcurrentDictionary<FieldNamesKey, RowValuesPlan<T>>();
						overflow.TryAdd(key, created);
						Volatile.Write(ref s_overflow, overflow);
					}
					else
					{
						overflow.TryAdd(key, created);
					}

					return created;
				}//lock
			}// GetOrAddSlow()

			static bool AreAllPropertiesPresent(string[] fieldNames)
			{
				int propCount = SettableProperties.Count;
				if (propCount == 0) return true;
				if (fieldNames.Length < propCount) return false;

				int matched = 0;
				for (int i = 0; i < fieldNames.Length; ++i)
				{
					if (SettableProperties.ContainsKey(fieldNames[i]) && ++matched == propCount)
					{
						return true;
					}
				}//for
				return false;
			}// AreAllPropertiesPresent()
		}// class TypeCache<T>

		readonly struct FieldNamesKey : IEquatable<FieldNamesKey>
		{
			readonly string[] fieldNames;
			readonly int hashCode;

			public FieldNamesKey(string[] fieldNames)
			{
				this.fieldNames = fieldNames;
				HashCode hc = default;
				hc.Add(fieldNames.Length);
				for (int i = 0; i < fieldNames.Length; ++i)
				{
					hc.Add(fieldNames[i], StringComparer.Ordinal);
				}//for
				this.hashCode = hc.ToHashCode();
			}//ctor

			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			public static bool Equals(string[] a, string[] b)
			{
				if (object.ReferenceEquals(a, b)) return true;
				if (a.Length != b.Length) return false;

				for (int i = 0; i < a.Length; ++i)
				{
					if (!string.Equals(a[i], b[i]))
					{
						return false;
					}
				}//for
				return true;
			}// Equals()

			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			public bool Equals(FieldNamesKey other) => this.hashCode == other.hashCode && Equals(this.fieldNames, other.fieldNames);

			public override bool Equals(object obj) => obj is FieldNamesKey other && Equals(other);
			public override int GetHashCode() => this.hashCode;
		}// struct FieldNamesKey
		#endregion

		#region IL Emission
		public static Func<object[], T> EmitCreateAndPopulate<T>(string[] fieldNames, bool firstColumnOnly) where T : class
		{
			var targetType = typeof(T);
			var ctor = TypeCache<T>.DefaultCtor
				?? throw new MissingMethodException(targetType.FullName, ".ctor");

			var dm = new DynamicMethod(
				name: "TinyORM_RowCreate_" + targetType.Name,
				returnType: targetType,
				parameterTypes: [typeof(object[])],
				m: typeof(RowValuesMaterializer).Module,
				skipVisibility: true);

			var il = dm.GetILGenerator();
			var entityLocal = il.DeclareLocal(targetType);

			il.Emit(OpCodes.Newobj, ctor);
			EmitStloc(il, entityLocal);

			EmitAssignments<T>(il, entityLocal, fieldNames, firstColumnOnly);

			EmitLdloc(il, entityLocal);
			il.Emit(OpCodes.Ret);

			return dm.CreateDelegate<Func<object[], T>>();
		}// EmitCreateAndPopulate<T>()

		public static Action<object[], T> EmitPopulator<T>(string[] fieldNames, bool firstColumnOnly) where T : class
		{
			var targetType = typeof(T);
			var dm = new DynamicMethod(
				name: "TinyORM_RowPopulate_" + targetType.Name,
				returnType: typeof(void),
				parameterTypes: [typeof(object[]), targetType],
				m: typeof(RowValuesMaterializer).Module,
				skipVisibility: true);

			var il = dm.GetILGenerator();
			EmitAssignments<T>(il, entityLocal: null, fieldNames, firstColumnOnly);
			il.Emit(OpCodes.Ret);

			return dm.CreateDelegate<Action<object[], T>>();
		}// EmitPopulator<T>()

		static void EmitAssignments<T>(ILGenerator il, LocalBuilder entityLocal, string[] fieldNames, bool firstColumnOnly) where T : class
		{
			var propMap = TypeCache<T>.SettableProperties;
			if (fieldNames.Length == 0 || propMap.Count == 0) return;

			int maxOrdinal = -1;
			int matchedCount = 0;
			for (int ordinal = 0; ordinal < fieldNames.Length; ++ordinal)
			{
				if (propMap.ContainsKey(fieldNames[ordinal]))
				{
					maxOrdinal = ordinal;
					++matchedCount;
				}
			}//for
			if (matchedCount == 0) return;

			// Proves rowValues != null and rowValues.Length > maxOrdinal once so RyuJIT eliminates N-1 bounds checks
			if (matchedCount > 1)
			{
				il.Emit(OpCodes.Ldarg_0);
				ILGen.EmitLdcI4(il, maxOrdinal);
				il.Emit(OpCodes.Ldelem_Ref);
				il.Emit(OpCodes.Pop);
			}

			var dbNullLocal = il.DeclareLocal(ILGen.ObjectType);
			il.Emit(OpCodes.Ldsfld, ILGen.DbNullValueField);
			EmitStloc(il, dbNullLocal);

			LocalBuilder objLocal = null;
			Dictionary<Type, LocalBuilder> defaultLocals = null;
			HashSet<string> seen = firstColumnOnly ? new HashSet<string>(fieldNames.Length, StringComparer.Ordinal) : null;

			for (int ordinal = 0; ordinal <= maxOrdinal; ++ordinal)
			{
				string colName = fieldNames[ordinal];
				if (seen != null && !seen.Add(colName)) continue;
				if (!propMap.TryGetValue(colName, out var prop)) continue;

				var setMethod = prop.GetSetMethod(nonPublic: true);
				if (setMethod == null) continue;

				EmitAssignColumn(il, entityLocal, dbNullLocal, ref objLocal, ordinal, prop.PropertyType, setMethod, ref defaultLocals);
			}//for
		}// EmitAssignments<T>()

		static void EmitAssignColumn(
			ILGenerator il,
			LocalBuilder entityLocal,
			LocalBuilder dbNullLocal,
			ref LocalBuilder objLocal,
			int ordinal,
			Type propType,
			MethodInfo setMethod,
			ref Dictionary<Type, LocalBuilder> defaultLocals)
		{
			// Push target entity
			if (entityLocal != null)
				EmitLdloc(il, entityLocal);
			else
				il.Emit(OpCodes.Ldarg_1);

			var setLabel = il.DefineLabel();

			if (propType == ILGen.ObjectType)
			{
				il.Emit(OpCodes.Ldarg_0);
				ILGen.EmitLdcI4(il, ordinal);
				il.Emit(OpCodes.Ldelem_Ref);
				il.Emit(OpCodes.Dup);
				EmitLdloc(il, dbNullLocal);
				il.Emit(OpCodes.Bne_Un_S, setLabel);
				il.Emit(OpCodes.Pop);
				il.Emit(OpCodes.Ldnull);

				il.MarkLabel(setLabel);
				ILGen.EmitInstanceCall(il, setMethod, targetKnownNonNull: entityLocal != null);
				return;
			}

			var isNullLabel = il.DefineLabel();

			if (!propType.IsValueType)
			{
				// Castclass and ConvertTo* reference helpers preserve null natively; only DBNull.Value needs conversion
				il.Emit(OpCodes.Ldarg_0);
				ILGen.EmitLdcI4(il, ordinal);
				il.Emit(OpCodes.Ldelem_Ref);
				il.Emit(OpCodes.Dup);
				EmitLdloc(il, dbNullLocal);
				il.Emit(OpCodes.Beq_S, isNullLabel);

				EmitConvertNonNullObject(il, propType);
				il.Emit(OpCodes.Br_S, setLabel);

				il.MarkLabel(isNullLabel);
				il.Emit(OpCodes.Pop);
				il.Emit(OpCodes.Ldnull);

				il.MarkLabel(setLabel);
				ILGen.EmitInstanceCall(il, setMethod, targetKnownNonNull: entityLocal != null);
				return;
			}

			objLocal ??= il.DeclareLocal(ILGen.ObjectType);

			// object val = rowValues[ordinal];
			il.Emit(OpCodes.Ldarg_0);
			ILGen.EmitLdcI4(il, ordinal);
			il.Emit(OpCodes.Ldelem_Ref);
			EmitStloc(il, objLocal);

			// if (val == null || ReferenceEquals(val, DBNull.Value)) goto isNullLabel
			EmitLdloc(il, objLocal);
			il.Emit(OpCodes.Brfalse_S, isNullLabel);

			EmitLdloc(il, objLocal);
			EmitLdloc(il, dbNullLocal);
			il.Emit(OpCodes.Beq_S, isNullLabel);

			// Non-null conversion
			EmitLdloc(il, objLocal);
			EmitConvertNonNullObject(il, propType);
			il.Emit(OpCodes.Br_S, setLabel);

			// Null / DBNull default
			il.MarkLabel(isNullLabel);
			ILGen.EmitLoadDefault(il, propType, ref defaultLocals);

			il.MarkLabel(setLabel);
			ILGen.EmitInstanceCall(il, setMethod, targetKnownNonNull: entityLocal != null);
		}// EmitAssignColumn()

		static void EmitConvertNonNullObject(ILGenerator il, Type propType)
		{
			if (!propType.IsValueType)
			{
				if (propType == typeof(SqlJson))
					il.Emit(OpCodes.Call, s_convertToSqlJson);
				else if (propType == typeof(JsonDocument))
					il.Emit(OpCodes.Call, s_convertToJsonDocument);
				else if (propType == typeof(SqlXml))
					il.Emit(OpCodes.Call, s_convertToSqlXml);
				else if (propType == typeof(SqlBytes))
					il.Emit(OpCodes.Call, s_convertToSqlBytes);
				else if (propType == typeof(SqlChars))
					il.Emit(OpCodes.Call, s_convertToSqlChars);
				else
					il.Emit(OpCodes.Castclass, propType);
				return;
			}

			var nullableUnderlying = Nullable.GetUnderlyingType(propType);
			var coreType = nullableUnderlying ?? propType;

			if (coreType == typeof(DateOnly))
				il.Emit(OpCodes.Call, s_convertToDateOnly);
			else if (coreType == typeof(TimeOnly))
				il.Emit(OpCodes.Call, s_convertToTimeOnly);
			else if (coreType == typeof(char))
				il.Emit(OpCodes.Call, s_convertToChar);
			else if (coreType.IsEnum)
				il.Emit(OpCodes.Unbox_Any, Enum.GetUnderlyingType(coreType));
			else
				il.Emit(OpCodes.Unbox_Any, coreType);

			if (nullableUnderlying != null)
			{
				il.Emit(OpCodes.Newobj, propType.GetConstructor([nullableUnderlying]));
			}
		}// EmitConvertNonNullObject()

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
	}// class RowValuesMaterializer
}//ns