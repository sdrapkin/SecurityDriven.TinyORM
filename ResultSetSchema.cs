using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Data.SqlTypes;
using System.IO;
using System.Numerics;
using System.Reflection;
using System.Reflection.Emit;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Threading;
using System.Xml;
using Microsoft.Data.SqlClient;
using Microsoft.Data.SqlTypes;

namespace SecurityDriven.TinyORM
{
	using Utils;

	#region ResultSetSchema
	public sealed class ResultSetSchema
	{
		const int SCHEMA_CACHE_BITS = 10;
		const int SCHEMA_CACHE_SIZE = 1 << SCHEMA_CACHE_BITS; // 1024
		static readonly ResultSetSchema[] s_schemaCache = new ResultSetSchema[SCHEMA_CACHE_SIZE];
		static readonly ResultSetSchema s_emptySchema0 = new ResultSetSchema(0, new Dictionary<string, int>(0, StringComparer.Ordinal), Array.Empty<string>());

		[ThreadStatic] static ResultSetSchema t_lastSchema0;
		[ThreadStatic] static ResultSetSchema t_lastSchema1;

		public readonly int ResultSetId;
		public readonly Dictionary<string, int> FieldMap;
		public readonly string[] FieldNames;

		object firstPlan;
		ConcurrentDictionary<Type, object> extraPlans;

		public ResultSetSchema(int resultSetId, Dictionary<string, int> fieldMap, string[] fieldNames)
		{
			this.ResultSetId = resultSetId;
			this.FieldMap = fieldMap ?? throw new ArgumentNullException(nameof(fieldMap));
			this.FieldNames = fieldNames ?? throw new ArgumentNullException(nameof(fieldNames));
		}//ctor

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		internal static ResultSetSchema GetOrCreate(SqlDataReader reader, int resultSetId = 0)
		{
			int fieldCount = reader.FieldCount;
			if (fieldCount == 0)
			{
				return resultSetId == 0
					? s_emptySchema0
					: new ResultSetSchema(resultSetId, new Dictionary<string, int>(0, StringComparer.Ordinal), Array.Empty<string>());
			}

			var last = resultSetId == 0 ? t_lastSchema0 : (resultSetId == 1 ? t_lastSchema1 : null);
			if (last != null && last.FieldNames.Length == fieldCount && NamesMatch(reader, last.FieldNames))
			{
				return last;
			}

			return GetOrCreateSlow(reader, resultSetId, fieldCount);
		}// GetOrCreate()

		[MethodImpl(MethodImplOptions.NoInlining)]
		static ResultSetSchema GetOrCreateSlow(SqlDataReader reader, int resultSetId, int fieldCount)
		{
			uint hash = ((uint)resultSetId * 0x9E3779B9u) ^ (uint)fieldCount;
			for (int i = 0; i < fieldCount; ++i)
			{
				hash = (BitOperations.RotateLeft(hash, 5) + hash) ^ (uint)reader.GetName(i).GetHashCode(StringComparison.Ordinal);
			}//for

			int slot = (int)(((hash ^ (hash >> 16)) * 0x9E3779B9u) >> (32 - SCHEMA_CACHE_BITS));
			var cached = Volatile.Read(ref s_schemaCache[slot]);
			ResultSetSchema result;
			if (cached != null && cached.ResultSetId == resultSetId && cached.FieldNames.Length == fieldCount && NamesMatch(reader, cached.FieldNames))
			{
				result = cached;
			}
			else
			{
				result = CreateAndCache(reader, resultSetId, fieldCount, slot);
			}

			if (resultSetId == 0) t_lastSchema0 = result;
			else if (resultSetId == 1) t_lastSchema1 = result;

			return result;
		}// GetOrCreateSlow()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static bool NamesMatch(SqlDataReader reader, string[] cachedNames)
		{
			for (int i = 0; i < cachedNames.Length; ++i)
			{
				if (!string.Equals(cachedNames[i], reader.GetName(i)))
				{
					return false;
				}
			}//for
			return true;
		}// NamesMatch()

		[MethodImpl(MethodImplOptions.NoInlining)]
		static ResultSetSchema CreateAndCache(SqlDataReader reader, int resultSetId, int fieldCount, int slot)
		{
			var fieldMap = new Dictionary<string, int>(fieldCount, StringComparer.Ordinal);
			var fieldNames = new string[fieldCount];

			for (int i = 0; i < fieldNames.Length; ++i)
			{
				string fieldName = reader.GetName(i);
				fieldMap.TryAdd(fieldName, i);
				fieldNames[i] = fieldName;
			}//for

			var created = new ResultSetSchema(resultSetId, fieldMap, fieldNames);
			Volatile.Write(ref s_schemaCache[slot], created);
			return created;
		}// CreateAndCache()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		internal RowValuesPlan<T> GetRowValuesPlan<T>() where T : class
		{
			if (Volatile.Read(ref this.firstPlan) is RowValuesPlan<T> plan)
			{
				return plan;
			}

			return GetRowValuesPlanSlow<T>();
		}// GetRowValuesPlan<T>()

		[MethodImpl(MethodImplOptions.NoInlining)]
		RowValuesPlan<T> GetRowValuesPlanSlow<T>() where T : class
		{
			var first = Volatile.Read(ref this.firstPlan);
			if (first == null)
			{
				var created = RowValuesMaterializer.GetPlan<T>(this.FieldNames, this.FieldMap.Count != this.FieldNames.Length);
				var existing = Interlocked.CompareExchange(ref this.firstPlan, created, null);
				if (existing == null) return created;
				if (existing is RowValuesPlan<T> existingTyped) return existingTyped;

				var dict = GetOrCreateExtraPlans();
				return (RowValuesPlan<T>)dict.GetOrAdd(typeof(T), created);
			}

			var extra = GetOrCreateExtraPlans();
			if (extra.TryGetValue(typeof(T), out var cached))
			{
				return (RowValuesPlan<T>)cached;
			}

			var plan = RowValuesMaterializer.GetPlan<T>(this.FieldNames, this.FieldMap.Count != this.FieldNames.Length);
			return (RowValuesPlan<T>)extra.GetOrAdd(typeof(T), plan);
		}// GetRowValuesPlanSlow<T>()

		[MethodImpl(MethodImplOptions.NoInlining)]
		ConcurrentDictionary<Type, object> GetOrCreateExtraPlans()
		{
			var extra = Volatile.Read(ref this.extraPlans);
			if (extra != null) return extra;

			var created = new ConcurrentDictionary<Type, object>(Util.FastTypeComparer.Instance);
			return Interlocked.CompareExchange(ref this.extraPlans, created, null) ?? created;
		}// GetOrCreateExtraPlans()
	}// class ResultSetSchema
	#endregion

	#region RowValuesPlan<T> & RowValuesMaterializer
	internal sealed class RowValuesPlan<T> where T : class
	{
		public readonly string[] FieldNames;
		public readonly Func<object[], T> CreateAndPopulate;
		public readonly bool AllPropertiesMatched;
		readonly bool hasDuplicateColumns;

		Action<object[], T> populate;
		Func<object[], T> createAndPopulateChecked;
		Action<object[], T> populateChecked;
		string[] missingProperties;

		public RowValuesPlan(
			string[] fieldNames,
			Func<object[], T> createAndPopulate,
			Action<object[], T> populate,
			bool allPropertiesMatched,
			bool hasDuplicateColumns)
		{
			this.FieldNames = fieldNames;
			this.CreateAndPopulate = createAndPopulate;
			this.populate = populate;
			this.AllPropertiesMatched = allPropertiesMatched;
			this.hasDuplicateColumns = hasDuplicateColumns;
		}//ctor

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public Action<object[], T> GetPopulator() =>
			Volatile.Read(ref this.populate) ?? GetOrCreatePopulator();

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public Func<object[], T> GetCheckedCreateAndPopulate()
		{
			if (!this.hasDuplicateColumns) return this.CreateAndPopulate;
			return Volatile.Read(ref this.createAndPopulateChecked) ?? GetOrCreateCheckedCreateAndPopulate();
		}// GetCheckedCreateAndPopulate()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public Action<object[], T> GetCheckedPopulator()
		{
			if (!this.hasDuplicateColumns) return GetPopulator();
			return Volatile.Read(ref this.populateChecked) ?? GetOrCreateCheckedPopulator();
		}// GetCheckedPopulator()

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

		static readonly Type s_objectArrayType = typeof(object[]);
		static readonly Type s_charType = typeof(char);
		static readonly Type s_dateOnlyType = typeof(DateOnly);
		static readonly Type s_timeOnlyType = typeof(TimeOnly);
		static readonly Type s_sqlJsonType = typeof(SqlJson);
		static readonly Type s_jsonDocumentType = typeof(JsonDocument);
		static readonly Type s_sqlXmlType = typeof(SqlXml);
		static readonly Type s_sqlBytesType = typeof(SqlBytes);
		static readonly Type s_sqlCharsType = typeof(SqlChars);

		static readonly MethodInfo s_convertToDateOnly = typeof(RowValuesMaterializer).GetMethod(nameof(ConvertToDateOnly), BindingFlags.Static | BindingFlags.NonPublic);
		static readonly MethodInfo s_convertToTimeOnly = typeof(RowValuesMaterializer).GetMethod(nameof(ConvertToTimeOnly), BindingFlags.Static | BindingFlags.NonPublic);
		static readonly MethodInfo s_convertToChar = typeof(RowValuesMaterializer).GetMethod(nameof(ConvertToChar), BindingFlags.Static | BindingFlags.NonPublic);
		static readonly MethodInfo s_convertToSqlJson = typeof(RowValuesMaterializer).GetMethod(nameof(ConvertToSqlJson), BindingFlags.Static | BindingFlags.NonPublic);
		static readonly MethodInfo s_convertToJsonDocument = typeof(RowValuesMaterializer).GetMethod(nameof(ConvertToJsonDocument), BindingFlags.Static | BindingFlags.NonPublic);
		static readonly MethodInfo s_convertToSqlXml = typeof(RowValuesMaterializer).GetMethod(nameof(ConvertToSqlXml), BindingFlags.Static | BindingFlags.NonPublic);
		static readonly MethodInfo s_convertToSqlBytes = typeof(RowValuesMaterializer).GetMethod(nameof(ConvertToSqlBytes), BindingFlags.Static | BindingFlags.NonPublic);
		static readonly MethodInfo s_convertToSqlChars = typeof(RowValuesMaterializer).GetMethod(nameof(ConvertToSqlChars), BindingFlags.Static | BindingFlags.NonPublic);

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
			value is string s ? new SqlXml(XmlReader.Create(new StringReader(s))) : (SqlXml)value;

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

					int matchedDistinct = CountMatchedDistinctProperties(fieldNames, hasDuplicateColumns);
					bool allPropertiesMatched = !hasDuplicateColumns && (matchedDistinct == SettableProperties.Count);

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
					else
					{
						if (overflow == null || overflow.Count >= MAX_OVERFLOW_ENTRIES)
						{
							overflow = new ConcurrentDictionary<FieldNamesKey, RowValuesPlan<T>>();
							Volatile.Write(ref s_overflow, overflow);
						}
						overflow.TryAdd(key, created);
					}

					return created;
				}//lock
			}// GetOrAddSlow()

			static int CountMatchedDistinctProperties(string[] fieldNames, bool hasDuplicateColumns)
			{
				if (fieldNames.Length == 0 || SettableProperties.Count == 0) return 0;

				if (!hasDuplicateColumns)
				{
					int matched = 0;
					for (int i = 0; i < fieldNames.Length; ++i)
					{
						if (SettableProperties.ContainsKey(fieldNames[i])) ++matched;
					}//for
					return matched;
				}

				var seen = new HashSet<string>(fieldNames.Length, StringComparer.Ordinal);
				int distinctMatched = 0;
				for (int i = 0; i < fieldNames.Length; ++i)
				{
					string name = fieldNames[i];
					if (seen.Add(name) && SettableProperties.ContainsKey(name))
					{
						++distinctMatched;
					}
				}//for
				return distinctMatched;
			}// CountMatchedDistinctProperties()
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
				parameterTypes: [s_objectArrayType],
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
				parameterTypes: [s_objectArrayType, targetType],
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
				if (propType == s_sqlJsonType)
					il.Emit(OpCodes.Call, s_convertToSqlJson);
				else if (propType == s_jsonDocumentType)
					il.Emit(OpCodes.Call, s_convertToJsonDocument);
				else if (propType == s_sqlXmlType)
					il.Emit(OpCodes.Call, s_convertToSqlXml);
				else if (propType == s_sqlBytesType)
					il.Emit(OpCodes.Call, s_convertToSqlBytes);
				else if (propType == s_sqlCharsType)
					il.Emit(OpCodes.Call, s_convertToSqlChars);
				else
					il.Emit(OpCodes.Castclass, propType);
				return;
			}

			var nullableUnderlying = Nullable.GetUnderlyingType(propType);
			var coreType = nullableUnderlying ?? propType;

			if (coreType == s_dateOnlyType)
				il.Emit(OpCodes.Call, s_convertToDateOnly);
			else if (coreType == s_timeOnlyType)
				il.Emit(OpCodes.Call, s_convertToTimeOnly);
			else if (coreType == s_charType)
				il.Emit(OpCodes.Call, s_convertToChar);
			else if (coreType.IsEnum)
				il.Emit(OpCodes.Unbox_Any, Enum.GetUnderlyingType(coreType));
			else
				il.Emit(OpCodes.Unbox_Any, coreType);

			if (nullableUnderlying != null)
			{
				var nullableCtor = propType.GetConstructor([nullableUnderlying]);
				il.Emit(OpCodes.Newobj, nullableCtor);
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
				default:
					if (idx <= 255) il.Emit(OpCodes.Ldloc_S, (byte)idx);
					else il.Emit(OpCodes.Ldloc, local);
					break;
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
				default:
					if (idx <= 255) il.Emit(OpCodes.Stloc_S, (byte)idx);
					else il.Emit(OpCodes.Stloc, local);
					break;
			}
		}// EmitStloc()
		#endregion
	}// class RowValuesMaterializer
	#endregion
}//ns