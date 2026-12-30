using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Data.SqlTypes;
using System.Reflection;
using System.Reflection.Emit;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using System.Threading;
using Microsoft.Data.SqlClient;
using Microsoft.Data.SqlTypes;

namespace SecurityDriven.TinyORM.Utils
{
	internal static class SqlDataReaderDeserializer
	{
		const int MAX_LINEAR_ENTRIES = 8;
		const int MAX_OVERFLOW_ENTRIES = 256;

		static readonly Type s_sqlDataReaderType = typeof(SqlDataReader);
		static readonly Type s_stringType = typeof(string);
		static readonly Type s_charType = typeof(char);
		static readonly Type s_byteArrayType = typeof(byte[]);
		static readonly Type s_dateTimeType = typeof(DateTime);
		static readonly Type s_timeSpanType = typeof(TimeSpan);
		static readonly Type s_dateOnlyType = typeof(DateOnly);
		static readonly Type s_timeOnlyType = typeof(TimeOnly);
		static readonly Type s_sqlJsonType = typeof(SqlJson);
		static readonly Type s_jsonDocumentType = typeof(JsonDocument);
		static readonly Type s_sqlXmlType = typeof(SqlXml);
		static readonly Type s_sqlBytesType = typeof(SqlBytes);
		static readonly Type s_sqlCharsType = typeof(SqlChars);
		static readonly Type s_sqlVectorOpenType = typeof(SqlVector<>);
		static readonly Type[] s_intParamTypes = [typeof(int)];

		static readonly MethodInfo s_isDBNullMethod = GetReaderMethod(nameof(SqlDataReader.IsDBNull));
		static readonly MethodInfo s_getValueMethod = GetReaderMethod(nameof(SqlDataReader.GetValue));
		static readonly MethodInfo s_getBooleanMethod = GetReaderMethod(nameof(SqlDataReader.GetBoolean));
		static readonly MethodInfo s_getByteMethod = GetReaderMethod(nameof(SqlDataReader.GetByte));
		static readonly MethodInfo s_getInt16Method = GetReaderMethod(nameof(SqlDataReader.GetInt16));
		static readonly MethodInfo s_getInt32Method = GetReaderMethod(nameof(SqlDataReader.GetInt32));
		static readonly MethodInfo s_getInt64Method = GetReaderMethod(nameof(SqlDataReader.GetInt64));
		static readonly MethodInfo s_getFloatMethod = GetReaderMethod(nameof(SqlDataReader.GetFloat));
		static readonly MethodInfo s_getDoubleMethod = GetReaderMethod(nameof(SqlDataReader.GetDouble));
		static readonly MethodInfo s_getDecimalMethod = GetReaderMethod(nameof(SqlDataReader.GetDecimal));
		static readonly MethodInfo s_getGuidMethod = GetReaderMethod(nameof(SqlDataReader.GetGuid));
		static readonly MethodInfo s_getDateTimeMethod = GetReaderMethod(nameof(SqlDataReader.GetDateTime));
		static readonly MethodInfo s_getDateTimeOffsetMethod = GetReaderMethod(nameof(SqlDataReader.GetDateTimeOffset));
		static readonly MethodInfo s_getTimeSpanMethod = GetReaderMethod(nameof(SqlDataReader.GetTimeSpan));
		static readonly MethodInfo s_getStringMethod = GetReaderMethod(nameof(SqlDataReader.GetString));
		static readonly MethodInfo s_getSqlJsonMethod = GetReaderMethod(nameof(SqlDataReader.GetSqlJson));
		static readonly MethodInfo s_getSqlXmlMethod = GetReaderMethod(nameof(SqlDataReader.GetSqlXml));
		static readonly MethodInfo s_getSqlBytesMethod = GetReaderMethod(nameof(SqlDataReader.GetSqlBytes));
		static readonly MethodInfo s_getSqlCharsMethod = GetReaderMethod(nameof(SqlDataReader.GetSqlChars));

		static readonly MethodInfo s_getFieldValueGenericMethod = s_sqlDataReaderType.GetMethod(
			nameof(SqlDataReader.GetFieldValue),
			genericParameterCount: 1,
			BindingFlags.Instance | BindingFlags.Public,
			binder: null,
			s_intParamTypes,
			modifiers: null);

		static readonly MethodInfo s_getSqlVectorGenericMethod = s_sqlDataReaderType.GetMethod(
			nameof(SqlDataReader.GetSqlVector),
			genericParameterCount: 1,
			BindingFlags.Instance | BindingFlags.Public,
			binder: null,
			s_intParamTypes,
			modifiers: null);

		static readonly MethodInfo s_dateOnlyFromDateTimeMethod = s_dateOnlyType.GetMethod(nameof(DateOnly.FromDateTime), BindingFlags.Static | BindingFlags.Public, null, [s_dateTimeType], null);
		static readonly MethodInfo s_timeOnlyFromTimeSpanMethod = s_timeOnlyType.GetMethod(nameof(TimeOnly.FromTimeSpan), BindingFlags.Static | BindingFlags.Public, null, [s_timeSpanType], null);
		static readonly ConstructorInfo s_sqlJsonStringCtor = s_sqlJsonType.GetConstructor([s_stringType]);

		static readonly MethodInfo s_readCharMethod = typeof(SqlDataReaderDeserializer).GetMethod(nameof(ReadChar), BindingFlags.Static | BindingFlags.NonPublic);
		static readonly MethodInfo s_readJsonDocumentFromStringMethod = typeof(SqlDataReaderDeserializer).GetMethod(nameof(ReadJsonDocumentFromString), BindingFlags.Static | BindingFlags.NonPublic);
		static readonly MethodInfo s_readUtf8BytesFromStringMethod = typeof(SqlDataReaderDeserializer).GetMethod(nameof(ReadUtf8BytesFromString), BindingFlags.Static | BindingFlags.NonPublic);

		static MethodInfo GetReaderMethod(string name) =>
			s_sqlDataReaderType.GetMethod(name, BindingFlags.Instance | BindingFlags.Public, null, s_intParamTypes, null);

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static byte[] ReadUtf8BytesFromString(SqlDataReader reader, int ordinal) =>
			Encoding.UTF8.GetBytes(reader.GetString(ordinal));

		[ThreadStatic] static char[] t_charBuffer;

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static char ReadChar(SqlDataReader reader, int ordinal)
		{
			var buf = t_charBuffer ??= new char[1];
			return reader.GetChars(ordinal, 0, buf, 0, 1) > 0 ? buf[0] : '\0';
		}// ReadChar()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static JsonDocument ReadJsonDocumentFromString(SqlDataReader reader, int ordinal) =>
			JsonDocument.Parse(reader.GetString(ordinal));

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static SchemaEntry<T> GetEntry<T>(SqlDataReader reader) where T : class, new() =>
			TypeCache<T>.GetEntry(reader);

		internal sealed class SchemaEntry<T> where T : class, new()
		{
			public readonly string[] ColumnNames;
			public readonly Type[] ColumnTypes;
			public readonly string[] DataTypeNames;
			public readonly Func<SqlDataReader, T> CreateAndPopulate;
			Action<SqlDataReader, T> populate;

			public SchemaEntry(string[] columnNames, Type[] columnTypes, string[] dataTypeNames, Func<SqlDataReader, T> createAndPopulate)
			{
				this.ColumnNames = columnNames;
				this.ColumnTypes = columnTypes;
				this.DataTypeNames = dataTypeNames;
				this.CreateAndPopulate = createAndPopulate;
			}//ctor

			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			public Action<SqlDataReader, T> GetPopulator() =>
				Volatile.Read(ref this.populate) ?? GetOrCreatePopulator();

			[MethodImpl(MethodImplOptions.NoInlining)]
			Action<SqlDataReader, T> GetOrCreatePopulator()
			{
				var created = EmitPopulator<T>(this.ColumnNames, this.ColumnTypes, this.DataTypeNames);
				return Interlocked.CompareExchange(ref this.populate, created, null) ?? created;
			}// GetOrCreatePopulator()
		}// class SchemaEntry<T>

		#region Per-Type Schema Cache
		static class TypeCache<T> where T : class, new()
		{
			static readonly Lock s_syncLock = new();
			static readonly Dictionary<string, PropertyInfo> s_settableProperties = BuildSettablePropertyMap(out s_hasDataTypeSensitiveProperty);
			static readonly bool s_hasDataTypeSensitiveProperty;

			static SchemaEntry<T>[] s_linearEntries = Array.Empty<SchemaEntry<T>>();
			static ConcurrentDictionary<SchemaKey, SchemaEntry<T>> s_overflow;

			static Dictionary<string, PropertyInfo> BuildSettablePropertyMap(out bool hasDataTypeSensitiveProperty)
			{
				var props = ReflectionHelper_Shared.GetDistinctProperties(typeof(T), forSetter: true);
				var map = new Dictionary<string, PropertyInfo>(props.Length, StringComparer.Ordinal);
				bool dataTypeSensitive = false;

				for (int i = 0; i < props.Length; ++i)
				{
					var p = props[i];
					map.Add(p.Name, p);

					var pt = p.PropertyType;
					if (pt == s_byteArrayType || pt == s_jsonDocumentType || pt == s_sqlJsonType)
					{
						dataTypeSensitive = true;
					}
				}//for

				hasDataTypeSensitiveProperty = dataTypeSensitive;
				return map;
			}// BuildSettablePropertyMap()

			public static Dictionary<string, PropertyInfo> SettableProperties => s_settableProperties;

			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			public static SchemaEntry<T> GetEntry(SqlDataReader reader)
			{
				int fieldCount = reader.FieldCount;
				var entries = Volatile.Read(ref s_linearEntries);

				for (int i = 0; i < entries.Length; ++i)
				{
					var entry = entries[i];
					if (entry.ColumnNames.Length == fieldCount && Matches(entry, reader, fieldCount))
					{
						return entry;
					}
				}//for

				return GetOrAddSlow(reader, fieldCount);
			}// GetEntry()

			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			static bool Matches(SchemaEntry<T> entry, SqlDataReader reader, int fieldCount)
			{
				var names = entry.ColumnNames;
				var types = entry.ColumnTypes;
				var dataTypeNames = entry.DataTypeNames;

				for (int i = 0; i < fieldCount; ++i)
				{
					if (!object.ReferenceEquals(types[i], reader.GetFieldType(i)))
					{
						return false;
					}

					string colName = reader.GetName(i);
					if (!object.ReferenceEquals(names[i], colName) && !string.Equals(names[i], colName, StringComparison.Ordinal))
					{
						return false;
					}

					if (dataTypeNames != null)
					{
						string expectedDt = dataTypeNames[i];
						if (expectedDt != null)
						{
							string dtName = reader.GetDataTypeName(i);
							if (!object.ReferenceEquals(expectedDt, dtName) && !string.Equals(expectedDt, dtName, StringComparison.OrdinalIgnoreCase))
							{
								return false;
							}
						}
					}
				}//for

				return true;
			}// Matches()

			[MethodImpl(MethodImplOptions.NoInlining)]
			static SchemaEntry<T> GetOrAddSlow(SqlDataReader reader, int fieldCount)
			{
				var names = fieldCount == 0 ? Array.Empty<string>() : new string[fieldCount];
				var types = fieldCount == 0 ? Array.Empty<Type>() : new Type[fieldCount];
				string[] dataTypeNames = null;

				HashCode hc = default;
				hc.Add(fieldCount);
				for (int i = 0; i < fieldCount; ++i)
				{
					string name = reader.GetName(i);
					Type type = reader.GetFieldType(i);
					names[i] = name;
					types[i] = type;
					hc.Add(name, StringComparer.Ordinal);
					hc.Add(RuntimeHelpers.GetHashCode(type));

					// Only inspect SQL data type name when a string-typed column binds to byte[] / SqlJson / JsonDocument
					if (s_hasDataTypeSensitiveProperty && type == s_stringType && s_settableProperties.TryGetValue(name, out var prop))
					{
						var pt = prop.PropertyType;
						if (pt == s_byteArrayType || pt == s_jsonDocumentType || pt == s_sqlJsonType)
						{
							dataTypeNames ??= new string[fieldCount];
							string dtName = reader.GetDataTypeName(i);
							dataTypeNames[i] = dtName;
							hc.Add(i);
							hc.Add(dtName, StringComparer.OrdinalIgnoreCase);
						}
					}
				}//for

				var key = new SchemaKey(names, types, dataTypeNames, hc.ToHashCode());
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
						if (entry.ColumnNames.Length == fieldCount
							&& SchemaKey.Equals(entry.ColumnNames, entry.ColumnTypes, entry.DataTypeNames, names, types, dataTypeNames))
						{
							return entry;
						}
					}//for

					overflow = s_overflow;
					if (overflow != null && overflow.TryGetValue(key, out existingOverflow))
					{
						return existingOverflow;
					}

					var deserializer = EmitCreateAndPopulate<T>(names, types, dataTypeNames);
					var created = new SchemaEntry<T>(names, types, dataTypeNames, deserializer);

					if (entries.Length < MAX_LINEAR_ENTRIES)
					{
						var nextEntries = new SchemaEntry<T>[entries.Length + 1];
						if (entries.Length > 0) Array.Copy(entries, nextEntries, entries.Length);
						nextEntries[entries.Length] = created;
						Volatile.Write(ref s_linearEntries, nextEntries);
					}
					else
					{
						if (overflow == null || overflow.Count >= MAX_OVERFLOW_ENTRIES)
						{
							overflow = new ConcurrentDictionary<SchemaKey, SchemaEntry<T>>();
							Volatile.Write(ref s_overflow, overflow);
						}
						overflow.TryAdd(key, created);
					}

					return created;
				}//lock
			}// GetOrAddSlow()
		}// class TypeCache<T>

		readonly struct SchemaKey : IEquatable<SchemaKey>
		{
			readonly string[] columnNames;
			readonly Type[] columnTypes;
			readonly string[] dataTypeNames;
			readonly int hashCode;

			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			public SchemaKey(string[] columnNames, Type[] columnTypes, string[] dataTypeNames, int hashCode)
			{
				this.columnNames = columnNames;
				this.columnTypes = columnTypes;
				this.dataTypeNames = dataTypeNames;
				this.hashCode = hashCode;
			}//ctor

			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			public static bool Equals(string[] namesA, Type[] typesA, string[] dtA, string[] namesB, Type[] typesB, string[] dtB)
			{
				if (namesA.Length != namesB.Length || (dtA == null) != (dtB == null)) return false;

				for (int i = 0; i < namesA.Length; ++i)
				{
					if (!object.ReferenceEquals(typesA[i], typesB[i])) return false;
					if (!object.ReferenceEquals(namesA[i], namesB[i]) && !string.Equals(namesA[i], namesB[i], StringComparison.Ordinal)) return false;
					if (dtA != null && !object.ReferenceEquals(dtA[i], dtB[i]) && !string.Equals(dtA[i], dtB[i], StringComparison.OrdinalIgnoreCase)) return false;
				}//for
				return true;
			}// Equals()

			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			public bool Equals(SchemaKey other) =>
				this.hashCode == other.hashCode
				&& Equals(this.columnNames, this.columnTypes, this.dataTypeNames, other.columnNames, other.columnTypes, other.dataTypeNames);

			public override bool Equals(object obj) => obj is SchemaKey other && Equals(other);
			public override int GetHashCode() => this.hashCode;
		}// struct SchemaKey
		#endregion

		#region IL Emission
		static Func<SqlDataReader, T> EmitCreateAndPopulate<T>(string[] columnNames, Type[] columnTypes, string[] dataTypeNames) where T : class, new()
		{
			var targetType = typeof(T);
			var ctor = targetType.GetConstructor(BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic, null, Type.EmptyTypes, null)
				?? throw new MissingMethodException(targetType.FullName, ".ctor");

			var dm = new DynamicMethod(
				name: "TinyORM_Read_" + targetType.Name,
				returnType: targetType,
				parameterTypes: [s_sqlDataReaderType],
				m: typeof(SqlDataReaderDeserializer).Module,
				skipVisibility: true);

			var il = dm.GetILGenerator();
			var entityLocal = il.DeclareLocal(targetType);

			il.Emit(OpCodes.Newobj, ctor);
			il.Emit(OpCodes.Stloc, entityLocal);

			EmitPropertyAssignments<T>(il, entityLocal, columnNames, columnTypes, dataTypeNames);

			il.Emit(OpCodes.Ldloc, entityLocal);
			il.Emit(OpCodes.Ret);

			return dm.CreateDelegate<Func<SqlDataReader, T>>();
		}// EmitCreateAndPopulate<T>()

		static Action<SqlDataReader, T> EmitPopulator<T>(string[] columnNames, Type[] columnTypes, string[] dataTypeNames) where T : class, new()
		{
			var targetType = typeof(T);
			var dm = new DynamicMethod(
				name: "TinyORM_Populate_" + targetType.Name,
				returnType: typeof(void),
				parameterTypes: [s_sqlDataReaderType, targetType],
				m: typeof(SqlDataReaderDeserializer).Module,
				skipVisibility: true);

			var il = dm.GetILGenerator();
			EmitPropertyAssignments<T>(il, entityLocal: null, columnNames, columnTypes, dataTypeNames);
			il.Emit(OpCodes.Ret);

			return dm.CreateDelegate<Action<SqlDataReader, T>>();
		}// EmitPopulator<T>()

		static void EmitPropertyAssignments<T>(ILGenerator il, LocalBuilder entityLocal, string[] columnNames, Type[] columnTypes, string[] dataTypeNames) where T : class, new()
		{
			var propertyMap = TypeCache<T>.SettableProperties;
			if (columnNames.Length == 0 || propertyMap.Count == 0) return;

			Dictionary<Type, LocalBuilder> defaultLocals = null;

			for (int ordinal = 0; ordinal < columnNames.Length; ++ordinal)
			{
				if (!propertyMap.TryGetValue(columnNames[ordinal], out var prop))
				{
					continue;
				}

				var setMethod = prop.GetSetMethod(nonPublic: true);
				if (setMethod == null) continue;

				string dataTypeName = dataTypeNames != null ? dataTypeNames[ordinal] : null;
				EmitAssignColumn(il, entityLocal, ordinal, prop.PropertyType, setMethod, columnTypes[ordinal], dataTypeName, ref defaultLocals);
			}//for
		}// EmitPropertyAssignments<T>()

		static void EmitAssignColumn(
					ILGenerator il,
					LocalBuilder entityLocal,
					int ordinal,
					Type propType,
					MethodInfo setMethod,
					Type fieldType,
					string dataTypeName,
					ref Dictionary<Type, LocalBuilder> defaultLocals)
		{
			// Push target entity onto stack
			if (entityLocal != null)
				il.Emit(OpCodes.Ldloc, entityLocal);
			else
				il.Emit(OpCodes.Ldarg_1);

			// SqlDataReader.GetSqlVector<T> natively returns a null SqlVector<T> (IsNull == true, preserving dimension length) on SQL NULL
			if (propType.IsGenericType && propType.GetGenericTypeDefinition() == s_sqlVectorOpenType)
			{
				var elementType = propType.GetGenericArguments()[0];
				il.Emit(OpCodes.Ldarg_0);
				ILGen.EmitLdcI4(il, ordinal);
				ILGen.EmitInstanceCall(il, s_getSqlVectorGenericMethod.MakeGenericMethod(elementType), targetKnownNonNull: true);
				ILGen.EmitInstanceCall(il, setMethod, targetKnownNonNull: entityLocal != null);
				return;
			}

			if (propType == ILGen.ObjectType)
			{
				var objSetLabel = il.DefineLabel();
				il.Emit(OpCodes.Ldarg_0);
				ILGen.EmitLdcI4(il, ordinal);
				il.Emit(OpCodes.Callvirt, s_getValueMethod);
				il.Emit(OpCodes.Dup);
				il.Emit(OpCodes.Ldsfld, ILGen.DbNullValueField);
				il.Emit(OpCodes.Bne_Un_S, objSetLabel);
				il.Emit(OpCodes.Pop);
				il.Emit(OpCodes.Ldnull);
				il.MarkLabel(objSetLabel);
				ILGen.EmitInstanceCall(il, setMethod, targetKnownNonNull: entityLocal != null);
				return;
			}

			var isNullLabel = il.DefineLabel();
			var setLabel = il.DefineLabel();

			// if (reader.IsDBNull(ordinal)) goto isNullLabel
			il.Emit(OpCodes.Ldarg_0);
			ILGen.EmitLdcI4(il, ordinal);
			il.Emit(OpCodes.Callvirt, s_isDBNullMethod);
			il.Emit(OpCodes.Brtrue, isNullLabel);

			// Non-null path: read typed value onto stack
			EmitReadNonNullValue(il, ordinal, propType, fieldType, dataTypeName);
			il.Emit(OpCodes.Br, setLabel);

			// Null path: push default(propType)
			il.MarkLabel(isNullLabel);
			ILGen.EmitLoadDefault(il, propType, ref defaultLocals);

			// Call property setter
			il.MarkLabel(setLabel);
			ILGen.EmitInstanceCall(il, setMethod, targetKnownNonNull: entityLocal != null);
		}// EmitAssignColumn()

		static void EmitReadNonNullValue(ILGenerator il, int ordinal, Type propType, Type fieldType, string dataTypeName)
		{
			var nullableUnderlying = Nullable.GetUnderlyingType(propType);
			var coreType = nullableUnderlying ?? propType;
			var readType = coreType.IsEnum ? Enum.GetUnderlyingType(coreType) : coreType;
			bool isJsonColumn = dataTypeName != null && string.Equals(dataTypeName, "json", StringComparison.OrdinalIgnoreCase);

			if (coreType.IsGenericType && coreType.GetGenericTypeDefinition() == s_sqlVectorOpenType)
			{
				var elementType = coreType.GetGenericArguments()[0];
				il.Emit(OpCodes.Ldarg_0);
				ILGen.EmitLdcI4(il, ordinal);
				ILGen.EmitInstanceCall(il, s_getSqlVectorGenericMethod.MakeGenericMethod(elementType), targetKnownNonNull: true);
			}
			else if (coreType == s_sqlJsonType)
			{
				if (isJsonColumn)
				{
					il.Emit(OpCodes.Ldarg_0);
					ILGen.EmitLdcI4(il, ordinal);
					ILGen.EmitInstanceCall(il, s_getSqlJsonMethod, targetKnownNonNull: true);
				}
				else if (fieldType == s_stringType)
				{
					il.Emit(OpCodes.Ldarg_0);
					ILGen.EmitLdcI4(il, ordinal);
					il.Emit(OpCodes.Callvirt, s_getStringMethod);
					il.Emit(OpCodes.Newobj, s_sqlJsonStringCtor);
				}
				else
				{
					il.Emit(OpCodes.Ldarg_0);
					ILGen.EmitLdcI4(il, ordinal);
					il.Emit(OpCodes.Callvirt, s_getValueMethod);
					il.Emit(OpCodes.Castclass, s_sqlJsonType);
				}
			}
			else if (coreType == s_jsonDocumentType)
			{
				if (isJsonColumn)
				{
					il.Emit(OpCodes.Ldarg_0);
					ILGen.EmitLdcI4(il, ordinal);
					il.Emit(OpCodes.Callvirt, s_getFieldValueGenericMethod.MakeGenericMethod(s_jsonDocumentType));
				}
				else if (fieldType == s_stringType)
				{
					il.Emit(OpCodes.Ldarg_0);
					ILGen.EmitLdcI4(il, ordinal);
					il.Emit(OpCodes.Call, s_readJsonDocumentFromStringMethod);
				}
				else
				{
					il.Emit(OpCodes.Ldarg_0);
					ILGen.EmitLdcI4(il, ordinal);
					il.Emit(OpCodes.Callvirt, s_getValueMethod);
					il.Emit(OpCodes.Castclass, s_jsonDocumentType);
				}
			}
			else if (coreType == s_byteArrayType && isJsonColumn)
			{
				// SqlClient GetFieldValue<byte[]> does not support native json columns yet; encode UTF-8 from GetString
				il.Emit(OpCodes.Ldarg_0);
				ILGen.EmitLdcI4(il, ordinal);
				il.Emit(OpCodes.Call, s_readUtf8BytesFromStringMethod);
			}
			else if (coreType == s_sqlXmlType)
			{
				il.Emit(OpCodes.Ldarg_0);
				ILGen.EmitLdcI4(il, ordinal);
				ILGen.EmitInstanceCall(il, s_getSqlXmlMethod, targetKnownNonNull: true);
			}
			else if (coreType == s_sqlBytesType)
			{
				il.Emit(OpCodes.Ldarg_0);
				ILGen.EmitLdcI4(il, ordinal);
				ILGen.EmitInstanceCall(il, s_getSqlBytesMethod, targetKnownNonNull: true);
			}
			else if (coreType == s_sqlCharsType)
			{
				il.Emit(OpCodes.Ldarg_0);
				ILGen.EmitLdcI4(il, ordinal);
				ILGen.EmitInstanceCall(il, s_getSqlCharsMethod, targetKnownNonNull: true);
			}
			else if (coreType == s_charType && fieldType == s_stringType)
			{
				il.Emit(OpCodes.Ldarg_0);
				ILGen.EmitLdcI4(il, ordinal);
				il.Emit(OpCodes.Call, s_readCharMethod);
			}
			else if (readType == fieldType)
			{
				var typedReaderMethod = GetTypedReaderMethod(readType);
				if (typedReaderMethod != null)
				{
					il.Emit(OpCodes.Ldarg_0);
					ILGen.EmitLdcI4(il, ordinal);
					ILGen.EmitInstanceCall(il, typedReaderMethod, targetKnownNonNull: true);
				}
				else if (readType == s_dateOnlyType || readType == s_timeOnlyType)
				{
					il.Emit(OpCodes.Ldarg_0);
					ILGen.EmitLdcI4(il, ordinal);
					il.Emit(OpCodes.Callvirt, s_getFieldValueGenericMethod.MakeGenericMethod(readType));
				}
				else
				{
					il.Emit(OpCodes.Ldarg_0);
					ILGen.EmitLdcI4(il, ordinal);
					il.Emit(OpCodes.Callvirt, s_getValueMethod);
					il.Emit(readType.IsValueType ? OpCodes.Unbox_Any : OpCodes.Castclass, readType);
				}
			}
			else if (coreType == s_dateOnlyType && fieldType == s_dateTimeType)
			{
				il.Emit(OpCodes.Ldarg_0);
				ILGen.EmitLdcI4(il, ordinal);
				il.Emit(OpCodes.Callvirt, s_getDateTimeMethod);
				il.Emit(OpCodes.Call, s_dateOnlyFromDateTimeMethod);
			}
			else if (coreType == s_timeOnlyType && fieldType == s_timeSpanType)
			{
				il.Emit(OpCodes.Ldarg_0);
				ILGen.EmitLdcI4(il, ordinal);
				ILGen.EmitInstanceCall(il, s_getTimeSpanMethod, targetKnownNonNull: true);
				il.Emit(OpCodes.Call, s_timeOnlyFromTimeSpanMethod);
			}
			else
			{
				il.Emit(OpCodes.Ldarg_0);
				ILGen.EmitLdcI4(il, ordinal);
				il.Emit(OpCodes.Callvirt, s_getValueMethod);
				il.Emit(readType.IsValueType ? OpCodes.Unbox_Any : OpCodes.Castclass, readType);
			}

			if (nullableUnderlying != null)
			{
				var nullableCtor = propType.GetConstructor([nullableUnderlying]);
				il.Emit(OpCodes.Newobj, nullableCtor);
			}
		}// EmitReadNonNullValue()

		static MethodInfo GetTypedReaderMethod(Type type)
		{
			if (type == typeof(int)) return s_getInt32Method;
			if (type == s_stringType) return s_getStringMethod;
			if (type == typeof(long)) return s_getInt64Method;
			if (type == typeof(Guid)) return s_getGuidMethod;
			if (type == s_dateTimeType) return s_getDateTimeMethod;
			if (type == typeof(bool)) return s_getBooleanMethod;
			if (type == typeof(decimal)) return s_getDecimalMethod;
			if (type == typeof(byte)) return s_getByteMethod;
			if (type == typeof(short)) return s_getInt16Method;
			if (type == typeof(double)) return s_getDoubleMethod;
			if (type == typeof(float)) return s_getFloatMethod;
			if (type == typeof(DateTimeOffset)) return s_getDateTimeOffsetMethod;
			if (type == s_timeSpanType) return s_getTimeSpanMethod;
			return null;
		}// GetTypedReaderMethod()
		#endregion
	}// class SqlDataReaderDeserializer
}//ns