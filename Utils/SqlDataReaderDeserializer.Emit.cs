using Microsoft.Data.SqlClient;
using Microsoft.Data.SqlTypes;
using System;
using System.Collections.Generic;
using System.Data.SqlTypes;
using System.Reflection;
using System.Reflection.Emit;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;

namespace SecurityDriven.TinyORM.Utils
{
	internal static partial class SqlDataReaderDeserializer
	{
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

		static readonly SqlTypeReaderInfo s_sqlBooleanInfo = new(GetReaderMethod(nameof(SqlDataReader.GetSqlBoolean)), typeof(SqlBoolean));
		static readonly SqlTypeReaderInfo s_sqlByteInfo = new(GetReaderMethod(nameof(SqlDataReader.GetSqlByte)), typeof(SqlByte));
		static readonly SqlTypeReaderInfo s_sqlInt16Info = new(GetReaderMethod(nameof(SqlDataReader.GetSqlInt16)), typeof(SqlInt16));
		static readonly SqlTypeReaderInfo s_sqlInt32Info = new(GetReaderMethod(nameof(SqlDataReader.GetSqlInt32)), typeof(SqlInt32));
		static readonly SqlTypeReaderInfo s_sqlInt64Info = new(GetReaderMethod(nameof(SqlDataReader.GetSqlInt64)), typeof(SqlInt64));
		static readonly SqlTypeReaderInfo s_sqlSingleInfo = new(GetReaderMethod(nameof(SqlDataReader.GetSqlSingle)), typeof(SqlSingle));
		static readonly SqlTypeReaderInfo s_sqlDoubleInfo = new(GetReaderMethod(nameof(SqlDataReader.GetSqlDouble)), typeof(SqlDouble));

		static readonly MethodInfo s_getFieldValueGenericMethod = typeof(SqlDataReader).GetMethod(
			nameof(SqlDataReader.GetFieldValue),
			genericParameterCount: 1,
			BindingFlags.Instance | BindingFlags.Public,
			binder: null,
			s_intParamTypes,
			modifiers: null);

		static readonly MethodInfo s_getSqlVectorGenericMethod = typeof(SqlDataReader).GetMethod(
			nameof(SqlDataReader.GetSqlVector),
			genericParameterCount: 1,
			BindingFlags.Instance | BindingFlags.Public,
			binder: null,
			s_intParamTypes,
			modifiers: null);

		static readonly MethodInfo s_dateOnlyFromDateTimeMethod = typeof(DateOnly).GetMethod(nameof(DateOnly.FromDateTime), BindingFlags.Static | BindingFlags.Public, null, [typeof(DateTime)], null);
		static readonly MethodInfo s_timeOnlyFromTimeSpanMethod = typeof(TimeOnly).GetMethod(nameof(TimeOnly.FromTimeSpan), BindingFlags.Static | BindingFlags.Public, null, [typeof(TimeSpan)], null);
		static readonly ConstructorInfo s_sqlJsonStringCtor = typeof(SqlJson).GetConstructor([typeof(string)]);

		static readonly MethodInfo s_readCharMethod = typeof(SqlDataReaderDeserializer).GetMethod(nameof(ReadChar), BindingFlags.Static | BindingFlags.NonPublic);
		static readonly MethodInfo s_readJsonDocumentFromStringMethod = typeof(SqlDataReaderDeserializer).GetMethod(nameof(ReadJsonDocumentFromString), BindingFlags.Static | BindingFlags.NonPublic);
		static readonly MethodInfo s_readUtf8BytesFromStringMethod = typeof(SqlDataReaderDeserializer).GetMethod(nameof(ReadUtf8BytesFromString), BindingFlags.Static | BindingFlags.NonPublic);

		sealed class SqlTypeReaderInfo(MethodInfo readerMethod, Type sqlStructType)
		{
			public readonly MethodInfo ReaderMethod = readerMethod;
			public readonly Type SqlStructType = sqlStructType;
			public readonly MethodInfo IsNullGetter = sqlStructType.GetProperty(nameof(SqlInt32.IsNull), BindingFlags.Instance | BindingFlags.Public).GetGetMethod();
			public readonly MethodInfo ValueGetter = sqlStructType.GetProperty(nameof(SqlInt32.Value), BindingFlags.Instance | BindingFlags.Public).GetGetMethod();
		}// class SqlTypeReaderInfo

		static MethodInfo GetReaderMethod(string name) =>
			typeof(SqlDataReader).GetMethod(name, BindingFlags.Instance | BindingFlags.Public, null, s_intParamTypes, null);

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static byte[] ReadUtf8BytesFromString(SqlDataReader reader, int ordinal) =>
			Encoding.UTF8.GetBytes(reader.GetString(ordinal));

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static char ReadChar(SqlDataReader reader, int ordinal)
		{
			string s = reader.GetString(ordinal);
			return s.Length > 0 ? s[0] : '\0';
		}// ReadChar()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static JsonDocument ReadJsonDocumentFromString(SqlDataReader reader, int ordinal) =>
			JsonDocument.Parse(reader.GetString(ordinal));

		#region IL Emission
		static Func<SqlDataReader, T> EmitCreateAndPopulate<T>(string[] columnNames, Type[] columnTypes, byte[] dataTypeFlags, ulong notNullMask) where T : class, new()
		{
			var targetType = typeof(T);
			var ctor = TypeCache<T>.DefaultCtor
				?? throw new MissingMethodException(targetType.FullName, ".ctor");

			var dm = new DynamicMethod(
				name: "TinyORM_Read_" + targetType.Name,
				returnType: targetType,
				parameterTypes: [typeof(SqlDataReader)],
				m: typeof(SqlDataReaderDeserializer).Module,
				skipVisibility: true);

			var il = dm.GetILGenerator();
			var entityLocal = il.DeclareLocal(targetType);

			il.Emit(OpCodes.Newobj, ctor);
			EmitStloc(il, entityLocal);

			EmitPropertyAssignments<T>(il, entityLocal, columnNames, columnTypes, dataTypeFlags, notNullMask);

			EmitLdloc(il, entityLocal);
			il.Emit(OpCodes.Ret);

			return dm.CreateDelegate<Func<SqlDataReader, T>>();
		}// EmitCreateAndPopulate<T>()

		static Action<SqlDataReader, T> EmitPopulator<T>(string[] columnNames, Type[] columnTypes, byte[] dataTypeFlags, ulong notNullMask) where T : class, new()
		{
			var targetType = typeof(T);
			var dm = new DynamicMethod(
				name: "TinyORM_Populate_" + targetType.Name,
				returnType: typeof(void),
				parameterTypes: [typeof(SqlDataReader), targetType],
				m: typeof(SqlDataReaderDeserializer).Module,
				skipVisibility: true);

			var il = dm.GetILGenerator();
			EmitPropertyAssignments<T>(il, entityLocal: null, columnNames, columnTypes, dataTypeFlags, notNullMask);
			il.Emit(OpCodes.Ret);

			return dm.CreateDelegate<Action<SqlDataReader, T>>();
		}// EmitPopulator<T>()

		static void EmitPropertyAssignments<T>(ILGenerator il, LocalBuilder entityLocal, string[] columnNames, Type[] columnTypes, byte[] dataTypeFlags, ulong notNullMask) where T : class, new()
		{
			var propertyMap = TypeCache<T>.SettableProperties;
			if (columnNames.Length == 0 || propertyMap.Count == 0) return;

			Dictionary<Type, LocalBuilder> defaultLocals = null;
			Dictionary<Type, LocalBuilder> sqlLocals = null;

			for (int ordinal = 0; ordinal < columnNames.Length; ++ordinal)
			{
				if (!propertyMap.TryGetValue(columnNames[ordinal], out var prop)) continue;

				var setMethod = prop.GetSetMethod(nonPublic: true);
				if (setMethod == null) continue;

				bool isJsonColumn = dataTypeFlags != null && dataTypeFlags[ordinal] == DATA_TYPE_JSON;
				bool isNotNull = ordinal < 64 && ((notNullMask & (1UL << ordinal)) != 0);
				EmitAssignColumn(il, entityLocal, ordinal, prop.PropertyType, setMethod, columnTypes[ordinal], isJsonColumn, isNotNull, ref defaultLocals, ref sqlLocals);
			}//for
		}// EmitPropertyAssignments<T>()

		static void EmitAssignColumn(
			ILGenerator il,
			LocalBuilder entityLocal,
			int ordinal,
			Type propType,
			MethodInfo setMethod,
			Type fieldType,
			bool isJsonColumn,
			bool isNotNull,
			ref Dictionary<Type, LocalBuilder> defaultLocals,
			ref Dictionary<Type, LocalBuilder> sqlLocals)
		{
			// Push target entity onto stack
			if (entityLocal != null)
				EmitLdloc(il, entityLocal);
			else
				il.Emit(OpCodes.Ldarg_1);

			// SqlDataReader.GetSqlVector<T> natively returns a null SqlVector<T> (IsNull == true, preserving dimension length) on SQL NULL
			if (propType.IsGenericType && propType.GetGenericTypeDefinition() == typeof(SqlVector<>))
			{
				EmitReaderCall(il, ordinal, s_getSqlVectorGenericMethod.MakeGenericMethod(propType.GetGenericArguments()[0]));
				ILGen.EmitInstanceCall(il, setMethod, targetKnownNonNull: entityLocal != null);
				return;
			}

			// Single-call GetValue fast-path for object and nullable reference types (string, byte[], UDT classes)
			if (propType == ILGen.ObjectType || (!isNotNull && !propType.IsValueType && propType == fieldType && !IsSpecialSqlRefType(propType)))
			{
				EmitReaderCall(il, ordinal, s_getValueMethod);
				if (!isNotNull)
				{
					var valueReadyLabel = il.DefineLabel();
					il.Emit(OpCodes.Dup);
					il.Emit(OpCodes.Ldsfld, ILGen.DbNullValueField);
					il.Emit(OpCodes.Bne_Un_S, valueReadyLabel);
					il.Emit(OpCodes.Pop);
					il.Emit(OpCodes.Ldnull);
					il.MarkLabel(valueReadyLabel);
				}
				if (propType != ILGen.ObjectType)
				{
					il.Emit(OpCodes.Castclass, propType);
				}
				ILGen.EmitInstanceCall(il, setMethod, targetKnownNonNull: entityLocal != null);
				return;
			}

			if (isNotNull)
			{
				EmitReadNonNullValue(il, ordinal, propType, fieldType, isJsonColumn);
				ILGen.EmitInstanceCall(il, setMethod, targetKnownNonNull: entityLocal != null);
				return;
			}

			// Single-read GetSql* fast-path for nullable primitives & enums (avoids virtual IsDBNull + Get* double call)
			var nullableUnderlying = Nullable.GetUnderlyingType(propType);
			var coreType = nullableUnderlying ?? propType;
			var readType = coreType.IsEnum ? Enum.GetUnderlyingType(coreType) : coreType;
			if (readType == fieldType)
			{
				var sqlInfo = GetSqlTypeReaderInfo(readType);
				if (sqlInfo != null)
				{
					sqlLocals ??= new Dictionary<Type, LocalBuilder>(4);
					if (!sqlLocals.TryGetValue(sqlInfo.SqlStructType, out var sqlLocal))
					{
						sqlLocal = il.DeclareLocal(sqlInfo.SqlStructType);
						sqlLocals.Add(sqlInfo.SqlStructType, sqlLocal);
					}

					EmitReaderCall(il, ordinal, sqlInfo.ReaderMethod);
					EmitStloc(il, sqlLocal);

					var sqlIsNullLabel = il.DefineLabel();
					var sqlSetLabel = il.DefineLabel();

					EmitLdloca(il, sqlLocal);
					il.Emit(OpCodes.Call, sqlInfo.IsNullGetter);
					il.Emit(OpCodes.Brtrue_S, sqlIsNullLabel);

					EmitLdloca(il, sqlLocal);
					il.Emit(OpCodes.Call, sqlInfo.ValueGetter);
					if (nullableUnderlying != null)
					{
						il.Emit(OpCodes.Newobj, propType.GetConstructor([nullableUnderlying]));
					}
					il.Emit(OpCodes.Br_S, sqlSetLabel);

					il.MarkLabel(sqlIsNullLabel);
					ILGen.EmitLoadDefault(il, propType, ref defaultLocals);

					il.MarkLabel(sqlSetLabel);
					ILGen.EmitInstanceCall(il, setMethod, targetKnownNonNull: entityLocal != null);
					return;
				}
			}

			var isNullLabel = il.DefineLabel();
			var setLabel = il.DefineLabel();

			// if (reader.IsDBNull(ordinal)) goto isNullLabel
			EmitReaderCall(il, ordinal, s_isDBNullMethod);
			il.Emit(OpCodes.Brtrue_S, isNullLabel);

			// Non-null path: read typed value onto stack
			EmitReadNonNullValue(il, ordinal, propType, fieldType, isJsonColumn);
			il.Emit(OpCodes.Br_S, setLabel);

			// Null path: push default(propType)
			il.MarkLabel(isNullLabel);
			ILGen.EmitLoadDefault(il, propType, ref defaultLocals);

			// Call property setter
			il.MarkLabel(setLabel);
			ILGen.EmitInstanceCall(il, setMethod, targetKnownNonNull: entityLocal != null);
		}// EmitAssignColumn()

		static bool IsSpecialSqlRefType(Type type) =>
			type == typeof(SqlJson) || type == typeof(JsonDocument) || type == typeof(SqlXml) || type == typeof(SqlBytes) || type == typeof(SqlChars);

		static void EmitReadNonNullValue(ILGenerator il, int ordinal, Type propType, Type fieldType, bool isJsonColumn)
		{
			var nullableUnderlying = Nullable.GetUnderlyingType(propType);
			var coreType = nullableUnderlying ?? propType;
			var readType = coreType.IsEnum ? Enum.GetUnderlyingType(coreType) : coreType;

			if (coreType.IsGenericType && coreType.GetGenericTypeDefinition() == typeof(SqlVector<>))
			{
				EmitReaderCall(il, ordinal, s_getSqlVectorGenericMethod.MakeGenericMethod(coreType.GetGenericArguments()[0]));
			}
			else if (coreType == typeof(SqlJson))
			{
				if (isJsonColumn)
				{
					EmitReaderCall(il, ordinal, s_getSqlJsonMethod);
				}
				else if (fieldType == typeof(string))
				{
					EmitReaderCall(il, ordinal, s_getStringMethod);
					il.Emit(OpCodes.Newobj, s_sqlJsonStringCtor);
				}
				else
				{
					EmitReaderCall(il, ordinal, s_getValueMethod);
					il.Emit(OpCodes.Castclass, typeof(SqlJson));
				}
			}
			else if (coreType == typeof(JsonDocument))
			{
				if (isJsonColumn)
				{
					EmitReaderCall(il, ordinal, s_getFieldValueGenericMethod.MakeGenericMethod(typeof(JsonDocument)));
				}
				else if (fieldType == typeof(string))
				{
					EmitReaderCall(il, ordinal, s_readJsonDocumentFromStringMethod);
				}
				else
				{
					EmitReaderCall(il, ordinal, s_getValueMethod);
					il.Emit(OpCodes.Castclass, typeof(JsonDocument));
				}
			}
			else if (coreType == typeof(byte[]) && isJsonColumn)
			{
				// SqlClient GetFieldValue<byte[]> does not support native json columns yet; encode UTF-8 from GetString
				EmitReaderCall(il, ordinal, s_readUtf8BytesFromStringMethod);
			}
			else if (coreType == typeof(SqlXml))
			{
				EmitReaderCall(il, ordinal, s_getSqlXmlMethod);
			}
			else if (coreType == typeof(SqlBytes))
			{
				EmitReaderCall(il, ordinal, s_getSqlBytesMethod);
			}
			else if (coreType == typeof(SqlChars))
			{
				EmitReaderCall(il, ordinal, s_getSqlCharsMethod);
			}
			else if (coreType == typeof(char) && fieldType == typeof(string))
			{
				EmitReaderCall(il, ordinal, s_readCharMethod);
			}
			else if (readType == fieldType)
			{
				var typedReaderMethod = GetTypedReaderMethod(readType);
				if (typedReaderMethod != null)
				{
					EmitReaderCall(il, ordinal, typedReaderMethod);
				}
				else if (readType == typeof(DateOnly) || readType == typeof(TimeOnly))
				{
					EmitReaderCall(il, ordinal, s_getFieldValueGenericMethod.MakeGenericMethod(readType));
				}
				else
				{
					EmitReaderCall(il, ordinal, s_getValueMethod);
					il.Emit(readType.IsValueType ? OpCodes.Unbox_Any : OpCodes.Castclass, readType);
				}
			}
			else if (coreType == typeof(DateOnly) && fieldType == typeof(DateTime))
			{
				EmitReaderCall(il, ordinal, s_getDateTimeMethod);
				il.Emit(OpCodes.Call, s_dateOnlyFromDateTimeMethod);
			}
			else if (coreType == typeof(TimeOnly) && fieldType == typeof(TimeSpan))
			{
				EmitReaderCall(il, ordinal, s_getTimeSpanMethod);
				il.Emit(OpCodes.Call, s_timeOnlyFromTimeSpanMethod);
			}
			else
			{
				EmitReaderCall(il, ordinal, s_getValueMethod);
				il.Emit(readType.IsValueType ? OpCodes.Unbox_Any : OpCodes.Castclass, readType);
			}

			if (nullableUnderlying != null)
			{
				il.Emit(OpCodes.Newobj, propType.GetConstructor([nullableUnderlying]));
			}
		}// EmitReadNonNullValue()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static void EmitReaderCall(ILGenerator il, int ordinal, MethodInfo method)
		{
			il.Emit(OpCodes.Ldarg_0);
			ILGen.EmitLdcI4(il, ordinal);
			if (method.IsStatic)
				il.Emit(OpCodes.Call, method);
			else
				ILGen.EmitInstanceCall(il, method, targetKnownNonNull: true);
		}// EmitReaderCall()

		static MethodInfo GetTypedReaderMethod(Type type) => Type.GetTypeCode(type) switch
		{
			TypeCode.Int32 => s_getInt32Method,
			TypeCode.String => s_getStringMethod,
			TypeCode.Int64 => s_getInt64Method,
			TypeCode.DateTime => s_getDateTimeMethod,
			TypeCode.Boolean => s_getBooleanMethod,
			TypeCode.Decimal => s_getDecimalMethod,
			TypeCode.Byte => s_getByteMethod,
			TypeCode.Int16 => s_getInt16Method,
			TypeCode.Double => s_getDoubleMethod,
			TypeCode.Single => s_getFloatMethod,
			TypeCode.Object when type == typeof(Guid) => s_getGuidMethod,
			TypeCode.Object when type == typeof(DateTimeOffset) => s_getDateTimeOffsetMethod,
			TypeCode.Object when type == typeof(TimeSpan) => s_getTimeSpanMethod,
			_ => null
		};

		static SqlTypeReaderInfo GetSqlTypeReaderInfo(Type type) => Type.GetTypeCode(type) switch
		{
			TypeCode.Int32 => s_sqlInt32Info,
			TypeCode.Int64 => s_sqlInt64Info,
			TypeCode.Boolean => s_sqlBooleanInfo,
			TypeCode.Int16 => s_sqlInt16Info,
			TypeCode.Byte => s_sqlByteInfo,
			TypeCode.Double => s_sqlDoubleInfo,
			TypeCode.Single => s_sqlSingleInfo,
			_ => null
		};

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

		static void EmitLdloca(ILGenerator il, LocalBuilder local)
		{
			int idx = local.LocalIndex;
			if (idx <= 255) il.Emit(OpCodes.Ldloca_S, (byte)idx);
			else il.Emit(OpCodes.Ldloca, local);
		}// EmitLdloca()
		#endregion
	}// partial class SqlDataReaderDeserializer
}//ns