using System;
using System.Collections;
using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Collections.Generic;
using System.Data;
using System.Data.SqlTypes;
using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using System.Reflection.Emit;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Threading;
using Microsoft.Data;
using Microsoft.Data.SqlClient;
using Microsoft.Data.SqlClient.Server;
using Microsoft.Data.SqlTypes;

namespace SecurityDriven.TinyORM.Extensions
{
	using Utils;

	using DbString = ValueTuple<string, StringType>;

	internal static partial class CommandExtensions
	{
		#region GenerateParameter()
		static SqlParameter GenerateParameter(string parameterName, object parameterValue, Type parameterType)
		{
			if (parameterValue == null || object.ReferenceEquals(parameterValue, DBNull.Value))
			{
				return CreateTypedNullParameter(parameterName, parameterType);
			}

			switch (parameterValue)
			{
				case string dataString:
					return new SqlParameter(
						parameterName,
						SqlDbType.NVarChar,
						dataString.Length > MAX_UNICODE_STRING_LENGTH ? -1 : MAX_UNICODE_STRING_LENGTH)
					{
						Value = dataString
					};

				case int: return new SqlParameter(parameterName, SqlDbType.Int) { Value = parameterValue };
				case long: return new SqlParameter(parameterName, SqlDbType.BigInt) { Value = parameterValue };
				case Guid: return new SqlParameter(parameterName, SqlDbType.UniqueIdentifier) { Value = parameterValue };
				case DateTime: return new SqlParameter(parameterName, SqlDbType.DateTime2) { Value = parameterValue };
				case bool: return new SqlParameter(parameterName, SqlDbType.Bit) { Value = parameterValue };
				case decimal: return new SqlParameter(parameterName, SqlDbType.Decimal) { Value = parameterValue };
				case byte[]: return new SqlParameter(parameterName, SqlDbType.VarBinary) { Value = parameterValue };
				case DbString dbString: return CreateDbStringParameter(parameterName, dbString);
				case SqlDataRecordTvp tvp: return CreateSqlDataRecordTvpParameter(parameterName, tvp.Records, tvp.TypeName);
				case char charVal: return new SqlParameter(parameterName, SqlDbType.NChar, 1) { Value = charVal.ToString() };
				case DateOnly: return new SqlParameter(parameterName, SqlDbType.Date) { Value = parameterValue };
				case TimeOnly:
				case TimeSpan: return new SqlParameter(parameterName, SqlDbType.Time) { Value = parameterValue };
				case DateTimeOffset: return new SqlParameter(parameterName, SqlDbType.DateTimeOffset) { Value = parameterValue };
				case byte: return new SqlParameter(parameterName, SqlDbType.TinyInt) { Value = parameterValue };
				case short: return new SqlParameter(parameterName, SqlDbType.SmallInt) { Value = parameterValue };
				case double: return new SqlParameter(parameterName, SqlDbType.Float) { Value = parameterValue };
				case float: return new SqlParameter(parameterName, SqlDbType.Real) { Value = parameterValue };
				case JsonDocument jsonDoc: return new SqlParameter(parameterName, SqlDbTypeExtensions.Json) { Value = new SqlJson(jsonDoc) };
				case DataTable dataTable:
					return new SqlParameter(parameterName, SqlDbType.Structured)
					{
						TypeName = dataTable.TableName,
						Value = dataTable
					};
				case Type type:
					return CreateTypedNullParameter(parameterName, type);
				case SqlParameter existingParam:
					if (string.IsNullOrEmpty(existingParam.ParameterName))
					{
						existingParam.ParameterName = parameterName;
					}
					return existingParam;
			}//switch

			var runtimeType = parameterValue.GetType();
			if (s_sqlDbTypeMap.TryGetValue(runtimeType, out var mappedSqlDbType))
			{
				return new SqlParameter(parameterName, mappedSqlDbType) { Value = parameterValue };
			}

			if (runtimeType.IsEnum)
			{
				if (s_sqlDbTypeMap.TryGetValue(Enum.GetUnderlyingType(runtimeType), out var enumSqlDbType))
				{
					return new SqlParameter(parameterName, enumSqlDbType) { Value = parameterValue };
				}
			}
			else if (IsSqlVectorType(runtimeType))
			{
				return new SqlParameter(parameterName, SqlDbTypeExtensions.Vector) { Value = parameterValue };
			}
			else if (TryGetUdtTypeName(runtimeType, out var udtTypeName))
			{
				return new SqlParameter(parameterName, SqlDbType.Udt)
				{
					UdtTypeName = udtTypeName,
					Value = parameterValue
				};
			}

			return new SqlParameter(parameterName, parameterValue);
		}// GenerateParameter()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static bool IsSqlVectorType(Type type) => type.IsGenericType && type.GetGenericTypeDefinition() == typeof(SqlVector<>);

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static bool TryGetStructSqlDbType(Type type, out SqlDbType sqlDbType)
		{
			if (s_sqlDbTypeMap.TryGetValue(type, out sqlDbType)) return true;
			if (IsSqlVectorType(type))
			{
				sqlDbType = SqlDbTypeExtensions.Vector;
				return true;
			}
			return false;
		}// TryGetStructSqlDbType()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static SqlParameter CreateDbStringParameter(string parameterName, DbString dbString)
		{
			string dataString = dbString.Item1;
			StringType stringType = dbString.Item2;
			SqlDbType sqlDbType = stringType switch
			{
				StringType.VARCHAR => SqlDbType.VarChar,
				StringType.NVARCHAR => SqlDbType.NVarChar,
				StringType.CHAR => SqlDbType.Char,
				StringType.NCHAR => SqlDbType.NChar,
				_ => SqlDbType.NVarChar
			};

			bool isFixed = stringType == StringType.CHAR || stringType == StringType.NCHAR;
			int lenThreshold = (stringType == StringType.NVARCHAR || stringType == StringType.NCHAR)
				? MAX_UNICODE_STRING_LENGTH
				: MAX_ANSI_STRING_LENGTH;

			if (dataString == null)
			{
				return new SqlParameter(parameterName, sqlDbType, isFixed ? 1 : lenThreshold) { Value = DBNull.Value };
			}

			int size = isFixed
				? Math.Max(1, dataString.Length)
				: (dataString.Length > lenThreshold ? -1 : lenThreshold);

			return new SqlParameter(parameterName, sqlDbType, size) { Value = dataString };
		}// CreateDbStringParameter()

		static SqlParameter CreateSqlDataRecordTvpParameter(string parameterName, IEnumerable<SqlDataRecord> records, string typeName)
		{
			var p = new SqlParameter(parameterName, SqlDbType.Structured)
			{
				Value = NormalizeSqlDataRecordsValue(records)
			};

			if (!string.IsNullOrEmpty(typeName))
			{
				p.TypeName = typeName;
			}

			return p;
		}// CreateSqlDataRecordTvpParameter()

		static object NormalizeSqlDataRecordsValue(IEnumerable<SqlDataRecord> records)
		{
			if (records == null) return null;

			// SqlClient throws on empty IEnumerable<SqlDataRecord>; passing null sends an empty TVP.
			if (records is ICollection<SqlDataRecord> col) return col.Count == 0 ? null : records;
			if (records is IReadOnlyCollection<SqlDataRecord> roCol) return roCol.Count == 0 ? null : records;
			if (records is ICollection nonGenCol) return nonGenCol.Count == 0 ? null : records;

			// Single-pass lazy sequence: peek the first record without double-enumerating.
			var enumerator = records.GetEnumerator();
			SqlDataRecord first;
			try
			{
				if (!enumerator.MoveNext())
				{
					enumerator.Dispose();
					return null;
				}
				first = enumerator.Current;
			}
			catch
			{
				enumerator.Dispose();
				throw;
			}

			return new PrePeekedSqlDataRecords(first, enumerator);
		}// NormalizeSqlDataRecordsValue()

		sealed class PrePeekedSqlDataRecords(SqlDataRecord first, IEnumerator<SqlDataRecord> enumerator) : IEnumerable<SqlDataRecord>
		{
			IEnumerator<SqlDataRecord> enumerator = enumerator;

			public IEnumerator<SqlDataRecord> GetEnumerator()
			{
				var e = Interlocked.Exchange(ref this.enumerator, null)
					?? throw new InvalidOperationException("Single-pass IEnumerable<SqlDataRecord> cannot be enumerated more than once.");
				return new Enumerator(first, e);
			}// GetEnumerator()

			IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

			sealed class Enumerator(SqlDataRecord first, IEnumerator<SqlDataRecord> inner) : IEnumerator<SqlDataRecord>
			{
				int state; // 0 = before first, 1 = on first, 2 = advancing inner, 3 = done

				public SqlDataRecord Current => this.state == 1 ? first : inner.Current;
				object IEnumerator.Current => Current;

				public bool MoveNext()
				{
					if (this.state == 0) { this.state = 1; return true; }
					if (this.state <= 2 && inner.MoveNext()) { this.state = 2; return true; }
					this.state = 3;
					return false;
				}// MoveNext()

				public void Reset() => throw new NotSupportedException();
				public void Dispose() => inner.Dispose();
			}// class Enumerator
		}// class PrePeekedSqlDataRecords

		[MethodImpl(MethodImplOptions.NoInlining)]
		static SqlParameter CreateTypedNullParameter(string parameterName, Type parameterType)
		{
			if (parameterType == null)
			{
				return new SqlParameter(parameterName, SqlDbType.Variant) { Value = DBNull.Value };
			}

			Type underlying = Nullable.GetUnderlyingType(parameterType) ?? parameterType;
			if (underlying.IsEnum)
			{
				underlying = Enum.GetUnderlyingType(underlying);
			}

			if (s_sqlDbTypeMap.TryGetValue(underlying, out var sqlDbType))
			{
				var p = new SqlParameter(parameterName, sqlDbType) { Value = DBNull.Value };
				if (sqlDbType == SqlDbType.NVarChar) p.Size = MAX_UNICODE_STRING_LENGTH;
				else if (sqlDbType == SqlDbType.VarBinary) p.Size = -1;
				else if (sqlDbType == SqlDbType.NChar) p.Size = 1;
				return p;
			}

			if (s_legacyUnsignedDbTypeMap.TryGetValue(underlying, out var unsignedDbType))
			{
				return new SqlParameter()
				{
					ParameterName = parameterName,
					DbType = unsignedDbType,
					Value = DBNull.Value
				};
			}

			if (underlying == typeof(DbString))
			{
				return new SqlParameter(parameterName, SqlDbType.NVarChar, MAX_UNICODE_STRING_LENGTH) { Value = DBNull.Value };
			}

			if (underlying == typeof(SqlDataRecordTvp)
				|| typeof(DataTable).IsAssignableFrom(underlying)
				|| typeof(IEnumerable<SqlDataRecord>).IsAssignableFrom(underlying))
			{
				return new SqlParameter(parameterName, SqlDbType.Structured) { Value = null };
			}

			if (IsSqlVectorType(underlying))
			{
				return new SqlParameter(parameterName, SqlDbTypeExtensions.Vector) { Value = DBNull.Value };
			}

			if (TryGetUdtTypeName(underlying, out var udtTypeName))
			{
				return new SqlParameter(parameterName, SqlDbType.Udt)
				{
					UdtTypeName = udtTypeName,
					Value = DBNull.Value
				};
			}

			return new SqlParameter(parameterName, SqlDbType.Variant) { Value = DBNull.Value };
		}// CreateTypedNullParameter()

		static readonly ConcurrentDictionary<Type, string> s_udtTypeNameCache = new(Util.FastTypeComparer.Instance);

		static bool TryGetUdtTypeName(Type type, out string udtTypeName)
		{
			if (type.IsPrimitive || type == ILGen.ObjectType || type == typeof(string))
			{
				udtTypeName = null;
				return false;
			}

			udtTypeName = s_udtTypeNameCache.GetOrAdd(type, static t =>
			{
				foreach (var attr in t.GetCustomAttributes(inherit: true))
				{
					var attrType = attr.GetType();
					if (string.Equals(attrType.Name, "SqlUserDefinedTypeAttribute", StringComparison.Ordinal))
					{
						var name = attrType.GetProperty("Name", BindingFlags.Instance | BindingFlags.Public)?.GetValue(attr) as string;
						if (!string.IsNullOrEmpty(name)) return name;

						// Standard Microsoft.SqlServer.Types convention (SqlGeography -> geography, SqlGeometry -> geometry, SqlHierarchyId -> hierarchyid)
						string typeName = t.Name;
						return (typeName.StartsWith("Sql", StringComparison.Ordinal) && typeName.Length > 3)
							? typeName.Substring(3).ToLowerInvariant()
							: typeName;
					}
				}//foreach
				return string.Empty;
			});

			return udtTypeName.Length > 0;
		}// TryGetUdtTypeName()
		#endregion

		#region Typed Parameter Helpers (invoked by DynamicMethod ParameterBinder<T>)
		static void AddTypedStruct<T>(SqlParameterCollection parameters, string name, T value, SqlDbType sqlDbType) where T : struct =>
			parameters.Add(new SqlParameter(name, sqlDbType) { Value = value });

		static void AddNullableStruct<T>(SqlParameterCollection parameters, string name, T? value, SqlDbType sqlDbType) where T : struct =>
			parameters.Add(new SqlParameter(name, sqlDbType) { Value = value.HasValue ? value.GetValueOrDefault() : DBNull.Value });

		static void AddTypedRef(SqlParameterCollection parameters, string name, object value, SqlDbType sqlDbType) =>
			parameters.Add(new SqlParameter(name, sqlDbType) { Value = value ?? DBNull.Value });

		static void AddCharParameter(SqlParameterCollection parameters, string name, char value) =>
			parameters.Add(new SqlParameter(name, SqlDbType.NChar, 1) { Value = value.ToString() });

		static void AddNullableCharParameter(SqlParameterCollection parameters, string name, char? value) =>
			parameters.Add(new SqlParameter(name, SqlDbType.NChar, 1) { Value = value.HasValue ? value.GetValueOrDefault().ToString() : DBNull.Value });

		static void AddStringParameter(SqlParameterCollection parameters, string name, string value)
		{
			parameters.Add(value == null
				? new SqlParameter(name, SqlDbType.NVarChar, MAX_UNICODE_STRING_LENGTH) { Value = DBNull.Value }
				: new SqlParameter(name, SqlDbType.NVarChar, value.Length > MAX_UNICODE_STRING_LENGTH ? -1 : MAX_UNICODE_STRING_LENGTH) { Value = value });
		}// AddStringParameter()

		static void AddDbStringParameter(SqlParameterCollection parameters, string name, DbString value) =>
			parameters.Add(CreateDbStringParameter(name, value));

		static void AddBinaryParameter(SqlParameterCollection parameters, string name, object value) =>
 			parameters.Add(value == null
 				? new SqlParameter(name, SqlDbType.VarBinary, -1) { Value = DBNull.Value }
 				: new SqlParameter(name, SqlDbType.VarBinary) { Value = value });

		static void AddSqlCharsParameter(SqlParameterCollection parameters, string name, SqlChars value) =>
			parameters.Add(value == null
			   ? new SqlParameter(name, SqlDbType.NVarChar, MAX_UNICODE_STRING_LENGTH) { Value = DBNull.Value }
			   : new SqlParameter(name, SqlDbType.NVarChar) { Value = value });

		static void AddJsonDocumentParameter(SqlParameterCollection parameters, string name, JsonDocument value) =>
			parameters.Add(new SqlParameter(name, SqlDbTypeExtensions.Json) { Value = value != null ? new SqlJson(value) : DBNull.Value });

		static void AddDataTableParameter(SqlParameterCollection parameters, string name, DataTable value) =>
			parameters.Add(value == null
				? new SqlParameter(name, SqlDbType.Structured) { Value = null }
				: new SqlParameter(name, SqlDbType.Structured) { TypeName = value.TableName, Value = value });

		static void AddSqlDataRecordTvpParameter(SqlParameterCollection parameters, string name, SqlDataRecordTvp value) =>
			parameters.Add(CreateSqlDataRecordTvpParameter(name, value.Records, value.TypeName));

		static void AddNullableSqlDataRecordTvpParameter(SqlParameterCollection parameters, string name, SqlDataRecordTvp? value) =>
			parameters.Add(value is { } tvp
				? CreateSqlDataRecordTvpParameter(name, tvp.Records, tvp.TypeName)
				: new SqlParameter(name, SqlDbType.Structured) { Value = null });

		static void AddValueTypeParameter(SqlParameterCollection parameters, string name, object value) =>
			parameters.Add(new SqlParameter(name, value));

		static void AddNullableValueTypeParameter(SqlParameterCollection parameters, string name, object value, DbType dbType) =>
			parameters.Add(value == null
				? new SqlParameter() { ParameterName = name, DbType = dbType, Value = DBNull.Value }
				: new SqlParameter(name, value));
		#endregion

		static void ProcessParameter(ref string sql, SqlParameterCollection sqlParameterCollection, string name, object value, Type type)
		{
			if (value is IEnumerable propValueEnumerable && value is not string && value is not byte[])
			{
				if (value is IEnumerable<SqlDataRecord> sqlDataRecords)
				{
					sqlParameterCollection.Add(CreateSqlDataRecordTvpParameter(name, sqlDataRecords, typeName: null));
					return;
				}

				ExpandEnumerableParameter(ref sql, sqlParameterCollection, name, propValueEnumerable, type);
			}
			else
			{
				sqlParameterCollection.Add(GenerateParameter(name, value, type));
			}
		}// ProcessParameter()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		internal static void BindParametersFromDictionary(ref string sql, SqlParameterCollection sqlParameterCollection, Dictionary<string, (object, Type)> paramDictionary)
		{
			if (paramDictionary.Count == 0) return;

			foreach (var kvp in paramDictionary)
			{
				var (propValue, propType) = kvp.Value;
				ProcessParameter(ref sql, sqlParameterCollection, kvp.Key, propValue, propType);
			}//foreach
		}// BindParametersFromDictionary()

		#region DynamicMethod ParameterBinder<TParamType>
		delegate void ParameterBindDelegate<TParamType>(ref string sql, SqlParameterCollection parameters, TParamType param) where TParamType : class;

		struct RuntimeBinderCache
		{
			public Type Type;
			public ParameterBindDelegate<object> Binder;
		}// struct RuntimeBinderCache

		const BindingFlags StaticNonPublicFlags = BindingFlags.Static | BindingFlags.NonPublic;

		static readonly MethodInfo s_addTypedStruct = GetHelper(nameof(AddTypedStruct));
		static readonly MethodInfo s_addNullableStruct = GetHelper(nameof(AddNullableStruct));
		static readonly MethodInfo s_addTypedRef = GetHelper(nameof(AddTypedRef));
		static readonly MethodInfo s_addChar = GetHelper(nameof(AddCharParameter));
		static readonly MethodInfo s_addNullableChar = GetHelper(nameof(AddNullableCharParameter));
		static readonly MethodInfo s_addString = GetHelper(nameof(AddStringParameter));
		static readonly MethodInfo s_addDbString = GetHelper(nameof(AddDbStringParameter));
		static readonly MethodInfo s_addBinary = GetHelper(nameof(AddBinaryParameter));
		static readonly MethodInfo s_addSqlChars = GetHelper(nameof(AddSqlCharsParameter));
		static readonly MethodInfo s_addJsonDocument = GetHelper(nameof(AddJsonDocumentParameter));
		static readonly MethodInfo s_addDataTable = GetHelper(nameof(AddDataTableParameter));
		static readonly MethodInfo s_addSqlDataRecordTvp = GetHelper(nameof(AddSqlDataRecordTvpParameter));
		static readonly MethodInfo s_addNullableSqlDataRecordTvp = GetHelper(nameof(AddNullableSqlDataRecordTvpParameter));
		static readonly MethodInfo s_addValueType = GetHelper(nameof(AddValueTypeParameter));
		static readonly MethodInfo s_addNullableValueType = GetHelper(nameof(AddNullableValueTypeParameter));
		static readonly MethodInfo s_processParameter = GetHelper(nameof(ProcessParameter));

		static readonly ConcurrentDictionary<Type, ParameterBindDelegate<object>> s_runtimeBinders = new(Util.FastTypeComparer.Instance);
		static readonly Func<Type, ParameterBindDelegate<object>> s_createRuntimeBinder = CreateRuntimeBinder;

		[ThreadStatic] static RuntimeBinderCache t_lastRuntimeBinder;

		static MethodInfo GetHelper(string name) => typeof(CommandExtensions).GetMethod(name, StaticNonPublicFlags);

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static void BindRuntimeObject(ref string sql, SqlParameterCollection parameters, object param)
		{
			var runtimeType = param.GetType();
			ref var last = ref t_lastRuntimeBinder;
			if (object.ReferenceEquals(last.Type, runtimeType))
			{
				last.Binder(ref sql, parameters, param);
				return;
			}

			BindRuntimeObjectSlow(ref sql, parameters, param, runtimeType);
		}// BindRuntimeObject()

		[MethodImpl(MethodImplOptions.NoInlining)]
		static void BindRuntimeObjectSlow(ref string sql, SqlParameterCollection parameters, object param, Type runtimeType)
		{
			if (!s_runtimeBinders.TryGetValue(runtimeType, out var binder))
			{
				binder = s_runtimeBinders.GetOrAdd(runtimeType, s_createRuntimeBinder);
			}

			ref var last = ref t_lastRuntimeBinder;
			last.Binder = binder;
			last.Type = runtimeType;
			binder(ref sql, parameters, param);
		}// BindRuntimeObjectSlow()

		static ParameterBindDelegate<object> CreateRuntimeBinder(Type runtimeType)
		{
			var props = ReflectionHelper_Shared.GetDistinctProperties(runtimeType, forSetter: false);
			if (props.Length == 0) return static (ref string _, SqlParameterCollection _, object _) => { };

			var dm = new DynamicMethod(
				name: "TinyORM_BindObj_" + runtimeType.Name,
				returnType: typeof(void),
				parameterTypes: [typeof(string).MakeByRefType(), typeof(SqlParameterCollection), ILGen.ObjectType],
				m: typeof(CommandExtensions).Module,
				skipVisibility: true);

			EmitParameterBindingIL(dm.GetILGenerator(), runtimeType, props, castArg2FromObject: true);
			return dm.CreateDelegate<ParameterBindDelegate<object>>();
		}// CreateRuntimeBinder()

		static void EmitParameterBindingIL(ILGenerator il, Type paramType, PropertyInfo[] props, bool castArg2FromObject)
		{
			LocalBuilder typedLocal = null;
			bool isValueType = paramType.IsValueType;
			if (castArg2FromObject)
			{
				typedLocal = il.DeclareLocal(paramType);
				il.Emit(OpCodes.Ldarg_2);
				il.Emit(isValueType ? OpCodes.Unbox_Any : OpCodes.Castclass, paramType);
				il.Emit(OpCodes.Stloc, typedLocal);
			}

			for (int i = 0; i < props.Length; ++i)
			{
				var p = props[i];
				var propType = p.PropertyType;
				var getMethod = p.GetGetMethod(nonPublic: true);
				string paramName = ReflectionHelper_Shared.PARAM_PREFIX + p.Name;

				// 1. Special fixed-signature helpers (zero extra arguments)
				MethodInfo directHelper = GetSpecialParameterHelper(propType);
				if (directHelper != null)
				{
					EmitPropertyBindPrologue(il, paramName, typedLocal, isValueType, getMethod);
					il.Emit(OpCodes.Call, directHelper);
					continue;
				}

				// 2. Reference SQL wrapper types (SqlJson, SqlXml)
				if (propType == typeof(SqlJson) || propType == typeof(SqlXml))
				{
					EmitPropertyBindPrologue(il, paramName, typedLocal, isValueType, getMethod);
					ILGen.EmitLdcI4(il, (int)s_sqlDbTypeMap[propType]);
					il.Emit(OpCodes.Call, s_addTypedRef);
					continue;
				}

				// 3. Value types (primitives, structs, enums, SqlVector<T>, and their Nullable<T> counterparts)
				if (propType.IsValueType && !typeof(IEnumerable).IsAssignableFrom(propType))
				{
					var nullableUnderlying = Nullable.GetUnderlyingType(propType);
					if (nullableUnderlying == null)
					{
						if (propType.IsEnum)
						{
							var enumUnderlying = Enum.GetUnderlyingType(propType);
							if (s_sqlDbTypeMap.TryGetValue(enumUnderlying, out var enumSqlDbType))
							{
								EmitPropertyBindPrologue(il, paramName, typedLocal, isValueType, getMethod);
								ILGen.EmitLdcI4(il, (int)enumSqlDbType);
								il.Emit(OpCodes.Call, s_addTypedStruct.MakeGenericMethod(enumUnderlying));
								continue;
							}
						}
						else if (TryGetStructSqlDbType(propType, out var sqlDbType))
						{
							EmitPropertyBindPrologue(il, paramName, typedLocal, isValueType, getMethod);
							ILGen.EmitLdcI4(il, (int)sqlDbType);
							il.Emit(OpCodes.Call, s_addTypedStruct.MakeGenericMethod(propType));
							continue;
						}
						else if (!TryGetUdtTypeName(propType, out _))
						{
							EmitPropertyBindPrologue(il, paramName, typedLocal, isValueType, getMethod);
							il.Emit(OpCodes.Box, propType);
							il.Emit(OpCodes.Call, s_addValueType);
							continue;
						}
					}
					else if (nullableUnderlying.IsEnum)
					{
						if (s_sqlDbTypeMap.TryGetValue(Enum.GetUnderlyingType(nullableUnderlying), out var enumSqlDbType))
						{
							EmitPropertyBindPrologue(il, paramName, typedLocal, isValueType, getMethod);
							il.Emit(OpCodes.Box, propType);
							ILGen.EmitLdcI4(il, (int)enumSqlDbType);
							il.Emit(OpCodes.Call, s_addTypedRef);
							continue;
						}
					}
					else if (TryGetStructSqlDbType(nullableUnderlying, out var sqlDbType))
					{
						EmitPropertyBindPrologue(il, paramName, typedLocal, isValueType, getMethod);
						ILGen.EmitLdcI4(il, (int)sqlDbType);
						il.Emit(OpCodes.Call, s_addNullableStruct.MakeGenericMethod(nullableUnderlying));
						continue;
					}
					else if (s_legacyUnsignedDbTypeMap.TryGetValue(nullableUnderlying, out var unsignedDbType))
					{
						EmitPropertyBindPrologue(il, paramName, typedLocal, isValueType, getMethod);
						il.Emit(OpCodes.Box, propType);
						ILGen.EmitLdcI4(il, (int)unsignedDbType);
						il.Emit(OpCodes.Call, s_addNullableValueType);
						continue;
					}
				}

				// 4. Fallback for IEnumerable, object, Type, SqlParameter, Nullable<DbString>, UDTs, unsigned enums, etc.
				il.Emit(OpCodes.Ldarg_0);
				EmitPropertyBindPrologue(il, paramName, typedLocal, isValueType, getMethod);
				if (propType.IsValueType) il.Emit(OpCodes.Box, propType);
				il.Emit(OpCodes.Ldtoken, propType);
				il.Emit(OpCodes.Call, ILGen.GetTypeFromHandleMethod);
				il.Emit(OpCodes.Call, s_processParameter);
			}//for

			il.Emit(OpCodes.Ret);
		}// EmitParameterBindingIL()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static void EmitPropertyBindPrologue(ILGenerator il, string paramName, LocalBuilder typedLocal, bool isValueType, MethodInfo getMethod)
		{
			il.Emit(OpCodes.Ldarg_1);
			il.Emit(OpCodes.Ldstr, paramName);
			if (typedLocal != null) il.Emit(isValueType ? OpCodes.Ldloca : OpCodes.Ldloc, typedLocal);
			else il.Emit(OpCodes.Ldarg_2);
			ILGen.EmitInstanceCall(il, getMethod, targetKnownNonNull: true);
		}// EmitPropertyBindPrologue()

		static MethodInfo GetSpecialParameterHelper(Type propType)
		{
			if (propType == typeof(string)) return s_addString;
			if (propType == typeof(DbString)) return s_addDbString;
			if (propType == typeof(byte[]) || propType == typeof(SqlBytes)) return s_addBinary;
			if (propType == typeof(SqlChars)) return s_addSqlChars;
			if (propType == typeof(char)) return s_addChar;
			if (propType == typeof(char?)) return s_addNullableChar;
			if (propType == typeof(JsonDocument)) return s_addJsonDocument;
			if (typeof(DataTable).IsAssignableFrom(propType)) return s_addDataTable;
			if (propType == typeof(SqlDataRecordTvp)) return s_addSqlDataRecordTvp;
			if (propType == typeof(SqlDataRecordTvp?)) return s_addNullableSqlDataRecordTvp;
			return null;
		}// GetSpecialParameterHelper()

		static class ParameterBinder<TParamType> where TParamType : class
		{
			public static readonly ParameterBindDelegate<TParamType> Bind = CreateBinder();

			static ParameterBindDelegate<TParamType> CreateBinder()
			{
				var paramType = typeof(TParamType);
				var props = ReflectionHelper_Shared.GetDistinctProperties(paramType, forSetter: false);
				if (props.Length == 0) return static (ref string _, SqlParameterCollection _, TParamType _) => { };

				var dm = new DynamicMethod(
					name: "TinyORM_Bind_" + paramType.Name,
					returnType: typeof(void),
					parameterTypes: [typeof(string).MakeByRefType(), typeof(SqlParameterCollection), paramType],
					m: typeof(CommandExtensions).Module,
					skipVisibility: true);

				EmitParameterBindingIL(dm.GetILGenerator(), paramType, props, castArg2FromObject: false);
				return dm.CreateDelegate<ParameterBindDelegate<TParamType>>();
			}// CreateBinder()
		}// class ParameterBinder<TParamType>
		#endregion

		#region internal constants
		internal const string CTX_PARAMETER_NAME = "@@ctx";
		internal const string CT_PARAMETER_NAME = "@@ct";
		internal const string CI_VARIABLE_NAME = "@__ci";

		internal const string CMD_HEADER_START = "set nocount,xact_abort on;";
		internal const string CMD_HEADER_START_QUERYBATCH = "set xact_abort on;";

		// 112 is [MAX_CONTEXT_INFO_LENGTH minus size_of_ctx_guid, 128-16]
		internal const string CMD_HEADER_REST = "declare " + CI_VARIABLE_NAME + " varbinary(128)=" + CTX_PARAMETER_NAME + "+cast(right(" + CT_PARAMETER_NAME + ",112)as binary(112));set context_info " + CI_VARIABLE_NAME + ";\n";

		internal const string CMD_HEADER = CMD_HEADER_START + CMD_HEADER_REST;
		internal const string CMD_HEADER_QUERYBATCH = CMD_HEADER_START_QUERYBATCH + CMD_HEADER_REST;
		internal const string CMD_FOOTER = ";\nset context_info 0";

		internal const int MAX_UNICODE_STRING_LENGTH = 4000;
		internal const int MAX_ANSI_STRING_LENGTH = MAX_UNICODE_STRING_LENGTH * 2;
		internal const int MAX_CONTEXT_INFO_LENGTH = 128;
		#endregion

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		internal static void SetupMetaParameters(SqlParameterCollection parametersCollection, byte[] callerIdentity, string codeTraceString)
		{
			parametersCollection.Add(new SqlParameter(CTX_PARAMETER_NAME, SqlDbType.Binary, 16)
			{
				Value = callerIdentity
			});

			parametersCollection.Add(new SqlParameter(CT_PARAMETER_NAME, SqlDbType.VarChar, MAX_ANSI_STRING_LENGTH)
			{
				Value = codeTraceString
			});
		}// SetupMetaParameters()

		[SuppressMessage("Microsoft.Security", "CA2100:Review SQL queries for security vulnerabilities")]
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		internal static void Setup<TParamType>(
			this SqlCommand command,
			string sql,
			TParamType param,
			byte[] callerIdentity,
			int? commandTimeout = null,
			bool sqlTextOnly = false,
			string callerMemberName = null,
			string callerFilePath = null,
			int callerLineNumber = 0
		) where TParamType : class
		{
			ArgumentNullException.ThrowIfNull(sql);

			if (!sqlTextOnly)
			{
				sql = GetWrappedSql(sql, isBatch: false);
			}

			SqlParameterCollection parameters = null;
			if (param != null)
			{
				parameters = command.Parameters;
				if (param is Dictionary<string, (object, Type)> dictParam)
				{
					BindParametersFromDictionary(ref sql, parameters, dictParam);
				}
				else if (typeof(TParamType) != typeof(object) && param.GetType() == typeof(TParamType))
				{
					ParameterBinder<TParamType>.Bind(ref sql, parameters, param);
				}
				else
				{
					BindRuntimeObject(ref sql, parameters, param);
				}
			}

			if (!sqlTextOnly)
			{
				SetupMetaParameters(parameters ?? command.Parameters, callerIdentity, MakeCodeTraceString(callerMemberName, callerFilePath, callerLineNumber));
			}

			command.CommandText = sql;

			if (commandTimeout.HasValue)
			{
				command.CommandTimeout = commandTimeout.GetValueOrDefault();
			}
		}// Setup<TParamType>()

		#region Wrapped-SQL Cache
		const int WRAPPED_SQL_CACHE_SIZE = 512; // power of 2
		static readonly WrappedSqlEntry[] s_wrappedSqlCache = new WrappedSqlEntry[WRAPPED_SQL_CACHE_SIZE];

		sealed class WrappedSqlEntry(string rawSql, bool isBatch, string wrappedSql)
		{
			public readonly string RawSql = rawSql;
			public readonly bool IsBatch = isBatch;
			public readonly string WrappedSql = wrappedSql;
		}// class WrappedSqlEntry

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		internal static string GetWrappedSql(string sql, bool isBatch)
		{
			ArgumentNullException.ThrowIfNull(sql);

			int slot = (RuntimeHelpers.GetHashCode(sql) ^ (isBatch ? 1 : 0)) & (WRAPPED_SQL_CACHE_SIZE - 1);
			var entry = Volatile.Read(ref s_wrappedSqlCache[slot]);
			if (entry != null && entry.IsBatch == isBatch && object.ReferenceEquals(entry.RawSql, sql))
			{
				return entry.WrappedSql;
			}

			return WrapSqlSlow(sql, isBatch, slot);
		}// GetWrappedSql()

		[MethodImpl(MethodImplOptions.NoInlining)]
		static string WrapSqlSlow(string sql, bool isBatch, int slot)
		{
			string wrapped = string.Concat(isBatch ? CMD_HEADER_QUERYBATCH : CMD_HEADER, sql, CMD_FOOTER);
			Volatile.Write(ref s_wrappedSqlCache[slot], new WrappedSqlEntry(sql, isBatch, wrapped));
			return wrapped;
		}// WrapSqlSlow()
		#endregion

		#region CodeTrace Cache
		const int CODE_TRACE_CACHE_SIZE = 256; // power of 2
		static readonly CodeTraceEntry[] s_codeTraceCache = new CodeTraceEntry[CODE_TRACE_CACHE_SIZE];

		sealed class CodeTraceEntry(string filePath, string memberName, int lineNumber, string traceString)
		{
			public readonly string FilePath = filePath;
			public readonly string MemberName = memberName;
			public readonly int LineNumber = lineNumber;
			public readonly string TraceString = traceString;
		}// class CodeTraceEntry

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		internal static string MakeCodeTraceString(string callerMemberName, string callerFilePath, int callerLineNumber)
		{
			int slot = ((RuntimeHelpers.GetHashCode(callerFilePath) * 397) ^ (RuntimeHelpers.GetHashCode(callerMemberName) * 17) ^ callerLineNumber) & (CODE_TRACE_CACHE_SIZE - 1);
			var entry = Volatile.Read(ref s_codeTraceCache[slot]);

			if (entry != null
				&& entry.LineNumber == callerLineNumber
				&& object.ReferenceEquals(entry.FilePath, callerFilePath)
				&& object.ReferenceEquals(entry.MemberName, callerMemberName))
			{
				return entry.TraceString;
			}

			return MakeCodeTraceStringSlow(callerMemberName, callerFilePath, callerLineNumber, slot);
		}// MakeCodeTraceString()

		[MethodImpl(MethodImplOptions.NoInlining)]
		static string MakeCodeTraceStringSlow(string callerMemberName, string callerFilePath, int callerLineNumber, int slot)
		{
			string traceString = string.Concat(callerFilePath, Util.IntToString(callerLineNumber), callerMemberName);
			Volatile.Write(ref s_codeTraceCache[slot], new CodeTraceEntry(callerFilePath, callerMemberName, callerLineNumber, traceString));
			return traceString;
		}// MakeCodeTraceStringSlow()
		#endregion

		static readonly FrozenDictionary<Type, SqlDbType> s_sqlDbTypeMap = new Dictionary<Type, SqlDbType>(32, Util.FastTypeComparer.Instance)
		{
			{ typeof(byte), SqlDbType.TinyInt },
			{ typeof(short), SqlDbType.SmallInt },
			{ typeof(int), SqlDbType.Int },
			{ typeof(long), SqlDbType.BigInt },
			{ typeof(float), SqlDbType.Real },
			{ typeof(double), SqlDbType.Float },
			{ typeof(decimal), SqlDbType.Decimal },
			{ typeof(bool), SqlDbType.Bit },
			{ typeof(string), SqlDbType.NVarChar },
			{ typeof(char), SqlDbType.NChar },
			{ typeof(Guid), SqlDbType.UniqueIdentifier },
			{ typeof(DateTime), SqlDbType.DateTime2 },
			{ typeof(DateTimeOffset), SqlDbType.DateTimeOffset },
			{ typeof(TimeSpan), SqlDbType.Time },
			{ typeof(DateOnly), SqlDbType.Date },
			{ typeof(TimeOnly), SqlDbType.Time },
			{ typeof(byte[]), SqlDbType.VarBinary },
			{ typeof(SqlBytes), SqlDbType.VarBinary },
			{ typeof(SqlChars), SqlDbType.NVarChar },
			{ typeof(SqlXml), SqlDbType.Xml },
			{ typeof(SqlJson), SqlDbTypeExtensions.Json },
			{ typeof(JsonDocument), SqlDbTypeExtensions.Json },
			{ typeof(SqlVector<float>), SqlDbTypeExtensions.Vector },
			{ typeof(SqlVector<Half>), SqlDbTypeExtensions.Vector }
		}.ToFrozenDictionary(Util.FastTypeComparer.Instance);

		static readonly FrozenDictionary<Type, DbType> s_legacyUnsignedDbTypeMap = new Dictionary<Type, DbType>(4, Util.FastTypeComparer.Instance)
		{
			{ typeof(sbyte), DbType.SByte },
			{ typeof(ushort), DbType.UInt16 },
			{ typeof(uint), DbType.UInt32 },
			{ typeof(ulong), DbType.UInt64 }
		}.ToFrozenDictionary(Util.FastTypeComparer.Instance);
	}// partial class CommandExtensions
}//ns