using System;
using System.Collections;
using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Collections.Generic;
using System.Data;
using System.Data.SqlTypes;
using System.Reflection;
using System.Reflection.Emit;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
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

	internal static class CommandExtensions
	{
		static readonly Type s_stringType = typeof(string);
		static readonly Type s_charType = typeof(char);
		static readonly Type s_nullableCharType = typeof(char?);
		static readonly Type s_byteArrayType = typeof(byte[]);
		static readonly Type s_dateTimeType = typeof(DateTime);
		static readonly Type s_nullableDateTimeType = typeof(DateTime?);
		static readonly Type s_dateTimeOffsetType = typeof(DateTimeOffset);
		static readonly Type s_nullableDateTimeOffsetType = typeof(DateTimeOffset?);
		static readonly Type s_timeSpanType = typeof(TimeSpan);
		static readonly Type s_nullableTimeSpanType = typeof(TimeSpan?);
		static readonly Type s_dateOnlyType = typeof(DateOnly);
		static readonly Type s_nullableDateOnlyType = typeof(DateOnly?);
		static readonly Type s_timeOnlyType = typeof(TimeOnly);
		static readonly Type s_nullableTimeOnlyType = typeof(TimeOnly?);
		static readonly Type s_guidType = typeof(Guid);
		static readonly Type s_nullableGuidType = typeof(Guid?);
		static readonly Type s_decimalType = typeof(decimal);
		static readonly Type s_nullableDecimalType = typeof(decimal?);
		static readonly Type s_dbStringType = typeof(DbString);
		static readonly Type s_dataTableType = typeof(DataTable);
		static readonly Type s_sqlDataRecordTvpType = typeof(SqlDataRecordTvp);
		static readonly Type s_nullableSqlDataRecordTvpType = typeof(SqlDataRecordTvp?);
		static readonly Type s_iEnumerableSqlDataRecordType = typeof(IEnumerable<SqlDataRecord>);
		static readonly Type s_sqlJsonType = typeof(SqlJson);
		static readonly Type s_jsonDocumentType = typeof(JsonDocument);
		static readonly Type s_sqlXmlType = typeof(SqlXml);
		static readonly Type s_sqlBytesType = typeof(SqlBytes);
		static readonly Type s_sqlCharsType = typeof(SqlChars);
		static readonly Type s_sqlVectorFloatType = typeof(SqlVector<float>);
		static readonly Type s_nullableSqlVectorFloatType = typeof(SqlVector<float>?);
		static readonly Type s_sqlVectorHalfType = typeof(SqlVector<Half>);
		static readonly Type s_nullableSqlVectorHalfType = typeof(SqlVector<Half>?);
		static readonly Type s_sqlVectorOpenType = typeof(SqlVector<>);
		static readonly Type s_iEnumerableType = typeof(IEnumerable);

		#region GenerateParameter()
		static SqlParameter GenerateParameter(string parameterName, object parameterValue, Type parameterType)
		{
			if (parameterValue == null || object.ReferenceEquals(parameterValue, DBNull.Value))
			{
				return CreateTypedNullParameter(parameterName, parameterType);
			}

			// Check DbString and SqlDataRecordTvp BEFORE general switch because both are structs
			if (parameterValue is DbString dbString)
			{
				return CreateDbStringParameter(parameterName, dbString);
			}

			if (parameterValue is SqlDataRecordTvp tvp)
			{
				return CreateSqlDataRecordTvpParameter(parameterName, tvp.Records, tvp.TypeName);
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

				case int intVal:
					return new SqlParameter(parameterName, SqlDbType.Int) { Value = intVal };

				case long longVal:
					return new SqlParameter(parameterName, SqlDbType.BigInt) { Value = longVal };

				case Guid guidVal:
					return new SqlParameter(parameterName, SqlDbType.UniqueIdentifier) { Value = guidVal };

				case DateTime dtVal:
					return new SqlParameter(parameterName, SqlDbType.DateTime2) { Value = dtVal };

				case bool boolVal:
					return new SqlParameter(parameterName, SqlDbType.Bit) { Value = boolVal };

				case decimal decVal:
					return new SqlParameter(parameterName, SqlDbType.Decimal) { Value = decVal };

				case byte[] bytesVal:
					return new SqlParameter(parameterName, SqlDbType.VarBinary) { Value = bytesVal };

				case char charVal:
					return new SqlParameter(parameterName, SqlDbType.NChar, 1) { Value = charVal.ToString() };

				case DateOnly dateOnlyVal:
					return new SqlParameter(parameterName, SqlDbType.Date) { Value = dateOnlyVal };

				case TimeOnly timeOnlyVal:
					return new SqlParameter(parameterName, SqlDbType.Time) { Value = timeOnlyVal };

				case DateTimeOffset dtoVal:
					return new SqlParameter(parameterName, SqlDbType.DateTimeOffset) { Value = dtoVal };

				case TimeSpan tsVal:
					return new SqlParameter(parameterName, SqlDbType.Time) { Value = tsVal };

				case byte byteVal:
					return new SqlParameter(parameterName, SqlDbType.TinyInt) { Value = byteVal };

				case short shortVal:
					return new SqlParameter(parameterName, SqlDbType.SmallInt) { Value = shortVal };

				case double dblVal:
					return new SqlParameter(parameterName, SqlDbType.Float) { Value = dblVal };

				case float fltVal:
					return new SqlParameter(parameterName, SqlDbType.Real) { Value = fltVal };

				case SqlVector<float>:
				case SqlVector<Half>:
					return new SqlParameter(parameterName, SqlDbTypeExtensions.Vector) { Value = parameterValue };

				case SqlJson:
					return new SqlParameter(parameterName, SqlDbTypeExtensions.Json) { Value = parameterValue };

				case JsonDocument jsonDoc:
					return new SqlParameter(parameterName, SqlDbTypeExtensions.Json) { Value = new SqlJson(jsonDoc) };

				case SqlXml:
					return new SqlParameter(parameterName, SqlDbType.Xml) { Value = parameterValue };

				case SqlBytes:
					return new SqlParameter(parameterName, SqlDbType.VarBinary) { Value = parameterValue };

				case SqlChars:
					return new SqlParameter(parameterName, SqlDbType.NVarChar) { Value = parameterValue };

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
			if (runtimeType.IsEnum)
			{
				if (s_sqlDbTypeMap.TryGetValue(Enum.GetUnderlyingType(runtimeType), out var enumSqlDbType))
				{
					return new SqlParameter(parameterName, enumSqlDbType) { Value = parameterValue };
				}
			}
			else if (runtimeType.IsGenericType && runtimeType.GetGenericTypeDefinition() == s_sqlVectorOpenType)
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
			if (records is ICollection<SqlDataRecord> col)
				return col.Count == 0 ? null : records;

			if (records is IReadOnlyCollection<SqlDataRecord> roCol)
				return roCol.Count == 0 ? null : records;

			if (records is ICollection nonGenCol)
				return nonGenCol.Count == 0 ? null : records;

			// Single-pass lazy sequence: peek the first record without double-enumerating.
			var enumerator = records.GetEnumerator();
			if (!enumerator.MoveNext())
			{
				enumerator.Dispose();
				return null;
			}

			return new PrePeekedSqlDataRecords(enumerator.Current, enumerator);
		}// NormalizeSqlDataRecordsValue()

		sealed class PrePeekedSqlDataRecords : IEnumerable<SqlDataRecord>
		{
			readonly SqlDataRecord first;
			IEnumerator<SqlDataRecord> enumerator;

			public PrePeekedSqlDataRecords(SqlDataRecord first, IEnumerator<SqlDataRecord> enumerator)
			{
				this.first = first;
				this.enumerator = enumerator;
			}//ctor

			public IEnumerator<SqlDataRecord> GetEnumerator()
			{
				var e = Interlocked.Exchange(ref this.enumerator, null);
				if (e == null) throw new InvalidOperationException("Single-pass IEnumerable<SqlDataRecord> cannot be enumerated more than once.");
				return new Enumerator(this.first, e);
			}// GetEnumerator()

			IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

			sealed class Enumerator : IEnumerator<SqlDataRecord>
			{
				readonly SqlDataRecord first;
				readonly IEnumerator<SqlDataRecord> inner;
				int state; // 0 = before first, 1 = on first, 2 = advancing inner, 3 = done

				public Enumerator(SqlDataRecord first, IEnumerator<SqlDataRecord> inner)
				{
					this.first = first;
					this.inner = inner;
				}//ctor

				public SqlDataRecord Current => this.state == 1 ? this.first : this.inner.Current;
				object IEnumerator.Current => Current;

				public bool MoveNext()
				{
					if (this.state == 0)
					{
						this.state = 1;
						return true;
					}

					if (this.state == 1 || this.state == 2)
					{
						if (this.inner.MoveNext())
						{
							this.state = 2;
							return true;
						}
						this.state = 3;
					}

					return false;
				}// MoveNext()

				public void Reset() => throw new NotSupportedException();
				public void Dispose() => this.inner.Dispose();
			}// class Enumerator
		}// class PrePeekedSqlDataRecords

		[MethodImpl(MethodImplOptions.NoInlining)]
		static SqlParameter CreateTypedNullParameter(string parameterName, Type parameterType)
		{
			if (parameterType == null)
			{
				return new SqlParameter(parameterName, SqlDbType.Variant) { Value = DBNull.Value };
			}

			if (s_sqlDbTypeMap.TryGetValue(parameterType, out var sqlDbType))
			{
				if (sqlDbType == SqlDbType.Structured)
				{
					return new SqlParameter(parameterName, SqlDbType.Structured) { Value = null };
				}

				var p = new SqlParameter(parameterName, sqlDbType) { Value = DBNull.Value };
				if (sqlDbType == SqlDbType.NVarChar) p.Size = MAX_UNICODE_STRING_LENGTH;
				else if (sqlDbType == SqlDbType.VarBinary) p.Size = -1;
				else if (sqlDbType == SqlDbType.NChar) p.Size = 1;
				return p;
			}

			if (s_legacyUnsignedDbTypeMap.TryGetValue(parameterType, out var unsignedDbType))
			{
				return new SqlParameter()
				{
					ParameterName = parameterName,
					DbType = unsignedDbType,
					Value = DBNull.Value
				};
			}

			Type underlying = Nullable.GetUnderlyingType(parameterType) ?? parameterType;
			if (underlying.IsEnum)
			{
				Type enumUnderlying = Enum.GetUnderlyingType(underlying);
				if (s_sqlDbTypeMap.TryGetValue(enumUnderlying, out var enumSqlDbType))
				{
					return new SqlParameter(parameterName, enumSqlDbType) { Value = DBNull.Value };
				}
				if (s_legacyUnsignedDbTypeMap.TryGetValue(enumUnderlying, out var enumUnsignedDbType))
				{
					return new SqlParameter()
					{
						ParameterName = parameterName,
						DbType = enumUnsignedDbType,
						Value = DBNull.Value
					};
				}
			}
			else if (underlying == s_dbStringType)
			{
				return new SqlParameter(parameterName, SqlDbType.NVarChar, MAX_UNICODE_STRING_LENGTH) { Value = DBNull.Value };
			}
			else if (underlying == s_sqlDataRecordTvpType || s_iEnumerableSqlDataRecordType.IsAssignableFrom(underlying))
			{
				return new SqlParameter(parameterName, SqlDbType.Structured) { Value = null };
			}
			else if (underlying.IsGenericType && underlying.GetGenericTypeDefinition() == s_sqlVectorOpenType)
			{
				return new SqlParameter(parameterName, SqlDbTypeExtensions.Vector) { Value = DBNull.Value };
			}
			else if (TryGetUdtTypeName(underlying, out var udtTypeName))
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
			if (type.IsPrimitive || type == ILGen.ObjectType || type == s_stringType)
			{
				udtTypeName = null;
				return false;
			}

			udtTypeName = s_udtTypeNameCache.GetOrAdd(type, static t =>
			{
				foreach (var attr in t.GetCustomAttributes(inherit: false))
				{
					var attrType = attr.GetType();
					if (string.Equals(attrType.Name, "SqlUserDefinedTypeAttribute", StringComparison.Ordinal))
					{
						var nameProp = attrType.GetProperty("Name", BindingFlags.Instance | BindingFlags.Public);
						var name = nameProp?.GetValue(attr) as string;
						if (!string.IsNullOrEmpty(name)) return name;

						// Standard Microsoft.SqlServer.Types convention (SqlGeography -> geography, SqlGeometry -> geometry, SqlHierarchyId -> hierarchyid)
						string typeName = t.Name;
						if (typeName.StartsWith("Sql", StringComparison.Ordinal) && typeName.Length > 3)
						{
							return typeName.Substring(3).ToLowerInvariant();
						}
						return typeName;
					}
				}//foreach
				return string.Empty;
			});

			return udtTypeName.Length > 0;
		}// TryGetUdtTypeName()
		#endregion

		#region Typed Parameter Helpers (invoked by DynamicMethod ParameterBinder<T>)
		static void AddInt32Parameter(SqlParameterCollection parameters, string name, int value) =>
			parameters.Add(new SqlParameter(name, SqlDbType.Int) { Value = value });

		static void AddNullableInt32Parameter(SqlParameterCollection parameters, string name, int? value) =>
			parameters.Add(new SqlParameter(name, SqlDbType.Int) { Value = value.HasValue ? value.GetValueOrDefault() : DBNull.Value });

		static void AddInt64Parameter(SqlParameterCollection parameters, string name, long value) =>
			parameters.Add(new SqlParameter(name, SqlDbType.BigInt) { Value = value });

		static void AddNullableInt64Parameter(SqlParameterCollection parameters, string name, long? value) =>
			parameters.Add(new SqlParameter(name, SqlDbType.BigInt) { Value = value.HasValue ? value.GetValueOrDefault() : DBNull.Value });

		static void AddInt16Parameter(SqlParameterCollection parameters, string name, short value) =>
			parameters.Add(new SqlParameter(name, SqlDbType.SmallInt) { Value = value });

		static void AddNullableInt16Parameter(SqlParameterCollection parameters, string name, short? value) =>
			parameters.Add(new SqlParameter(name, SqlDbType.SmallInt) { Value = value.HasValue ? value.GetValueOrDefault() : DBNull.Value });

		static void AddByteParameter(SqlParameterCollection parameters, string name, byte value) =>
			parameters.Add(new SqlParameter(name, SqlDbType.TinyInt) { Value = value });

		static void AddNullableByteParameter(SqlParameterCollection parameters, string name, byte? value) =>
			parameters.Add(new SqlParameter(name, SqlDbType.TinyInt) { Value = value.HasValue ? value.GetValueOrDefault() : DBNull.Value });

		static void AddBooleanParameter(SqlParameterCollection parameters, string name, bool value) =>
			parameters.Add(new SqlParameter(name, SqlDbType.Bit) { Value = value });

		static void AddNullableBooleanParameter(SqlParameterCollection parameters, string name, bool? value) =>
			parameters.Add(new SqlParameter(name, SqlDbType.Bit) { Value = value.HasValue ? value.GetValueOrDefault() : DBNull.Value });

		static void AddDecimalParameter(SqlParameterCollection parameters, string name, decimal value) =>
			parameters.Add(new SqlParameter(name, SqlDbType.Decimal) { Value = value });

		static void AddNullableDecimalParameter(SqlParameterCollection parameters, string name, decimal? value) =>
			parameters.Add(new SqlParameter(name, SqlDbType.Decimal) { Value = value.HasValue ? value.GetValueOrDefault() : DBNull.Value });

		static void AddDoubleParameter(SqlParameterCollection parameters, string name, double value) =>
			parameters.Add(new SqlParameter(name, SqlDbType.Float) { Value = value });

		static void AddNullableDoubleParameter(SqlParameterCollection parameters, string name, double? value) =>
			parameters.Add(new SqlParameter(name, SqlDbType.Float) { Value = value.HasValue ? value.GetValueOrDefault() : DBNull.Value });

		static void AddSingleParameter(SqlParameterCollection parameters, string name, float value) =>
			parameters.Add(new SqlParameter(name, SqlDbType.Real) { Value = value });

		static void AddNullableSingleParameter(SqlParameterCollection parameters, string name, float? value) =>
			parameters.Add(new SqlParameter(name, SqlDbType.Real) { Value = value.HasValue ? value.GetValueOrDefault() : DBNull.Value });

		static void AddCharParameter(SqlParameterCollection parameters, string name, char value) =>
			parameters.Add(new SqlParameter(name, SqlDbType.NChar, 1) { Value = value.ToString() });

		static void AddNullableCharParameter(SqlParameterCollection parameters, string name, char? value) =>
			parameters.Add(new SqlParameter(name, SqlDbType.NChar, 1) { Value = value.HasValue ? value.GetValueOrDefault().ToString() : DBNull.Value });

		static void AddGuidParameter(SqlParameterCollection parameters, string name, Guid value) =>
			parameters.Add(new SqlParameter(name, SqlDbType.UniqueIdentifier) { Value = value });

		static void AddNullableGuidParameter(SqlParameterCollection parameters, string name, Guid? value) =>
			parameters.Add(new SqlParameter(name, SqlDbType.UniqueIdentifier) { Value = value.HasValue ? value.GetValueOrDefault() : DBNull.Value });

		static void AddDateTimeParameter(SqlParameterCollection parameters, string name, DateTime value) =>
			parameters.Add(new SqlParameter(name, SqlDbType.DateTime2) { Value = value });

		static void AddNullableDateTimeParameter(SqlParameterCollection parameters, string name, DateTime? value) =>
			parameters.Add(new SqlParameter(name, SqlDbType.DateTime2) { Value = value.HasValue ? value.GetValueOrDefault() : DBNull.Value });

		static void AddDateTimeOffsetParameter(SqlParameterCollection parameters, string name, DateTimeOffset value) =>
			parameters.Add(new SqlParameter(name, SqlDbType.DateTimeOffset) { Value = value });

		static void AddNullableDateTimeOffsetParameter(SqlParameterCollection parameters, string name, DateTimeOffset? value) =>
			parameters.Add(new SqlParameter(name, SqlDbType.DateTimeOffset) { Value = value.HasValue ? value.GetValueOrDefault() : DBNull.Value });

		static void AddTimeSpanParameter(SqlParameterCollection parameters, string name, TimeSpan value) =>
			parameters.Add(new SqlParameter(name, SqlDbType.Time) { Value = value });

		static void AddNullableTimeSpanParameter(SqlParameterCollection parameters, string name, TimeSpan? value) =>
			parameters.Add(new SqlParameter(name, SqlDbType.Time) { Value = value.HasValue ? value.GetValueOrDefault() : DBNull.Value });

		static void AddDateOnlyParameter(SqlParameterCollection parameters, string name, DateOnly value) =>
			parameters.Add(new SqlParameter(name, SqlDbType.Date) { Value = value });

		static void AddNullableDateOnlyParameter(SqlParameterCollection parameters, string name, DateOnly? value) =>
			parameters.Add(new SqlParameter(name, SqlDbType.Date) { Value = value.HasValue ? value.GetValueOrDefault() : DBNull.Value });

		static void AddTimeOnlyParameter(SqlParameterCollection parameters, string name, TimeOnly value) =>
			parameters.Add(new SqlParameter(name, SqlDbType.Time) { Value = value });

		static void AddNullableTimeOnlyParameter(SqlParameterCollection parameters, string name, TimeOnly? value) =>
			parameters.Add(new SqlParameter(name, SqlDbType.Time) { Value = value.HasValue ? value.GetValueOrDefault() : DBNull.Value });

		static void AddStringParameter(SqlParameterCollection parameters, string name, string value)
		{
			if (value == null)
			{
				parameters.Add(new SqlParameter(name, SqlDbType.NVarChar, MAX_UNICODE_STRING_LENGTH) { Value = DBNull.Value });
				return;
			}

			parameters.Add(new SqlParameter(
				name,
				SqlDbType.NVarChar,
				value.Length > MAX_UNICODE_STRING_LENGTH ? -1 : MAX_UNICODE_STRING_LENGTH)
			{
				Value = value
			});
		}// AddStringParameter()

		static void AddDbStringParameter(SqlParameterCollection parameters, string name, DbString value) =>
			parameters.Add(CreateDbStringParameter(name, value));

		static void AddBinaryParameter(SqlParameterCollection parameters, string name, byte[] value)
		{
			if (value == null)
			{
				parameters.Add(new SqlParameter(name, SqlDbType.VarBinary, -1) { Value = DBNull.Value });
				return;
			}

			parameters.Add(new SqlParameter(name, SqlDbType.VarBinary) { Value = value });
		}// AddBinaryParameter()

		static void AddSqlJsonParameter(SqlParameterCollection parameters, string name, SqlJson value) =>
			parameters.Add(new SqlParameter(name, SqlDbTypeExtensions.Json) { Value = (object)value ?? DBNull.Value });

		static void AddJsonDocumentParameter(SqlParameterCollection parameters, string name, JsonDocument value) =>
			parameters.Add(new SqlParameter(name, SqlDbTypeExtensions.Json) { Value = value != null ? new SqlJson(value) : DBNull.Value });

		static void AddSqlXmlParameter(SqlParameterCollection parameters, string name, SqlXml value) =>
			parameters.Add(new SqlParameter(name, SqlDbType.Xml) { Value = (object)value ?? DBNull.Value });

		static void AddSqlBytesParameter(SqlParameterCollection parameters, string name, SqlBytes value)
		{
			if (value == null)
			{
				parameters.Add(new SqlParameter(name, SqlDbType.VarBinary, -1) { Value = DBNull.Value });
				return;
			}

			parameters.Add(new SqlParameter(name, SqlDbType.VarBinary) { Value = value });
		}// AddSqlBytesParameter()

		static void AddSqlCharsParameter(SqlParameterCollection parameters, string name, SqlChars value) =>
			parameters.Add(new SqlParameter(name, SqlDbType.NVarChar) { Value = (object)value ?? DBNull.Value });

		static void AddSqlVectorFloatParameter(SqlParameterCollection parameters, string name, SqlVector<float> value) =>
			parameters.Add(new SqlParameter(name, SqlDbTypeExtensions.Vector) { Value = value });

		static void AddNullableSqlVectorFloatParameter(SqlParameterCollection parameters, string name, SqlVector<float>? value) =>
			parameters.Add(new SqlParameter(name, SqlDbTypeExtensions.Vector) { Value = value.HasValue ? value.GetValueOrDefault() : DBNull.Value });

		static void AddSqlVectorHalfParameter(SqlParameterCollection parameters, string name, SqlVector<Half> value) =>
			parameters.Add(new SqlParameter(name, SqlDbTypeExtensions.Vector) { Value = value });

		static void AddNullableSqlVectorHalfParameter(SqlParameterCollection parameters, string name, SqlVector<Half>? value) =>
			parameters.Add(new SqlParameter(name, SqlDbTypeExtensions.Vector) { Value = value.HasValue ? value.GetValueOrDefault() : DBNull.Value });

		static void AddDataTableParameter(SqlParameterCollection parameters, string name, DataTable value)
		{
			if (value == null)
			{
				parameters.Add(new SqlParameter(name, SqlDbType.Structured) { Value = null });
				return;
			}

			parameters.Add(new SqlParameter(name, SqlDbType.Structured)
			{
				TypeName = value.TableName,
				Value = value
			});
		}// AddDataTableParameter()

		static void AddSqlDataRecordTvpParameter(SqlParameterCollection parameters, string name, SqlDataRecordTvp value) =>
			parameters.Add(CreateSqlDataRecordTvpParameter(name, value.Records, value.TypeName));

		static void AddNullableSqlDataRecordTvpParameter(SqlParameterCollection parameters, string name, SqlDataRecordTvp? value)
		{
			if (!value.HasValue)
			{
				parameters.Add(new SqlParameter(name, SqlDbType.Structured) { Value = null });
				return;
			}

			var tvp = value.GetValueOrDefault();
			parameters.Add(CreateSqlDataRecordTvpParameter(name, tvp.Records, tvp.TypeName));
		}// AddNullableSqlDataRecordTvpParameter()

		static void AddNullableEnumParameter(SqlParameterCollection parameters, string name, object value, SqlDbType sqlDbType) =>
			parameters.Add(new SqlParameter(name, sqlDbType) { Value = value ?? DBNull.Value });

		static void AddValueTypeParameter(SqlParameterCollection parameters, string name, object value) =>
			parameters.Add(new SqlParameter(name, value));

		static void AddNullableValueTypeParameter(SqlParameterCollection parameters, string name, object value, DbType dbType)
		{
			if (value == null)
			{
				parameters.Add(new SqlParameter()
				{
					ParameterName = name,
					DbType = dbType,
					Value = DBNull.Value
				});
				return;
			}

			parameters.Add(new SqlParameter(name, value));
		}// AddNullableValueTypeParameter()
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

		#region IN-List & Expanded-SQL Caches
		const int IN_LIST_CACHE_SIZE = 256; // power of 2
		const int IN_LIST_MAX_CACHED_COUNT = 256;
		static readonly InListEntry[] s_inListCache = new InListEntry[IN_LIST_CACHE_SIZE];

		sealed class InListEntry
		{
			public readonly string RawName;
			public readonly string SqlParamName;
			public readonly string[] Names;
			public readonly string Csv;

			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			public InListEntry(string rawName, string sqlParamName, string[] names, string csv)
			{
				this.RawName = rawName;
				this.SqlParamName = sqlParamName;
				this.Names = names;
				this.Csv = csv;
			}//ctor
		}// class InListEntry

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static string EnsureAtPrefix(string name) => (name.Length > 0 && name[0] == '@') ? name : "@" + name;

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static InListEntry GetInListEntry(string rawName, int count)
		{
			int slot = ((string.GetHashCode(rawName, StringComparison.Ordinal) * 397) ^ count) & (IN_LIST_CACHE_SIZE - 1);
			var entry = Volatile.Read(ref s_inListCache[slot]);
			if (entry != null
				&& entry.Names.Length == count
				&& (object.ReferenceEquals(entry.RawName, rawName) || string.Equals(entry.RawName, rawName, StringComparison.Ordinal)))
			{
				return entry;
			}

			return GetInListEntrySlow(rawName, count, slot);
		}// GetInListEntry()

		[MethodImpl(MethodImplOptions.NoInlining)]
		static InListEntry GetInListEntrySlow(string rawName, int count, int slot)
		{
			string sqlParamName = EnsureAtPrefix(rawName);
			string expandedPrefix = sqlParamName + "$";
			var names = new string[count];

			string first = expandedPrefix + "1";
			names[0] = first;

			string csv;
			if (count == 1)
			{
				csv = first;
			}
			else
			{
				var sb = StringBuilderCache.Acquire((expandedPrefix.Length + 4) * count).Append(first);
				for (int i = 1; i < count; ++i)
				{
					string pName = expandedPrefix + Util.IntToString(i + 1);
					names[i] = pName;
					sb.Append(',').Append(pName);
				}//for
				csv = StringBuilderCache.GetStringAndRelease(sb);
			}

			var entry = new InListEntry(rawName, sqlParamName, names, csv);
			Volatile.Write(ref s_inListCache[slot], entry);
			return entry;
		}// GetInListEntrySlow()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static string[] PrepareParamNames(string name, int count, out InListEntry entry, out string sqlParamName, out string expandedPrefix)
		{
			if (count > 0 && count <= IN_LIST_MAX_CACHED_COUNT)
			{
				entry = GetInListEntry(name, count);
				sqlParamName = entry.SqlParamName;
				expandedPrefix = null;
				return entry.Names;
			}

			entry = null;
			sqlParamName = EnsureAtPrefix(name);
			expandedPrefix = count > 0 ? sqlParamName + "$" : null;
			return null;
		}// PrepareParamNames()

		const int EXPANDED_SQL_CACHE_SIZE = 256; // power of 2
		const int EXPANDED_SQL_MAX_TEMPLATE_LENGTH = 4096;
		static readonly ExpandedSqlEntry[] s_expandedSqlCache = new ExpandedSqlEntry[EXPANDED_SQL_CACHE_SIZE];

		sealed class ExpandedSqlEntry
		{
			public readonly string TemplateSql;
			public readonly string SqlParamName;
			public readonly int Count;
			public readonly string ExpandedSql;

			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			public ExpandedSqlEntry(string templateSql, string sqlParamName, int count, string expandedSql)
			{
				this.TemplateSql = templateSql;
				this.SqlParamName = sqlParamName;
				this.Count = count;
				this.ExpandedSql = expandedSql;
			}//ctor
		}// class ExpandedSqlEntry

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static string ReplaceParameterNameCached(string sql, string sqlParamName, int count, string replacement)
		{
			if (string.IsNullOrEmpty(sql) || sql.Length > EXPANDED_SQL_MAX_TEMPLATE_LENGTH)
			{
				return ReplaceParameterName(sql, sqlParamName, replacement);
			}

			int slot = ((RuntimeHelpers.GetHashCode(sql) * 397) ^ (string.GetHashCode(sqlParamName, StringComparison.Ordinal) * 17) ^ count) & (EXPANDED_SQL_CACHE_SIZE - 1);
			var entry = Volatile.Read(ref s_expandedSqlCache[slot]);
			if (entry != null
				&& entry.Count == count
				&& object.ReferenceEquals(entry.TemplateSql, sql)
				&& (object.ReferenceEquals(entry.SqlParamName, sqlParamName) || string.Equals(entry.SqlParamName, sqlParamName, StringComparison.Ordinal)))
			{
				return entry.ExpandedSql;
			}

			return ReplaceParameterNameCachedSlow(sql, sqlParamName, count, replacement, slot);
		}// ReplaceParameterNameCached()

		[MethodImpl(MethodImplOptions.NoInlining)]
		static string ReplaceParameterNameCachedSlow(string sql, string sqlParamName, int count, string replacement, int slot)
		{
			string expandedSql = ReplaceParameterName(sql, sqlParamName, replacement);
			Volatile.Write(ref s_expandedSqlCache[slot], new ExpandedSqlEntry(sql, sqlParamName, count, expandedSql));
			return expandedSql;
		}// ReplaceParameterNameCachedSlow()
		#endregion

		[MethodImpl(MethodImplOptions.NoInlining)]
		static void ExpandEnumerableParameter(
				ref string sql,
				SqlParameterCollection sqlParameterCollection,
				string name,
				IEnumerable propValueEnumerable,
				Type enumerableType)
		{
			InListEntry inListEntry = null;
			string sqlParamName;
			string expandedPrefix;
			int count = 0;
			Type elementType = null;

			if (propValueEnumerable is int[] intArray)
			{
				count = intArray.Length;
				if (count == 0) elementType = typeof(int);
				var names = PrepareParamNames(name, count, out inListEntry, out sqlParamName, out expandedPrefix);
				for (int i = 0; i < count; ++i)
				{
					sqlParameterCollection.Add(new SqlParameter(names != null ? names[i] : expandedPrefix + Util.IntToString(i + 1), SqlDbType.Int) { Value = intArray[i] });
				}//for
			}
			else if (propValueEnumerable is List<int> intList)
			{
				var span = CollectionsMarshal.AsSpan(intList);
				count = span.Length;
				if (count == 0) elementType = typeof(int);
				var names = PrepareParamNames(name, count, out inListEntry, out sqlParamName, out expandedPrefix);
				for (int i = 0; i < count; ++i)
				{
					sqlParameterCollection.Add(new SqlParameter(names != null ? names[i] : expandedPrefix + Util.IntToString(i + 1), SqlDbType.Int) { Value = span[i] });
				}//for
			}
			else if (propValueEnumerable is long[] longArray)
			{
				count = longArray.Length;
				if (count == 0) elementType = typeof(long);
				var names = PrepareParamNames(name, count, out inListEntry, out sqlParamName, out expandedPrefix);
				for (int i = 0; i < count; ++i)
				{
					sqlParameterCollection.Add(new SqlParameter(names != null ? names[i] : expandedPrefix + Util.IntToString(i + 1), SqlDbType.BigInt) { Value = longArray[i] });
				}//for
			}
			else if (propValueEnumerable is List<long> longList)
			{
				var span = CollectionsMarshal.AsSpan(longList);
				count = span.Length;
				if (count == 0) elementType = typeof(long);
				var names = PrepareParamNames(name, count, out inListEntry, out sqlParamName, out expandedPrefix);
				for (int i = 0; i < count; ++i)
				{
					sqlParameterCollection.Add(new SqlParameter(names != null ? names[i] : expandedPrefix + Util.IntToString(i + 1), SqlDbType.BigInt) { Value = span[i] });
				}//for
			}
			else if (propValueEnumerable is Guid[] guidArray)
			{
				count = guidArray.Length;
				if (count == 0) elementType = s_guidType;
				var names = PrepareParamNames(name, count, out inListEntry, out sqlParamName, out expandedPrefix);
				for (int i = 0; i < count; ++i)
				{
					sqlParameterCollection.Add(new SqlParameter(names != null ? names[i] : expandedPrefix + Util.IntToString(i + 1), SqlDbType.UniqueIdentifier) { Value = guidArray[i] });
				}//for
			}
			else if (propValueEnumerable is List<Guid> guidList)
			{
				var span = CollectionsMarshal.AsSpan(guidList);
				count = span.Length;
				if (count == 0) elementType = s_guidType;
				var names = PrepareParamNames(name, count, out inListEntry, out sqlParamName, out expandedPrefix);
				for (int i = 0; i < count; ++i)
				{
					sqlParameterCollection.Add(new SqlParameter(names != null ? names[i] : expandedPrefix + Util.IntToString(i + 1), SqlDbType.UniqueIdentifier) { Value = span[i] });
				}//for
			}
			else if (propValueEnumerable is string[] strArray)
			{
				count = strArray.Length;
				if (count == 0) elementType = s_stringType;
				var names = PrepareParamNames(name, count, out inListEntry, out sqlParamName, out expandedPrefix);
				for (int i = 0; i < count; ++i)
				{
					AddStringParameter(sqlParameterCollection, names != null ? names[i] : expandedPrefix + Util.IntToString(i + 1), strArray[i]);
				}//for
			}
			else if (propValueEnumerable is List<string> strList)
			{
				var span = CollectionsMarshal.AsSpan(strList);
				count = span.Length;
				if (count == 0) elementType = s_stringType;
				var names = PrepareParamNames(name, count, out inListEntry, out sqlParamName, out expandedPrefix);
				for (int i = 0; i < count; ++i)
				{
					AddStringParameter(sqlParameterCollection, names != null ? names[i] : expandedPrefix + Util.IntToString(i + 1), span[i]);
				}//for
			}
			else if (propValueEnumerable is IList list)
			{
				count = list.Count;
				var names = PrepareParamNames(name, count, out inListEntry, out sqlParamName, out expandedPrefix);
				for (int i = 0; i < count; ++i)
				{
					object item = list[i];
					Type itemType = (item == null || object.ReferenceEquals(item, DBNull.Value))
						? (elementType ??= GetEnumerableElementType(enumerableType, propValueEnumerable))
						: null;

					sqlParameterCollection.Add(GenerateParameter(names != null ? names[i] : expandedPrefix + Util.IntToString(i + 1), item, itemType));
				}//for
			}
			else
			{
				sqlParamName = EnsureAtPrefix(name);
				expandedPrefix = sqlParamName + "$";
				foreach (var item in propValueEnumerable)
				{
					++count;
					Type itemType = (item == null || object.ReferenceEquals(item, DBNull.Value))
						? (elementType ??= GetEnumerableElementType(enumerableType, propValueEnumerable))
						: null;

					sqlParameterCollection.Add(GenerateParameter(expandedPrefix + Util.IntToString(count), item, itemType));
				}//foreach
			}

			if (count == 0)
			{
				elementType ??= GetEnumerableElementType(enumerableType, propValueEnumerable);
				string emptySql = GetEmptyInListReplacement(elementType, out int emptyCacheKey);
				sql = ReplaceParameterNameCached(sql, sqlParamName, count: emptyCacheKey, replacement: emptySql);
			}
			else if (inListEntry != null)
			{
				sql = ReplaceParameterNameCached(sql, sqlParamName, count, inListEntry.Csv);
			}
			else if (count <= IN_LIST_MAX_CACHED_COUNT)
			{
				var cached = GetInListEntry(name, count);
				sql = ReplaceParameterNameCached(sql, cached.SqlParamName, count, cached.Csv);
			}
			else
			{
				sql = ReplaceParameterName(sql, sqlParamName, GetParamString(count, expandedPrefix));
			}
		}// ExpandEnumerableParameter()

		static string GetEmptyInListReplacement(Type elementType, out int cacheKey)
		{
			if (elementType != null)
			{
				Type t = Nullable.GetUnderlyingType(elementType) ?? elementType;
				if (t.IsEnum) t = Enum.GetUnderlyingType(t);

				if (t == typeof(int) || t == s_decimalType) { cacheKey = 0; return "SELECT TOP 0 0"; }
				if (t == typeof(long)) { cacheKey = -1; return "SELECT TOP 0 CAST(NULL AS bigint)"; }
				if (t == typeof(short)) { cacheKey = -2; return "SELECT TOP 0 CAST(NULL AS smallint)"; }
				if (t == typeof(byte)) { cacheKey = -3; return "SELECT TOP 0 CAST(NULL AS tinyint)"; }
				if (t == typeof(bool)) { cacheKey = -4; return "SELECT TOP 0 CAST(NULL AS bit)"; }
				if (t == typeof(double)) { cacheKey = -5; return "SELECT TOP 0 CAST(NULL AS float)"; }
				if (t == typeof(float)) { cacheKey = -6; return "SELECT TOP 0 CAST(NULL AS real)"; }
				if (t == s_guidType) { cacheKey = -7; return "SELECT TOP 0 CAST(NULL AS uniqueidentifier)"; }
				if (t == s_stringType || t == s_dbStringType) { cacheKey = -8; return "SELECT TOP 0 CAST(NULL AS nvarchar(1))"; }
				if (t == s_charType) { cacheKey = -9; return "SELECT TOP 0 CAST(NULL AS nchar(1))"; }
				if (t == s_dateTimeType) { cacheKey = -10; return "SELECT TOP 0 CAST(NULL AS datetime2)"; }
				if (t == s_dateTimeOffsetType) { cacheKey = -11; return "SELECT TOP 0 CAST(NULL AS datetimeoffset)"; }
				if (t == s_dateOnlyType) { cacheKey = -12; return "SELECT TOP 0 CAST(NULL AS date)"; }
				if (t == s_timeOnlyType || t == s_timeSpanType) { cacheKey = -13; return "SELECT TOP 0 CAST(NULL AS time)"; }
				if (t == s_byteArrayType) { cacheKey = -14; return "SELECT TOP 0 CAST(NULL AS varbinary(1))"; }
			}

			cacheKey = 0;
			return "SELECT TOP 0 0";
		}// GetEmptyInListReplacement()

		static Type GetEnumerableElementType(Type declaredType, IEnumerable instance)
		{
			Type t = declaredType != null && declaredType != ILGen.ObjectType ? declaredType : instance.GetType();
			if (t.IsArray) return t.GetElementType();

			if (t.IsGenericType && t.GetGenericTypeDefinition() == typeof(IEnumerable<>))
			{
				return t.GetGenericArguments()[0];
			}

			var interfaces = t.GetInterfaces();
			for (int i = 0; i < interfaces.Length; ++i)
			{
				var iface = interfaces[i];
				if (iface.IsGenericType && iface.GetGenericTypeDefinition() == typeof(IEnumerable<>))
				{
					return iface.GetGenericArguments()[0];
				}
			}//for

			return ILGen.ObjectType;
		}// GetEnumerableElementType()

		static string ReplaceParameterName(string sql, string paramName, string replacement)
		{
			if (string.IsNullOrEmpty(sql) || string.IsNullOrEmpty(paramName)) return sql;

			ReadOnlySpan<char> sqlSpan = sql.AsSpan();
			ReadOnlySpan<char> paramSpan = paramName.AsSpan();

			int searchStart = 0;
			int searchEnd = sqlSpan.Length;
			if (sqlSpan.Length >= CMD_HEADER.Length + CMD_FOOTER.Length
				&& sqlSpan.StartsWith(CMD_HEADER, StringComparison.Ordinal)
				&& sqlSpan.EndsWith(CMD_FOOTER, StringComparison.Ordinal))
			{
				searchStart = CMD_HEADER.Length;
				searchEnd = sqlSpan.Length - CMD_FOOTER.Length;
			}
			else if (sqlSpan.Length >= CMD_HEADER_QUERYBATCH.Length + CMD_FOOTER.Length
				&& sqlSpan.StartsWith(CMD_HEADER_QUERYBATCH, StringComparison.Ordinal)
				&& sqlSpan.EndsWith(CMD_FOOTER, StringComparison.Ordinal))
			{
				searchStart = CMD_HEADER_QUERYBATCH.Length;
				searchEnd = sqlSpan.Length - CMD_FOOTER.Length;
			}

			ReadOnlySpan<char> searchSlice = sqlSpan.Slice(searchStart, searchEnd - searchStart);
			if (searchSlice.IndexOf(paramSpan, StringComparison.OrdinalIgnoreCase) < 0) return sql;

			System.Text.StringBuilder sb = null;
			int lastPos = 0;
			int paramLen = paramSpan.Length;
			int sliceLen = searchSlice.Length;
			char firstLower = char.ToLowerInvariant(paramSpan[0]);
			char firstUpper = char.ToUpperInvariant(paramSpan[0]);

			int i = 0;
			while (i < sliceLen)
			{
				char c = searchSlice[i];

				// Single-quoted string literal ('...' with '' escapes)
				if (c == '\'')
				{
					++i;
					while (i < sliceLen)
					{
						if (searchSlice[i] == '\'')
						{
							if (i + 1 < sliceLen && searchSlice[i + 1] == '\'') { i += 2; continue; }
							++i;
							break;
						}
						++i;
					}//while
					continue;
				}

				// Bracketed identifier ([...] with ]] escapes)
				if (c == '[')
				{
					++i;
					while (i < sliceLen)
					{
						if (searchSlice[i] == ']')
						{
							if (i + 1 < sliceLen && searchSlice[i + 1] == ']') { i += 2; continue; }
							++i;
							break;
						}
						++i;
					}//while
					continue;
				}

				// Double-quoted identifier ("..." with "" escapes)
				if (c == '"')
				{
					++i;
					while (i < sliceLen)
					{
						if (searchSlice[i] == '"')
						{
							if (i + 1 < sliceLen && searchSlice[i + 1] == '"') { i += 2; continue; }
							++i;
							break;
						}
						++i;
					}//while
					continue;
				}

				// Line comment (-- ... \n)
				if (c == '-' && i + 1 < sliceLen && searchSlice[i + 1] == '-')
				{
					i += 2;
					while (i < sliceLen && searchSlice[i] != '\n' && searchSlice[i] != '\r')
					{
						++i;
					}//while
					continue;
				}

				// Block comment (/* ... */, supporting T-SQL nesting)
				if (c == '/' && i + 1 < sliceLen && searchSlice[i + 1] == '*')
				{
					int depth = 1;
					i += 2;
					while (i < sliceLen && depth > 0)
					{
						if (searchSlice[i] == '/' && i + 1 < sliceLen && searchSlice[i + 1] == '*')
						{
							++depth;
							i += 2;
						}
						else if (searchSlice[i] == '*' && i + 1 < sliceLen && searchSlice[i + 1] == '/')
						{
							--depth;
							i += 2;
						}
						else
						{
							++i;
						}
					}//while
					continue;
				}

				if ((c == firstLower || c == firstUpper)
					&& i + paramLen <= sliceLen
					&& (i == 0 || !IsSqlIdentifierChar(searchSlice[i - 1]))
					&& (i + paramLen == sliceLen || !IsSqlIdentifierChar(searchSlice[i + paramLen]))
					&& searchSlice.Slice(i, paramLen).Equals(paramSpan, StringComparison.OrdinalIgnoreCase))
				{
					int absIdx = searchStart + i;
					sb ??= StringBuilderCache.Acquire(sqlSpan.Length + Math.Max(0, replacement.Length - paramLen));
					sb.Append(sqlSpan.Slice(lastPos, absIdx - lastPos)).Append(replacement);
					lastPos = absIdx + paramLen;
					i += paramLen;
					continue;
				}

				++i;
			}//while

			if (sb == null) return sql;
			sb.Append(sqlSpan.Slice(lastPos));
			return StringBuilderCache.GetStringAndRelease(sb);
		}// ReplaceParameterName()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static bool IsSqlIdentifierChar(char c)
		{
			return char.IsAsciiLetterOrDigit(c)
				|| c == '_'
				|| c == '$'
				|| c == '#'
				|| c == '@'
				|| (c > 127 && char.IsLetterOrDigit(c));
		}// IsSqlIdentifierChar()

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

		static readonly MethodInfo s_addInt32 = GetHelper(nameof(AddInt32Parameter));
		static readonly MethodInfo s_addNullableInt32 = GetHelper(nameof(AddNullableInt32Parameter));
		static readonly MethodInfo s_addInt64 = GetHelper(nameof(AddInt64Parameter));
		static readonly MethodInfo s_addNullableInt64 = GetHelper(nameof(AddNullableInt64Parameter));
		static readonly MethodInfo s_addInt16 = GetHelper(nameof(AddInt16Parameter));
		static readonly MethodInfo s_addNullableInt16 = GetHelper(nameof(AddNullableInt16Parameter));
		static readonly MethodInfo s_addByte = GetHelper(nameof(AddByteParameter));
		static readonly MethodInfo s_addNullableByte = GetHelper(nameof(AddNullableByteParameter));
		static readonly MethodInfo s_addBoolean = GetHelper(nameof(AddBooleanParameter));
		static readonly MethodInfo s_addNullableBoolean = GetHelper(nameof(AddNullableBooleanParameter));
		static readonly MethodInfo s_addDecimal = GetHelper(nameof(AddDecimalParameter));
		static readonly MethodInfo s_addNullableDecimal = GetHelper(nameof(AddNullableDecimalParameter));
		static readonly MethodInfo s_addDouble = GetHelper(nameof(AddDoubleParameter));
		static readonly MethodInfo s_addNullableDouble = GetHelper(nameof(AddNullableDoubleParameter));
		static readonly MethodInfo s_addSingle = GetHelper(nameof(AddSingleParameter));
		static readonly MethodInfo s_addNullableSingle = GetHelper(nameof(AddNullableSingleParameter));
		static readonly MethodInfo s_addChar = GetHelper(nameof(AddCharParameter));
		static readonly MethodInfo s_addNullableChar = GetHelper(nameof(AddNullableCharParameter));
		static readonly MethodInfo s_addGuid = GetHelper(nameof(AddGuidParameter));
		static readonly MethodInfo s_addNullableGuid = GetHelper(nameof(AddNullableGuidParameter));
		static readonly MethodInfo s_addDateTime = GetHelper(nameof(AddDateTimeParameter));
		static readonly MethodInfo s_addNullableDateTime = GetHelper(nameof(AddNullableDateTimeParameter));
		static readonly MethodInfo s_addDateTimeOffset = GetHelper(nameof(AddDateTimeOffsetParameter));
		static readonly MethodInfo s_addNullableDateTimeOffset = GetHelper(nameof(AddNullableDateTimeOffsetParameter));
		static readonly MethodInfo s_addTimeSpan = GetHelper(nameof(AddTimeSpanParameter));
		static readonly MethodInfo s_addNullableTimeSpan = GetHelper(nameof(AddNullableTimeSpanParameter));
		static readonly MethodInfo s_addDateOnly = GetHelper(nameof(AddDateOnlyParameter));
		static readonly MethodInfo s_addNullableDateOnly = GetHelper(nameof(AddNullableDateOnlyParameter));
		static readonly MethodInfo s_addTimeOnly = GetHelper(nameof(AddTimeOnlyParameter));
		static readonly MethodInfo s_addNullableTimeOnly = GetHelper(nameof(AddNullableTimeOnlyParameter));
		static readonly MethodInfo s_addString = GetHelper(nameof(AddStringParameter));
		static readonly MethodInfo s_addDbString = GetHelper(nameof(AddDbStringParameter));
		static readonly MethodInfo s_addBinary = GetHelper(nameof(AddBinaryParameter));
		static readonly MethodInfo s_addSqlJson = GetHelper(nameof(AddSqlJsonParameter));
		static readonly MethodInfo s_addJsonDocument = GetHelper(nameof(AddJsonDocumentParameter));
		static readonly MethodInfo s_addSqlXml = GetHelper(nameof(AddSqlXmlParameter));
		static readonly MethodInfo s_addSqlBytes = GetHelper(nameof(AddSqlBytesParameter));
		static readonly MethodInfo s_addSqlChars = GetHelper(nameof(AddSqlCharsParameter));
		static readonly MethodInfo s_addSqlVectorFloat = GetHelper(nameof(AddSqlVectorFloatParameter));
		static readonly MethodInfo s_addNullableSqlVectorFloat = GetHelper(nameof(AddNullableSqlVectorFloatParameter));
		static readonly MethodInfo s_addSqlVectorHalf = GetHelper(nameof(AddSqlVectorHalfParameter));
		static readonly MethodInfo s_addNullableSqlVectorHalf = GetHelper(nameof(AddNullableSqlVectorHalfParameter));
		static readonly MethodInfo s_addDataTable = GetHelper(nameof(AddDataTableParameter));
		static readonly MethodInfo s_addSqlDataRecordTvp = GetHelper(nameof(AddSqlDataRecordTvpParameter));
		static readonly MethodInfo s_addNullableSqlDataRecordTvp = GetHelper(nameof(AddNullableSqlDataRecordTvpParameter));
		static readonly MethodInfo s_addNullableEnum = GetHelper(nameof(AddNullableEnumParameter));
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

				MethodInfo directHelper = GetDirectParameterHelper(propType);
				if (directHelper != null)
				{
					il.Emit(OpCodes.Ldarg_1);
					il.Emit(OpCodes.Ldstr, paramName);
					EmitLoadParamInstance(il, typedLocal, isValueType);
					ILGen.EmitInstanceCall(il, getMethod, targetKnownNonNull: true);
					il.Emit(OpCodes.Call, directHelper);
					continue;
				}

				if (propType.IsEnum)
				{
					var enumUnderlyingHelper = GetDirectParameterHelper(Enum.GetUnderlyingType(propType));
					if (enumUnderlyingHelper != null)
					{
						il.Emit(OpCodes.Ldarg_1);
						il.Emit(OpCodes.Ldstr, paramName);
						EmitLoadParamInstance(il, typedLocal, isValueType);
						ILGen.EmitInstanceCall(il, getMethod, targetKnownNonNull: true);
						il.Emit(OpCodes.Call, enumUnderlyingHelper);
						continue;
					}
				}

				if (propType.IsValueType && !s_iEnumerableType.IsAssignableFrom(propType))
				{
					var nullableUnderlying = Nullable.GetUnderlyingType(propType);
					if (nullableUnderlying == null)
					{
						if (!propType.IsEnum
							&& !TryGetUdtTypeName(propType, out _)
							&& !(propType.IsGenericType && propType.GetGenericTypeDefinition() == s_sqlVectorOpenType))
						{
							il.Emit(OpCodes.Ldarg_1);
							il.Emit(OpCodes.Ldstr, paramName);
							EmitLoadParamInstance(il, typedLocal, isValueType);
							ILGen.EmitInstanceCall(il, getMethod, targetKnownNonNull: true);
							il.Emit(OpCodes.Box, propType);
							il.Emit(OpCodes.Call, s_addValueType);
							continue;
						}
					}
					else if (nullableUnderlying.IsEnum && s_sqlDbTypeMap.TryGetValue(Enum.GetUnderlyingType(nullableUnderlying), out var enumSqlDbType))
					{
						il.Emit(OpCodes.Ldarg_1);
						il.Emit(OpCodes.Ldstr, paramName);
						EmitLoadParamInstance(il, typedLocal, isValueType);
						ILGen.EmitInstanceCall(il, getMethod, targetKnownNonNull: true);
						il.Emit(OpCodes.Box, propType);
						ILGen.EmitLdcI4(il, (int)enumSqlDbType);
						il.Emit(OpCodes.Call, s_addNullableEnum);
						continue;
					}
					else if (s_legacyUnsignedDbTypeMap.TryGetValue(propType, out var unsignedDbType))
					{
						il.Emit(OpCodes.Ldarg_1);
						il.Emit(OpCodes.Ldstr, paramName);
						EmitLoadParamInstance(il, typedLocal, isValueType);
						ILGen.EmitInstanceCall(il, getMethod, targetKnownNonNull: true);
						il.Emit(OpCodes.Box, propType);
						ILGen.EmitLdcI4(il, (int)unsignedDbType);
						il.Emit(OpCodes.Call, s_addNullableValueType);
						continue;
					}
				}

				// Fallback for IEnumerable, object, Type, Nullable<DbString>, UDTs, etc.
				il.Emit(OpCodes.Ldarg_0);
				il.Emit(OpCodes.Ldarg_1);
				il.Emit(OpCodes.Ldstr, paramName);
				EmitLoadParamInstance(il, typedLocal, isValueType);
				ILGen.EmitInstanceCall(il, getMethod, targetKnownNonNull: true);
				if (propType.IsValueType)
				{
					il.Emit(OpCodes.Box, propType);
				}
				il.Emit(OpCodes.Ldtoken, propType);
				il.Emit(OpCodes.Call, ILGen.GetTypeFromHandleMethod);
				il.Emit(OpCodes.Call, s_processParameter);
			}//for

			il.Emit(OpCodes.Ret);
		}// EmitParameterBindingIL()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static void EmitLoadParamInstance(ILGenerator il, LocalBuilder typedLocal, bool isValueType)
		{
			if (typedLocal != null)
				il.Emit(isValueType ? OpCodes.Ldloca : OpCodes.Ldloc, typedLocal);
			else
				il.Emit(OpCodes.Ldarg_2);
		}// EmitLoadParamInstance()

		static MethodInfo GetDirectParameterHelper(Type propType)
		{
			if (propType == typeof(int)) return s_addInt32;
			if (propType == s_stringType) return s_addString;
			if (propType == typeof(long)) return s_addInt64;
			if (propType == s_guidType) return s_addGuid;
			if (propType == s_dateTimeType) return s_addDateTime;
			if (propType == typeof(bool)) return s_addBoolean;
			if (propType == s_decimalType) return s_addDecimal;
			if (propType == typeof(int?)) return s_addNullableInt32;
			if (propType == typeof(long?)) return s_addNullableInt64;
			if (propType == s_nullableGuidType) return s_addNullableGuid;
			if (propType == s_nullableDateTimeType) return s_addNullableDateTime;
			if (propType == typeof(bool?)) return s_addNullableBoolean;
			if (propType == s_nullableDecimalType) return s_addNullableDecimal;
			if (propType == s_dbStringType) return s_addDbString;
			if (propType == s_byteArrayType) return s_addBinary;
			if (propType == typeof(byte)) return s_addByte;
			if (propType == typeof(byte?)) return s_addNullableByte;
			if (propType == typeof(short)) return s_addInt16;
			if (propType == typeof(short?)) return s_addNullableInt16;
			if (propType == typeof(double)) return s_addDouble;
			if (propType == typeof(double?)) return s_addNullableDouble;
			if (propType == typeof(float)) return s_addSingle;
			if (propType == typeof(float?)) return s_addNullableSingle;
			if (propType == s_charType) return s_addChar;
			if (propType == s_nullableCharType) return s_addNullableChar;
			if (propType == s_dateTimeOffsetType) return s_addDateTimeOffset;
			if (propType == s_nullableDateTimeOffsetType) return s_addNullableDateTimeOffset;
			if (propType == s_timeSpanType) return s_addTimeSpan;
			if (propType == s_nullableTimeSpanType) return s_addNullableTimeSpan;
			if (propType == s_dateOnlyType) return s_addDateOnly;
			if (propType == s_nullableDateOnlyType) return s_addNullableDateOnly;
			if (propType == s_timeOnlyType) return s_addTimeOnly;
			if (propType == s_nullableTimeOnlyType) return s_addNullableTimeOnly;
			if (propType == s_sqlJsonType) return s_addSqlJson;
			if (propType == s_jsonDocumentType) return s_addJsonDocument;
			if (propType == s_sqlXmlType) return s_addSqlXml;
			if (propType == s_sqlBytesType) return s_addSqlBytes;
			if (propType == s_sqlCharsType) return s_addSqlChars;
			if (propType == s_sqlVectorFloatType) return s_addSqlVectorFloat;
			if (propType == s_nullableSqlVectorFloatType) return s_addNullableSqlVectorFloat;
			if (propType == s_sqlVectorHalfType) return s_addSqlVectorHalf;
			if (propType == s_nullableSqlVectorHalfType) return s_addNullableSqlVectorHalf;
			if (propType == s_dataTableType) return s_addDataTable;
			if (propType == s_sqlDataRecordTvpType) return s_addSqlDataRecordTvp;
			if (propType == s_nullableSqlDataRecordTvpType) return s_addNullableSqlDataRecordTvp;
			return null;
		}// GetDirectParameterHelper()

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

		[System.Diagnostics.CodeAnalysis.SuppressMessage("Microsoft.Security", "CA2100:Review SQL queries for security vulnerabilities")]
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

		sealed class WrappedSqlEntry
		{
			public readonly string RawSql;
			public readonly bool IsBatch;
			public readonly string WrappedSql;

			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			public WrappedSqlEntry(string rawSql, bool isBatch, string wrappedSql)
			{
				this.RawSql = rawSql;
				this.IsBatch = isBatch;
				this.WrappedSql = wrappedSql;
			}//ctor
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

		sealed class CodeTraceEntry
		{
			public readonly string FilePath;
			public readonly string MemberName;
			public readonly int LineNumber;
			public readonly string TraceString;

			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			public CodeTraceEntry(string filePath, string memberName, int lineNumber, string traceString)
			{
				this.FilePath = filePath;
				this.MemberName = memberName;
				this.LineNumber = lineNumber;
				this.TraceString = traceString;
			}//ctor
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

		static string GetParamString(int count, string propName)
		{
			if (count == 1) return propName + "1";

			var sb = StringBuilderCache.Acquire((propName.Length + 4) * count).Append(propName).Append('1');
			for (int i = 2; i <= count; ++i)
			{
				sb.Append(',').Append(propName).Append(Util.IntToString(i));
			}//for
			return StringBuilderCache.GetStringAndRelease(sb);
		}// GetParamString()

		static readonly FrozenDictionary<Type, SqlDbType> s_sqlDbTypeMap = new Dictionary<Type, SqlDbType>(48, Util.FastTypeComparer.Instance)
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
			{ typeof(SqlVector<float>?), SqlDbTypeExtensions.Vector },
			{ typeof(SqlVector<Half>), SqlDbTypeExtensions.Vector },
			{ typeof(SqlVector<Half>?), SqlDbTypeExtensions.Vector },
			{ typeof(DataTable), SqlDbType.Structured },
			{ typeof(byte?), SqlDbType.TinyInt },
			{ typeof(short?), SqlDbType.SmallInt },
			{ typeof(int?), SqlDbType.Int },
			{ typeof(long?), SqlDbType.BigInt },
			{ typeof(float?), SqlDbType.Real },
			{ typeof(double?), SqlDbType.Float },
			{ typeof(decimal?), SqlDbType.Decimal },
			{ typeof(bool?), SqlDbType.Bit },
			{ typeof(char?), SqlDbType.NChar },
			{ typeof(Guid?), SqlDbType.UniqueIdentifier },
			{ typeof(DateTime?), SqlDbType.DateTime2 },
			{ typeof(DateTimeOffset?), SqlDbType.DateTimeOffset },
			{ typeof(TimeSpan?), SqlDbType.Time },
			{ typeof(DateOnly?), SqlDbType.Date },
			{ typeof(TimeOnly?), SqlDbType.Time },
			{ typeof(object), SqlDbType.Variant }
		}.ToFrozenDictionary(Util.FastTypeComparer.Instance);

		static readonly FrozenDictionary<Type, DbType> s_legacyUnsignedDbTypeMap = new Dictionary<Type, DbType>(8, Util.FastTypeComparer.Instance)
		{
			{ typeof(sbyte), DbType.SByte },
			{ typeof(ushort), DbType.UInt16 },
			{ typeof(uint), DbType.UInt32 },
			{ typeof(ulong), DbType.UInt64 },
			{ typeof(sbyte?), DbType.SByte },
			{ typeof(ushort?), DbType.UInt16 },
			{ typeof(uint?), DbType.UInt32 },
			{ typeof(ulong?), DbType.UInt64 }
		}.ToFrozenDictionary(Util.FastTypeComparer.Instance);
	}// class CommandExtensions
}//ns