using System;
using System.Collections;
using System.Collections.Generic;
using System.Data;
using System.Linq.Expressions;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Threading;
using Microsoft.Data.SqlClient;

namespace SecurityDriven.TinyORM.Extensions
{
	using Utils;

	using DbString = ValueTuple<string, StringType>;

	internal static class CommandExtensions
	{
		static readonly Type s_ObjectType = typeof(object);
		static readonly Type s_StringType = typeof(string);
		static readonly Type s_ByteArrayType = typeof(byte[]);
		static readonly Type s_DateTimeType = typeof(DateTime);
		static readonly Type s_NullableDateTimeType = typeof(DateTime?);
		static readonly Type s_DbStringType = typeof(DbString);
		static readonly Type s_DataTableType = typeof(DataTable);
		static readonly Type s_IEnumerableType = typeof(IEnumerable);

		#region GenerateParameter()
		static SqlParameter GenerateParameter(string parameterName, object parameterValue, Type parameterType)
		{
			if (parameterValue == null || object.ReferenceEquals(parameterValue, DBNull.Value))
			{
				var dbType = ResolveDbType(parameterType);
				var nullParam = new SqlParameter()
				{
					ParameterName = parameterName,
					DbType = dbType,
					Value = DBNull.Value
				};
				if (dbType == DbType.Binary) nullParam.Size = -1;
				return nullParam;
			}

			// Check DbString BEFORE ValueType because DbString is a ValueTuple struct
			if (parameterValue is DbString dbString)
			{
				return CreateDbStringParameter(parameterName, dbString);
			}

			if (parameterValue is DateTime)
			{
				return new SqlParameter(parameterName, SqlDbType.DateTime2) { Value = parameterValue };
			}

			if (parameterValue is ValueType)
			{
				return new SqlParameter(parameterName, parameterValue);
			}

			switch (parameterValue)
			{
				// regular string
				case string dataString:
					return new SqlParameter(
						parameterName,
						SqlDbType.NVarChar,
						dataString.Length > MAX_UNICODE_STRING_LENGTH ? -1 : MAX_UNICODE_STRING_LENGTH)
					{
						Value = dataString
					};

				// typed NULL sentinel (e.g. typeof(int), typeof(byte[]))
				case Type type:
					var dbType = ResolveDbType(type);
					var typedNullParam = new SqlParameter()
					{
						ParameterName = parameterName,
						DbType = dbType,
						Value = DBNull.Value
					};
					if (dbType == DbType.Binary) typedNullParam.Size = -1;
					return typedNullParam;

				// Table-Valued Parameter (TVP)
				case DataTable dataTable:
					return new SqlParameter(parameterName, SqlDbType.Structured)
					{
						TypeName = dataTable.TableName,
						Value = dataTable
					};
			}//switch on parameterValue type

			return new SqlParameter(parameterName, parameterValue);
		}// GenerateParameter()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static SqlParameter CreateDbStringParameter(string parameterName, DbString dbString)
		{
			string dataString = dbString.Item1;
			StringType stringType = dbString.Item2;
			var p = new SqlParameter()
			{
				ParameterName = parameterName,
				DbType = (DbType)stringType
			};

			if (dataString == null)
			{
				p.Value = DBNull.Value;
			}
			else
			{
				int lenThreshold = (stringType == StringType.NVARCHAR || stringType == StringType.NCHAR) ? MAX_UNICODE_STRING_LENGTH : MAX_ANSI_STRING_LENGTH;
				p.Size = dataString.Length > lenThreshold ? -1 : lenThreshold;
				p.Value = dataString;
			}

			return p;
		}// CreateDbStringParameter()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static DbType ResolveDbType(Type parameterType)
		{
			if (parameterType == null) return DbType.Object;
			if (typeMap.TryGetValue(parameterType, out var dbType)) return dbType;
			return ResolveDbTypeSlow(parameterType);
		}// ResolveDbType()

		[MethodImpl(MethodImplOptions.NoInlining)]
		static DbType ResolveDbTypeSlow(Type parameterType)
		{
			Type underlying = Nullable.GetUnderlyingType(parameterType) ?? parameterType;
			if (underlying.IsEnum)
			{
				Type enumUnderlyingType = Enum.GetUnderlyingType(underlying);
				if (typeMap.TryGetValue(enumUnderlyingType, out var enumDbType))
				{
					return enumDbType;
				}
			}
			else if (underlying == s_DbStringType)
			{
				return DbType.String;
			}

			return DbType.Object;
		}// ResolveDbTypeSlow()
		#endregion

		#region Typed Parameter Helpers (invoked by compiled ParameterBinder<T>)
		static void AddValueTypeParameter(SqlParameterCollection parameters, string parameterName, object value)
		{
			parameters.Add(new SqlParameter(parameterName, value));
		}// AddValueTypeParameter()

		static void AddNullableValueTypeParameter(SqlParameterCollection parameters, string parameterName, object value, DbType dbType)
		{
			if (value == null)
			{
				parameters.Add(new SqlParameter()
				{
					ParameterName = parameterName,
					DbType = dbType,
					Value = DBNull.Value
				});
				return;
			}

			parameters.Add(new SqlParameter(parameterName, value));
		}// AddNullableValueTypeParameter()

		static void AddDateTimeParameter(SqlParameterCollection parameters, string parameterName, DateTime value)
		{
			parameters.Add(new SqlParameter(parameterName, SqlDbType.DateTime2) { Value = value });
		}// AddDateTimeParameter()

		static void AddNullableDateTimeParameter(SqlParameterCollection parameters, string parameterName, DateTime? value)
		{
			parameters.Add(new SqlParameter(parameterName, SqlDbType.DateTime2)
			{
				Value = value.HasValue ? (object)value.GetValueOrDefault() : DBNull.Value
			});
		}// AddNullableDateTimeParameter()

		static void AddStringParameter(SqlParameterCollection parameters, string parameterName, string value)
		{
			if (value == null)
			{
				parameters.Add(new SqlParameter(parameterName, SqlDbType.NVarChar) { Value = DBNull.Value });
				return;
			}

			parameters.Add(new SqlParameter(
				parameterName,
				SqlDbType.NVarChar,
				value.Length > MAX_UNICODE_STRING_LENGTH ? -1 : MAX_UNICODE_STRING_LENGTH)
			{
				Value = value
			});
		}// AddStringParameter()

		static void AddDbStringParameter(SqlParameterCollection parameters, string parameterName, DbString value)
		{
			parameters.Add(CreateDbStringParameter(parameterName, value));
		}// AddDbStringParameter()

		static void AddBinaryParameter(SqlParameterCollection parameters, string parameterName, byte[] value)
		{
			if (value == null)
			{
				parameters.Add(new SqlParameter(parameterName, SqlDbType.VarBinary, -1) { Value = DBNull.Value });
				return;
			}

			parameters.Add(new SqlParameter(parameterName, value));
		}// AddBinaryParameter()

		static void AddDataTableParameter(SqlParameterCollection parameters, string parameterName, DataTable value)
		{
			if (value == null)
			{
				parameters.Add(new SqlParameter(parameterName, SqlDbType.Structured) { Value = DBNull.Value });
				return;
			}

			parameters.Add(new SqlParameter(parameterName, SqlDbType.Structured)
			{
				TypeName = value.TableName,
				Value = value
			});
		}// AddDataTableParameter()
		#endregion

		[System.Diagnostics.CodeAnalysis.SuppressMessage("Microsoft.Security", "CA2100:Review SQL queries for security vulnerabilities")]
		static void ProcessParameter(SqlCommand command, SqlParameterCollection sqlParameterCollection, string name, object value, Type type)
		{
			if (value is IEnumerable propValueEnumerable && value is not string && value is not byte[])
			{
				ExpandEnumerableParameter(command, sqlParameterCollection, name, propValueEnumerable, type);
			}
			else
			{
				sqlParameterCollection.Add(GenerateParameter(name, value, type));
			}
		}// ProcessParameter()

		[System.Diagnostics.CodeAnalysis.SuppressMessage("Microsoft.Security", "CA2100:Review SQL queries for security vulnerabilities")]
		[MethodImpl(MethodImplOptions.NoInlining)]
		static void ExpandEnumerableParameter(
			SqlCommand command,
			SqlParameterCollection sqlParameterCollection,
			string name,
			IEnumerable propValueEnumerable,
			Type enumerableType)
		{
			int count = 0;
			Type elementType = null;

			if (propValueEnumerable is IList list)
			{
				count = list.Count;
				for (int i = 0; i < count; ++i)
				{
					object item = list[i];
					Type itemType = (item == null || object.ReferenceEquals(item, DBNull.Value))
						? (elementType ??= GetEnumerableElementType(enumerableType, propValueEnumerable))
						: null;

					sqlParameterCollection.Add(GenerateParameter(name + Util.IntToString(i + 1), item, itemType));
				}//for
			}
			else
			{
				foreach (var item in propValueEnumerable)
				{
					++count;
					Type itemType = (item == null || object.ReferenceEquals(item, DBNull.Value))
						? (elementType ??= GetEnumerableElementType(enumerableType, propValueEnumerable))
						: null;

					sqlParameterCollection.Add(GenerateParameter(name + Util.IntToString(count), item, itemType));
				}//foreach
			}

			string paramListString = count == 0 ? "SELECT TOP 0 0" : GetParamString(count, name);
			command.CommandText = ReplaceParameterName(command.CommandText, name, paramListString);
		}// ExpandEnumerableParameter()

		static Type GetEnumerableElementType(Type declaredType, IEnumerable instance)
		{
			Type t = declaredType != null && declaredType != s_ObjectType ? declaredType : instance.GetType();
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

			return s_ObjectType;
		}// GetEnumerableElementType()

		static string ReplaceParameterName(string sql, string paramName, string replacement)
		{
			if (string.IsNullOrEmpty(sql) || string.IsNullOrEmpty(paramName)) return sql;

			int idx = sql.IndexOf(paramName, StringComparison.Ordinal);
			if (idx < 0) return sql;

			System.Text.StringBuilder sb = null;
			int lastPos = 0;
			int paramLen = paramName.Length;
			int sqlLen = sql.Length;

			while (idx >= 0)
			{
				int end = idx + paramLen;
				bool validStart = (idx == 0) || sql[idx - 1] != '@';
				bool validEnd = (end == sqlLen) || !IsSqlIdentifierChar(sql[end]);

				if (validStart && validEnd)
				{
					if (sb == null)
					{
						sb = StringBuilderCache.Acquire(sqlLen + Math.Max(0, replacement.Length - paramLen));
					}
					sb.Append(sql, lastPos, idx - lastPos).Append(replacement);
					lastPos = end;
					idx = sql.IndexOf(paramName, end, StringComparison.Ordinal);
				}
				else
				{
					idx = sql.IndexOf(paramName, idx + 1, StringComparison.Ordinal);
				}
			}//while

			if (sb == null) return sql;
			sb.Append(sql, lastPos, sqlLen - lastPos);
			return StringBuilderCache.GetStringAndRelease(sb);
		}// ReplaceParameterName()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static bool IsSqlIdentifierChar(char c)
		{
			return (uint)(c - 'a') <= ('z' - 'a')
				|| (uint)(c - 'A') <= ('Z' - 'A')
				|| (uint)(c - '0') <= ('9' - '0')
				|| c == '_'
				|| c == '$'
				|| c == '#'
				|| c == '@'
				|| (c > 127 && char.IsLetterOrDigit(c));
		}// IsSqlIdentifierChar()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		internal static void SetParametersFromDictionary(this SqlCommand command, Dictionary<string, (object, Type)> paramDictionary)
		{
			if (paramDictionary.Count == 0) return;

			var sqlParameterCollection = command.Parameters;
			foreach (var kvp in paramDictionary)
			{
				var (propValue, propType) = kvp.Value;
				ProcessParameter(command, sqlParameterCollection, kvp.Key, propValue, propType);
			}//foreach
		}// SetParametersFromDictionary()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		internal static void SetupParameters<TParamType>(this SqlCommand command, TParamType param) where TParamType : class
		{
			if (param is Dictionary<string, (object, Type)> dictParam)
			{
				command.SetParametersFromDictionary(dictParam);
			}
			else
			{
				ParameterBinder<TParamType>.Bind(command, param);
			}
		}// SetupParameters<TParamType>()

		#region Compiled ParameterBinder<TParamType>
		const BindingFlags StaticNonPublicFlags = BindingFlags.Static | BindingFlags.NonPublic;

		static readonly MethodInfo s_SqlCommandParametersGetMethod =
			typeof(SqlCommand).GetProperty(nameof(SqlCommand.Parameters), BindingFlags.Instance | BindingFlags.Public | BindingFlags.DeclaredOnly).GetGetMethod(nonPublic: false);

		static readonly MethodInfo s_AddValueTypeParameterMethod = typeof(CommandExtensions).GetMethod(nameof(AddValueTypeParameter), StaticNonPublicFlags);
		static readonly MethodInfo s_AddNullableValueTypeParameterMethod = typeof(CommandExtensions).GetMethod(nameof(AddNullableValueTypeParameter), StaticNonPublicFlags);
		static readonly MethodInfo s_AddDateTimeParameterMethod = typeof(CommandExtensions).GetMethod(nameof(AddDateTimeParameter), StaticNonPublicFlags);
		static readonly MethodInfo s_AddNullableDateTimeParameterMethod = typeof(CommandExtensions).GetMethod(nameof(AddNullableDateTimeParameter), StaticNonPublicFlags);
		static readonly MethodInfo s_AddStringParameterMethod = typeof(CommandExtensions).GetMethod(nameof(AddStringParameter), StaticNonPublicFlags);
		static readonly MethodInfo s_AddDbStringParameterMethod = typeof(CommandExtensions).GetMethod(nameof(AddDbStringParameter), StaticNonPublicFlags);
		static readonly MethodInfo s_AddBinaryParameterMethod = typeof(CommandExtensions).GetMethod(nameof(AddBinaryParameter), StaticNonPublicFlags);
		static readonly MethodInfo s_AddDataTableParameterMethod = typeof(CommandExtensions).GetMethod(nameof(AddDataTableParameter), StaticNonPublicFlags);
		static readonly MethodInfo s_ProcessParameterMethod = typeof(CommandExtensions).GetMethod(nameof(ProcessParameter), StaticNonPublicFlags);

		static class ParameterBinder<TParamType> where TParamType : class
		{
			public static readonly Action<SqlCommand, TParamType> Bind = CreateBinder();

			static Action<SqlCommand, TParamType> CreateBinder()
			{
				var paramType = typeof(TParamType);
				var props = ReflectionHelper_Shared.GetDistinctProperties(paramType, forSetter: false);
				int count = props.Length;
				if (count == 0) return static (_, _) => { };

				var pCommand = Expression.Parameter(typeof(SqlCommand), "command");
				var pParam = Expression.Parameter(paramType, "param");
				var vParameters = Expression.Variable(typeof(SqlParameterCollection), "parameters");

				var statements = new Expression[count + 1];
				statements[0] = Expression.Assign(vParameters, Expression.Call(pCommand, s_SqlCommandParametersGetMethod));

				for (int i = 0; i < count; ++i)
				{
					var p = props[i];
					var propType = p.PropertyType;
					var getMethod = p.GetGetMethod(nonPublic: true);
					var nameConst = Expression.Constant(ReflectionHelper_Shared.PARAM_PREFIX + p.Name);
					Expression propAccess = Expression.Call(pParam, getMethod);

					if (propType == s_StringType)
					{
						statements[i + 1] = Expression.Call(s_AddStringParameterMethod, vParameters, nameConst, propAccess);
					}
					else if (propType == s_DateTimeType)
					{
						statements[i + 1] = Expression.Call(s_AddDateTimeParameterMethod, vParameters, nameConst, propAccess);
					}
					else if (propType == s_NullableDateTimeType)
					{
						statements[i + 1] = Expression.Call(s_AddNullableDateTimeParameterMethod, vParameters, nameConst, propAccess);
					}
					else if (propType == s_DbStringType)
					{
						statements[i + 1] = Expression.Call(s_AddDbStringParameterMethod, vParameters, nameConst, propAccess);
					}
					else if (propType == s_ByteArrayType)
					{
						statements[i + 1] = Expression.Call(s_AddBinaryParameterMethod, vParameters, nameConst, propAccess);
					}
					else if (propType == s_DataTableType)
					{
						statements[i + 1] = Expression.Call(s_AddDataTableParameterMethod, vParameters, nameConst, propAccess);
					}
					else if (propType.IsValueType && !s_IEnumerableType.IsAssignableFrom(propType))
					{
						var nullableUnderlying = Nullable.GetUnderlyingType(propType);
						if (nullableUnderlying == null)
						{
							statements[i + 1] = Expression.Call(
								s_AddValueTypeParameterMethod,
								vParameters,
								nameConst,
								Expression.Convert(propAccess, s_ObjectType));
						}
						else if (nullableUnderlying != s_DbStringType)
						{
							var dbTypeConst = Expression.Constant(ResolveDbType(propType));
							statements[i + 1] = Expression.Call(
								s_AddNullableValueTypeParameterMethod,
								vParameters,
								nameConst,
								Expression.Convert(propAccess, s_ObjectType),
								dbTypeConst);
						}
						else
						{
							statements[i + 1] = Expression.Call(
								s_ProcessParameterMethod,
								pCommand,
								vParameters,
								nameConst,
								Expression.Convert(propAccess, s_ObjectType),
								Expression.Constant(propType));
						}
					}
					else
					{
						Expression boxedValue = (propType == s_ObjectType) ? propAccess : Expression.Convert(propAccess, s_ObjectType);
						statements[i + 1] = Expression.Call(
							s_ProcessParameterMethod,
							pCommand,
							vParameters,
							nameConst,
							boxedValue,
							Expression.Constant(propType));
					}
				}//for

				var body = Expression.Block(new[] { vParameters }, statements);
				return Expression.Lambda<Action<SqlCommand, TParamType>>(body, pCommand, pParam).Compile();
			}// CreateBinder()
		}// class ParameterBinder<TParamType>
		#endregion

		#region internal constants
		internal const string CTX_PARAMETER_NAME = "@@ctx";
		internal const string CT_PARAMETER_NAME = "@@ct";
		internal const string CI_PARAMETER_NAME = "@@ci";

		internal const string CMD_HEADER_START = "set nocount,xact_abort on;";
		internal const string CMD_HEADER_START_QUERYBATCH = "set xact_abort on;";

		// 112 is [MAX_CONTEXT_INFO_LENGTH minus size_of_ctx_guid, 128-16]
		internal const string CMD_HEADER_REST = "set " + CI_PARAMETER_NAME + "=" + CTX_PARAMETER_NAME + "+cast(right(" + CT_PARAMETER_NAME + ",112)as binary(112));set context_info " + CI_PARAMETER_NAME + ";\n";

		internal const string CMD_HEADER = CMD_HEADER_START + CMD_HEADER_REST;
		internal const string CMD_HEADER_QUERYBATCH = CMD_HEADER_START_QUERYBATCH + CMD_HEADER_REST;
		internal const string CMD_FOOTER = ";\nset context_info 0";

		internal const int MAX_UNICODE_STRING_LENGTH = 4000;
		internal const int MAX_ANSI_STRING_LENGTH = MAX_UNICODE_STRING_LENGTH * 2;
		internal const int MAX_CONTEXT_INFO_LENGTH = 128;
		#endregion

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		internal static void SetupMetaParameters(this SqlCommand command, byte[] callerIdentity, string callerMemberName, string callerFilePath, int callerLineNumber)
		{
			var parametersCollection = command.Parameters;

			// CONTEXT parameter
			parametersCollection.Add(new SqlParameter(CTX_PARAMETER_NAME, SqlDbType.Binary, 16)
			{
				Value = callerIdentity
			});

			// CODETRACE parameter
			parametersCollection.Add(new SqlParameter(CT_PARAMETER_NAME, SqlDbType.VarChar, MAX_ANSI_STRING_LENGTH)
			{
				Value = MakeCodeTraceString(callerMemberName, callerFilePath, callerLineNumber)
			});

			// CONTEXT_INFO parameter
			parametersCollection.Add(new SqlParameter(CI_PARAMETER_NAME, SqlDbType.VarBinary, MAX_CONTEXT_INFO_LENGTH)
			{
				Value = Util.ZeroLengthArray<byte>.Value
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
			command.CommandText = sql;

			if (param != null)
			{
				SetupParameters<TParamType>(command, param);
			}

			if (!sqlTextOnly)
			{
				SetupMetaParameters(command, callerIdentity, callerMemberName, callerFilePath, callerLineNumber);
				command.CommandText = string.Concat(CMD_HEADER, command.CommandText, CMD_FOOTER);
			}

			if (commandTimeout.HasValue)
			{
				command.CommandTimeout = commandTimeout.GetValueOrDefault();
			}
		}// Setup<TParamType>()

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

		static readonly Dictionary<Type, DbType> typeMap = new Dictionary<Type, DbType>(38, Util.FastTypeComparer.Instance)
		{
			{ typeof(byte), DbType.Byte },
			{ typeof(sbyte), DbType.SByte },
			{ typeof(short), DbType.Int16 },
			{ typeof(ushort), DbType.UInt16 },
			{ typeof(int), DbType.Int32 },
			{ typeof(uint), DbType.UInt32 },
			{ typeof(long), DbType.Int64 },
			{ typeof(ulong), DbType.UInt64 },
			{ typeof(float), DbType.Single },
			{ typeof(double), DbType.Double },
			{ typeof(decimal), DbType.Decimal },
			{ typeof(bool), DbType.Boolean },
			{ typeof(string), DbType.String },
			{ typeof(char), DbType.StringFixedLength },
			{ typeof(Guid), DbType.Guid },
			{ typeof(DateTime), DbType.DateTime2 },
			{ typeof(DateTimeOffset), DbType.DateTimeOffset },
			{ typeof(TimeSpan), DbType.Time },
			{ typeof(byte[]), DbType.Binary },
			{ typeof(byte?), DbType.Byte },
			{ typeof(sbyte?), DbType.SByte },
			{ typeof(short?), DbType.Int16 },
			{ typeof(ushort?), DbType.UInt16 },
			{ typeof(int?), DbType.Int32 },
			{ typeof(uint?), DbType.UInt32 },
			{ typeof(long?), DbType.Int64 },
			{ typeof(ulong?), DbType.UInt64 },
			{ typeof(float?), DbType.Single },
			{ typeof(double?), DbType.Double },
			{ typeof(decimal?), DbType.Decimal },
			{ typeof(bool?), DbType.Boolean },
			{ typeof(char?), DbType.StringFixedLength },
			{ typeof(Guid?), DbType.Guid },
			{ typeof(DateTime?), DbType.DateTime2 },
			{ typeof(DateTimeOffset?), DbType.DateTimeOffset },
			{ typeof(TimeSpan?), DbType.Time },
			{ typeof(object), DbType.Object }
		};// typeMap
	}//class CommandExtensions
}//ns