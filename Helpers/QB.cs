using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Numerics;
using System.Reflection;
using System.Reflection.Emit;
using System.Runtime.CompilerServices;
using System.Text;

namespace SecurityDriven.TinyORM.Helpers
{
	using Utils;

	/// <summary>QueryBuilder.</summary>
	public static class QB
	{
		const int AVERAGE_PROPERTY_LENGTH = 14 + 2; // assumed average property length, plus 2 characters for "@" and ("," or "=").
		const int MAX_SQL_IDENTIFIER_LENGTH = 128;
		const string PARAM_KEY_PREFIX = "@#";
		const string DEFAULT_WHERE_ID_SQL = "[Id]=@w@Id";
		const string DEFAULT_WHERE_ID_PARAM = "@w@Id";
		const string DEFAULT_MERGE_ON_SQL = "S.Id=T.Id"; // "S" is source; "T" is target

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static string AsSqlName<T>(this T obj) => TypeSqlName<T>.Value;

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static string AsSqlName(this string str)
		{
			ArgumentNullException.ThrowIfNull(str);
			return !str.Contains(']')
				? string.Concat("[", str, "]")
				: string.Concat("[", str.Replace("]", "]]"), "]");
		}// AsSqlName()

		#region Insert<T>()
		public static QueryInfo Insert<T>(T obj, Predicate<string> excludedProperties = null, string tableName = null) where T : class
		{
			ArgumentNullException.ThrowIfNull(obj);

			int propCount = QBPlan<T>.PropertyCount;
			if (propCount == 0) ThrowNoPropertiesException(typeof(T));

			bool isDefaultTableName = string.IsNullOrEmpty(tableName);

			if (excludedProperties == null)
			{
				string sql = isDefaultTableName
					? QBPlan<T>.DefaultInsertSql
					: string.Concat("INSERT ", tableName, QBPlan<T>.InsertAllSuffixSql);

				return QueryInfo.Create(sql: sql, parameterMap: QBPlan<T>.BuildAllParams(obj, 0));
			}

			return InsertFiltered(obj, excludedProperties, isDefaultTableName ? TypeSqlName<T>.Value : tableName);
		}// Insert<T>()

		[MethodImpl(MethodImplOptions.NoInlining)]
		static QueryInfo InsertFiltered<T>(T obj, Predicate<string> excludedProperties, string tableName) where T : class
		{
			var props = QBPropertyPlan<T>.Properties;
			int propCount = props.Length;
			var dictNew = new Dictionary<string, (object, Type)>(propCount, StringComparer.Ordinal);

			ulong includedMask = 0;
			bool[] includedFlags = propCount > 64 ? new bool[propCount] : null;
			int includedCount = 0;

			var sb = StringBuilderCache.Acquire(AVERAGE_PROPERTY_LENGTH * propCount * 2 + tableName.Length + 25)
				.Append("INSERT ").Append(tableName).Append(" (");

			for (int i = 0; i < propCount; ++i)
			{
				ref readonly var prop = ref props[i];
				if (excludedProperties(prop.Name)) continue;

				if (includedFlags == null) includedMask |= (1UL << i);
				else includedFlags[i] = true;

				if (includedCount++ != 0) sb.Append(',');
				sb.Append(prop.BracketedName);
				dictNew.Add(prop.ParamName, (prop.Getter(obj), prop.PropertyType));
			}//for

			if (includedCount == 0)
			{
				StringBuilderCache.Release(sb);
				ThrowAllPropertiesExcludedException(nameof(excludedProperties));
			}

			sb.Append(") VALUES (");
			AppendMaskedParamNames(sb, props, includedMask, includedFlags);
			sb.Append(')');

			return QueryInfo.Create(sql: StringBuilderCache.GetStringAndRelease(sb), parameterMap: dictNew);
		}// InsertFiltered<T>()
		#endregion

		#region Update<T, TParamType>()
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static QueryInfo Update<T>(
			T obj,
			string whereSql = null,
			Predicate<string> includedProperties = null,
			string tableName = null,
			Dictionary<string, (object, Type)> dict = null
		) where T : class
		{
			return Update<T, string>(obj: obj, whereSql: whereSql, whereParam: null, includedProperties: includedProperties, tableName: tableName, dict: dict);
		}// Update<T>()

		public static QueryInfo Update<T, TParamType>(
			T obj,
			string whereSql = null,
			TParamType whereParam = null,
			Predicate<string> includedProperties = null,
			string tableName = null,
			Dictionary<string, (object, Type)> dict = null
		) where T : class where TParamType : class
		{
			bool isDefaultTableName = string.IsNullOrEmpty(tableName);

			if (dict != null)
			{
				return UpdateFromDictionary<T, TParamType>(whereSql, whereParam, includedProperties, isDefaultTableName ? TypeSqlName<T>.Value : tableName, dict);
			}

			ArgumentNullException.ThrowIfNull(obj);

			int propCount = QBPlan<T>.PropertyCount;
			if (propCount == 0) ThrowNoPropertiesException(typeof(T));

			bool useDefaultWhere = string.IsNullOrEmpty(whereSql);
			if (useDefaultWhere && !QBPlan<T>.HasIdProperty)
			{
				ThrowMissingIdPropertyException();
			}

			if (includedProperties == null)
			{
				int extraParamCount = useDefaultWhere ? 1 : GetWhereParamCount(whereParam);
				var paramDict = QBPlan<T>.BuildAllParams(obj, extraParamCount);

				string sql;
				if (useDefaultWhere)
				{
					paramDict.Add(DEFAULT_WHERE_ID_PARAM, paramDict[QBPlan<T>.IdParamName]);
					sql = isDefaultTableName
						? QBPlan<T>.DefaultUpdateByIdSql
						: string.Concat("UPDATE ", tableName, QBPlan<T>.UpdateAllSetByIdSuffixSql);
				}
				else
				{
					if (whereParam != null) AddWhereParameters(paramDict, whereParam);
					sql = isDefaultTableName
						? string.Concat(QBPlan<T>.DefaultUpdateRawSql, " WHERE ", whereSql)
						: $"UPDATE {tableName}{QBPlan<T>.UpdateAllSetSuffixSql} WHERE {whereSql}";
				}

				return QueryInfo.Create(sql: sql, parameterMap: paramDict);
			}

			return UpdateFiltered(obj, whereSql, whereParam, includedProperties, isDefaultTableName ? TypeSqlName<T>.Value : tableName, useDefaultWhere);
		}// Update<T, TParamType>()

		[MethodImpl(MethodImplOptions.NoInlining)]
		static QueryInfo UpdateFiltered<T, TParamType>(
			T obj,
			string whereSql,
			TParamType whereParam,
			Predicate<string> includedProperties,
			string tableName,
			bool useDefaultWhere
		) where T : class where TParamType : class
		{
			var props = QBPropertyPlan<T>.Properties;
			int propCount = props.Length;
			int idIndex = QBPropertyPlan<T>.IdPropertyIndex;
			int extraParamCount = useDefaultWhere ? 1 : GetWhereParamCount(whereParam);

			var paramDict = new Dictionary<string, (object, Type)>(propCount + extraParamCount, StringComparer.Ordinal);
			var sb = StringBuilderCache.Acquire(AVERAGE_PROPERTY_LENGTH * propCount * 2 + tableName.Length + 32)
				.Append("UPDATE ").Append(tableName).Append(" SET ");

			int includedCount = 0;
			bool capturedId = false;
			(object, Type) idValueTuple = default;

			for (int i = 0; i < propCount; ++i)
			{
				ref readonly var prop = ref props[i];
				if (!includedProperties(prop.Name)) continue;

				if (includedCount++ != 0) sb.Append(',');
				sb.Append(prop.SetAssignment);

				var valueTuple = (prop.Getter(obj), prop.PropertyType);
				paramDict.Add(prop.ParamName, valueTuple);

				if (i == idIndex)
				{
					idValueTuple = valueTuple;
					capturedId = true;
				}
			}//for

			if (includedCount == 0)
			{
				StringBuilderCache.Release(sb);
				ThrowNoIncludedPropertiesException(nameof(includedProperties));
			}

			sb.Append(" WHERE ");
			if (useDefaultWhere)
			{
				if (!capturedId)
				{
					ref readonly var idProp = ref props[idIndex];
					idValueTuple = (idProp.Getter(obj), idProp.PropertyType);
				}
				sb.Append(DEFAULT_WHERE_ID_SQL);
				paramDict.Add(DEFAULT_WHERE_ID_PARAM, idValueTuple);
			}
			else
			{
				sb.Append(whereSql);
				if (whereParam != null) AddWhereParameters(paramDict, whereParam);
			}

			return QueryInfo.Create(sql: StringBuilderCache.GetStringAndRelease(sb), parameterMap: paramDict);
		}// UpdateFiltered<T, TParamType>()

		[MethodImpl(MethodImplOptions.NoInlining)]
		static QueryInfo UpdateFromDictionary<T, TParamType>(
			string whereSql,
			TParamType whereParam,
			Predicate<string> includedProperties,
			string tableName,
			Dictionary<string, (object, Type)> dict
		) where T : class where TParamType : class
		{
			bool useDefaultWhere = string.IsNullOrEmpty(whereSql);
			(object, Type) idValue = default;
			if (useDefaultWhere && !dict.TryGetValue("Id", out idValue))
			{
				ThrowMissingIdPropertyException();
			}

			int dictCount = dict.Count;
			if (dictCount == 0)
			{
				ThrowNoIncludedPropertiesException(nameof(includedProperties));
			}

			int extraParamCount = useDefaultWhere ? 1 : GetWhereParamCount(whereParam);
			var dictNew = new Dictionary<string, (object, Type)>(dictCount + extraParamCount, StringComparer.Ordinal);
			var sb = StringBuilderCache.Acquire(AVERAGE_PROPERTY_LENGTH * dictCount * 2 + tableName.Length + 32)
				.Append("UPDATE ").Append(tableName).Append(" SET ");

			int i = 0;
			int fallbackParamIndex = 0;
			foreach (var kvp in dict)
			{
				string currentKey = kvp.Key;
				if (includedProperties != null && !includedProperties(currentKey)) continue;

				if (string.IsNullOrEmpty(currentKey))
				{
					StringBuilderCache.Release(sb);
					ThrowEmptyColumnNameException();
				}

				if (i++ != 0) sb.Append(',');
				string paramName = GetDictionaryParamName(currentKey, dict, dictNew, ref fallbackParamIndex);
				AppendBracketedIdentifier(sb, currentKey);
				sb.Append('=').Append(paramName);
				dictNew.Add(paramName, kvp.Value);
			}//foreach

			if (i == 0)
			{
				StringBuilderCache.Release(sb);
				ThrowNoIncludedPropertiesException(nameof(includedProperties));
			}

			sb.Append(" WHERE ");
			if (useDefaultWhere)
			{
				sb.Append(DEFAULT_WHERE_ID_SQL);
				dictNew.Add(DEFAULT_WHERE_ID_PARAM, idValue);
			}
			else
			{
				sb.Append(whereSql);
				if (whereParam != null) AddWhereParameters(dictNew, whereParam);
			}

			return QueryInfo.Create(sql: StringBuilderCache.GetStringAndRelease(sb), parameterMap: dictNew);
		}// UpdateFromDictionary<T, TParamType>()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static void AppendBracketedIdentifier(StringBuilder sb, string identifier)
		{
			sb.Append('[');
			int bracketIdx = identifier.IndexOf(']');
			if (bracketIdx < 0)
			{
				sb.Append(identifier);
			}
			else
			{
				AppendEscapedBracketContent(sb, identifier, bracketIdx);
			}
			sb.Append(']');
		}// AppendBracketedIdentifier()

		[MethodImpl(MethodImplOptions.NoInlining)]
		static void AppendEscapedBracketContent(StringBuilder sb, string identifier, int firstBracketIdx)
		{
			ReadOnlySpan<char> span = identifier.AsSpan();
			int start = 0;
			int idx = firstBracketIdx;
			while (true)
			{
				sb.Append(span.Slice(start, idx - start + 1)).Append(']');
				start = idx + 1;
				if (start >= span.Length) break;
				int next = span.Slice(start).IndexOf(']');
				if (next < 0)
				{
					sb.Append(span.Slice(start));
					break;
				}
				idx = start + next;
			}//while
		}// AppendEscapedBracketContent()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static string GetDictionaryParamName(
			string currentKey,
			Dictionary<string, (object, Type)> sourceDict,
			Dictionary<string, (object, Type)> targetDict,
			ref int fallbackParamIndex)
		{
			if (IsValidSqlParameterSuffix(currentKey))
			{
				return PARAM_KEY_PREFIX + currentKey;
			}

			return GetFallbackDictionaryParamName(sourceDict, targetDict, ref fallbackParamIndex);
		}// GetDictionaryParamName()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static bool IsValidSqlParameterSuffix(string key)
		{
			if (key.Length > MAX_SQL_IDENTIFIER_LENGTH - PARAM_KEY_PREFIX.Length) return false;
			for (int i = 0; i < key.Length; ++i)
			{
				char c = key[i];
				if (!(char.IsAsciiLetterOrDigit(c) || c == '_' || c == '$' || c == '#' || c == '@' || (c > 127 && char.IsLetterOrDigit(c))))
				{
					return false;
				}
			}//for
			return true;
		}// IsValidSqlParameterSuffix()

		[MethodImpl(MethodImplOptions.NoInlining)]
		static string GetFallbackDictionaryParamName(
			Dictionary<string, (object, Type)> sourceDict,
			Dictionary<string, (object, Type)> targetDict,
			ref int fallbackParamIndex)
		{
			for (; ; )
			{
				string suffix = string.Concat("__p", Util.IntToString(fallbackParamIndex++));
				string paramName = PARAM_KEY_PREFIX + suffix;
				if (!ContainsKeyIgnoreCase(sourceDict, suffix) && !targetDict.ContainsKey(paramName))
				{
					return paramName;
				}
			}//for
		}// GetFallbackDictionaryParamName()

		static bool ContainsKeyIgnoreCase(Dictionary<string, (object, Type)> dict, string candidate)
		{
			if (dict.ContainsKey(candidate)) return true;
			if (object.ReferenceEquals(dict.Comparer, StringComparer.OrdinalIgnoreCase)) return false;

			foreach (string key in dict.Keys)
			{
				if (string.Equals(key, candidate, StringComparison.OrdinalIgnoreCase)) return true;
			}//foreach
			return false;
		}// ContainsKeyIgnoreCase()
		#endregion

		#region Delete<TParamType>()
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static QueryInfo Delete(string tableName = null, string whereSql = null)
		{
			if (string.IsNullOrEmpty(tableName)) ThrowArgumentNullException(nameof(tableName));
			if (string.IsNullOrEmpty(whereSql)) ThrowArgumentNullException(nameof(whereSql));

			return QueryInfo.Create(sql: string.Concat("DELETE FROM ", tableName, " WHERE ", whereSql));
		}// Delete()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static QueryInfo Delete<TParamType>(string tableName = null, string whereSql = null, TParamType whereParam = null) where TParamType : class
		{
			if (string.IsNullOrEmpty(tableName)) ThrowArgumentNullException(nameof(tableName));
			if (string.IsNullOrEmpty(whereSql)) ThrowArgumentNullException(nameof(whereSql));

			return QueryInfo.Create(sql: string.Concat("DELETE FROM ", tableName, " WHERE ", whereSql), param: whereParam);
		}// Delete<TParamType>()
		#endregion

		#region Upsert<T>()
		public static QueryInfo Upsert<T>(
			T obj,
			string tableName = null,
			Predicate<string> excludedInsertProperties = null,
			Predicate<string> includedUpdateProperties = null,
			string mergeOnSql = null
		) where T : class
		{
			ArgumentNullException.ThrowIfNull(obj);

			int propCount = QBPlan<T>.PropertyCount;
			if (propCount == 0) ThrowNoPropertiesException(typeof(T));

			var dictParams = QBPlan<T>.BuildAllParams(obj, 0);
			bool isDefaultTableName = string.IsNullOrEmpty(tableName);
			bool isDefaultMergeOn = string.IsNullOrEmpty(mergeOnSql);

			if (excludedInsertProperties == null && includedUpdateProperties == null)
			{
				string sql;
				if (isDefaultTableName && isDefaultMergeOn)
				{
					sql = QBPlan<T>.DefaultUpsertSql;
				}
				else
				{
					string effectiveTableName = isDefaultTableName ? TypeSqlName<T>.Value : tableName;
					string effectiveMergeOn = isDefaultMergeOn ? DEFAULT_MERGE_ON_SQL : mergeOnSql;
					sql = $"MERGE {effectiveTableName}{QBPlan<T>.UpsertUsingSql}{effectiveMergeOn}{QBPlan<T>.UpsertAllSuffixSql}";
				}

				return QueryInfo.Create(sql: sql, parameterMap: dictParams);
			}

			return UpsertFiltered<T>(
				dictParams,
				isDefaultTableName ? TypeSqlName<T>.Value : tableName,
				excludedInsertProperties,
				includedUpdateProperties,
				isDefaultMergeOn ? DEFAULT_MERGE_ON_SQL : mergeOnSql);
		}// Upsert<T>()

		[MethodImpl(MethodImplOptions.NoInlining)]
		static QueryInfo UpsertFiltered<T>(
			Dictionary<string, (object, Type)> dictParams,
			string tableName,
			Predicate<string> excludedInsertProperties,
			Predicate<string> includedUpdateProperties,
			string mergeOnSql
		) where T : class
		{
			var props = QBPropertyPlan<T>.Properties;
			int propCount = props.Length;

			ulong insertMask = 0;
			ulong updateMask = 0;
			bool[] insertFlags = (excludedInsertProperties != null && propCount > 64) ? new bool[propCount] : null;
			bool[] updateFlags = (includedUpdateProperties != null && propCount > 64) ? new bool[propCount] : null;
			int insertColumnCount = 0;
			int updateColumnCount = 0;

			if (excludedInsertProperties != null && includedUpdateProperties != null)
			{
				for (int i = 0; i < propCount; ++i)
				{
					string name = props[i].Name;
					if (!excludedInsertProperties(name))
					{
						if (insertFlags == null) insertMask |= (1UL << i);
						else insertFlags[i] = true;
						++insertColumnCount;
					}
					if (includedUpdateProperties(name))
					{
						if (updateFlags == null) updateMask |= (1UL << i);
						else updateFlags[i] = true;
						++updateColumnCount;
					}
				}//for
			}
			else if (excludedInsertProperties != null)
			{
				updateColumnCount = propCount;
				for (int i = 0; i < propCount; ++i)
				{
					if (!excludedInsertProperties(props[i].Name))
					{
						if (insertFlags == null) insertMask |= (1UL << i);
						else insertFlags[i] = true;
						++insertColumnCount;
					}
				}//for
			}
			else
			{
				for (int i = 0; i < propCount; ++i)
				{
					if (includedUpdateProperties(props[i].Name))
					{
						if (updateFlags == null) updateMask |= (1UL << i);
						else updateFlags[i] = true;
						++updateColumnCount;
					}
				}//for
			}

			if (excludedInsertProperties != null && insertColumnCount == 0)
			{
				ThrowAllPropertiesExcludedException(nameof(excludedInsertProperties));
			}

			int estimatedLength = tableName.Length + QBPlan<T>.UpsertUsingSql.Length + mergeOnSql.Length + AVERAGE_PROPERTY_LENGTH * propCount * 4 + 128;
			var sb = StringBuilderCache.Acquire(estimatedLength)
				.Append("MERGE ")
				.Append(tableName)
				.Append(QBPlan<T>.UpsertUsingSql)
				.Append(mergeOnSql)
				.Append("\nWHEN NOT MATCHED THEN\n\tINSERT (");

			if (excludedInsertProperties == null)
			{
				sb.Append(QBPlan<T>.AllColumnsCsv)
					.Append(") VALUES (")
					.Append(QBPlan<T>.AllParamsCsv);
			}
			else
			{
				AppendMaskedBracketedNames(sb, props, insertMask, insertFlags);
				sb.Append(") VALUES (");
				AppendMaskedParamNames(sb, props, insertMask, insertFlags);
			}

			if (updateColumnCount > 0)
			{
				sb.Append(")\nWHEN MATCHED THEN\n\tUPDATE SET ");
				if (includedUpdateProperties == null)
				{
					sb.Append(QBPlan<T>.AllSetAssignmentsCsv);
				}
				else
				{
					AppendMaskedSetAssignments(sb, props, updateMask, updateFlags);
				}
				sb.Append(";\n");
			}
			else
			{
				sb.Append(");\n");
			}

			return QueryInfo.Create(sql: StringBuilderCache.GetStringAndRelease(sb), parameterMap: dictParams);
		}// UpsertFiltered<T>()

		static void AppendMaskedBracketedNames<T>(StringBuilder sb, QBProperty<T>[] props, ulong mask, bool[] flags) where T : class
		{
			if (flags == null)
			{
				int idx = BitOperations.TrailingZeroCount(mask);
				sb.Append(props[idx].BracketedName);
				mask &= mask - 1;
				while (mask != 0)
				{
					idx = BitOperations.TrailingZeroCount(mask);
					sb.Append(',').Append(props[idx].BracketedName);
					mask &= mask - 1;
				}//while
				return;
			}

			bool first = true;
			for (int i = 0; i < props.Length; ++i)
			{
				if (!flags[i]) continue;
				if (!first) sb.Append(',');
				first = false;
				sb.Append(props[i].BracketedName);
			}//for
		}// AppendMaskedBracketedNames<T>()

		static void AppendMaskedParamNames<T>(StringBuilder sb, QBProperty<T>[] props, ulong mask, bool[] flags) where T : class
		{
			if (flags == null)
			{
				int idx = BitOperations.TrailingZeroCount(mask);
				sb.Append(props[idx].ParamName);
				mask &= mask - 1;
				while (mask != 0)
				{
					idx = BitOperations.TrailingZeroCount(mask);
					sb.Append(',').Append(props[idx].ParamName);
					mask &= mask - 1;
				}//while
				return;
			}

			bool first = true;
			for (int i = 0; i < props.Length; ++i)
			{
				if (!flags[i]) continue;
				if (!first) sb.Append(',');
				first = false;
				sb.Append(props[i].ParamName);
			}//for
		}// AppendMaskedParamNames<T>()

		static void AppendMaskedSetAssignments<T>(StringBuilder sb, QBProperty<T>[] props, ulong mask, bool[] flags) where T : class
		{
			if (flags == null)
			{
				int idx = BitOperations.TrailingZeroCount(mask);
				sb.Append(props[idx].SetAssignment);
				mask &= mask - 1;
				while (mask != 0)
				{
					idx = BitOperations.TrailingZeroCount(mask);
					sb.Append(',').Append(props[idx].SetAssignment);
					mask &= mask - 1;
				}//while
				return;
			}

			bool first = true;
			for (int i = 0; i < props.Length; ++i)
			{
				if (!flags[i]) continue;
				if (!first) sb.Append(',');
				first = false;
				sb.Append(props[i].SetAssignment);
			}//for
		}// AppendMaskedSetAssignments<T>()
		#endregion

		#region WhereParam helpers
		sealed class RuntimeWhereParamPlan
		{
			public readonly Type RuntimeType;
			public readonly int Count;
			public readonly Action<Dictionary<string, (object, Type)>, object> AddTo;

			public RuntimeWhereParamPlan(Type runtimeType)
			{
				this.RuntimeType = runtimeType;
				var props = ReflectionHelper_Shared.GetDistinctProperties(runtimeType, forSetter: false);
				this.Count = props.Length;
				this.AddTo = props.Length == 0
					? static (_, _) => { }
				: EmitAddWhereParameters<object>(runtimeType, props, castArg1FromObject: true);
			}//ctor
		}// class RuntimeWhereParamPlan

		static readonly ConcurrentDictionary<Type, RuntimeWhereParamPlan> s_runtimeWhereParamPlans = new(Util.FastTypeComparer.Instance);
		static readonly Func<Type, RuntimeWhereParamPlan> s_createRuntimeWhereParamPlan = static t => new RuntimeWhereParamPlan(t);

		[ThreadStatic] static RuntimeWhereParamPlan t_lastRuntimeWhereParamPlan;

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static RuntimeWhereParamPlan GetRuntimeWhereParamPlan(Type runtimeType)
		{
			var last = t_lastRuntimeWhereParamPlan;
			if (last != null && object.ReferenceEquals(last.RuntimeType, runtimeType))
			{
				return last;
			}

			return GetRuntimeWhereParamPlanSlow(runtimeType);
		}// GetRuntimeWhereParamPlan()

		[MethodImpl(MethodImplOptions.NoInlining)]
		static RuntimeWhereParamPlan GetRuntimeWhereParamPlanSlow(Type runtimeType)
		{
			if (!s_runtimeWhereParamPlans.TryGetValue(runtimeType, out var plan))
			{
				plan = s_runtimeWhereParamPlans.GetOrAdd(runtimeType, s_createRuntimeWhereParamPlan);
			}

			t_lastRuntimeWhereParamPlan = plan;
			return plan;
		}// GetRuntimeWhereParamPlanSlow()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static int GetWhereParamCount<TParamType>(TParamType whereParam) where TParamType : class
		{
			if (whereParam == null) return 0;
			if (whereParam is Dictionary<string, (object, Type)> dict) return dict.Count;
			if (typeof(TParamType) != typeof(object) && whereParam.GetType() == typeof(TParamType))
			{
				return WhereParamPlan<TParamType>.Count;
			}
			return GetRuntimeWhereParamPlan(whereParam.GetType()).Count;
		}// GetWhereParamCount<TParamType>()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static void AddWhereParameters<TParamType>(Dictionary<string, (object, Type)> target, TParamType whereParam) where TParamType : class
		{
			if (whereParam is Dictionary<string, (object, Type)> whereDict)
			{
				AddDictionaryWhereParameters(target, whereDict);
				return;
			}

			if (typeof(TParamType) != typeof(object) && whereParam.GetType() == typeof(TParamType))
			{
				WhereParamPlan<TParamType>.AddTo(target, whereParam);
				return;
			}

			GetRuntimeWhereParamPlan(whereParam.GetType()).AddTo(target, whereParam);
		}// AddWhereParameters<TParamType>()

		[MethodImpl(MethodImplOptions.NoInlining)]
		static void AddDictionaryWhereParameters(Dictionary<string, (object, Type)> target, Dictionary<string, (object, Type)> whereDict)
		{
			foreach (var kvp in whereDict)
			{
				target.Add(kvp.Key, kvp.Value);
			}//foreach
		}// AddDictionaryWhereParameters()

		static Action<Dictionary<string, (object, Type)>, TObj> EmitAddWhereParameters<TObj>(
			Type runtimeType,
			PropertyInfo[] props,
			bool castArg1FromObject) where TObj : class
		{
			var dm = new DynamicMethod(
				name: "TinyORM_QBWhere_" + runtimeType.Name,
				returnType: typeof(void),
				parameterTypes: [ILGen.ParamDictType, typeof(TObj)],
				m: typeof(QB).Module,
				skipVisibility: true);

			var il = dm.GetILGenerator();
			bool isValueType = runtimeType.IsValueType;

			if (castArg1FromObject)
			{
				il.DeclareLocal(runtimeType); // local 0
				il.Emit(OpCodes.Ldarg_1);
				il.Emit(isValueType ? OpCodes.Unbox_Any : OpCodes.Castclass, runtimeType);
				il.Emit(OpCodes.Stloc_0);
			}

			for (int i = 0; i < props.Length; ++i)
			{
				var p = props[i];
				var getMethod = p.GetGetMethod(nonPublic: true);
				string key = ReflectionHelper_Shared.PARAM_PREFIX + p.Name;

				il.Emit(OpCodes.Ldarg_0);
				il.Emit(OpCodes.Ldstr, key);
				if (castArg1FromObject)
				{
					if (isValueType) il.Emit(OpCodes.Ldloca_S, (byte)0);
					else il.Emit(OpCodes.Ldloc_0);
				}
				else
				{
					il.Emit(OpCodes.Ldarg_1);
				}
				ILGen.EmitInstanceCall(il, getMethod, targetKnownNonNull: true);
				if (p.PropertyType.IsValueType) il.Emit(OpCodes.Box, p.PropertyType);
				il.Emit(OpCodes.Ldtoken, p.PropertyType);
				il.Emit(OpCodes.Call, ILGen.GetTypeFromHandleMethod);
				il.Emit(OpCodes.Newobj, ILGen.ValueTupleObjectTypeCtor);
				ILGen.EmitInstanceCall(il, ILGen.ParamDictAddMethod, targetKnownNonNull: true);
			}//for

			il.Emit(OpCodes.Ret);
			return dm.CreateDelegate<Action<Dictionary<string, (object, Type)>, TObj>>();
		}// EmitAddWhereParameters<TObj>()
		#endregion

		#region Throw helpers
		[DoesNotReturn]
		[MethodImpl(MethodImplOptions.NoInlining)]
		static void ThrowArgumentNullException(string paramName) => throw new ArgumentNullException(paramName);

		[DoesNotReturn]
		[MethodImpl(MethodImplOptions.NoInlining)]
		static void ThrowMissingIdPropertyException() =>
			throw new ArgumentException(@"""whereSql"" is empty and object does not contain ""Id"" property.");

		[DoesNotReturn]
		[MethodImpl(MethodImplOptions.NoInlining)]
		static void ThrowEmptyColumnNameException() =>
			throw new ArgumentException("Column name in update dictionary cannot be null or empty.", "dict");

		[DoesNotReturn]
		[MethodImpl(MethodImplOptions.NoInlining)]
		static void ThrowNoIncludedPropertiesException(string paramName) =>
			throw new ArgumentException($"{paramName} predicate is false for all property names.", paramName);

		[DoesNotReturn]
		[MethodImpl(MethodImplOptions.NoInlining)]
		static void ThrowAllPropertiesExcludedException(string paramName) =>
			throw new ArgumentException($"{paramName} predicate is true for all property names.", paramName);

		[DoesNotReturn]
		[MethodImpl(MethodImplOptions.NoInlining)]
		static void ThrowNoPropertiesException(Type type) =>
			throw new ArgumentException($"Type [{type}] has no readable properties.");
		#endregion

		#region Per-type caches (TypeSqlName, QBPlan, QBPropertyPlan, WhereParamPlan)
		static class TypeSqlName<T>
		{
			public static readonly string Value = typeof(T).Name.AsSqlName();
		}// class TypeSqlName<T>

		static class WhereParamPlan<TParamType> where TParamType : class
		{
			public static readonly int Count;
			public static readonly Action<Dictionary<string, (object, Type)>, TParamType> AddTo;

			static WhereParamPlan()
			{
				var type = typeof(TParamType);
				var props = ReflectionHelper_Shared.GetDistinctProperties(type, forSetter: false);
				Count = props.Length;
				AddTo = props.Length == 0
					? static (_, _) => { }
				: EmitAddWhereParameters<TParamType>(type, props, castArg1FromObject: false);
			}//cctor
		}// class WhereParamPlan<TParamType>

		readonly struct QBProperty<T> where T : class
		{
			public readonly string Name;
			public readonly string BracketedName;
			public readonly string ParamName;
			public readonly string SetAssignment;
			public readonly Type PropertyType;
			public readonly Func<T, object> Getter;

			public QBProperty(string name, Type propertyType, Func<T, object> getter)
			{
				this.Name = name;
				this.BracketedName = name.AsSqlName();
				this.ParamName = PARAM_KEY_PREFIX + name;
				this.SetAssignment = string.Concat(this.BracketedName, "=", this.ParamName);
				this.PropertyType = propertyType;
				this.Getter = getter;
			}//ctor
		}// struct QBProperty<T>

		static class QBPropertyPlan<T> where T : class
		{
			public static readonly QBProperty<T>[] Properties;
			public static readonly int IdPropertyIndex;

			static QBPropertyPlan()
			{
				var rawGetters = ReflectionHelper_Shared.GetPropertyGetterArray<T>(typeof(T));
				int count = rawGetters.Length;
				int idIndex = -1;

				if (count == 0)
				{
					Properties = Array.Empty<QBProperty<T>>();
					IdPropertyIndex = -1;
					return;
				}

				var result = new QBProperty<T>[count];
				for (int i = 0; i < count; ++i)
				{
					ref readonly var raw = ref rawGetters[i];
					if (idIndex < 0 && string.Equals(raw.Name, "Id", StringComparison.Ordinal))
					{
						idIndex = i;
					}
					result[i] = new QBProperty<T>(raw.Name, raw.PropertyType, raw.Getter);
				}//for

				Properties = result;
				IdPropertyIndex = idIndex;
			}//cctor
		}// class QBPropertyPlan<T>

		static class QBPlan<T> where T : class
		{
			public static readonly int PropertyCount;
			public static readonly bool HasIdProperty;
			public static readonly string IdParamName = PARAM_KEY_PREFIX + "Id";

			public static readonly string AllColumnsCsv;
			public static readonly string AllParamsCsv;
			public static readonly string AllSetAssignmentsCsv;

			public static readonly string InsertAllSuffixSql;
			public static readonly string DefaultInsertSql;

			public static readonly string UpdateAllSetSuffixSql;
			public static readonly string DefaultUpdateRawSql;
			public static readonly string UpdateAllSetByIdSuffixSql;
			public static readonly string DefaultUpdateByIdSql;

			public static readonly string UpsertUsingSql;
			public static readonly string UpsertAllSuffixSql;
			public static readonly string DefaultUpsertSql;

			public static readonly Func<T, int, Dictionary<string, (object, Type)>> BuildAllParams;

			static QBPlan()
			{
				var type = typeof(T);
				var props = ReflectionHelper_Shared.GetDistinctProperties(type, forSetter: false);
				int count = props.Length;
				PropertyCount = count;
				HasIdProperty = false;

				if (count == 0)
				{
					BuildAllParams = static (_, extraCapacity) => new Dictionary<string, (object, Type)>(extraCapacity, StringComparer.Ordinal);
					return;
				}

				var sbCols = new StringBuilder(AVERAGE_PROPERTY_LENGTH * count);
				var sbParams = new StringBuilder(AVERAGE_PROPERTY_LENGTH * count);
				var sbSet = new StringBuilder(AVERAGE_PROPERTY_LENGTH * count * 2);

				var dm = new DynamicMethod(
					name: "TinyORM_QBParams_" + type.Name,
					returnType: ILGen.ParamDictType,
					parameterTypes: [type, typeof(int)],
					m: typeof(QB).Module,
					skipVisibility: true);

				ILGen.EmitObjectToParamDictionary(dm.GetILGenerator(), type, props, PARAM_KEY_PREFIX, castArg0FromObject: false, hasExtraCapacityArg: true);
				BuildAllParams = dm.CreateDelegate<Func<T, int, Dictionary<string, (object, Type)>>>();

				for (int i = 0; i < count; ++i)
				{
					string propName = props[i].Name;
					if (!HasIdProperty && string.Equals(propName, "Id", StringComparison.Ordinal))
					{
						HasIdProperty = true;
					}

					string bracketed = propName.AsSqlName();
					string paramName = PARAM_KEY_PREFIX + propName;

					if (i != 0)
					{
						sbCols.Append(',');
						sbParams.Append(',');
						sbSet.Append(',');
					}
					sbCols.Append(bracketed);
					sbParams.Append(paramName);
					sbSet.Append(bracketed).Append('=').Append(paramName);
				}//for

				string colsCsv = sbCols.ToString();
				string paramsCsv = sbParams.ToString();
				string setCsv = sbSet.ToString();
				string defaultTableName = TypeSqlName<T>.Value;

				AllColumnsCsv = colsCsv;
				AllParamsCsv = paramsCsv;
				AllSetAssignmentsCsv = setCsv;

				InsertAllSuffixSql = $" ({colsCsv}) VALUES ({paramsCsv})";
				DefaultInsertSql = string.Concat("INSERT ", defaultTableName, InsertAllSuffixSql);

				UpdateAllSetSuffixSql = string.Concat(" SET ", setCsv);
				DefaultUpdateRawSql = string.Concat("UPDATE ", defaultTableName, UpdateAllSetSuffixSql);
				UpdateAllSetByIdSuffixSql = string.Concat(UpdateAllSetSuffixSql, " WHERE ", DEFAULT_WHERE_ID_SQL);
				DefaultUpdateByIdSql = string.Concat("UPDATE ", defaultTableName, UpdateAllSetByIdSuffixSql);

				UpsertUsingSql = $" WITH (HOLDLOCK) T\nUSING (SELECT {paramsCsv}) AS S({colsCsv}) ON ";
				UpsertAllSuffixSql = $"\nWHEN NOT MATCHED THEN\n\tINSERT ({colsCsv}) VALUES ({paramsCsv})\nWHEN MATCHED THEN\n\tUPDATE SET {setCsv};\n";
				DefaultUpsertSql = $"MERGE {defaultTableName}{UpsertUsingSql}{DEFAULT_MERGE_ON_SQL}{UpsertAllSuffixSql}";
			}//cctor
		}// class QBPlan<T>
		#endregion
	}// class QB
}//ns