using System;
using System.Collections.Generic;
using System.Linq.Expressions;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text;

namespace SecurityDriven.TinyORM.Helpers
{
	using Utils;

	/// <summary>QueryBuilder.</summary>
	public static class QB
	{
		const int AVERAGE_PROPERTY_LENGTH = 14 + 2; // assumed average property length, plus 2 characters for "@" and ("," or "=").
		const string PARAM_KEY_PREFIX = "@#";
		const string DEFAULT_WHERE_ID_SQL = "[Id]=@w@Id";
		const string DEFAULT_WHERE_ID_PARAM = "@w@Id";
		const string DEFAULT_MERGE_ON_SQL = "S.Id=T.Id"; // "S" is source; "T" is target

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static string AsSqlName<T>(this T obj) => TypeSqlName<T>.Value;

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static string AsSqlName(this string str)
		{
			if (str == null) ThrowArgumentNullException(nameof(str));
			return str.IndexOf(']') < 0
				? string.Concat("[", str, "]")
				: string.Concat("[", str.Replace("]", "]]"), "]");
		}// AsSqlName()

		#region Insert<T>()
		public static QueryInfo Insert<T>(T obj, Predicate<string> excludedProperties = null, string tableName = null) where T : class
		{
			if (obj == null) ThrowArgumentNullException(nameof(obj));

			int propCount = QBPlan<T>.PropertyCount;
			if (propCount == 0) ThrowNoPropertiesException(typeof(T));

			if (excludedProperties == null)
			{
				string sql = (tableName == null)
					? QBPlan<T>.DefaultInsertSql
					: string.Concat("INSERT ", tableName, QBPlan<T>.InsertAllSuffixSql);

				return QueryInfo.Create(sql: sql, parameterMap: QBPlan<T>.BuildAllParams(obj, 0));
			}

			return InsertFiltered(obj, excludedProperties, tableName ?? TypeSqlName<T>.Value);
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
			bool first = true;
			for (int i = 0; i < propCount; ++i)
			{
				bool included = (includedFlags == null) ? ((includedMask & (1UL << i)) != 0) : includedFlags[i];
				if (!included) continue;

				if (!first) sb.Append(',');
				first = false;
				sb.Append(props[i].ParamName);
			}//for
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
			if (dict != null)
			{
				return UpdateFromDictionary<T, TParamType>(whereSql, whereParam, includedProperties, tableName ?? TypeSqlName<T>.Value, dict);
			}

			if (obj == null) ThrowArgumentNullException(nameof(obj));

			int propCount = QBPlan<T>.PropertyCount;
			if (propCount == 0) ThrowNoIncludedPropertiesException(nameof(includedProperties));

			bool useDefaultWhere = string.IsNullOrEmpty(whereSql);
			if (useDefaultWhere && QBPlan<T>.IdPropertyIndex < 0)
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
					sql = (tableName == null)
						? QBPlan<T>.DefaultUpdateByIdSql
						: string.Concat("UPDATE ", tableName, QBPlan<T>.UpdateAllSetByIdSuffixSql);
				}
				else
				{
					if (whereParam != null) AddWhereParameters(paramDict, whereParam);
					sql = (tableName == null)
						? string.Concat(QBPlan<T>.DefaultUpdateRawSql, " WHERE ", whereSql)
						: string.Concat("UPDATE ", tableName, QBPlan<T>.UpdateAllSetSuffixSql, " WHERE ", whereSql);
				}

				return QueryInfo.Create(sql: sql, parameterMap: paramDict);
			}

			return UpdateFiltered(obj, whereSql, whereParam, includedProperties, tableName ?? TypeSqlName<T>.Value, useDefaultWhere);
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
			int idIndex = QBPlan<T>.IdPropertyIndex;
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
			int extraParamCount = useDefaultWhere ? 1 : GetWhereParamCount(whereParam);
			var dictNew = new Dictionary<string, (object, Type)>(dictCount + extraParamCount, StringComparer.Ordinal);
			var sb = StringBuilderCache.Acquire(AVERAGE_PROPERTY_LENGTH * dictCount * 2 + tableName.Length + 32)
				.Append("UPDATE ").Append(tableName).Append(" SET ");

			int i = 0;
			foreach (var kvp in dict)
			{
				string currentKey = kvp.Key;
				if (includedProperties != null && !includedProperties(currentKey)) continue;

				if (i++ != 0) sb.Append(',');
				string paramName = PARAM_KEY_PREFIX + currentKey;
				sb.Append('[').Append(currentKey).Append("]=").Append(paramName);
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
		#endregion

		#region UpdateRaw<T>()
		internal static QueryInfo UpdateRaw<T>(
			T obj,
			Predicate<string> includedProperties = null,
			string tableName = null,
			Dictionary<string, (object, Type)> dict = null
		) where T : class
		{
			if (dict != null)
			{
				string effectiveTableName = tableName ?? TypeSqlName<T>.Value;
				int dictCount = dict.Count;
				var dictNew = new Dictionary<string, (object, Type)>(dictCount, StringComparer.Ordinal);
				var sb = StringBuilderCache.Acquire(AVERAGE_PROPERTY_LENGTH * dictCount * 2 + effectiveTableName.Length + 12)
					.Append("UPDATE ").Append(effectiveTableName).Append(" SET ");

				int i = 0;
				foreach (var kvp in dict)
				{
					string currentKey = kvp.Key;
					if (includedProperties != null && !includedProperties(currentKey)) continue;

					if (i++ != 0) sb.Append(',');
					string paramName = PARAM_KEY_PREFIX + currentKey;
					sb.Append('[').Append(currentKey).Append("]=").Append(paramName);
					dictNew.Add(paramName, kvp.Value);
				}//foreach

				if (i == 0)
				{
					StringBuilderCache.Release(sb);
					ThrowNoIncludedPropertiesException(nameof(includedProperties));
				}

				return QueryInfo.Create(sql: StringBuilderCache.GetStringAndRelease(sb), parameterMap: dictNew);
			}

			if (obj == null) ThrowArgumentNullException(nameof(obj));
			if (QBPlan<T>.PropertyCount == 0) ThrowNoIncludedPropertiesException(nameof(includedProperties));

			if (includedProperties == null)
			{
				string sql = (tableName == null)
					? QBPlan<T>.DefaultUpdateRawSql
					: string.Concat("UPDATE ", tableName, QBPlan<T>.UpdateAllSetSuffixSql);

				return QueryInfo.Create(sql: sql, parameterMap: QBPlan<T>.BuildAllParams(obj, 0));
			}

			var props = QBPropertyPlan<T>.Properties;
			int propCount = props.Length;
			string targetTable = tableName ?? TypeSqlName<T>.Value;
			var paramDict = new Dictionary<string, (object, Type)>(propCount, StringComparer.Ordinal);
			var sbFiltered = StringBuilderCache.Acquire(AVERAGE_PROPERTY_LENGTH * propCount * 2 + targetTable.Length + 12)
				.Append("UPDATE ").Append(targetTable).Append(" SET ");

			int includedCount = 0;
			for (int i = 0; i < propCount; ++i)
			{
				ref readonly var prop = ref props[i];
				if (!includedProperties(prop.Name)) continue;

				if (includedCount++ != 0) sbFiltered.Append(',');
				sbFiltered.Append(prop.SetAssignment);
				paramDict.Add(prop.ParamName, (prop.Getter(obj), prop.PropertyType));
			}//for

			if (includedCount == 0)
			{
				StringBuilderCache.Release(sbFiltered);
				ThrowNoIncludedPropertiesException(nameof(includedProperties));
			}

			return QueryInfo.Create(sql: StringBuilderCache.GetStringAndRelease(sbFiltered), parameterMap: paramDict);
		}// UpdateRaw<T>()
		#endregion

		#region Delete<TParamType>()
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static QueryInfo Delete(string tableName = null, string whereSql = null)
		{
			if (string.IsNullOrEmpty(tableName)) ThrowArgumentNullException(nameof(tableName));
			if (string.IsNullOrEmpty(whereSql)) ThrowArgumentNullException(nameof(whereSql));

			return QueryInfo.Create(sql: string.Concat("DELETE FROM ", tableName, " WHERE ", whereSql));
		}// Delete()

		public static QueryInfo Delete<TParamType>(string tableName = null, string whereSql = null, TParamType whereParam = null) where TParamType : class
		{
			if (string.IsNullOrEmpty(tableName)) ThrowArgumentNullException(nameof(tableName));
			if (string.IsNullOrEmpty(whereSql)) ThrowArgumentNullException(nameof(whereSql));

			string sql = string.Concat("DELETE FROM ", tableName, " WHERE ", whereSql);
			if (whereParam == null)
			{
				return QueryInfo.Create(sql: sql);
			}

			var whereParamMap = whereParam is Dictionary<string, (object, Type)> existingDict
				? existingDict
				: ReflectionHelper_Shared.ObjectToDictionary_Parameterized<TParamType>(whereParam);

			return QueryInfo.Create(sql: sql, parameterMap: whereParamMap);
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
			if (obj == null) ThrowArgumentNullException(nameof(obj));

			int propCount = QBPlan<T>.PropertyCount;
			if (propCount == 0) ThrowNoPropertiesException(typeof(T));

			var dictParams = QBPlan<T>.BuildAllParams(obj, 0);
			bool isDefaultMergeOn = string.IsNullOrEmpty(mergeOnSql);

			if (excludedInsertProperties == null && includedUpdateProperties == null)
			{
				string sql = (tableName == null && isDefaultMergeOn)
					? QBPlan<T>.DefaultUpsertSql
					: string.Concat(
						QBPlan<T>.UpsertPrefixSql,
						tableName ?? TypeSqlName<T>.Value,
						" WITH (HOLDLOCK) T USING S ON ",
						isDefaultMergeOn ? DEFAULT_MERGE_ON_SQL : mergeOnSql,
						QBPlan<T>.UpsertAllSuffixSql);

				return QueryInfo.Create(sql: sql, parameterMap: dictParams);
			}

			return UpsertFiltered<T>(
				dictParams,
				tableName ?? TypeSqlName<T>.Value,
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

			int estimatedLength = QBPlan<T>.UpsertPrefixSql.Length + tableName.Length + mergeOnSql.Length + AVERAGE_PROPERTY_LENGTH * propCount * 4 + 128;
			var sb = StringBuilderCache.Acquire(estimatedLength)
				.Append(QBPlan<T>.UpsertPrefixSql)
				.Append(tableName)
				.Append(" WITH (HOLDLOCK) T USING S ON ")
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
				bool first = true;
				for (int i = 0; i < propCount; ++i)
				{
					bool include = (insertFlags == null) ? ((insertMask & (1UL << i)) != 0) : insertFlags[i];
					if (!include) continue;

					if (!first) sb.Append(',');
					first = false;
					sb.Append(props[i].BracketedName);
				}//for

				sb.Append(") VALUES (");
				first = true;
				for (int i = 0; i < propCount; ++i)
				{
					bool include = (insertFlags == null) ? ((insertMask & (1UL << i)) != 0) : insertFlags[i];
					if (!include) continue;

					if (!first) sb.Append(',');
					first = false;
					sb.Append(props[i].ParamName);
				}//for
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
					bool first = true;
					for (int i = 0; i < propCount; ++i)
					{
						bool include = (updateFlags == null) ? ((updateMask & (1UL << i)) != 0) : updateFlags[i];
						if (!include) continue;

						if (!first) sb.Append(',');
						first = false;
						sb.Append(props[i].SetAssignment);
					}//for
				}
			}
			else
			{
				sb.Append(")\n");
			}

			return QueryInfo.Create(sql: StringBuilderCache.GetStringAndRelease(sb), parameterMap: dictParams);
		}// UpsertFiltered<T>()
		#endregion

		#region WhereParam helpers
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static int GetWhereParamCount<TParamType>(TParamType whereParam) where TParamType : class
		{
			if (whereParam == null) return 0;
			if (whereParam is Dictionary<string, (object, Type)> dict) return dict.Count;
			return ParamGetterPlan<TParamType>.Getters.Length;
		}// GetWhereParamCount<TParamType>()

		static void AddWhereParameters<TParamType>(Dictionary<string, (object, Type)> target, TParamType whereParam) where TParamType : class
		{
			if (whereParam is Dictionary<string, (object, Type)> whereDict)
			{
				foreach (var kvp in whereDict)
				{
					target.Add(kvp.Key, kvp.Value);
				}//foreach
				return;
			}

			var getters = ParamGetterPlan<TParamType>.Getters;
			for (int i = 0; i < getters.Length; ++i)
			{
				ref readonly var g = ref getters[i];
				target.Add(g.Name, (g.Getter(whereParam), g.PropertyType));
			}//for
		}// AddWhereParameters<TParamType>()
		#endregion

		#region Throw helpers
		[MethodImpl(MethodImplOptions.NoInlining)]
		static void ThrowArgumentNullException(string paramName) => throw new ArgumentNullException(paramName);

		[MethodImpl(MethodImplOptions.NoInlining)]
		static void ThrowMissingIdPropertyException() =>
			throw new ArgumentException(@"""whereSql"" is empty and object does not contain ""Id"" property.");

		[MethodImpl(MethodImplOptions.NoInlining)]
		static void ThrowNoIncludedPropertiesException(string paramName) =>
			throw new ArgumentException($"{paramName} predicate is false for all property names.", paramName);

		[MethodImpl(MethodImplOptions.NoInlining)]
		static void ThrowAllPropertiesExcludedException(string paramName) =>
			throw new ArgumentException($"{paramName} predicate is true for all property names.", paramName);

		[MethodImpl(MethodImplOptions.NoInlining)]
		static void ThrowNoPropertiesException(Type type) =>
			throw new ArgumentException($"Type [{type}] has no readable properties.");
		#endregion

		#region Per-type caches (TypeSqlName, QBPlan, QBPropertyPlan, ParamGetterPlan)
		static class TypeSqlName<T>
		{
			public static readonly string Value = typeof(T).Name.AsSqlName();
		}// class TypeSqlName<T>

		static class ParamGetterPlan<TParamType> where TParamType : class
		{
			public static readonly PropertyGetter<TParamType>[] Getters =
				ReflectionHelper_Shared.GetPropertyGetterArray<TParamType>(typeof(TParamType), ReflectionHelper_Shared.PARAM_PREFIX);
		}// class ParamGetterPlan<TParamType>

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
				this.BracketedName = string.Concat("[", name, "]");
				this.ParamName = PARAM_KEY_PREFIX + name;
				this.SetAssignment = string.Concat(this.BracketedName, "=", this.ParamName);
				this.PropertyType = propertyType;
				this.Getter = getter;
			}//ctor
		}// struct QBProperty<T>

		static class QBPropertyPlan<T> where T : class
		{
			public static readonly QBProperty<T>[] Properties = CreateProperties();

			static QBProperty<T>[] CreateProperties()
			{
				var rawGetters = ReflectionHelper_Shared.GetPropertyGetterArray<T>(typeof(T));
				int count = rawGetters.Length;
				if (count == 0) return Util.ZeroLengthArray<QBProperty<T>>.Value;

				var result = new QBProperty<T>[count];
				for (int i = 0; i < count; ++i)
				{
					ref readonly var raw = ref rawGetters[i];
					result[i] = new QBProperty<T>(raw.Name, raw.PropertyType, raw.Getter);
				}//for
				return result;
			}// CreateProperties()
		}// class QBPropertyPlan<T>

		static readonly Type s_ObjectType = typeof(object);
		static readonly Type s_ParamDictType = typeof(Dictionary<string, (object, Type)>);
		static readonly ConstructorInfo s_ParamDictCtor = s_ParamDictType.GetConstructor(new[] { typeof(int), typeof(IEqualityComparer<string>) });
		static readonly MethodInfo s_ParamDictAddMethod = s_ParamDictType.GetMethod(nameof(Dictionary<string, (object, Type)>.Add), new[] { typeof(string), typeof((object, Type)) });
		static readonly ConstructorInfo s_ValueTupleCtor = typeof(ValueTuple<object, Type>).GetConstructor(new[] { s_ObjectType, typeof(Type) });

		static class QBPlan<T> where T : class
		{
			public static readonly int PropertyCount;
			public static readonly int IdPropertyIndex;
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

			public static readonly string UpsertPrefixSql;
			public static readonly string UpsertAllSuffixSql;
			public static readonly string DefaultUpsertSql;

			public static readonly Func<T, int, Dictionary<string, (object, Type)>> BuildAllParams;

			static QBPlan()
			{
				var type = typeof(T);
				var props = ReflectionHelper_Shared.GetDistinctProperties(type, forSetter: false);
				int count = props.Length;
				PropertyCount = count;
				IdPropertyIndex = -1;

				if (count == 0)
				{
					BuildAllParams = static (_, extraCapacity) => new Dictionary<string, (object, Type)>(extraCapacity, StringComparer.Ordinal);
					return;
				}

				var sbCols = new StringBuilder(AVERAGE_PROPERTY_LENGTH * count);
				var sbParams = new StringBuilder(AVERAGE_PROPERTY_LENGTH * count);
				var sbSet = new StringBuilder(AVERAGE_PROPERTY_LENGTH * count * 2);

				var pInstance = Expression.Parameter(type, "obj");
				var pExtraCapacity = Expression.Parameter(typeof(int), "extraCapacity");
				var vDict = Expression.Variable(s_ParamDictType, "dict");
				var statements = new Expression[count + 2];

				statements[0] = Expression.Assign(
					vDict,
					Expression.New(
						s_ParamDictCtor,
						Expression.Add(Expression.Constant(count), pExtraCapacity),
						Expression.Constant(StringComparer.Ordinal)));

				for (int i = 0; i < count; ++i)
				{
					var p = props[i];
					string propName = p.Name;
					if (IdPropertyIndex < 0 && string.Equals(propName, "Id", StringComparison.Ordinal))
					{
						IdPropertyIndex = i;
					}

					string bracketed = string.Concat("[", propName, "]");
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

					var getMethod = p.GetGetMethod(nonPublic: true);
					Expression call = Expression.Call(pInstance, getMethod);
					Expression boxedValue = (p.PropertyType == s_ObjectType) ? call : Expression.Convert(call, s_ObjectType);
					Expression tupleExpr = Expression.New(s_ValueTupleCtor, boxedValue, Expression.Constant(p.PropertyType));

					statements[i + 1] = Expression.Call(vDict, s_ParamDictAddMethod, Expression.Constant(paramName), tupleExpr);
				}//for

				statements[count + 1] = vDict;
				var body = Expression.Block(new[] { vDict }, statements);
				BuildAllParams = Expression.Lambda<Func<T, int, Dictionary<string, (object, Type)>>>(body, pInstance, pExtraCapacity).Compile();

				string colsCsv = sbCols.ToString();
				string paramsCsv = sbParams.ToString();
				string setCsv = sbSet.ToString();
				string defaultTableName = TypeSqlName<T>.Value;

				AllColumnsCsv = colsCsv;
				AllParamsCsv = paramsCsv;
				AllSetAssignmentsCsv = setCsv;

				InsertAllSuffixSql = string.Concat(" (", colsCsv, ") VALUES (", paramsCsv, ")");
				DefaultInsertSql = string.Concat("INSERT ", defaultTableName, InsertAllSuffixSql);

				UpdateAllSetSuffixSql = string.Concat(" SET ", setCsv);
				DefaultUpdateRawSql = string.Concat("UPDATE ", defaultTableName, UpdateAllSetSuffixSql);
				UpdateAllSetByIdSuffixSql = string.Concat(UpdateAllSetSuffixSql, " WHERE ", DEFAULT_WHERE_ID_SQL);
				DefaultUpdateByIdSql = string.Concat("UPDATE ", defaultTableName, UpdateAllSetByIdSuffixSql);

				UpsertPrefixSql = string.Concat(";WITH S(", colsCsv, ") AS (SELECT ", paramsCsv, ")\nMERGE ");
				UpsertAllSuffixSql = string.Concat(
					"\nWHEN NOT MATCHED THEN\n\tINSERT (", colsCsv, ") VALUES (", paramsCsv,
					")\nWHEN MATCHED THEN\n\tUPDATE SET ", setCsv);
				DefaultUpsertSql = string.Concat(
					UpsertPrefixSql, defaultTableName, " WITH (HOLDLOCK) T USING S ON ", DEFAULT_MERGE_ON_SQL, UpsertAllSuffixSql);
			}//cctor
		}// class QBPlan<T>
		#endregion
	}//class QB
}//ns