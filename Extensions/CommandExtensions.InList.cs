using System;
using System.Buffers;
using System.Collections;
using System.Collections.Generic;
using System.Data;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using Microsoft.Data.SqlClient;

namespace SecurityDriven.TinyORM.Extensions
{
	using Utils;

	using DbString = ValueTuple<string, StringType>;

	internal static partial class CommandExtensions
	{
		#region IN-List & Expanded-SQL Caches
		const int IN_LIST_CACHE_SIZE = 256; // power of 2
		const int IN_LIST_MAX_CACHED_COUNT = 256;
		static readonly InListEntry[] s_inListCache = new InListEntry[IN_LIST_CACHE_SIZE];

		sealed class InListEntry(string rawName, string sqlParamName, string[] names, string csv)
		{
			public readonly string RawName = rawName;
			public readonly string SqlParamName = sqlParamName;
			public readonly string[] Names = names;
			public readonly string Csv = csv;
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

		sealed class ExpandedSqlEntry(string templateSql, string sqlParamName, int count, string expandedSql)
		{
			public readonly string TemplateSql = templateSql;
			public readonly string SqlParamName = sqlParamName;
			public readonly int Count = count;
			public readonly string ExpandedSql = expandedSql;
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

		#region Typed Collection Parameter Helpers
		static int AddTypedSpanParameters<T>(
			SqlParameterCollection parameters,
			ReadOnlySpan<T> span,
			SqlDbType sqlDbType,
			string name,
			out InListEntry inListEntry,
			out string sqlParamName,
			out string expandedPrefix) where T : struct
		{
			int count = span.Length;
			var names = PrepareParamNames(name, count, out inListEntry, out sqlParamName, out expandedPrefix);
			if (count == 0) return 0;

			if (names != null)
			{
				for (int i = 0; i < span.Length; ++i)
				{
					parameters.Add(new SqlParameter(names[i], sqlDbType) { Value = span[i] });
				}//for
			}
			else
			{
				for (int i = 0; i < span.Length; ++i)
				{
					parameters.Add(new SqlParameter(expandedPrefix + Util.IntToString(i + 1), sqlDbType) { Value = span[i] });
				}//for
			}
			return count;
		}// AddTypedSpanParameters<T>()

		static int AddStringSpanParameters(
			SqlParameterCollection parameters,
			ReadOnlySpan<string> span,
			string name,
			out InListEntry inListEntry,
			out string sqlParamName,
			out string expandedPrefix)
		{
			int count = span.Length;
			var names = PrepareParamNames(name, count, out inListEntry, out sqlParamName, out expandedPrefix);
			if (count == 0) return 0;

			if (names != null)
			{
				for (int i = 0; i < span.Length; ++i)
				{
					AddStringParameter(parameters, names[i], span[i]);
				}//for
			}
			else
			{
				for (int i = 0; i < span.Length; ++i)
				{
					AddStringParameter(parameters, expandedPrefix + Util.IntToString(i + 1), span[i]);
				}//for
			}
			return count;
		}// AddStringSpanParameters()

		static int AddTypedHashSetParameters<T>(
			SqlParameterCollection parameters,
			HashSet<T> set,
			SqlDbType sqlDbType,
			string name,
			out InListEntry inListEntry,
			out string sqlParamName,
			out string expandedPrefix) where T : struct
		{
			int count = set.Count;
			var names = PrepareParamNames(name, count, out inListEntry, out sqlParamName, out expandedPrefix);
			if (count == 0) return 0;

			int i = 0;
			if (names != null)
			{
				foreach (var item in set)
				{
					parameters.Add(new SqlParameter(names[i++], sqlDbType) { Value = item });
				}//foreach
			}
			else
			{
				foreach (var item in set)
				{
					parameters.Add(new SqlParameter(expandedPrefix + Util.IntToString(++i), sqlDbType) { Value = item });
				}//foreach
			}
			return count;
		}// AddTypedHashSetParameters<T>()

		static int AddStringHashSetParameters(
			SqlParameterCollection parameters,
			HashSet<string> set,
			string name,
			out InListEntry inListEntry,
			out string sqlParamName,
			out string expandedPrefix)
		{
			int count = set.Count;
			var names = PrepareParamNames(name, count, out inListEntry, out sqlParamName, out expandedPrefix);
			if (count == 0) return 0;

			int i = 0;
			if (names != null)
			{
				foreach (var item in set)
				{
					AddStringParameter(parameters, names[i++], item);
				}//foreach
			}
			else
			{
				foreach (var item in set)
				{
					AddStringParameter(parameters, expandedPrefix + Util.IntToString(++i), item);
				}//foreach
			}
			return count;
		}// AddStringHashSetParameters()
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

			switch (propValueEnumerable)
			{
				case int[] intArray:
					count = AddTypedSpanParameters<int>(sqlParameterCollection, intArray, SqlDbType.Int, name, out inListEntry, out sqlParamName, out expandedPrefix);
					break;

				case List<int> intList:
					count = AddTypedSpanParameters<int>(sqlParameterCollection, CollectionsMarshal.AsSpan(intList), SqlDbType.Int, name, out inListEntry, out sqlParamName, out expandedPrefix);
					break;

				case HashSet<int> intSet:
					count = AddTypedHashSetParameters<int>(sqlParameterCollection, intSet, SqlDbType.Int, name, out inListEntry, out sqlParamName, out expandedPrefix);
					break;

				case long[] longArray:
					count = AddTypedSpanParameters<long>(sqlParameterCollection, longArray, SqlDbType.BigInt, name, out inListEntry, out sqlParamName, out expandedPrefix);
					break;

				case List<long> longList:
					count = AddTypedSpanParameters<long>(sqlParameterCollection, CollectionsMarshal.AsSpan(longList), SqlDbType.BigInt, name, out inListEntry, out sqlParamName, out expandedPrefix);
					break;

				case HashSet<long> longSet:
					count = AddTypedHashSetParameters<long>(sqlParameterCollection, longSet, SqlDbType.BigInt, name, out inListEntry, out sqlParamName, out expandedPrefix);
					break;

				case Guid[] guidArray:
					count = AddTypedSpanParameters<Guid>(sqlParameterCollection, guidArray, SqlDbType.UniqueIdentifier, name, out inListEntry, out sqlParamName, out expandedPrefix);
					break;

				case List<Guid> guidList:
					count = AddTypedSpanParameters<Guid>(sqlParameterCollection, CollectionsMarshal.AsSpan(guidList), SqlDbType.UniqueIdentifier, name, out inListEntry, out sqlParamName, out expandedPrefix);
					break;

				case HashSet<Guid> guidSet:
					count = AddTypedHashSetParameters<Guid>(sqlParameterCollection, guidSet, SqlDbType.UniqueIdentifier, name, out inListEntry, out sqlParamName, out expandedPrefix);
					break;

				case string[] strArray:
					count = AddStringSpanParameters(sqlParameterCollection, strArray, name, out inListEntry, out sqlParamName, out expandedPrefix);
					break;

				case List<string> strList:
					count = AddStringSpanParameters(sqlParameterCollection, CollectionsMarshal.AsSpan(strList), name, out inListEntry, out sqlParamName, out expandedPrefix);
					break;

				case HashSet<string> strSet:
					count = AddStringHashSetParameters(sqlParameterCollection, strSet, name, out inListEntry, out sqlParamName, out expandedPrefix);
					break;

				case IList list:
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
						break;
					}

				default:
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
						break;
					}
			}//switch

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

				if (t == typeof(int) || t == typeof(decimal)) { cacheKey = 0; return "SELECT TOP 0 0"; }
				if (t == typeof(long)) { cacheKey = -1; return "SELECT TOP 0 CAST(NULL AS bigint)"; }
				if (t == typeof(short)) { cacheKey = -2; return "SELECT TOP 0 CAST(NULL AS smallint)"; }
				if (t == typeof(byte)) { cacheKey = -3; return "SELECT TOP 0 CAST(NULL AS tinyint)"; }
				if (t == typeof(bool)) { cacheKey = -4; return "SELECT TOP 0 CAST(NULL AS bit)"; }
				if (t == typeof(double)) { cacheKey = -5; return "SELECT TOP 0 CAST(NULL AS float)"; }
				if (t == typeof(float)) { cacheKey = -6; return "SELECT TOP 0 CAST(NULL AS real)"; }
				if (t == typeof(Guid)) { cacheKey = -7; return "SELECT TOP 0 CAST(NULL AS uniqueidentifier)"; }
				if (t == typeof(string) || t == typeof(DbString)) { cacheKey = -8; return "SELECT TOP 0 CAST(NULL AS nvarchar(1))"; }
				if (t == typeof(char)) { cacheKey = -9; return "SELECT TOP 0 CAST(NULL AS nchar(1))"; }
				if (t == typeof(DateTime)) { cacheKey = -10; return "SELECT TOP 0 CAST(NULL AS datetime2)"; }
				if (t == typeof(DateTimeOffset)) { cacheKey = -11; return "SELECT TOP 0 CAST(NULL AS datetimeoffset)"; }
				if (t == typeof(DateOnly)) { cacheKey = -12; return "SELECT TOP 0 CAST(NULL AS date)"; }
				if (t == typeof(TimeOnly) || t == typeof(TimeSpan)) { cacheKey = -13; return "SELECT TOP 0 CAST(NULL AS time)"; }
				if (t == typeof(byte[])) { cacheKey = -14; return "SELECT TOP 0 CAST(NULL AS varbinary(1))"; }
			}

			cacheKey = 0;
			return "SELECT TOP 0 0";
		}// GetEmptyInListReplacement()

		static Type GetEnumerableElementType(Type declaredType, IEnumerable instance)
		{
			if (declaredType != null && declaredType != ILGen.ObjectType)
			{
				Type declaredElement = TryGetEnumerableElementType(declaredType);
				if (declaredElement != null && declaredElement != ILGen.ObjectType) return declaredElement;
			}

			return TryGetEnumerableElementType(instance.GetType()) ?? ILGen.ObjectType;
		}// GetEnumerableElementType()

		static Type TryGetEnumerableElementType(Type t)
		{
			if (t.IsArray) return t.GetElementType();

			if (t.IsGenericType && t.GetGenericTypeDefinition() == typeof(IEnumerable<>))
			{
				return t.GetGenericArguments()[0];
			}

			Type fallback = null;
			var interfaces = t.GetInterfaces();
			for (int i = 0; i < interfaces.Length; ++i)
			{
				var iface = interfaces[i];
				if (iface.IsGenericType && iface.GetGenericTypeDefinition() == typeof(IEnumerable<>))
				{
					var arg = iface.GetGenericArguments()[0];
					if (arg != ILGen.ObjectType) return arg;
					fallback = arg;
				}
			}//for

			return fallback;
		}// TryGetEnumerableElementType()

		static readonly SearchValues<char> s_sqlTokenStarts = SearchValues.Create("@'[\"-/");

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

			StringBuilder sb = null;
			int lastPos = 0;
			int paramLen = paramSpan.Length;
			int sliceLen = searchSlice.Length;

			int i = 0;
			while (i < sliceLen)
			{
				int offset = searchSlice.Slice(i).IndexOfAny(s_sqlTokenStarts);
				if (offset < 0) break;
				i += offset;

				char c = searchSlice[i];
				if (c == '@')
				{
					if (i + paramLen <= sliceLen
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
					continue;
				}

				// Single-quoted string literal ('...'), bracketed identifier ([...]), or double-quoted identifier ("...")
				if (c == '\'' || c == '[' || c == '"')
				{
					i = SkipDelimitedToken(searchSlice, i, c == '[' ? ']' : c);
					continue;
				}

				// Line comment (-- ... \n)
				if (c == '-' && i + 1 < sliceLen && searchSlice[i + 1] == '-')
				{
					i += 2;
					int nl = searchSlice.Slice(i).IndexOfAny('\n', '\r');
					if (nl < 0) break;
					i += nl + 1;
					continue;
				}

				// Block comment (/* ... */, supporting T-SQL nesting)
				if (c == '/' && i + 1 < sliceLen && searchSlice[i + 1] == '*')
				{
					int depth = 1;
					i += 2;
					while (i < sliceLen && depth > 0)
					{
						if (searchSlice[i] == '/' && i + 1 < sliceLen && searchSlice[i + 1] == '*') { ++depth; i += 2; }
						else if (searchSlice[i] == '*' && i + 1 < sliceLen && searchSlice[i + 1] == '/') { --depth; i += 2; }
						else ++i;
					}//while
					continue;
				}

				++i;
			}//while

			if (sb == null) return sql;
			sb.Append(sqlSpan.Slice(lastPos));
			return StringBuilderCache.GetStringAndRelease(sb);
		}// ReplaceParameterName()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static int SkipDelimitedToken(ReadOnlySpan<char> slice, int index, char closeChar)
		{
			int len = slice.Length;
			++index;
			while (index < len)
			{
				int offset = slice.Slice(index).IndexOf(closeChar);
				if (offset < 0) return len;
				index += offset;
				if (index + 1 < len && slice[index + 1] == closeChar) { index += 2; continue; }
				return index + 1;
			}//while
			return len;
		}// SkipDelimitedToken()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static bool IsSqlIdentifierChar(char c) =>
			char.IsAsciiLetterOrDigit(c) || c == '_' || c == '$' || c == '#' || c == '@' || (c > 127 && char.IsLetterOrDigit(c));

		static string GetParamString(int count, string propName)
		{
			var sb = StringBuilderCache.Acquire((propName.Length + 5) * count).Append(propName).Append('1');
			for (int i = 2; i <= count; ++i)
			{
				sb.Append(',').Append(propName).Append(Util.IntToString(i));
			}//for
			return StringBuilderCache.GetStringAndRelease(sb);
		}// GetParamString()
	}// partial class CommandExtensions
}//ns