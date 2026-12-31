using Microsoft.Data.SqlClient;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Threading;

namespace SecurityDriven.TinyORM
{
	using Utils;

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
			ArgumentNullException.ThrowIfNull(fieldMap);
			ArgumentNullException.ThrowIfNull(fieldNames);

			this.ResultSetId = resultSetId;
			this.FieldMap = fieldMap;
			this.FieldNames = fieldNames;
		}//ctor

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		internal static ResultSetSchema GetOrCreate(SqlDataReader reader, int resultSetId = 0)
		{
			int fieldCount = reader.FieldCount;
			if (fieldCount == 0)
			{
				return resultSetId == 0
					? s_emptySchema0
					: new ResultSetSchema(resultSetId, s_emptySchema0.FieldMap, Array.Empty<string>());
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
			ResultSetSchema result = (cached != null && cached.ResultSetId == resultSetId && cached.FieldNames.Length == fieldCount && NamesMatch(reader, cached.FieldNames))
				? cached
				: CreateAndCache(reader, resultSetId, fieldCount, slot);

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
		internal RowValuesPlan<T> GetRowValuesPlan<T>() where T : class =>
			Volatile.Read(ref this.firstPlan) is RowValuesPlan<T> plan ? plan : GetRowValuesPlanSlow<T>();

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

				return (RowValuesPlan<T>)GetOrCreateExtraPlans().GetOrAdd(typeof(T), created);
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
}//ns