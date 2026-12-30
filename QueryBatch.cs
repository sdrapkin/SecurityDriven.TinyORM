using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;

namespace SecurityDriven.TinyORM
{
	using Utils;
	using NameValueTypeTuple = ValueTuple<string, Dictionary<string, (object, Type)>>;

	public sealed class QueryBatch
	{
		internal readonly List<NameValueTypeTuple> queryList;

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static QueryBatch Create() => new QueryBatch();

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static QueryBatch Create(int capacity) => new QueryBatch(capacity);

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static QueryBatch Create(IEnumerable<QueryBatch> queryBatchList) => new QueryBatch().Append(queryBatchList);

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		internal QueryBatch()
		{
			this.queryList = new List<NameValueTypeTuple>();
		}//ctor

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		internal QueryBatch(int capacity)
		{
			this.queryList = new List<NameValueTypeTuple>(capacity);
		}//ctor

		public int Count
		{
			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			get { return this.queryList.Count; }
		}// Count

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public QueryBatch AddQuery<TParamType>(string sql, TParamType param) where TParamType : class
		{
			ArgumentNullException.ThrowIfNull(sql);

			Dictionary<string, (object, Type)> paramDictionary;
			if (param == null)
				paramDictionary = null;
			else if (param is Dictionary<string, (object, Type)> _paramDictionary)
				paramDictionary = _paramDictionary;
			else
				paramDictionary = ReflectionHelper_Shared.ObjectToDictionary_Parameterized<TParamType>(param);

			this.queryList.Add(new NameValueTypeTuple(sql, paramDictionary));
			return this;
		}// AddQuery<TParamType>()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public QueryBatch AddQuery(string sql)
		{
			ArgumentNullException.ThrowIfNull(sql);

			this.queryList.Add(new NameValueTypeTuple(sql, null));
			return this;
		}// AddQuery() - parameterless

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public QueryBatch AddQuery(QueryInfo queryInfo)
		{
			ArgumentNullException.ThrowIfNull(queryInfo);
			this.queryList.Add(new NameValueTypeTuple(queryInfo.SQL, queryInfo.GetParameterMapOrNull()));
			return this;
		}// AddQuery() - QueryInfo

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public QueryBatch Append(QueryBatch queryBatch)
		{
			ArgumentNullException.ThrowIfNull(queryBatch);
			if (queryBatch.queryList.Count > 0)
			{
				this.queryList.AddRange(queryBatch.queryList);
			}
			return this;
		}// Append()

		public QueryBatch Append(IEnumerable<QueryBatch> queryBatchList)
		{
			ArgumentNullException.ThrowIfNull(queryBatchList);

			if (queryBatchList is IReadOnlyList<QueryBatch> readOnlyList)
			{
				int listCount = readOnlyList.Count;
				if (listCount == 0) return this;

				int totalToAdd = 0;
				for (int i = 0; i < listCount; ++i)
				{
					var batch = readOnlyList[i];
					if (batch == null) ThrowArgumentNullException(nameof(queryBatchList));
					totalToAdd += batch.queryList.Count;
				}//for

				if (totalToAdd == 0) return this;
				this.queryList.EnsureCapacity(this.queryList.Count + totalToAdd);

				for (int i = 0; i < listCount; ++i)
				{
					var sourceList = readOnlyList[i].queryList;
					if (sourceList.Count > 0)
					{
						this.queryList.AddRange(sourceList);
					}
				}//for

				return this;
			}

			foreach (var batch in queryBatchList)
			{
				this.Append(batch);
			}//foreach

			return this;
		}// Append()

		[MethodImpl(MethodImplOptions.NoInlining)]
		static void ThrowArgumentNullException(string paramName) => throw new ArgumentNullException(paramName);
	}// class QueryBatch
}//ns