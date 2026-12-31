using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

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
			string sql = queryInfo.SQL;
			ArgumentNullException.ThrowIfNull(sql);
			this.queryList.Add(new NameValueTypeTuple(sql, queryInfo.GetParameterMapOrNull()));
			return this;
		}// AddQuery() - QueryInfo

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public QueryBatch Append(QueryBatch queryBatch)
		{
			ArgumentNullException.ThrowIfNull(queryBatch);
			var source = CollectionsMarshal.AsSpan(queryBatch.queryList);
			if (!source.IsEmpty)
			{
				this.queryList.AddRange(source);
			}
			return this;
		}// Append()

		public QueryBatch Append(IEnumerable<QueryBatch> queryBatchList)
		{
			ArgumentNullException.ThrowIfNull(queryBatchList);

			if (queryBatchList is QueryBatch[] array)
			{
				return AppendSpan(array);
			}

			if (queryBatchList is List<QueryBatch> list)
			{
				return AppendSpan(CollectionsMarshal.AsSpan(list));
			}

			if (queryBatchList is IReadOnlyList<QueryBatch> readOnlyList)
			{
				int listCount = readOnlyList.Count;
				if (listCount == 0) return this;

				int originalCount = this.queryList.Count;
				long totalToAdd = 0;
				for (int i = 0; i < listCount; ++i)
				{
					var batch = readOnlyList[i];
					if (batch == null) ThrowArgumentNullException(nameof(queryBatchList));
					totalToAdd += object.ReferenceEquals(batch, this) ? originalCount : batch.queryList.Count;
				}//for

				if (totalToAdd == 0) return this;
				this.queryList.EnsureCapacity(checked((int)(originalCount + totalToAdd)));

				for (int i = 0; i < listCount; ++i)
				{
					var batch = readOnlyList[i];
					var source = CollectionsMarshal.AsSpan(batch.queryList);
					if (object.ReferenceEquals(batch, this)) source = source.Slice(0, originalCount);
					if (!source.IsEmpty)
					{
						this.queryList.AddRange(source);
					}
				}//for

				return this;
			}

			int initialCount = this.queryList.Count;
			foreach (var batch in queryBatchList)
			{
				if (batch == null) ThrowArgumentNullException(nameof(queryBatchList));
				var source = CollectionsMarshal.AsSpan(batch.queryList);
				if (object.ReferenceEquals(batch, this)) source = source.Slice(0, initialCount);
				if (!source.IsEmpty)
				{
					this.queryList.AddRange(source);
				}
			}//foreach

			return this;
		}// Append()

		QueryBatch AppendSpan(ReadOnlySpan<QueryBatch> batches)
		{
			if (batches.IsEmpty) return this;

			int originalCount = this.queryList.Count;
			long totalToAdd = 0;
			for (int i = 0; i < batches.Length; ++i)
			{
				var batch = batches[i];
				if (batch == null) ThrowArgumentNullException("queryBatchList");
				totalToAdd += object.ReferenceEquals(batch, this) ? originalCount : batch.queryList.Count;
			}//for

			if (totalToAdd == 0) return this;
			this.queryList.EnsureCapacity(checked((int)(originalCount + totalToAdd)));

			for (int i = 0; i < batches.Length; ++i)
			{
				var batch = batches[i];
				var source = CollectionsMarshal.AsSpan(batch.queryList);
				if (object.ReferenceEquals(batch, this)) source = source.Slice(0, originalCount);
				if (!source.IsEmpty)
				{
					this.queryList.AddRange(source);
				}
			}//for

			return this;
		}// AppendSpan()

		[DoesNotReturn]
		[MethodImpl(MethodImplOptions.NoInlining)]
		static void ThrowArgumentNullException(string paramName) => throw new ArgumentNullException(paramName);
	}// class QueryBatch
}//ns