using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Threading;

namespace SecurityDriven.TinyORM
{
	using Utils;

	public sealed class QueryInfo
	{
		static readonly Dictionary<string, (object, Type)> s_emptySentinel = new Dictionary<string, (object, Type)>(0, StringComparer.Ordinal);

		Dictionary<string, (object, Type)> parameterMap;

		public string SQL { get; set; }

		public Dictionary<string, (object, Type)> ParameterMap
		{
			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			get
			{
				var map = Volatile.Read(ref this.parameterMap);
				if (object.ReferenceEquals(map, s_emptySentinel))
				{
					return AllocateEmptyParameterMap();
				}
				return map;
			}//get
			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			set
			{
				Volatile.Write(ref this.parameterMap, value);
			}//set
		}// ParameterMap

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		QueryInfo(string sql, Dictionary<string, (object, Type)> parameterMap)
		{
			this.SQL = sql;
			this.parameterMap = parameterMap;
		}//ctor

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		internal Dictionary<string, (object, Type)> GetParameterMapOrNull()
		{
			var map = Volatile.Read(ref this.parameterMap);
			return object.ReferenceEquals(map, s_emptySentinel) ? null : map;
		}// GetParameterMapOrNull()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static QueryInfo Create(string sql) => new QueryInfo(sql, s_emptySentinel);

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static QueryInfo Create<TParamType>(string sql, TParamType param) where TParamType : class
		{
			if (param == null)
			{
				return new QueryInfo(sql, s_emptySentinel);
			}

			if (param is Dictionary<string, (object, Type)> existingParameterMap)
			{
				return new QueryInfo(sql, existingParameterMap);
			}

			return new QueryInfo(sql, ReflectionHelper_Shared.ObjectToDictionary_Parameterized<TParamType>(param));
		}// Create<TParamType>()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static QueryInfo Create(string sql, Dictionary<string, (object, Type)> parameterMap) => new QueryInfo(sql, parameterMap);

		[MethodImpl(MethodImplOptions.NoInlining)]
		Dictionary<string, (object, Type)> AllocateEmptyParameterMap()
		{
			var created = new Dictionary<string, (object, Type)>(0, StringComparer.Ordinal);
			var prior = Interlocked.CompareExchange(ref this.parameterMap, created, s_emptySentinel);
			return object.ReferenceEquals(prior, s_emptySentinel) ? created : prior;
		}// AllocateEmptyParameterMap()
	}// class QueryInfo
}//ns