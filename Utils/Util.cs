using System;
using System.Collections.Generic;
using System.Globalization;
using System.Runtime.CompilerServices;

namespace SecurityDriven.TinyORM.Utils
{
	internal static class Util
	{
		//========== IntToString() begin ==========
		const int MAX_CACHED_INT_TO_STRING_ITEMS = 1000;
		public static readonly NumberFormatInfo InvariantNFI = NumberFormatInfo.InvariantInfo;
		static readonly string[] _intToStringCache = CreateIntToStringCache();

		static string[] CreateIntToStringCache()
		{
			var nfi = InvariantNFI;
			var cache = new string[MAX_CACHED_INT_TO_STRING_ITEMS];
			for (int i = 0; i < cache.Length; ++i)
			{
				cache[i] = i.ToString(nfi);
			}//for
			return cache;
		}// CreateIntToStringCache()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static string IntToString(int value)
		{
			var cache = _intToStringCache;
			return (uint)value < (uint)cache.Length ? cache[value] : value.ToString(InvariantNFI);
		}// IntToString()
		 //========== IntToString() end ============

		internal sealed class FastTypeComparer : IEqualityComparer<Type>
		{
			FastTypeComparer() { }

			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			public bool Equals(Type x, Type y) => object.ReferenceEquals(x, y);

			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			public int GetHashCode(Type obj) => RuntimeHelpers.GetHashCode(obj);

			public static readonly FastTypeComparer Instance = new FastTypeComparer();
		}//class FastTypeComparer

		internal static class ZeroLengthArray<T>
		{
			public static readonly T[] Value = Array.Empty<T>();
		}//class ZeroLengthArray<T>
	}// class Util
}//ns