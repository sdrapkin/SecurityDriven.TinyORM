using System;
using System.Collections.Generic;
using System.Globalization;
using System.Runtime.CompilerServices;

namespace SecurityDriven.TinyORM.Utils
{
	internal static class Util
	{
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
			return (uint)value < (uint)cache.Length ? cache[value] : IntToStringSlow(value);
		}// IntToString()

		[MethodImpl(MethodImplOptions.NoInlining)]
		static string IntToStringSlow(int value) => value.ToString(InvariantNFI);

		internal sealed class FastTypeComparer : IEqualityComparer<Type>
		{
			FastTypeComparer() { }

			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			public bool Equals(Type x, Type y) => object.ReferenceEquals(x, y);

			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			public int GetHashCode(Type obj) => RuntimeHelpers.GetHashCode(obj);

			public static readonly FastTypeComparer Instance = new FastTypeComparer();
		}// class FastTypeComparer
	}// class Util
}//ns