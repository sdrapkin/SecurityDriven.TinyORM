using System;
using System.Runtime.CompilerServices;
using System.Text;

namespace SecurityDriven.TinyORM.Utils
{
	// Based on https://referencesource.microsoft.com/#mscorlib/system/text/stringbuildercache.cs
	internal static class StringBuilderCache
	{
		const int DEFAULT_CAPACITY = 256;
		const int MAX_SIZE = 4096;

		[ThreadStatic]
		static StringBuilder _cachedInstance;

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static StringBuilder Acquire(int capacity = DEFAULT_CAPACITY)
		{
			if ((uint)capacity <= MAX_SIZE)
			{
				ref StringBuilder slot = ref _cachedInstance;
				StringBuilder cachedInstance = slot;
				if (cachedInstance != null && capacity <= cachedInstance.Capacity)
				{
					slot = null;
					return cachedInstance;
				}
				if (capacity < DEFAULT_CAPACITY) capacity = DEFAULT_CAPACITY;
			}
			return new StringBuilder(capacity);
		}// Acquire()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static string GetStringAndRelease(StringBuilder sb)
		{
			string result = sb.ToString();
			Release(sb);
			return result;
		}// GetStringAndRelease()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static void Release(StringBuilder sb)
		{
			if (sb.Capacity <= MAX_SIZE)
			{
				sb.Length = 0;
				_cachedInstance = sb;
			}
		}// Release()
	}//class StringBuilderCache
}//ns