using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;

namespace SecurityDriven.TinyORM.Extensions
{
	public static class Extensions
	{
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static (TT, Type) WithType<TT>(this TT entity) => (entity, typeof(TT));

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static T[] GetList_itemsArray<T>(this List<T> list)
		{
			if (list == null) ThrowArgumentNullException(nameof(list));
			return ListItemsAccessor<T>.GetItems(list);
		}// GetList_itemsArray<T>()

		static class ListItemsAccessor<T>
		{
			[UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_items")]
			public static extern ref T[] GetItems(List<T> list);
		}// class ListItemsAccessor<T>

		[DoesNotReturn]
		[MethodImpl(MethodImplOptions.NoInlining)]
		static void ThrowArgumentNullException(string paramName) => throw new ArgumentNullException(paramName);
	}// class Extensions
}//ns