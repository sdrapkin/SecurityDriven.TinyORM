using System;
using System.Runtime.CompilerServices;

namespace SecurityDriven.TinyORM.Extensions
{
	using DbString = ValueTuple<string, StringType>;

	public static class StringExtensions
	{
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static DbString NVARCHAR(this string str) => (str, StringType.NVARCHAR);

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static DbString NCHAR(this string str) => (str, StringType.NCHAR);

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static DbString VARCHAR(this string str) => (str, StringType.VARCHAR);

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static DbString CHAR(this string str) => (str, StringType.CHAR);
	}// class StringExtensions
}//ns