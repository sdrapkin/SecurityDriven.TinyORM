using System;
using System.Runtime.CompilerServices;
using Microsoft.Data.SqlTypes;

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

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static SqlJson JSON(this string str) => str != null ? new SqlJson(str) : SqlJson.Null;
	}// class StringExtensions
}//ns