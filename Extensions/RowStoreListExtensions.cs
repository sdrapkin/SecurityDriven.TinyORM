using System;
using System.Collections.Generic;
using System.Data;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient.Server;

namespace SecurityDriven.TinyORM.Extensions
{
	/// <summary>
	/// Pairs a sequence of <see cref="SqlDataRecord"/> rows with its SQL Server table-valued parameter type name.
	/// </summary>
	public readonly struct SqlDataRecordTvp
	{
		public readonly IEnumerable<SqlDataRecord> Records;
		public readonly string TypeName;

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public SqlDataRecordTvp(IEnumerable<SqlDataRecord> records, string typeName)
		{
			ArgumentException.ThrowIfNullOrEmpty(typeName);
			this.Records = records;
			this.TypeName = typeName;
		}//ctor
	}// struct SqlDataRecordTvp

	public static class RowStoreListExtensions
	{
		const int PARALLEL_TO_OBJECT_THRESHOLD = 4096;
		const int PARALLEL_TO_MAPPED_THRESHOLD = 64;

		/// <summary>Converts a List of RowStore into an array of T-objects on a best-effort-match basis. Parallelized. Does not throw on any mismatches.</summary>
		public static T[] ToObjectArray<T>(this List<RowStore> listOfRowStore) where T : class, new()
		{
			ArgumentNullException.ThrowIfNull(listOfRowStore);

			ReadOnlySpan<RowStore> span = CollectionsMarshal.AsSpan(listOfRowStore);
			int count = span.Length;
			if (count == 0) return Array.Empty<T>();

			T[] newArray = new T[count];
			ResultSetSchema firstSchema = span[0].Schema;
			Func<object[], T> firstCreate = firstSchema.GetRowValuesPlan<T>().CreateAndPopulate;

			int processorCount = Environment.ProcessorCount;
			if (count < PARALLEL_TO_OBJECT_THRESHOLD || processorCount <= 1)
			{
				PopulateSpan(span, newArray, firstSchema, firstCreate);
				return newArray;
			}

			RowStore[] arrayOfRowStore = listOfRowStore.GetList_itemsArray();
			var (chunkSize, chunkCount) = ComputeParallelPartition(count, minChunkSize: 512, maxChunks: processorCount);

			Parallel.For(0, chunkCount, chunkIndex =>
			{
				int start = chunkIndex * chunkSize;
				int len = Math.Min(chunkSize, count - start);
				PopulateSpan(arrayOfRowStore.AsSpan(start, len), newArray.AsSpan(start, len), firstSchema, firstCreate);
			});

			return newArray;
		}// ToObjectArray<T>()

		/// <summary>
		/// Converts a List of RowStore-objects into an array of T-objects on a best-effort-match basis. Parallelized. Does not throw on any mismatches.
		/// <paramref name="objectFactory"/> must be thread-safe; it may be invoked concurrently on multiple threads for large lists.
		/// </summary>
		public static T[] ToObjectArray<T>(this List<RowStore> listOfRowStore, Func<T> objectFactory) where T : class
		{
			ArgumentNullException.ThrowIfNull(listOfRowStore);
			ArgumentNullException.ThrowIfNull(objectFactory);

			ReadOnlySpan<RowStore> span = CollectionsMarshal.AsSpan(listOfRowStore);
			int count = span.Length;
			if (count == 0) return Array.Empty<T>();

			T[] newArray = new T[count];
			ResultSetSchema firstSchema = span[0].Schema;
			Action<object[], T> firstPopulate = firstSchema.GetRowValuesPlan<T>().GetPopulator();

			int processorCount = Environment.ProcessorCount;
			if (count < PARALLEL_TO_OBJECT_THRESHOLD || processorCount <= 1)
			{
				PopulateSpan(span, newArray, objectFactory, firstSchema, firstPopulate);
				return newArray;
			}

			RowStore[] arrayOfRowStore = listOfRowStore.GetList_itemsArray();
			var (chunkSize, chunkCount) = ComputeParallelPartition(count, minChunkSize: 512, maxChunks: processorCount);

			Parallel.For(0, chunkCount, chunkIndex =>
			{
				int start = chunkIndex * chunkSize;
				int len = Math.Min(chunkSize, count - start);
				PopulateSpan(arrayOfRowStore.AsSpan(start, len), newArray.AsSpan(start, len), objectFactory, firstSchema, firstPopulate);
			});

			return newArray;
		}// ToObjectArray<T>(Func<T>)

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static void PopulateSpan<T>(ReadOnlySpan<RowStore> src, Span<T> dst, ResultSetSchema lastSchema, Func<object[], T> lastCreate) where T : class, new()
		{
			if (src.Length != dst.Length) ThrowLengthMismatch();

			for (int i = 0; i < dst.Length; ++i)
			{
				object[] rowValues = src[i].RowValues;
				object schemaObj = rowValues[rowValues.Length - 1];
				if (!object.ReferenceEquals(schemaObj, lastSchema))
				{
					lastCreate = ResolveCreator<T>(schemaObj, out lastSchema);
				}
				dst[i] = lastCreate(rowValues);
			}//for
		}// PopulateSpan<T>()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static void PopulateSpan<T>(ReadOnlySpan<RowStore> src, Span<T> dst, Func<T> objectFactory, ResultSetSchema lastSchema, Action<object[], T> lastPopulate) where T : class
		{
			if (src.Length != dst.Length) ThrowLengthMismatch();

			for (int i = 0; i < dst.Length; ++i)
			{
				object[] rowValues = src[i].RowValues;
				object schemaObj = rowValues[rowValues.Length - 1];
				if (!object.ReferenceEquals(schemaObj, lastSchema))
				{
					lastPopulate = ResolvePopulator<T>(schemaObj, out lastSchema);
				}
				T entity = objectFactory();
				lastPopulate(rowValues, entity);
				dst[i] = entity;
			}//for
		}// PopulateSpan<T>(Func<T>)

		[MethodImpl(MethodImplOptions.NoInlining)]
		static Func<object[], T> ResolveCreator<T>(object schemaObj, out ResultSetSchema schema) where T : class, new()
		{
			schema = (ResultSetSchema)schemaObj;
			return schema.GetRowValuesPlan<T>().CreateAndPopulate;
		}// ResolveCreator<T>()

		[MethodImpl(MethodImplOptions.NoInlining)]
		static Action<object[], T> ResolvePopulator<T>(object schemaObj, out ResultSetSchema schema) where T : class
		{
			schema = (ResultSetSchema)schemaObj;
			return schema.GetRowValuesPlan<T>().GetPopulator();
		}// ResolvePopulator<T>()

		/// <summary>
		/// Converts a List of RowStore into an array of T-objects using a provided object mapper. Parallelized.
		/// <paramref name="objectMapper"/> must be thread-safe; it may be invoked concurrently on multiple threads for lists of 64 or more rows.
		/// </summary>
		public static T[] ToMappedObjectArray<T>(this List<RowStore> listOfRowStore, Func<RowStore, T> objectMapper) where T : class
		{
			ArgumentNullException.ThrowIfNull(listOfRowStore);
			ArgumentNullException.ThrowIfNull(objectMapper);

			ReadOnlySpan<RowStore> span = CollectionsMarshal.AsSpan(listOfRowStore);
			int count = span.Length;
			if (count == 0) return Array.Empty<T>();

			T[] newArray = new T[count];
			int processorCount = Environment.ProcessorCount;

			if (count < PARALLEL_TO_MAPPED_THRESHOLD || processorCount <= 1)
			{
				MapSpan(span, newArray, objectMapper);
				return newArray;
			}

			RowStore[] arrayOfRowStore = listOfRowStore.GetList_itemsArray();
			var (chunkSize, chunkCount) = ComputeParallelPartition(count, minChunkSize: 16, maxChunks: processorCount * 2);

			Parallel.For(0, chunkCount, chunkIndex =>
			{
				int start = chunkIndex * chunkSize;
				int len = Math.Min(chunkSize, count - start);
				MapSpan(arrayOfRowStore.AsSpan(start, len), newArray.AsSpan(start, len), objectMapper);
			});

			return newArray;
		}// ToMappedObjectArray<T>()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static void MapSpan<T>(ReadOnlySpan<RowStore> src, Span<T> dst, Func<RowStore, T> objectMapper) where T : class
		{
			if (src.Length != dst.Length) ThrowLengthMismatch();

			for (int i = 0; i < dst.Length; ++i)
			{
				dst[i] = objectMapper(src[i]);
			}//for
		}// MapSpan<T>()

		[DoesNotReturn]
		[MethodImpl(MethodImplOptions.NoInlining)]
		static void ThrowLengthMismatch() => throw new InvalidOperationException();

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static (int ChunkSize, int ChunkCount) ComputeParallelPartition(int count, int minChunkSize, int maxChunks)
		{
			int chunkSize = Math.Max(minChunkSize, (count + maxChunks - 1) / maxChunks);
			int chunkCount = (count + chunkSize - 1) / chunkSize;
			return (chunkSize, chunkCount);
		}// ComputeParallelPartition()

		/// <summary>Converts any Array or List of T into a single-column named TVP.</summary>
		public static DataTable AsTVP<T>(this IReadOnlyList<T> list, string tvpName)
		{
			ArgumentNullException.ThrowIfNull(list);

			int count = list.Count;
			Type columnType = TvpColumnTypeCache<T>.ColumnType ?? ResolveObjectTvpColumnType(list, count);

			var dataTable = new DataTable(tvpName);
			dataTable.Columns.Add(null, columnType);

			if (count == 0) return dataTable;

			dataTable.MinimumCapacity = count;
			var rows = dataTable.Rows;
			var paramsContainer = new object[1];

			dataTable.BeginLoadData();
			try
			{
				if (list is T[] array)
				{
					for (int i = 0; i < array.Length; ++i)
					{
						paramsContainer[0] = array[i];
						rows.Add(paramsContainer);
					}//for
				}
				else if (list is List<T> concreteList)
				{
					ReadOnlySpan<T> span = CollectionsMarshal.AsSpan(concreteList);
					for (int i = 0; i < span.Length; ++i)
					{
						paramsContainer[0] = span[i];
						rows.Add(paramsContainer);
					}//for
				}
				else
				{
					for (int i = 0; i < count; ++i)
					{
						paramsContainer[0] = list[i];
						rows.Add(paramsContainer);
					}//for
				}
			}
			finally
			{
				dataTable.EndLoadData();
			}

			return dataTable;
		}// AsTVP<T>()

		/// <summary>
		/// Wraps a sequence of <see cref="SqlDataRecord"/> rows with its SQL Server table-valued parameter type name.
		/// Empty or <see langword="null"/> sequences are sent as an empty TVP.
		/// </summary>
		[OverloadResolutionPriority(1)]
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static SqlDataRecordTvp AsTVP(this IEnumerable<SqlDataRecord> records, string tvpName) =>
			new SqlDataRecordTvp(records, tvpName);

		static class TvpColumnTypeCache<T>
		{
			public static readonly Type ColumnType = Resolve();

			static Type Resolve()
			{
				Type type = Nullable.GetUnderlyingType(typeof(T)) ?? typeof(T);
				if (type == typeof(object)) return null;
				return type.IsEnum ? Enum.GetUnderlyingType(type) : type;
			}// Resolve()
		}// class TvpColumnTypeCache<T>

		[MethodImpl(MethodImplOptions.NoInlining)]
		static Type ResolveObjectTvpColumnType<T>(IReadOnlyList<T> list, int count)
		{
			for (int i = 0; i < count; ++i)
			{
				object item = list[i];
				if (item != null && !object.ReferenceEquals(item, DBNull.Value))
				{
					Type type = item.GetType();
					return type.IsEnum ? Enum.GetUnderlyingType(type) : type;
				}
			}//for

			return typeof(string);
		}// ResolveObjectTvpColumnType<T>()

		#region Deconstructors
		///<summary>Deconstructor.</summary>
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static void Deconstruct<T>(this IReadOnlyList<T> v, out T v0) { v0 = v[0]; }

		///<summary>Deconstructor.</summary>
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static void Deconstruct<T>(this IReadOnlyList<T> v, out T v0, out T v1) { v0 = v[0]; v1 = v[1]; }

		///<summary>Deconstructor.</summary>
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static void Deconstruct<T>(this IReadOnlyList<T> v, out T v0, out T v1, out T v2) { v0 = v[0]; v1 = v[1]; v2 = v[2]; }

		///<summary>Deconstructor.</summary>
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static void Deconstruct<T>(this IReadOnlyList<T> v, out T v0, out T v1, out T v2, out T v3) { v0 = v[0]; v1 = v[1]; v2 = v[2]; v3 = v[3]; }

		///<summary>Deconstructor.</summary>
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static void Deconstruct<T>(this IReadOnlyList<T> v, out T v0, out T v1, out T v2, out T v3, out T v4) { v0 = v[0]; v1 = v[1]; v2 = v[2]; v3 = v[3]; v4 = v[4]; }

		///<summary>Deconstructor.</summary>
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static void Deconstruct<T>(this IReadOnlyList<T> v, out T v0, out T v1, out T v2, out T v3, out T v4, out T v5) { v0 = v[0]; v1 = v[1]; v2 = v[2]; v3 = v[3]; v4 = v[4]; v5 = v[5]; }

		///<summary>Deconstructor.</summary>
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static void Deconstruct<T>(this IReadOnlyList<T> v, out T v0, out T v1, out T v2, out T v3, out T v4, out T v5, out T v6) { v0 = v[0]; v1 = v[1]; v2 = v[2]; v3 = v[3]; v4 = v[4]; v5 = v[5]; v6 = v[6]; }

		///<summary>Deconstructor.</summary>
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static void Deconstruct<T>(this IReadOnlyList<T> v, out T v0, out T v1, out T v2, out T v3, out T v4, out T v5, out T v6, out T v7) { v0 = v[0]; v1 = v[1]; v2 = v[2]; v3 = v[3]; v4 = v[4]; v5 = v[5]; v6 = v[6]; v7 = v[7]; }

		///<summary>Deconstructor.</summary>
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static void Deconstruct<T>(this IReadOnlyList<T> v, out T v0, out T v1, out T v2, out T v3, out T v4, out T v5, out T v6, out T v7, out T v8) { v0 = v[0]; v1 = v[1]; v2 = v[2]; v3 = v[3]; v4 = v[4]; v5 = v[5]; v6 = v[6]; v7 = v[7]; v8 = v[8]; }

		///<summary>Deconstructor.</summary>
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static void Deconstruct<T>(this IReadOnlyList<T> v, out T v0, out T v1, out T v2, out T v3, out T v4, out T v5, out T v6, out T v7, out T v8, out T v9) { v0 = v[0]; v1 = v[1]; v2 = v[2]; v3 = v[3]; v4 = v[4]; v5 = v[5]; v6 = v[6]; v7 = v[7]; v8 = v[8]; v9 = v[9]; }
		#endregion
	}// class RowStoreListExtensions
}//ns