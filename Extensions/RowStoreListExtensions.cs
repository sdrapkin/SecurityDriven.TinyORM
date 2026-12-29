using System;
using System.Collections.Generic;
using System.Data;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Threading.Tasks;

namespace SecurityDriven.TinyORM.Extensions
{
	public static class RowStoreListExtensions
	{
		const int PARALLEL_TO_OBJECT_THRESHOLD = 512;
		const int PARALLEL_TO_MAPPED_THRESHOLD = 64;

		/// <summary>Converts a List of RowStore into an array of T-objects on a best-effort-match basis. Parallelized. Does not throw on any mismatches.</summary>
		public static T[] ToObjectArray<T>(this List<RowStore> listOfRowStore) where T : class, new()
		{
			ArgumentNullException.ThrowIfNull(listOfRowStore);

			int count = listOfRowStore.Count;
			if (count == 0) return Array.Empty<T>();

			T[] newArray = new T[count];
			ReadOnlySpan<RowStore> span = CollectionsMarshal.AsSpan(listOfRowStore);
			ResultSetSchema firstSchema = span[0].Schema;
			Func<object[], T> firstCreate = firstSchema.GetRowValuesPlan<T>().CreateAndPopulate;

			int processorCount = Environment.ProcessorCount;
			if (count < PARALLEL_TO_OBJECT_THRESHOLD || processorCount <= 1)
			{
				for (int i = 0; i < span.Length; ++i)
				{
					object[] rowValues = span[i].RowValues;
					var rowSchema = (ResultSetSchema)rowValues[rowValues.Length - 1];
					var create = object.ReferenceEquals(rowSchema, firstSchema)
						? firstCreate
						: rowSchema.GetRowValuesPlan<T>().CreateAndPopulate;

					newArray[i] = create(rowValues);
				}//for
				return newArray;
			}

			RowStore[] arrayOfRowStore = listOfRowStore.GetList_itemsArray();
			var (chunkSize, chunkCount) = ComputeParallelPartition(count, processorCount, minChunkSize: 128);

			Parallel.For(0, chunkCount, chunkIndex =>
			{
				int start = chunkIndex * chunkSize;
				int end = Math.Min(start + chunkSize, count);
				for (int i = start; i < end; ++i)
				{
					object[] rowValues = arrayOfRowStore[i].RowValues;
					var rowSchema = (ResultSetSchema)rowValues[rowValues.Length - 1];
					var create = object.ReferenceEquals(rowSchema, firstSchema)
						? firstCreate
						: rowSchema.GetRowValuesPlan<T>().CreateAndPopulate;

					newArray[i] = create(rowValues);
				}//for
			});

			return newArray;
		}// ToObjectArray<T>()

		/// <summary>Converts a List of RowStore-objects into an array of T-objects on a best-effort-match basis. Parallelized. Does not throw on any mismatches.</summary>
		public static T[] ToObjectArray<T>(this List<RowStore> listOfRowStore, Func<T> objectFactory) where T : class
		{
			ArgumentNullException.ThrowIfNull(listOfRowStore);
			ArgumentNullException.ThrowIfNull(objectFactory);

			int count = listOfRowStore.Count;
			if (count == 0) return Array.Empty<T>();

			T[] newArray = new T[count];
			ReadOnlySpan<RowStore> span = CollectionsMarshal.AsSpan(listOfRowStore);
			ResultSetSchema firstSchema = span[0].Schema;
			Action<object[], T> firstPopulate = firstSchema.GetRowValuesPlan<T>().GetPopulator();

			int processorCount = Environment.ProcessorCount;
			if (count < PARALLEL_TO_OBJECT_THRESHOLD || processorCount <= 1)
			{
				for (int i = 0; i < span.Length; ++i)
				{
					T entity = objectFactory();
					object[] rowValues = span[i].RowValues;
					var rowSchema = (ResultSetSchema)rowValues[rowValues.Length - 1];
					var populate = object.ReferenceEquals(rowSchema, firstSchema)
						? firstPopulate
						: rowSchema.GetRowValuesPlan<T>().GetPopulator();

					populate(rowValues, entity);
					newArray[i] = entity;
				}//for
				return newArray;
			}

			RowStore[] arrayOfRowStore = listOfRowStore.GetList_itemsArray();
			var (chunkSize, chunkCount) = ComputeParallelPartition(count, processorCount, minChunkSize: 128);

			Parallel.For(0, chunkCount, chunkIndex =>
			{
				int start = chunkIndex * chunkSize;
				int end = Math.Min(start + chunkSize, count);
				for (int i = start; i < end; ++i)
				{
					T entity = objectFactory();
					object[] rowValues = arrayOfRowStore[i].RowValues;
					var rowSchema = (ResultSetSchema)rowValues[rowValues.Length - 1];
					var populate = object.ReferenceEquals(rowSchema, firstSchema)
						? firstPopulate
						: rowSchema.GetRowValuesPlan<T>().GetPopulator();

					populate(rowValues, entity);
					newArray[i] = entity;
				}//for
			});

			return newArray;
		}// ToObjectArray<T>(Func<T>)

		/// <summary>Converts a List of RowStore into an array of T-objects using a provided object mapper. Parallelized.</summary>
		public static T[] ToMappedObjectArray<T>(this List<RowStore> listOfRowStore, Func<RowStore, T> objectMapper) where T : class
		{
			ArgumentNullException.ThrowIfNull(listOfRowStore);
			ArgumentNullException.ThrowIfNull(objectMapper);

			int count = listOfRowStore.Count;
			if (count == 0) return Array.Empty<T>();

			T[] newArray = new T[count];
			int processorCount = Environment.ProcessorCount;

			if (count < PARALLEL_TO_MAPPED_THRESHOLD || processorCount <= 1)
			{
				ReadOnlySpan<RowStore> span = CollectionsMarshal.AsSpan(listOfRowStore);
				for (int i = 0; i < span.Length; ++i)
				{
					newArray[i] = objectMapper(span[i]);
				}//for
				return newArray;
			}

			RowStore[] arrayOfRowStore = listOfRowStore.GetList_itemsArray();
			var (chunkSize, chunkCount) = ComputeParallelPartition(count, processorCount, minChunkSize: 16);

			Parallel.For(0, chunkCount, chunkIndex =>
			{
				int start = chunkIndex * chunkSize;
				int end = Math.Min(start + chunkSize, count);
				for (int i = start; i < end; ++i)
				{
					newArray[i] = objectMapper(arrayOfRowStore[i]);
				}//for
			});

			return newArray;
		}// ToMappedObjectArray<T>()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static (int ChunkSize, int ChunkCount) ComputeParallelPartition(int count, int processorCount, int minChunkSize)
		{
			int maxChunks = processorCount * 2;
			int chunkSize = Math.Max(minChunkSize, (count + maxChunks - 1) / maxChunks);
			int chunkCount = (count + chunkSize - 1) / chunkSize;
			return (chunkSize, chunkCount);
		}// ComputeParallelPartition()

		/// <summary>Converts any Array or List of T into a single-column named TVP.</summary>
		public static DataTable AsTVP<T>(this IReadOnlyList<T> list, string tvpName)
		{
			ArgumentNullException.ThrowIfNull(list);

			int count = list.Count;
			Type columnType = ResolveTvpColumnType(list, count);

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

		static Type ResolveTvpColumnType<T>(IReadOnlyList<T> list, int count)
		{
			Type type = Nullable.GetUnderlyingType(typeof(T)) ?? typeof(T);
			if (type == typeof(object))
			{
				for (int i = 0; i < count; ++i)
				{
					object item = list[i];
					if (item != null && !object.ReferenceEquals(item, DBNull.Value))
					{
						type = item.GetType();
						break;
					}
				}//for

				if (type == typeof(object))
				{
					return typeof(string);
				}
			}

			if (type.IsEnum)
			{
				return Enum.GetUnderlyingType(type);
			}

			return type;
		}// ResolveTvpColumnType<T>()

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