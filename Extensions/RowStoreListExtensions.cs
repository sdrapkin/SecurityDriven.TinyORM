using System;
using System.Collections.Generic;
using System.Data;
using System.Runtime.CompilerServices;
using System.Threading.Tasks;

namespace SecurityDriven.TinyORM.Extensions
{
	using Utils;

	public static class RowStoreListExtensions
	{
		const int PARALLEL_TO_OBJECT_THRESHOLD = 256;
		const int PARALLEL_TO_MAPPED_THRESHOLD = 64;

		/// <summary>Converts a List of RowStore into an array of T-objects on a best-effort-match basis. Parallelized. Does not throw on any mismatches.</summary>
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static T[] ToObjectArray<T>(this List<RowStore> listOfRowStore) where T : class, new() => ToObjectArray<T>(listOfRowStore, New<T>.Instance);

		/// <summary>Converts a List of RowStore-objects into an array of T-objects on a best-effort-match basis. Parallelized. Does not throw on any mismatches.</summary>
		public static T[] ToObjectArray<T>(this List<RowStore> listOfRowStore, Func<T> objectFactory) where T : class
		{
			if (listOfRowStore == null) ThrowArgumentNullException(nameof(listOfRowStore));
			if (objectFactory == null) ThrowArgumentNullException(nameof(objectFactory));

			int count = listOfRowStore.Count;
			if (count == 0) return Util.ZeroLengthArray<T>.Value;

			T[] newArray = new T[count];
			RowStore[] arrayOfRowStore = listOfRowStore.GetList_itemsArray();
			ResultSetSchema firstSchema = arrayOfRowStore[0].Schema;
			SetterSlot<T>[] firstSlots = firstSchema.GetSetterPlan<T>().Slots;

			int processorCount = Environment.ProcessorCount;
			if (count < PARALLEL_TO_OBJECT_THRESHOLD || processorCount <= 1)
			{
				MaterializeRange(arrayOfRowStore, newArray, 0, count, firstSchema, firstSlots, objectFactory);
				return newArray;
			}

			int maxChunks = processorCount * 2;
			int chunkSize = (count + maxChunks - 1) / maxChunks;
			if (chunkSize < 64) chunkSize = 64;
			int chunkCount = (count + chunkSize - 1) / chunkSize;

			Parallel.For(0, chunkCount, chunkIndex =>
			{
				int start = chunkIndex * chunkSize;
				int end = start + chunkSize;
				if (end > count) end = count;
				MaterializeRange(arrayOfRowStore, newArray, start, end, firstSchema, firstSlots, objectFactory);
			});

			return newArray;
		}// ToObjectArray<T>()

		static void MaterializeRange<T>(
			RowStore[] source,
			T[] destination,
			int start,
			int end,
			ResultSetSchema expectedSchema,
			SetterSlot<T>[] expectedSlots,
			Func<T> objectFactory) where T : class
		{
			for (int rowIndex = start; rowIndex < end; ++rowIndex)
			{
				T entity = objectFactory();
				destination[rowIndex] = entity;

				object[] rowValues = source[rowIndex].RowValues;
				var rowSchema = (ResultSetSchema)rowValues[rowValues.Length - 1];
				var slots = object.ReferenceEquals(rowSchema, expectedSchema)
					? expectedSlots
					: rowSchema.GetSetterPlan<T>().Slots;

				for (int s = 0; s < slots.Length; ++s)
				{
					ref readonly var slot = ref slots[s];
					slot.Setter(entity, rowValues[slot.ColumnIndex]);
				}//for s
			}//for rowIndex
		}// MaterializeRange<T>()

		/// <summary>Converts a List of RowStore into an array of T-objects using a provided object mapper. Parallelized.</summary>
		public static T[] ToMappedObjectArray<T>(this List<RowStore> listOfRowStore, Func<RowStore, T> objectMapper) where T : class
		{
			if (listOfRowStore == null) ThrowArgumentNullException(nameof(listOfRowStore));
			if (objectMapper == null) ThrowArgumentNullException(nameof(objectMapper));

			int count = listOfRowStore.Count;
			if (count == 0) return Util.ZeroLengthArray<T>.Value;

			T[] newArray = new T[count];
			RowStore[] arrayOfRowStore = listOfRowStore.GetList_itemsArray();

			int processorCount = Environment.ProcessorCount;
			if (count < PARALLEL_TO_MAPPED_THRESHOLD || processorCount <= 1)
			{
				for (int i = 0; i < count; ++i)
				{
					newArray[i] = objectMapper(arrayOfRowStore[i]);
				}//for
				return newArray;
			}

			int maxChunks = processorCount * 2;
			int chunkSize = (count + maxChunks - 1) / maxChunks;
			if (chunkSize < 16) chunkSize = 16;
			int chunkCount = (count + chunkSize - 1) / chunkSize;

			Parallel.For(0, chunkCount, chunkIndex =>
			{
				int start = chunkIndex * chunkSize;
				int end = start + chunkSize;
				if (end > count) end = count;
				for (int i = start; i < end; ++i)
				{
					newArray[i] = objectMapper(arrayOfRowStore[i]);
				}//for
			});

			return newArray;
		}// ToMappedObjectArray<T>()

		/// <summary>Converts any Array or List of T into a single-column named TVP.</summary>
		public static DataTable AsTVP<T>(this IReadOnlyList<T> list, string tvpName)
		{
			if (list == null) ThrowArgumentNullException(nameof(list));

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
					for (int i = 0; i < count; ++i)
					{
						paramsContainer[0] = array[i];
						rows.Add(paramsContainer);
					}//for
				}
				else if (list is List<T> concreteList)
				{
					T[] items = concreteList.GetList_itemsArray();
					for (int i = 0; i < count; ++i)
					{
						paramsContainer[0] = items[i];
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

		[MethodImpl(MethodImplOptions.NoInlining)]
		static void ThrowArgumentNullException(string paramName) => throw new ArgumentNullException(paramName);
	}// class RowStoreListExtensions
}//ns