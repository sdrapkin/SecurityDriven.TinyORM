using Microsoft.Data.SqlClient;
using Microsoft.Data.SqlTypes;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Numerics;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Threading;

namespace SecurityDriven.TinyORM.Utils
{
	internal static partial class SqlDataReaderDeserializer
	{
		const int MAX_LINEAR_ENTRIES = 8;
		const int MAX_OVERFLOW_ENTRIES = 256;
		const int MAX_NOTNULL_PLANS = 16;
		internal const int ADAPTIVE_NOTNULL_THRESHOLD = 64;

		const byte DATA_TYPE_UNCHECKED = 0;
		const byte DATA_TYPE_NON_JSON = 1;
		const byte DATA_TYPE_JSON = 2;

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static SchemaEntry<T> GetEntry<T>(SqlDataReader reader) where T : class, new() =>
			TypeCache<T>.GetEntry(reader);

		internal sealed class SchemaEntry<T>(
			string[] columnNames,
			Type[] columnTypes,
			byte[] dataTypeFlags,
			ulong mappedColumnMask,
			Func<SqlDataReader, T> createAndPopulate) where T : class, new()
		{
			public readonly string[] ColumnNames = columnNames;
			public readonly Type[] ColumnTypes = columnTypes;
			public readonly byte[] DataTypeFlags = dataTypeFlags;
			public readonly ulong MappedColumnMask = mappedColumnMask;
			public readonly Func<SqlDataReader, T> CreateAndPopulate = createAndPopulate;

			Action<SqlDataReader, T> populate;
			NotNullPlan<T> firstNotNullPlan;
			ConcurrentDictionary<ulong, NotNullPlan<T>> extraNotNullPlans;

			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			public Action<SqlDataReader, T> GetPopulator() =>
				Volatile.Read(ref this.populate) ?? GetOrCreatePopulator();

			[MethodImpl(MethodImplOptions.NoInlining)]
			Action<SqlDataReader, T> GetOrCreatePopulator()
			{
				var created = EmitPopulator<T>(this.ColumnNames, this.ColumnTypes, this.DataTypeFlags, notNullMask: 0);
				return Interlocked.CompareExchange(ref this.populate, created, null) ?? created;
			}// GetOrCreatePopulator()

			[MethodImpl(MethodImplOptions.NoInlining)]
			public Func<SqlDataReader, T> GetAdaptiveCreateAndPopulate(SqlDataReader reader)
			{
				ulong notNullMask = ComputeNotNullMask(reader, this.MappedColumnMask);
				if (notNullMask == 0) return this.CreateAndPopulate;

				var plan = GetOrCreateNotNullPlan(notNullMask);
				return plan != null ? plan.GetCreateAndPopulate(this) : this.CreateAndPopulate;
			}// GetAdaptiveCreateAndPopulate()

			[MethodImpl(MethodImplOptions.NoInlining)]
			public Action<SqlDataReader, T> GetAdaptivePopulator(SqlDataReader reader)
			{
				ulong notNullMask = ComputeNotNullMask(reader, this.MappedColumnMask);
				if (notNullMask == 0) return GetPopulator();

				var plan = GetOrCreateNotNullPlan(notNullMask);
				return plan != null ? plan.GetPopulator(this) : GetPopulator();
			}// GetAdaptivePopulator()

			NotNullPlan<T> GetOrCreateNotNullPlan(ulong notNullMask)
			{
				var first = Volatile.Read(ref this.firstNotNullPlan);
				if (first != null && first.Mask == notNullMask) return first;

				if (first == null)
				{
					var created = new NotNullPlan<T>(notNullMask);
					var existing = Interlocked.CompareExchange(ref this.firstNotNullPlan, created, null);
					if (existing == null) return created;
					if (existing.Mask == notNullMask) return existing;

					return GetOrCreateExtraNotNullPlans().GetOrAdd(notNullMask, created);
				}

				var extra = GetOrCreateExtraNotNullPlans();
				if (extra.TryGetValue(notNullMask, out var cached)) return cached;
				if (extra.Count >= MAX_NOTNULL_PLANS) return null;

				return extra.GetOrAdd(notNullMask, new NotNullPlan<T>(notNullMask));
			}// GetOrCreateNotNullPlan()

			ConcurrentDictionary<ulong, NotNullPlan<T>> GetOrCreateExtraNotNullPlans()
			{
				var extra = Volatile.Read(ref this.extraNotNullPlans);
				if (extra != null) return extra;

				var created = new ConcurrentDictionary<ulong, NotNullPlan<T>>();
				return Interlocked.CompareExchange(ref this.extraNotNullPlans, created, null) ?? created;
			}// GetOrCreateExtraNotNullPlans()

			static ulong ComputeNotNullMask(SqlDataReader reader, ulong mappedColumnMask)
			{
				if (mappedColumnMask == 0) return 0;

				var schema = reader.GetColumnSchema();
				int count = schema.Count;
				ulong mask = 0;
				ulong remaining = mappedColumnMask;
				while (remaining != 0)
				{
					int i = BitOperations.TrailingZeroCount(remaining);
					if (i >= count) break;
					if (schema[i].AllowDBNull == false)
					{
						mask |= 1UL << i;
					}
					remaining &= remaining - 1;
				}//while
				return mask;
			}// ComputeNotNullMask()
		}// class SchemaEntry<T>

		sealed class NotNullPlan<T>(ulong mask) where T : class, new()
		{
			public readonly ulong Mask = mask;
			Func<SqlDataReader, T> createAndPopulate;
			Action<SqlDataReader, T> populate;

			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			public Func<SqlDataReader, T> GetCreateAndPopulate(SchemaEntry<T> entry) =>
				Volatile.Read(ref this.createAndPopulate) ?? GetOrCreateCreator(entry);

			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			public Action<SqlDataReader, T> GetPopulator(SchemaEntry<T> entry) =>
				Volatile.Read(ref this.populate) ?? GetOrCreatePopulator(entry);

			[MethodImpl(MethodImplOptions.NoInlining)]
			Func<SqlDataReader, T> GetOrCreateCreator(SchemaEntry<T> entry)
			{
				var created = EmitCreateAndPopulate<T>(entry.ColumnNames, entry.ColumnTypes, entry.DataTypeFlags, this.Mask);
				return Interlocked.CompareExchange(ref this.createAndPopulate, created, null) ?? created;
			}// GetOrCreateCreator()

			[MethodImpl(MethodImplOptions.NoInlining)]
			Action<SqlDataReader, T> GetOrCreatePopulator(SchemaEntry<T> entry)
			{
				var created = EmitPopulator<T>(entry.ColumnNames, entry.ColumnTypes, entry.DataTypeFlags, this.Mask);
				return Interlocked.CompareExchange(ref this.populate, created, null) ?? created;
			}// GetOrCreatePopulator()
		}// class NotNullPlan<T>

		#region Per-Type Schema Cache
		static class TypeCache<T> where T : class, new()
		{
			static readonly Lock s_syncLock = new();
			static readonly bool s_hasDataTypeSensitiveProperty;
			static readonly Dictionary<string, PropertyInfo> s_settableProperties = BuildSettablePropertyMap(out s_hasDataTypeSensitiveProperty);
			public static readonly ConstructorInfo DefaultCtor =
				typeof(T).GetConstructor(BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic, null, Type.EmptyTypes, null);

			static SchemaEntry<T>[] s_linearEntries = Array.Empty<SchemaEntry<T>>();
			static ConcurrentDictionary<SchemaKey, SchemaEntry<T>> s_overflow;
			[ThreadStatic] static SchemaEntry<T> t_lastEntry;

			static Dictionary<string, PropertyInfo> BuildSettablePropertyMap(out bool hasDataTypeSensitiveProperty)
			{
				var props = ReflectionHelper_Shared.GetDistinctProperties(typeof(T), forSetter: true);
				var map = new Dictionary<string, PropertyInfo>(props.Length, StringComparer.Ordinal);
				bool dataTypeSensitive = false;

				for (int i = 0; i < props.Length; ++i)
				{
					var p = props[i];
					map.Add(p.Name, p);

					var pt = p.PropertyType;
					if (pt == typeof(byte[]) || pt == typeof(JsonDocument) || pt == typeof(SqlJson))
					{
						dataTypeSensitive = true;
					}
				}//for

				hasDataTypeSensitiveProperty = dataTypeSensitive;
				return map;
			}// BuildSettablePropertyMap()

			public static Dictionary<string, PropertyInfo> SettableProperties => s_settableProperties;

			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			public static SchemaEntry<T> GetEntry(SqlDataReader reader)
			{
				int fieldCount = reader.FieldCount;
				var last = t_lastEntry;
				if (last != null && last.ColumnNames.Length == fieldCount && Matches(last, reader))
				{
					return last;
				}

				return GetEntrySlow(reader, fieldCount, last);
			}// GetEntry()

			[MethodImpl(MethodImplOptions.NoInlining)]
			static SchemaEntry<T> GetEntrySlow(SqlDataReader reader, int fieldCount, SchemaEntry<T> last)
			{
				var entries = Volatile.Read(ref s_linearEntries);

				for (int i = 0; i < entries.Length; ++i)
				{
					var entry = entries[i];
					if (!object.ReferenceEquals(entry, last) && entry.ColumnNames.Length == fieldCount && Matches(entry, reader))
					{
						t_lastEntry = entry;
						return entry;
					}
				}//for

				var resolved = GetOrAddSlow(reader, fieldCount);
				t_lastEntry = resolved;
				return resolved;
			}// GetEntrySlow()

			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			static bool Matches(SchemaEntry<T> entry, SqlDataReader reader)
			{
				var names = entry.ColumnNames;
				var types = entry.ColumnTypes;
				if (names.Length != types.Length) return false;

				var dataTypeFlags = entry.DataTypeFlags;
				if (dataTypeFlags != null)
				{
					return MatchesWithDataTypeFlags(names, types, dataTypeFlags, reader);
				}

				for (int i = 0; i < names.Length; ++i)
				{
					if (!object.ReferenceEquals(types[i], reader.GetFieldType(i))) return false;
					if (!string.Equals(names[i], reader.GetName(i))) return false;
				}//for
				return true;
			}// Matches()

			[MethodImpl(MethodImplOptions.NoInlining)]
			static bool MatchesWithDataTypeFlags(string[] names, Type[] types, byte[] dataTypeFlags, SqlDataReader reader)
			{
				if (dataTypeFlags.Length != names.Length) return false;
				for (int i = 0; i < names.Length; ++i)
				{
					if (!object.ReferenceEquals(types[i], reader.GetFieldType(i))) return false;
					if (!string.Equals(names[i], reader.GetName(i))) return false;

					byte expectedFlag = dataTypeFlags[i];
					if (expectedFlag != DATA_TYPE_UNCHECKED)
					{
						bool isJson = string.Equals(reader.GetDataTypeName(i), "json", StringComparison.OrdinalIgnoreCase);
						if (isJson != (expectedFlag == DATA_TYPE_JSON))
						{
							return false;
						}
					}
				}//for

				return true;
			}// MatchesWithDataTypeFlags()

			[MethodImpl(MethodImplOptions.NoInlining)]
			static SchemaEntry<T> GetOrAddSlow(SqlDataReader reader, int fieldCount)
			{
				var names = fieldCount == 0 ? Array.Empty<string>() : new string[fieldCount];
				var types = fieldCount == 0 ? Array.Empty<Type>() : new Type[fieldCount];
				byte[] dataTypeFlags = null;

				HashCode hc = default;
				hc.Add(fieldCount);
				for (int i = 0; i < fieldCount; ++i)
				{
					string name = reader.GetName(i);
					Type type = reader.GetFieldType(i);
					names[i] = name;
					types[i] = type;
					hc.Add(name, StringComparer.Ordinal);
					hc.Add(RuntimeHelpers.GetHashCode(type));

					// Only inspect SQL data type name when a string-typed column binds to byte[] / SqlJson / JsonDocument
					if (s_hasDataTypeSensitiveProperty && type == typeof(string) && s_settableProperties.TryGetValue(name, out var prop))
					{
						var pt = prop.PropertyType;
						if (pt == typeof(byte[]) || pt == typeof(JsonDocument) || pt == typeof(SqlJson))
						{
							dataTypeFlags ??= new byte[fieldCount];
							byte flag = string.Equals(reader.GetDataTypeName(i), "json", StringComparison.OrdinalIgnoreCase)
								? DATA_TYPE_JSON
								: DATA_TYPE_NON_JSON;
							dataTypeFlags[i] = flag;
							hc.Add(i);
							hc.Add(flag);
						}
					}
				}//for

				var key = new SchemaKey(names, types, dataTypeFlags, hc.ToHashCode());
				var overflow = Volatile.Read(ref s_overflow);
				if (overflow != null && overflow.TryGetValue(key, out var existingOverflow))
				{
					return existingOverflow;
				}

				lock (s_syncLock)
				{
					var entries = s_linearEntries;
					for (int i = 0; i < entries.Length; ++i)
					{
						var entry = entries[i];
						if (entry.ColumnNames.Length == fieldCount
							&& SchemaKey.Equals(entry.ColumnNames, entry.ColumnTypes, entry.DataTypeFlags, names, types, dataTypeFlags))
						{
							return entry;
						}
					}//for

					overflow = s_overflow;
					if (overflow != null && overflow.TryGetValue(key, out existingOverflow))
					{
						return existingOverflow;
					}

					ulong mappedColumnMask = ComputeMappedColumnMask(names);
					var deserializer = EmitCreateAndPopulate<T>(names, types, dataTypeFlags, notNullMask: 0);
					var created = new SchemaEntry<T>(names, types, dataTypeFlags, mappedColumnMask, deserializer);

					if (entries.Length < MAX_LINEAR_ENTRIES)
					{
						var nextEntries = new SchemaEntry<T>[entries.Length + 1];
						if (entries.Length > 0) Array.Copy(entries, nextEntries, entries.Length);
						nextEntries[entries.Length] = created;
						Volatile.Write(ref s_linearEntries, nextEntries);
					}
					else if (overflow == null || overflow.Count >= MAX_OVERFLOW_ENTRIES)
					{
						overflow = new ConcurrentDictionary<SchemaKey, SchemaEntry<T>>();
						overflow.TryAdd(key, created);
						Volatile.Write(ref s_overflow, overflow);
					}
					else
					{
						overflow.TryAdd(key, created);
					}

					return created;
				}//lock
			}// GetOrAddSlow()

			static ulong ComputeMappedColumnMask(string[] columnNames)
			{
				int limit = Math.Min(columnNames.Length, 64);
				ulong mask = 0;
				for (int i = 0; i < limit; ++i)
				{
					if (s_settableProperties.TryGetValue(columnNames[i], out var prop) && prop.GetSetMethod(nonPublic: true) != null)
					{
						var pt = prop.PropertyType;
						if (!(pt.IsGenericType && pt.GetGenericTypeDefinition() == typeof(SqlVector<>)))
						{
							mask |= 1UL << i;
						}
					}
				}//for
				return mask;
			}// ComputeMappedColumnMask()
		}// class TypeCache<T>

		readonly struct SchemaKey(string[] columnNames, Type[] columnTypes, byte[] dataTypeFlags, int hashCode) : IEquatable<SchemaKey>
		{
			readonly string[] columnNames = columnNames;
			readonly Type[] columnTypes = columnTypes;
			readonly byte[] dataTypeFlags = dataTypeFlags;
			readonly int hashCode = hashCode;

			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			public static bool Equals(string[] namesA, Type[] typesA, byte[] dtA, string[] namesB, Type[] typesB, byte[] dtB)
			{
				if (namesA.Length != namesB.Length || (dtA == null) != (dtB == null)) return false;
				if (dtA != null && !dtA.AsSpan().SequenceEqual(dtB)) return false;

				for (int i = 0; i < namesA.Length; ++i)
				{
					if (!object.ReferenceEquals(typesA[i], typesB[i])) return false;
					if (!object.ReferenceEquals(namesA[i], namesB[i]) && !string.Equals(namesA[i], namesB[i], StringComparison.Ordinal)) return false;
				}//for
				return true;
			}// Equals()

			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			public bool Equals(SchemaKey other) =>
				this.hashCode == other.hashCode
				&& Equals(this.columnNames, this.columnTypes, this.dataTypeFlags, other.columnNames, other.columnTypes, other.dataTypeFlags);

			public override bool Equals(object obj) => obj is SchemaKey other && Equals(other);
			public override int GetHashCode() => this.hashCode;
		}// struct SchemaKey
		#endregion
	}// partial class SqlDataReaderDeserializer
}//ns