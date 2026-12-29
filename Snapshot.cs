using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;

namespace SecurityDriven.TinyORM
{
	using Utils;

	public sealed class Snapshot
	{
		static readonly Dictionary<string, int> s_emptyNameToIndex = new Dictionary<string, int>(0, StringComparer.Ordinal);
		static readonly Snapshot s_empty = new Snapshot(Util.ZeroLengthArray<string>.Value, Util.ZeroLengthArray<object>.Value, s_emptyNameToIndex);

		readonly string[] names;
		readonly object[] values;
		readonly Dictionary<string, int> nameToIndex;

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		Snapshot(string[] names, object[] values, Dictionary<string, int> nameToIndex)
		{
			this.names = names;
			this.values = values;
			this.nameToIndex = nameToIndex;
		}//ctor

		/// <summary>Creates a Snapshot of "rowStore", which can then be compared (diff'ed) against another object, RowStore, or Snapshot.</summary>
		public static Snapshot Create(RowStore rowStore)
		{
			var rowValues = rowStore.RowValues;
			if (rowValues == null) return s_empty;

			var schema = (ResultSetSchema)rowValues[rowValues.Length - 1];
			var fieldNames = schema.FieldNames;
			var fieldMap = schema.FieldMap;
			int fieldCount = fieldNames.Length;

			if (fieldCount == 0) return s_empty;

			if (fieldMap.Count == fieldCount)
			{
				var snapshotValues = new object[fieldCount];
				for (int i = 0; i < fieldCount; ++i)
				{
					var val = rowValues[i];
					snapshotValues[i] = object.ReferenceEquals(val, DBNull.Value) ? null : val;
				}//for
				return new Snapshot(fieldNames, snapshotValues, fieldMap);
			}

			return CreateFromDuplicateColumnRowStore(rowValues, fieldMap);
		}// Create(RowStore)

		[MethodImpl(MethodImplOptions.NoInlining)]
		static Snapshot CreateFromDuplicateColumnRowStore(object[] rowValues, Dictionary<string, int> fieldMap)
		{
			int uniqueCount = fieldMap.Count;
			var uniqueNames = new string[uniqueCount];
			var snapshotValues = new object[uniqueCount];
			var uniqueMap = new Dictionary<string, int>(uniqueCount, StringComparer.Ordinal);

			int i = 0;
			foreach (var kvp in fieldMap)
			{
				uniqueNames[i] = kvp.Key;
				var val = rowValues[kvp.Value];
				snapshotValues[i] = object.ReferenceEquals(val, DBNull.Value) ? null : val;
				uniqueMap.Add(kvp.Key, i);
				++i;
			}//foreach

			return new Snapshot(uniqueNames, snapshotValues, uniqueMap);
		}// CreateFromDuplicateColumnRowStore()

		/// <summary>Creates a Snapshot of "obj", which can then be compared (diff'ed) against another object or another Snapshot.</summary>
		public static Snapshot Create<T>(T obj) where T : class
		{
			if (obj == null) ThrowArgumentNullException(nameof(obj));
			if (obj is RowStore rowStore) return Create(rowStore);

			var getters = GetterPlan<T>.Getters;
			int count = getters.Length;
			if (count == 0) return s_empty;

			var snapshotValues = new object[count];
			for (int i = 0; i < count; ++i)
			{
				var val = getters[i](obj).Item1;
				snapshotValues[i] = object.ReferenceEquals(val, DBNull.Value) ? null : val;
			}//for

			return new Snapshot(GetterPlan<T>.Names, snapshotValues, GetterPlan<T>.NameToIndex);
		}// Create<T>()

		/// <summary>Returns a predicate for changed property names (those that name-match to another "snapshot" but have different values), or a "Snapshot.NoDifference" predicate.</summary>
		public Predicate<string> Diff(Snapshot snapshot)
		{
			if (snapshot == null) ThrowArgumentNullException(nameof(snapshot));
			if (object.ReferenceEquals(this, snapshot)) return NoDifference;

			var thisValues = this.values;
			var otherValues = snapshot.values;
			if (thisValues.Length == 0 || otherValues.Length == 0) return NoDifference;

			DiffCollector diff = default;

			if (object.ReferenceEquals(this.names, snapshot.names))
			{
				var sharedNames = this.names;
				for (int i = 0; i < thisValues.Length; ++i)
				{
					if (!object.Equals(thisValues[i], otherValues[i]))
					{
						diff.Add(sharedNames[i]);
					}
				}//for
				return diff.ToPredicate();
			}

			// Iterate the smaller snapshot and probe the larger snapshot's index map
			string[] smallNames;
			object[] smallValues;
			Dictionary<string, int> largeMap;
			object[] largeValues;

			if (thisValues.Length <= otherValues.Length)
			{
				smallNames = this.names;
				smallValues = thisValues;
				largeMap = snapshot.nameToIndex;
				largeValues = otherValues;
			}
			else
			{
				smallNames = snapshot.names;
				smallValues = otherValues;
				largeMap = this.nameToIndex;
				largeValues = thisValues;
			}

			for (int i = 0; i < smallNames.Length; ++i)
			{
				string key = smallNames[i];
				if (largeMap.TryGetValue(key, out int otherIndex) && !object.Equals(smallValues[i], largeValues[otherIndex]))
				{
					diff.Add(key);
				}
			}//for

			return diff.ToPredicate();
		}// Diff(snapshot)

		/// <summary>Returns a predicate for changed property names (those that name-match to "rowStore" but have different values), or a "Snapshot.NoDifference" predicate.</summary>
		public Predicate<string> Diff(RowStore rowStore)
		{
			var rowValues = rowStore.RowValues;
			var thisValues = this.values;
			if (rowValues == null || thisValues.Length == 0) return NoDifference;

			var schema = (ResultSetSchema)rowValues[rowValues.Length - 1];
			DiffCollector diff = default;

			if (object.ReferenceEquals(this.names, schema.FieldNames))
			{
				var sharedNames = this.names;
				for (int i = 0; i < thisValues.Length; ++i)
				{
					var val = rowValues[i];
					if (object.ReferenceEquals(val, DBNull.Value)) val = null;

					if (!object.Equals(val, thisValues[i]))
					{
						diff.Add(sharedNames[i]);
					}
				}//for
				return diff.ToPredicate();
			}

			var thisMap = this.nameToIndex;
			foreach (var kvp in schema.FieldMap)
			{
				if (thisMap.TryGetValue(kvp.Key, out int thisIndex))
				{
					var val = rowValues[kvp.Value];
					if (object.ReferenceEquals(val, DBNull.Value)) val = null;

					if (!object.Equals(val, thisValues[thisIndex]))
					{
						diff.Add(kvp.Key);
					}
				}
			}//foreach

			return diff.ToPredicate();
		}// Diff(RowStore)

		/// <summary>Returns a predicate for changed property names (those that name-match to "obj" but have different values), or a "Snapshot.NoDifference" predicate.</summary>
		public Predicate<string> Diff<T>(T obj) where T : class
		{
			if (obj == null) ThrowArgumentNullException(nameof(obj));
			if (obj is RowStore rowStore) return Diff(rowStore);

			var thisValues = this.values;
			var getters = GetterPlan<T>.Getters;
			if (thisValues.Length == 0 || getters.Length == 0) return NoDifference;

			var typeNames = GetterPlan<T>.Names;
			DiffCollector diff = default;

			if (object.ReferenceEquals(this.names, typeNames))
			{
				for (int i = 0; i < getters.Length; ++i)
				{
					var val = getters[i](obj).Item1;
					if (object.ReferenceEquals(val, DBNull.Value)) val = null;

					if (!object.Equals(val, thisValues[i]))
					{
						diff.Add(typeNames[i]);
					}
				}//for
				return diff.ToPredicate();
			}

			var thisMap = this.nameToIndex;
			for (int i = 0; i < typeNames.Length; ++i)
			{
				string key = typeNames[i];
				if (thisMap.TryGetValue(key, out int thisIndex))
				{
					var val = getters[i](obj).Item1;
					if (object.ReferenceEquals(val, DBNull.Value)) val = null;

					if (!object.Equals(val, thisValues[thisIndex]))
					{
						diff.Add(key);
					}
				}
			}//for

			return diff.ToPredicate();
		}// Diff<T>()

		/// <summary>Represents a predicate that Snapshot.Diff() returns when no differences are found.</summary>
		public static readonly Predicate<string> NoDifference = static _ => false;

		[MethodImpl(MethodImplOptions.NoInlining)]
		static void ThrowArgumentNullException(string paramName) => throw new ArgumentNullException(paramName);

		#region GetterPlan<T>
		static class GetterPlan<T> where T : class
		{
			public static readonly string[] Names;
			public static readonly Func<T, (object, Type)>[] Getters;
			public static readonly Dictionary<string, int> NameToIndex;

			static GetterPlan()
			{
				var getterDict = ReflectionHelper_Getter<T>.Getters;
				int count = getterDict.Count;
				if (count == 0)
				{
					Names = Util.ZeroLengthArray<string>.Value;
					Getters = Util.ZeroLengthArray<Func<T, (object, Type)>>.Value;
					NameToIndex = s_emptyNameToIndex;
					return;
				}

				var names = new string[count];
				var getters = new Func<T, (object, Type)>[count];
				var nameToIndex = new Dictionary<string, int>(count, StringComparer.Ordinal);

				int i = 0;
				foreach (var kvp in getterDict)
				{
					names[i] = kvp.Key;
					getters[i] = kvp.Value;
					nameToIndex.Add(kvp.Key, i);
					++i;
				}//foreach

				Names = names;
				Getters = getters;
				NameToIndex = nameToIndex;
			}//cctor
		}// class GetterPlan<T>
		#endregion

		#region DiffCollector
		struct DiffCollector
		{
			int count;
			string diff0;
			string diff1;
			HashSet<string> diffSet;

			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			public void Add(string key)
			{
				int c = this.count;
				if (c == 0)
				{
					this.diff0 = key;
					this.count = 1;
				}
				else if (c == 1)
				{
					this.diff1 = key;
					this.count = 2;
				}
				else
				{
					AddToSet(key);
				}
			}// Add()

			[MethodImpl(MethodImplOptions.NoInlining)]
			void AddToSet(string key)
			{
				if (this.diffSet == null)
				{
					this.diffSet = new HashSet<string>(StringComparer.Ordinal) { this.diff0, this.diff1 };
				}
				this.diffSet.Add(key);
				this.count = this.diffSet.Count;
			}// AddToSet()

			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			public readonly Predicate<string> ToPredicate()
			{
				int c = this.count;
				if (c == 0) return NoDifference;
				if (c == 1)
				{
					string d0 = this.diff0;
					return propertyName => string.Equals(propertyName, d0, StringComparison.Ordinal);
				}
				if (c == 2)
				{
					string d0 = this.diff0;
					string d1 = this.diff1;
					return propertyName => string.Equals(propertyName, d0, StringComparison.Ordinal)
						|| string.Equals(propertyName, d1, StringComparison.Ordinal);
				}
				return this.diffSet.Contains;
			}// ToPredicate()
		}// struct DiffCollector
		#endregion
	}// class Snapshot
}//ns