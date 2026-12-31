using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Dynamic;
using System.Linq.Expressions;
using System.Runtime.CompilerServices;

namespace SecurityDriven.TinyORM
{
	#region struct RowStore
	public struct RowStore : IReadOnlyDictionary<string, object>, IDynamicMetaObjectProvider, IEquatable<RowStore>
	{
		internal static readonly FieldNotFound NotFound = new FieldNotFound();
		public object[] RowValues;

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		internal RowStore(object[] rowValues) => this.RowValues = rowValues;

		public readonly ResultSetSchema Schema
		{
			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			get
			{
				var rowValues = this.RowValues;
				return rowValues != null ? (ResultSetSchema)rowValues[rowValues.Length - 1] : null;
			}
		}// Schema

		public readonly IEnumerable<string> Keys
		{
			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			get
			{
				var rowValues = this.RowValues;
				return rowValues != null ? ((ResultSetSchema)rowValues[rowValues.Length - 1]).FieldNames : Array.Empty<string>();
			}
		}// Keys

		public readonly IEnumerable<object> Values
		{
			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			get { return GetValuesIterator(this.RowValues); }
		}// Values

		public readonly int Count
		{
			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			get
			{
				var rowValues = this.RowValues;
				return rowValues != null ? rowValues.Length - 1 : 0;
			}
		}// Count

		public readonly object this[int i]
		{
			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			get
			{
				var rowValues = this.RowValues;
				if (rowValues == null || (uint)i >= (uint)(rowValues.Length - 1)) ThrowIndexOutOfRangeException();
				var result = rowValues[i];
				return object.ReferenceEquals(result, DBNull.Value) ? null : result;
			}
		}// this[int]

		public readonly object this[string key]
		{
			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			get
			{
				var rowValues = this.RowValues;
				if (rowValues == null)
				{
					ArgumentNullException.ThrowIfNull(key);
					return NotFound;
				}
				if (!((ResultSetSchema)rowValues[rowValues.Length - 1]).FieldMap.TryGetValue(key, out var index))
				{
					return NotFound;
				}
				var result = rowValues[index];
				return object.ReferenceEquals(result, DBNull.Value) ? null : result;
			}//get
			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			set
			{
				var rowValues = this.RowValues;
				if (rowValues == null)
				{
					ArgumentNullException.ThrowIfNull(key);
					ThrowColumnNotFoundException(key);
				}
				if (!((ResultSetSchema)rowValues[rowValues.Length - 1]).FieldMap.TryGetValue(key, out var index))
				{
					ThrowColumnNotFoundException(key);
				}
				rowValues[index] = value ?? DBNull.Value;
			}//set
		}// this[string]

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public readonly Enumerator GetEnumerator() => new Enumerator(this.RowValues);

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		readonly IEnumerator<KeyValuePair<string, object>> IEnumerable<KeyValuePair<string, object>>.GetEnumerator() => new Enumerator(this.RowValues);

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		readonly System.Collections.IEnumerator System.Collections.IEnumerable.GetEnumerator() => new Enumerator(this.RowValues);

		public readonly override string ToString() => string.Join(Environment.NewLine, this);

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public readonly override int GetHashCode() => RuntimeHelpers.GetHashCode(this.RowValues);

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public readonly override bool Equals(object obj) => obj is RowStore rowStore && Equals(rowStore);

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public readonly bool Equals(RowStore other) => object.ReferenceEquals(this.RowValues, other.RowValues);

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static bool operator ==(in RowStore rs1, in RowStore rs2) => object.ReferenceEquals(rs1.RowValues, rs2.RowValues);

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static bool operator !=(in RowStore rs1, in RowStore rs2) => !object.ReferenceEquals(rs1.RowValues, rs2.RowValues);

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public readonly bool ContainsKey(string key)
		{
			var rowValues = this.RowValues;
			if (rowValues == null)
			{
				ArgumentNullException.ThrowIfNull(key);
				return false;
			}
			return ((ResultSetSchema)rowValues[rowValues.Length - 1]).FieldMap.ContainsKey(key);
		}// ContainsKey()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public readonly bool TryGetValue(string key, out object value)
		{
			var rowValues = this.RowValues;
			if (rowValues == null)
			{
				ArgumentNullException.ThrowIfNull(key);
				value = NotFound;
				return false;
			}
			if (!((ResultSetSchema)rowValues[rowValues.Length - 1]).FieldMap.TryGetValue(key, out var index))
			{
				value = NotFound;
				return false;
			}
			var result = rowValues[index];
			value = object.ReferenceEquals(result, DBNull.Value) ? null : result;
			return true;
		}// TryGetValue()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public readonly DynamicMetaObject GetMetaObject(Expression parameter) => new RowStoreMetaObject(parameter, BindingRestrictions.Empty, this);

		/// <summary>
		/// Converts RowStore into an instance of T on a best-effort-match basis. Does not throw on any mismatches.
		/// </summary>
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public readonly T ToObject<T>() where T : class, new()
		{
			var rowValues = this.RowValues;
			var schema = (ResultSetSchema)rowValues[rowValues.Length - 1];
			return schema.GetRowValuesPlan<T>().CreateAndPopulate(rowValues);
		}// ToObject<T>()

		/// <summary>
		/// Converts RowStore into an instance of T on a best-effort-match basis. Does not throw on any mismatches.
		/// </summary>
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public readonly T ToObject<T>(Func<T> objectFactory) where T : class
		{
			ArgumentNullException.ThrowIfNull(objectFactory);

			var rowValues = this.RowValues;
			var schema = (ResultSetSchema)rowValues[rowValues.Length - 1];
			var populator = schema.GetRowValuesPlan<T>().GetPopulator();
			var result = objectFactory();
			populator(rowValues, result);
			return result;
		}// ToObject<T>(Func<T>)

		/// <summary>
		/// Converts RowStore into an instance of T, and checks existence of all required (non-optional) properties. Failed checks throw an exception.
		/// </summary>
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public readonly T ToCheckedObject<T>(string[] optionalProperties = null) where T : class, new()
		{
			var rowValues = this.RowValues;
			var schema = (ResultSetSchema)rowValues[rowValues.Length - 1];
			var plan = schema.GetRowValuesPlan<T>();

			if (plan.AllPropertiesMatched)
			{
				return plan.CreateAndPopulate(rowValues);
			}

			return ToCheckedObjectSlow(rowValues, schema, plan, optionalProperties);
		}// ToCheckedObject<T>()

		/// <summary>
		/// Converts RowStore into an instance of T, and checks existence of all required (non-optional) properties. Failed checks throw an exception.
		/// </summary>
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public readonly T ToCheckedObject<T>(Func<T> objectFactory, string[] optionalProperties = null) where T : class
		{
			ArgumentNullException.ThrowIfNull(objectFactory);

			var rowValues = this.RowValues;
			var schema = (ResultSetSchema)rowValues[rowValues.Length - 1];
			var plan = schema.GetRowValuesPlan<T>();

			if (plan.AllPropertiesMatched)
			{
				var populator = plan.GetPopulator();
				var result = objectFactory();
				populator(rowValues, result);
				return result;
			}

			return ToCheckedObjectSlow(rowValues, schema, plan, objectFactory, optionalProperties);
		}// ToCheckedObject<T>(Func<T>)

		[MethodImpl(MethodImplOptions.NoInlining)]
		static T ToCheckedObjectSlow<T>(object[] rowValues, ResultSetSchema schema, RowValuesPlan<T> plan, string[] optionalProperties) where T : class, new()
		{
			var missingProperties = plan.GetMissingProperties(schema);
			if (missingProperties.Length > 0)
			{
				ValidateMissingProperties<T>(missingProperties, optionalProperties);
			}

			return plan.GetCheckedCreateAndPopulate()(rowValues);
		}// ToCheckedObjectSlow<T>()

		[MethodImpl(MethodImplOptions.NoInlining)]
		static T ToCheckedObjectSlow<T>(object[] rowValues, ResultSetSchema schema, RowValuesPlan<T> plan, Func<T> objectFactory, string[] optionalProperties) where T : class
		{
			var missingProperties = plan.GetMissingProperties(schema);
			if (missingProperties.Length > 0)
			{
				ValidateMissingProperties<T>(missingProperties, optionalProperties);
			}

			var populator = plan.GetCheckedPopulator();
			var result = objectFactory();
			populator(rowValues, result);
			return result;
		}// ToCheckedObjectSlow<T>(Func<T>)

		[MethodImpl(MethodImplOptions.NoInlining)]
		static void ValidateMissingProperties<T>(string[] missingProperties, string[] optionalProperties)
		{
			if (optionalProperties == null || optionalProperties.Length == 0)
			{
				ThrowMissingPropertyException(typeof(T), missingProperties[0]);
			}

			if ((long)missingProperties.Length * optionalProperties.Length <= 64)
			{
				for (int i = 0; i < missingProperties.Length; ++i)
				{
					string missing = missingProperties[i];
					bool found = false;
					for (int j = 0; j < optionalProperties.Length; ++j)
					{
						if (string.Equals(missing, optionalProperties[j], StringComparison.Ordinal))
						{
							found = true;
							break;
						}
					}//for j
					if (!found)
					{
						ThrowMissingPropertyException(typeof(T), missing);
					}
				}//for i
				return;
			}

			var optionalPropertyHashSet = new HashSet<string>(optionalProperties, StringComparer.Ordinal);
			for (int i = 0; i < missingProperties.Length; ++i)
			{
				if (!optionalPropertyHashSet.Contains(missingProperties[i]))
				{
					ThrowMissingPropertyException(typeof(T), missingProperties[i]);
				}
			}//for
		}// ValidateMissingProperties<T>()

		static IEnumerable<object> GetValuesIterator(object[] rowValues)
		{
			if (rowValues == null || rowValues.Length <= 1) return Array.Empty<object>();
			return IterateValues(rowValues);

			static IEnumerable<object> IterateValues(object[] values)
			{
				int count = values.Length - 1;
				for (int i = 0; i < count; ++i)
				{
					var val = values[i];
					yield return object.ReferenceEquals(val, DBNull.Value) ? null : val;
				}//for
			}// IterateValues()
		}// GetValuesIterator()

		[DoesNotReturn]
		[MethodImpl(MethodImplOptions.NoInlining)]
		static void ThrowIndexOutOfRangeException() => throw new IndexOutOfRangeException("Index was outside the bounds of the array.");

		[DoesNotReturn]
		[MethodImpl(MethodImplOptions.NoInlining)]
		static void ThrowColumnNotFoundException(string arg) => throw new ArgumentException("\"" + arg + "\" column is not found.");

		[DoesNotReturn]
		[MethodImpl(MethodImplOptions.NoInlining)]
		static void ThrowMissingPropertyException(Type targetType, string propertyName) =>
			throw new Exception($"RowStore has no match for class [{targetType}] property [{propertyName}].");

		#region struct Enumerator
		public struct Enumerator : IEnumerator<KeyValuePair<string, object>>
		{
			readonly string[] fieldNames;
			readonly object[] rowValues;
			int index;
			KeyValuePair<string, object> current;

			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			internal Enumerator(object[] rowValues)
			{
				if (rowValues != null)
				{
					this.rowValues = rowValues;
					this.fieldNames = ((ResultSetSchema)rowValues[rowValues.Length - 1]).FieldNames;
				}
				else
				{
					this.rowValues = null;
					this.fieldNames = Array.Empty<string>();
				}
				this.index = 0;
				this.current = default;
			}//ctor

			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			public bool MoveNext()
			{
				int i = this.index;
				var names = this.fieldNames;
				if ((uint)i < (uint)names.Length)
				{
					var val = this.rowValues[i];
					this.current = new KeyValuePair<string, object>(names[i], object.ReferenceEquals(val, DBNull.Value) ? null : val);
					this.index = i + 1;
					return true;
				}
				this.current = default;
				return false;
			}// MoveNext()

			public readonly KeyValuePair<string, object> Current
			{
				[MethodImpl(MethodImplOptions.AggressiveInlining)]
				get { return this.current; }
			}// Current

			readonly object System.Collections.IEnumerator.Current => this.current;

			public void Reset()
			{
				this.index = 0;
				this.current = default;
			}// Reset()

			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			public readonly void Dispose() { }
		}// struct Enumerator
		#endregion
	}// struct RowStore
	#endregion

	#region FieldNotFound
	public sealed class FieldNotFound
	{
		internal FieldNotFound() { }
		[SuppressMessage("Microsoft.Design", "CA1065:DoNotRaiseExceptionsInUnexpectedLocations")]
		public sealed override string ToString() => throw new NotImplementedException(@"Field not found. Use ""obj is FieldNotFound"" instead of .ToString().");
	}// class FieldNotFound
	#endregion
}//ns