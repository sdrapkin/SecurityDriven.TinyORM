using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Dynamic;
using System.Linq.Expressions;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Threading;

namespace SecurityDriven.TinyORM
{
	// Per-call-site inline schema caching for dynamic RowStore access
	sealed class RowStoreMetaObject : DynamicMetaObject
	{
		static readonly MethodInfo s_cacheGetValueMethod = typeof(MemberCache).GetMethod(nameof(MemberCache.GetValue), BindingFlags.Instance | BindingFlags.Public);
		static readonly MethodInfo s_cacheSetValueMethod = typeof(MemberCache).GetMethod(nameof(MemberCache.SetValue), BindingFlags.Instance | BindingFlags.Public);

		public RowStoreMetaObject(Expression expression, BindingRestrictions restrictions) : base(expression, restrictions) { }
		public RowStoreMetaObject(Expression expression, BindingRestrictions restrictions, object value) : base(expression, restrictions, value) { }

		ResultSetSchema TryGetInitialSchema()
		{
			if (this.HasValue && this.Value is RowStore rowStore)
			{
				var rowValues = rowStore.RowValues;
				if (rowValues != null && rowValues.Length > 0)
				{
					return rowValues[rowValues.Length - 1] as ResultSetSchema;
				}
			}

			return null;
		}// TryGetInitialSchema()

		DynamicMetaObject CreateGetMemberMetaObject(string memberName)
		{
			var cache = new MemberCache(memberName, TryGetInitialSchema());
			return new DynamicMetaObject(
				Expression.Call(
					Expression.Constant(cache),
					s_cacheGetValueMethod,
					Expression.Convert(Expression, LimitType)),
				BindingRestrictions.GetTypeRestriction(Expression, LimitType));
		}// CreateGetMemberMetaObject()

		public sealed override DynamicMetaObject BindGetMember(GetMemberBinder binder) =>
			CreateGetMemberMetaObject(binder.Name);

		// Supports both C# method calls on dynamic RowStore and VB late-bound property access
		public sealed override DynamicMetaObject BindInvokeMember(InvokeMemberBinder binder, DynamicMetaObject[] args)
		{
			if (args.Length > 0)
			{
				return binder.FallbackInvokeMember(this, args);
			}

			var getMemberFallback = CreateGetMemberMetaObject(binder.Name);
			return binder.FallbackInvokeMember(this, args, getMemberFallback);
		}// BindInvokeMember()

		public sealed override DynamicMetaObject BindSetMember(SetMemberBinder binder, DynamicMetaObject value)
		{
			var cache = new MemberCache(binder.Name, TryGetInitialSchema());
			var valueExpression = value.Expression.Type == typeof(object)
				? value.Expression
				: Expression.Convert(value.Expression, typeof(object));

			return new DynamicMetaObject(
				Expression.Call(
					Expression.Constant(cache),
					s_cacheSetValueMethod,
					Expression.Convert(Expression, LimitType),
					valueExpression),
				BindingRestrictions.GetTypeRestriction(Expression, LimitType).Merge(value.Restrictions));
		}// BindSetMember()

		public sealed override IEnumerable<string> GetDynamicMemberNames()
		{
			if (this.HasValue && this.Value is RowStore rowStore && rowStore.RowValues != null)
			{
				return rowStore.Schema.FieldNames;
			}

			return Array.Empty<string>();
		}// GetDynamicMemberNames()

		#region MemberCache
		sealed class SchemaEntry
		{
			public readonly object Schema;
			public readonly int Index;

			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			public SchemaEntry(object schema, int index)
			{
				this.Schema = schema;
				this.Index = index;
			}//ctor
		}// class SchemaEntry

		sealed class MemberCache
		{
			static readonly SchemaEntry s_emptyEntry = new(new object(), -1);

			readonly string columnName;
			ResultSetSchema seenSchema;
			SchemaEntry cachedEntry;

			public MemberCache(string columnName, ResultSetSchema initialSchema)
			{
				this.columnName = columnName;
				if (initialSchema != null)
				{
					int index = initialSchema.FieldMap.TryGetValue(columnName, out int foundIndex) ? foundIndex : -1;
					this.cachedEntry = new SchemaEntry(initialSchema, index);
				}
				else
				{
					this.cachedEntry = s_emptyEntry;
				}
			}//ctor

			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			public object GetValue(RowStore rowStore)
			{
				var rowValues = rowStore.RowValues;
				int fieldCount = rowValues.Length - 1;
				object schemaObj = rowValues[fieldCount];
				var entry = Volatile.Read(ref this.cachedEntry);

				if (object.ReferenceEquals(entry.Schema, schemaObj))
				{
					int index = entry.Index;
					if ((uint)index < (uint)fieldCount)
					{
						var result = rowValues[index];
						return object.ReferenceEquals(result, DBNull.Value) ? null : result;
					}

					return RowStore.NotFound;
				}

				return GetValueSlow(rowValues, schemaObj);
			}// GetValue()

			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			public object SetValue(RowStore rowStore, object value)
			{
				var rowValues = rowStore.RowValues;
				int fieldCount = rowValues.Length - 1;
				object schemaObj = rowValues[fieldCount];
				var entry = Volatile.Read(ref this.cachedEntry);

				if (object.ReferenceEquals(entry.Schema, schemaObj))
				{
					int index = entry.Index;
					if ((uint)index < (uint)fieldCount)
					{
						rowValues[index] = value ?? DBNull.Value;
						return value;
					}

					return ThrowColumnNotFoundException(this.columnName);
				}

				return SetValueSlow(rowValues, schemaObj, value);
			}// SetValue()

			[MethodImpl(MethodImplOptions.NoInlining)]
			object GetValueSlow(object[] rowValues, object schemaObj)
			{
				int index = ResolveIndex(schemaObj);
				if ((uint)index < (uint)(rowValues.Length - 1))
				{
					var result = rowValues[index];
					return object.ReferenceEquals(result, DBNull.Value) ? null : result;
				}

				return RowStore.NotFound;
			}// GetValueSlow()

			[MethodImpl(MethodImplOptions.NoInlining)]
			object SetValueSlow(object[] rowValues, object schemaObj, object value)
			{
				int index = ResolveIndex(schemaObj);
				if ((uint)index < (uint)(rowValues.Length - 1))
				{
					rowValues[index] = value ?? DBNull.Value;
					return value;
				}

				return ThrowColumnNotFoundException(this.columnName);
			}// SetValueSlow()

			[MethodImpl(MethodImplOptions.NoInlining)]
			int ResolveIndex(object schemaObj)
			{
				var schema = (ResultSetSchema)schemaObj;
				int index = schema.FieldMap.TryGetValue(this.columnName, out int foundIndex) ? foundIndex : -1;

				if (object.ReferenceEquals(this.seenSchema, schema))
				{
					Volatile.Write(ref this.cachedEntry, new SchemaEntry(schema, index));
				}
				else
				{
					this.seenSchema = schema;
				}

				return index;
			}// ResolveIndex()

			[DoesNotReturn]
			[MethodImpl(MethodImplOptions.NoInlining)]
			static object ThrowColumnNotFoundException(string arg) => throw new ArgumentException("\"" + arg + "\" column is not found.");
		}// class MemberCache
		#endregion
	}// class RowStoreMetaObject
}//ns