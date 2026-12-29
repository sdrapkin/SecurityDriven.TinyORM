using System;
using System.Collections.Generic;
using System.Dynamic;
using System.Linq.Expressions;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Threading;

namespace SecurityDriven.TinyORM
{
	using Utils;

	// based on Dapper's approach, with per-call-site inline schema caching
	sealed class RowStoreMetaObject : DynamicMetaObject
	{
		static readonly MethodInfo s_cacheGetValueMethod = typeof(MemberCache).GetMethod(nameof(MemberCache.GetValue), BindingFlags.Instance | BindingFlags.Public);
		static readonly MethodInfo s_cacheSetValueMethod = typeof(MemberCache).GetMethod(nameof(MemberCache.SetValue), BindingFlags.Instance | BindingFlags.Public);
		static readonly FieldNotFound s_notFound =
			(FieldNotFound)typeof(RowStore).GetField("notFound", BindingFlags.Static | BindingFlags.NonPublic)?.GetValue(null)
			?? new FieldNotFound();

		public RowStoreMetaObject(Expression expression, BindingRestrictions restrictions) : base(expression, restrictions) { }
		public RowStoreMetaObject(Expression expression, BindingRestrictions restrictions, object value) : base(expression, restrictions, value) { }

		public sealed override DynamicMetaObject BindGetMember(GetMemberBinder binder)
		{
			var cache = new MemberCache(binder.Name);
			return new DynamicMetaObject(
				Expression.Call(
					Expression.Constant(cache),
					s_cacheGetValueMethod,
					Expression.Convert(Expression, LimitType)),
				BindingRestrictions.GetTypeRestriction(Expression, LimitType));
		}// BindGetMember()

		// Supports both C# method calls on dynamic RowStore and VB late-bound property access
		public sealed override DynamicMetaObject BindInvokeMember(InvokeMemberBinder binder, DynamicMetaObject[] args)
		{
			if (args.Length > 0)
			{
				return binder.FallbackInvokeMember(this, args);
			}

			var cache = new MemberCache(binder.Name);
			var getMemberFallback = new DynamicMetaObject(
				Expression.Call(
					Expression.Constant(cache),
					s_cacheGetValueMethod,
					Expression.Convert(Expression, LimitType)),
				BindingRestrictions.GetTypeRestriction(Expression, LimitType));

			return binder.FallbackInvokeMember(this, args, getMemberFallback);
		}// BindInvokeMember()

		public sealed override DynamicMetaObject BindSetMember(SetMemberBinder binder, DynamicMetaObject value)
		{
			var cache = new MemberCache(binder.Name);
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

			return Util.ZeroLengthArray<string>.Value;
		}// GetDynamicMemberNames()

		#region MemberCache
		sealed class SchemaEntry
		{
			public readonly ResultSetSchema Schema;
			public readonly int Index;

			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			public SchemaEntry(ResultSetSchema schema, int index)
			{
				this.Schema = schema;
				this.Index = index;
			}//ctor
		}// class SchemaEntry

		sealed class MemberCache
		{
			readonly string columnName;
			ResultSetSchema seenSchema;
			SchemaEntry cachedEntry;

			public MemberCache(string columnName)
			{
				this.columnName = columnName;
			}//ctor

			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			public object GetValue(RowStore rowStore)
			{
				var rowValues = rowStore.RowValues;
				var schema = (ResultSetSchema)rowValues[rowValues.Length - 1];
				var entry = Volatile.Read(ref this.cachedEntry);

				int index = (entry != null && object.ReferenceEquals(entry.Schema, schema))
					? entry.Index
					: ResolveIndex(schema);

				if (index < 0) return s_notFound;

				var result = rowValues[index];
				return object.ReferenceEquals(result, DBNull.Value) ? null : result;
			}// GetValue()

			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			public object SetValue(RowStore rowStore, object value)
			{
				var rowValues = rowStore.RowValues;
				var schema = (ResultSetSchema)rowValues[rowValues.Length - 1];
				var entry = Volatile.Read(ref this.cachedEntry);

				int index = (entry != null && object.ReferenceEquals(entry.Schema, schema))
					? entry.Index
					: ResolveIndex(schema);

				if (index < 0) ThrowColumnNotFoundException(this.columnName);

				rowValues[index] = value ?? DBNull.Value;
				return value;
			}// SetValue()

			[MethodImpl(MethodImplOptions.NoInlining)]
			int ResolveIndex(ResultSetSchema schema)
			{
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

			[MethodImpl(MethodImplOptions.NoInlining)]
			static void ThrowColumnNotFoundException(string arg) => throw new ArgumentException("\"" + arg + "\" column is not found.");
		}// class MemberCache
		#endregion
	}// class RowStoreMetaObject
}//ns