using System;
using System.Collections.Generic;
using System.Linq.Expressions;
using System.Reflection;
using System.Runtime.CompilerServices;

namespace SecurityDriven.TinyORM.Utils
{
	internal readonly struct PropertyGetter<T> where T : class
	{
		public readonly string Name;
		public readonly Type PropertyType;
		public readonly Func<T, object> Getter;

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public PropertyGetter(string name, Type propertyType, Func<T, object> getter)
		{
			this.Name = name;
			this.PropertyType = propertyType;
			this.Getter = getter;
		}//ctor
	}// struct PropertyGetter<T>

	public static class ReflectionHelper_Shared
	{
		static readonly Type s_ObjectType = typeof(object);
		static readonly ConstantExpression s_DbNullValue = Expression.Constant(DBNull.Value, s_ObjectType);
		static readonly ConstantExpression s_NullObject = Expression.Constant(null, s_ObjectType);

		static readonly ConstructorInfo s_ValueTupleCtor = typeof(ValueTuple<object, Type>).GetConstructor(new[] { s_ObjectType, typeof(Type) });
		static readonly Type s_ParamDictType = typeof(Dictionary<string, (object, Type)>);
		static readonly ConstructorInfo s_ParamDictCtor = s_ParamDictType.GetConstructor(new[] { typeof(int), typeof(IEqualityComparer<string>) });
		static readonly MethodInfo s_ParamDictAddMethod = s_ParamDictType.GetMethod(nameof(Dictionary<string, (object, Type)>.Add), new[] { typeof(string), typeof((object, Type)) });

		public const BindingFlags propertyBindingFlags = (BindingFlags.NonPublic | BindingFlags.Public | BindingFlags.Instance);
		public const string PARAM_PREFIX = "@";

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static Dictionary<string, (object, Type)> ObjectToDictionary<T>(T obj) where T : class
		{
			if (obj == null) ThrowArgumentNullException(nameof(obj));
			return ObjectToDictionaryCache<T>.Convert(obj);
		}// ObjectToDictionary<T>()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static Dictionary<string, (object, Type)> ObjectToDictionary_Parameterized<T>(T obj) where T : class
		{
			if (obj == null) ThrowArgumentNullException(nameof(obj));
			return ObjectToDictionaryParameterizedCache<T>.Convert(obj);
		}// ObjectToDictionary_Parameterized<T>()

		internal static PropertyGetter<T>[] GetPropertyGetterArray<T>(Type type, string prefix = "") where T : class
		{
			var props = GetDistinctProperties(type, forSetter: false);
			int count = props.Length;
			if (count == 0) return Util.ZeroLengthArray<PropertyGetter<T>>.Value;

			var result = new PropertyGetter<T>[count];
			var pInstance = Expression.Parameter(type, "instance");
			var paramArray = new[] { pInstance };
			bool hasPrefix = !string.IsNullOrEmpty(prefix);

			for (int i = 0; i < count; ++i)
			{
				var p = props[i];
				var getMethod = p.GetGetMethod(nonPublic: true);
				Expression call = Expression.Call(pInstance, getMethod);
				Expression body = (p.PropertyType == s_ObjectType) ? call : Expression.Convert(call, s_ObjectType);
				var getter = Expression.Lambda<Func<T, object>>(body, paramArray).Compile();

				string name = hasPrefix ? prefix + p.Name : p.Name;
				result[i] = new PropertyGetter<T>(name, p.PropertyType, getter);
			}//for

			return result;
		}// GetPropertyGetterArray<T>()

		internal static Dictionary<string, Func<T, (object, Type)>> GetPropertyGetters<T>(Type type, string prefix = "") where T : class
		{
			var props = GetDistinctProperties(type, forSetter: false);
			int count = props.Length;
			var dictionary = new Dictionary<string, Func<T, (object, Type)>>(count, StringComparer.Ordinal);
			if (count == 0) return dictionary;

			var pInstance = Expression.Parameter(type, "instance");
			var parameterExpressionArray = new[] { pInstance };
			var expressionArrayOf2 = new Expression[2];
			bool hasPrefix = !string.IsNullOrEmpty(prefix);

			for (int i = 0; i < count; ++i)
			{
				var p = props[i];
				var getMethod = p.GetGetMethod(nonPublic: true);
				Expression call = Expression.Call(pInstance, getMethod);
				expressionArrayOf2[0] = (p.PropertyType == s_ObjectType) ? call : Expression.Convert(call, s_ObjectType);
				expressionArrayOf2[1] = Expression.Constant(p.PropertyType);

				var valueTupleBody = Expression.New(s_ValueTupleCtor, expressionArrayOf2);
				string key = hasPrefix ? prefix + p.Name : p.Name;
				dictionary.Add(key, Expression.Lambda<Func<T, (object, Type)>>(valueTupleBody, parameterExpressionArray).Compile());
			}//for

			return dictionary;
		}// GetPropertyGetters<T>()

		internal static Dictionary<string, Action<T, object>> GetPropertySetters<T>(Type type) where T : class
		{
			var props = GetDistinctProperties(type, forSetter: true);
			int count = props.Length;
			var dictionary = new Dictionary<string, Action<T, object>>(count, StringComparer.Ordinal);
			if (count == 0) return dictionary;

			var pInstance = Expression.Parameter(type, "instance");
			var pValue = Expression.Parameter(s_ObjectType, "value");
			var instanceAndValue = new[] { pInstance, pValue };
			var dbNullCheck = Expression.ReferenceEqual(pValue, s_DbNullValue);
			var nullOrDbNullCheck = Expression.OrElse(Expression.ReferenceEqual(pValue, s_NullObject), dbNullCheck);

			for (int i = 0; i < count; ++i)
			{
				var p = props[i];
				var propertyType = p.PropertyType;
				var setMethod = p.GetSetMethod(nonPublic: true);

				Expression convertedValue;
				if (propertyType == s_ObjectType)
				{
					convertedValue = Expression.Condition(dbNullCheck, s_NullObject, pValue);
				}
				else if (!propertyType.IsValueType)
				{
					convertedValue = Expression.Condition(
						dbNullCheck,
						Expression.Default(propertyType),
						Expression.Convert(pValue, propertyType));
				}
				else
				{
					var nullableUnderlying = Nullable.GetUnderlyingType(propertyType);
					Expression nonNullValue;

					if (nullableUnderlying != null)
					{
						if (nullableUnderlying.IsEnum)
						{
							var enumUnderlying = Enum.GetUnderlyingType(nullableUnderlying);
							nonNullValue = Expression.Convert(
								Expression.Convert(Expression.Convert(pValue, enumUnderlying), nullableUnderlying),
								propertyType);
						}
						else
						{
							nonNullValue = Expression.Convert(Expression.Convert(pValue, nullableUnderlying), propertyType);
						}
					}
					else if (propertyType.IsEnum)
					{
						var enumUnderlying = Enum.GetUnderlyingType(propertyType);
						nonNullValue = Expression.Convert(Expression.Convert(pValue, enumUnderlying), propertyType);
					}
					else
					{
						nonNullValue = Expression.Convert(pValue, propertyType);
					}

					convertedValue = Expression.Condition(
						nullOrDbNullCheck,
						Expression.Default(propertyType),
						nonNullValue);
				}

				var setter = Expression.Lambda<Action<T, object>>(
					Expression.Call(pInstance, setMethod, convertedValue),
					instanceAndValue).Compile();

				dictionary.Add(p.Name, setter);
			}//for

			return dictionary;
		}// GetPropertySetters<T>()

		internal static PropertyInfo[] GetDistinctProperties(Type type, bool forSetter)
		{
			if (type.ContainsGenericParameters) return Util.ZeroLengthArray<PropertyInfo>.Value;

			var source = type.GetProperties(propertyBindingFlags);
			int sourceLength = source.Length;
			if (sourceLength == 0) return Util.ZeroLengthArray<PropertyInfo>.Value;

			bool canHaveShadowedBaseProperties = type.BaseType != null && type.BaseType != s_ObjectType;
			var result = new PropertyInfo[sourceLength];
			int count = 0;

			if (!canHaveShadowedBaseProperties)
			{
				for (int i = 0; i < sourceLength; ++i)
				{
					var p = source[i];
					if (IsBindableProperty(p, forSetter))
					{
						result[count++] = p;
					}
				}//for
			}
			else
			{
				var nameToIndex = new Dictionary<string, int>(sourceLength, StringComparer.Ordinal);
				for (int i = 0; i < sourceLength; ++i)
				{
					var p = source[i];
					if (!IsBindableProperty(p, forSetter)) continue;

					if (nameToIndex.TryGetValue(p.Name, out int existingIndex))
					{
						if (result[existingIndex].DeclaringType.IsAssignableFrom(p.DeclaringType))
						{
							result[existingIndex] = p;
						}
					}
					else
					{
						nameToIndex.Add(p.Name, count);
						result[count++] = p;
					}
				}//for
			}

			if (count == 0) return Util.ZeroLengthArray<PropertyInfo>.Value;
			if (count < sourceLength) Array.Resize(ref result, count);
			return result;
		}// GetDistinctProperties()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static bool IsBindableProperty(PropertyInfo p, bool forSetter)
		{
			if (forSetter)
			{
				var setMethod = p.GetSetMethod(nonPublic: true);
				return setMethod != null && setMethod.GetParameters().Length == 1;
			}

			var getMethod = p.GetGetMethod(nonPublic: true);
			return getMethod != null && getMethod.GetParameters().Length == 0;
		}// IsBindableProperty()

		static Func<T, Dictionary<string, (object, Type)>> CreateObjectToDictionaryDelegate<T>(string prefix) where T : class
		{
			var type = typeof(T);
			var props = GetDistinctProperties(type, forSetter: false);
			int count = props.Length;

			if (count == 0)
			{
				return static _ => new Dictionary<string, (object, Type)>(0, StringComparer.Ordinal);
			}

			var pInstance = Expression.Parameter(type, "obj");
			var vDict = Expression.Variable(s_ParamDictType, "dict");
			var statements = new Expression[count + 2];
			bool hasPrefix = !string.IsNullOrEmpty(prefix);

			statements[0] = Expression.Assign(
				vDict,
				Expression.New(s_ParamDictCtor, Expression.Constant(count), Expression.Constant(StringComparer.Ordinal)));

			for (int i = 0; i < count; ++i)
			{
				var p = props[i];
				var getMethod = p.GetGetMethod(nonPublic: true);
				Expression call = Expression.Call(pInstance, getMethod);
				Expression boxedValue = (p.PropertyType == s_ObjectType) ? call : Expression.Convert(call, s_ObjectType);
				Expression tupleExpr = Expression.New(s_ValueTupleCtor, boxedValue, Expression.Constant(p.PropertyType));
				Expression keyExpr = Expression.Constant(hasPrefix ? prefix + p.Name : p.Name);

				statements[i + 1] = Expression.Call(vDict, s_ParamDictAddMethod, keyExpr, tupleExpr);
			}//for

			statements[count + 1] = vDict;
			var body = Expression.Block(new[] { vDict }, statements);
			return Expression.Lambda<Func<T, Dictionary<string, (object, Type)>>>(body, pInstance).Compile();
		}// CreateObjectToDictionaryDelegate<T>()

		[MethodImpl(MethodImplOptions.NoInlining)]
		static void ThrowArgumentNullException(string paramName) => throw new ArgumentNullException(paramName);

		#region ObjectToDictionary caches
		static class ObjectToDictionaryCache<T> where T : class
		{
			public static readonly Func<T, Dictionary<string, (object, Type)>> Convert = CreateObjectToDictionaryDelegate<T>(prefix: string.Empty);
		}// class ObjectToDictionaryCache<T>

		static class ObjectToDictionaryParameterizedCache<T> where T : class
		{
			public static readonly Func<T, Dictionary<string, (object, Type)>> Convert = CreateObjectToDictionaryDelegate<T>(prefix: PARAM_PREFIX);
		}// class ObjectToDictionaryParameterizedCache<T>
		#endregion
	}// class ReflectionHelper_Shared
}//ns