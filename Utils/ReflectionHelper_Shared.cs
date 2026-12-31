using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Reflection;
using System.Reflection.Emit;
using System.Runtime.CompilerServices;

namespace SecurityDriven.TinyORM.Utils
{
	internal readonly struct PropertyGetter<T>(string name, Type propertyType, Func<T, object> getter) where T : class
	{
		public readonly string Name = name;
		public readonly Type PropertyType = propertyType;
		public readonly Func<T, object> Getter = getter;
	}// struct PropertyGetter<T>

	public static class ReflectionHelper_Shared
	{
		public const BindingFlags propertyBindingFlags = (BindingFlags.NonPublic | BindingFlags.Public | BindingFlags.Instance);
		public const string PARAM_PREFIX = "@";

		struct RuntimeObjToDictCache
		{
			public Type Type;
			public Func<object, Dictionary<string, (object, Type)>> Convert;
		}// struct RuntimeObjToDictCache

		static readonly ConcurrentDictionary<Type, Func<object, Dictionary<string, (object, Type)>>> s_runtimeObjToDict = new(Util.FastTypeComparer.Instance);
		static readonly ConcurrentDictionary<Type, Func<object, Dictionary<string, (object, Type)>>> s_runtimeObjToDictParam = new(Util.FastTypeComparer.Instance);
		static readonly Func<Type, Func<object, Dictionary<string, (object, Type)>>> s_createRuntimeObjToDict = static t => CreateRuntimeObjectToDictionaryDelegate(t, string.Empty);
		static readonly Func<Type, Func<object, Dictionary<string, (object, Type)>>> s_createRuntimeObjToDictParam = static t => CreateRuntimeObjectToDictionaryDelegate(t, PARAM_PREFIX);

		[ThreadStatic] static RuntimeObjToDictCache t_lastObjToDict;
		[ThreadStatic] static RuntimeObjToDictCache t_lastObjToDictParam;

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static Dictionary<string, (object, Type)> ObjectToDictionary<T>(T obj) where T : class
		{
			ArgumentNullException.ThrowIfNull(obj);
			if (typeof(T) != typeof(object) && obj.GetType() == typeof(T))
			{
				return ObjectToDictionaryCache<T>.Convert(obj);
			}
			return ObjectToDictionaryRuntime(obj);
		}// ObjectToDictionary<T>()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static Dictionary<string, (object, Type)> ObjectToDictionary_Parameterized<T>(T obj) where T : class
		{
			ArgumentNullException.ThrowIfNull(obj);
			if (typeof(T) != typeof(object) && obj.GetType() == typeof(T))
			{
				return ObjectToDictionaryParameterizedCache<T>.Convert(obj);
			}
			return ObjectToDictionaryParameterizedRuntime(obj);
		}// ObjectToDictionary_Parameterized<T>()

		[MethodImpl(MethodImplOptions.NoInlining)]
		static Dictionary<string, (object, Type)> ObjectToDictionaryRuntime(object obj)
		{
			var runtimeType = obj.GetType();
			ref var last = ref t_lastObjToDict;
			if (object.ReferenceEquals(last.Type, runtimeType))
			{
				return last.Convert(obj);
			}

			if (!s_runtimeObjToDict.TryGetValue(runtimeType, out var convert))
			{
				convert = s_runtimeObjToDict.GetOrAdd(runtimeType, s_createRuntimeObjToDict);
			}

			last.Convert = convert;
			last.Type = runtimeType;
			return convert(obj);
		}// ObjectToDictionaryRuntime()

		[MethodImpl(MethodImplOptions.NoInlining)]
		static Dictionary<string, (object, Type)> ObjectToDictionaryParameterizedRuntime(object obj)
		{
			var runtimeType = obj.GetType();
			ref var last = ref t_lastObjToDictParam;
			if (object.ReferenceEquals(last.Type, runtimeType))
			{
				return last.Convert(obj);
			}

			if (!s_runtimeObjToDictParam.TryGetValue(runtimeType, out var convert))
			{
				convert = s_runtimeObjToDictParam.GetOrAdd(runtimeType, s_createRuntimeObjToDictParam);
			}

			last.Convert = convert;
			last.Type = runtimeType;
			return convert(obj);
		}// ObjectToDictionaryParameterizedRuntime()

		internal static PropertyGetter<T>[] GetPropertyGetterArray<T>(Type type, string prefix = "") where T : class
		{
			var props = GetDistinctProperties(type, forSetter: false);
			int count = props.Length;
			if (count == 0) return Array.Empty<PropertyGetter<T>>();

			var result = new PropertyGetter<T>[count];
			var paramType = typeof(T);
			bool needsCast = type != paramType;
			bool isValueType = type.IsValueType;
			bool hasPrefix = !string.IsNullOrEmpty(prefix);

			for (int i = 0; i < count; ++i)
			{
				var p = props[i];
				var getMethod = p.GetGetMethod(nonPublic: true);

				var dm = new DynamicMethod(
					name: "TinyORM_Get_" + type.Name + "_" + p.Name,
					returnType: ILGen.ObjectType,
					parameterTypes: [paramType],
					m: typeof(ReflectionHelper_Shared).Module,
					skipVisibility: true);

				var il = dm.GetILGenerator();
				EmitLoadGetterTarget(il, type, needsCast, isValueType);
				ILGen.EmitInstanceCall(il, getMethod, targetKnownNonNull: isValueType);
				if (p.PropertyType.IsValueType) il.Emit(OpCodes.Box, p.PropertyType);
				il.Emit(OpCodes.Ret);

				string name = hasPrefix ? prefix + p.Name : p.Name;
				result[i] = new PropertyGetter<T>(name, p.PropertyType, dm.CreateDelegate<Func<T, object>>());
			}//for

			return result;
		}// GetPropertyGetterArray<T>()

		internal static Dictionary<string, Func<T, (object, Type)>> GetPropertyGetters<T>(Type type, string prefix = "") where T : class
		{
			var props = GetDistinctProperties(type, forSetter: false);
			int count = props.Length;
			var dictionary = new Dictionary<string, Func<T, (object, Type)>>(count, StringComparer.Ordinal);
			if (count == 0) return dictionary;

			var paramType = typeof(T);
			bool needsCast = type != paramType;
			bool isValueType = type.IsValueType;
			bool hasPrefix = !string.IsNullOrEmpty(prefix);

			for (int i = 0; i < count; ++i)
			{
				var p = props[i];
				var getMethod = p.GetGetMethod(nonPublic: true);

				var dm = new DynamicMethod(
					name: "TinyORM_GetTuple_" + type.Name + "_" + p.Name,
					returnType: typeof((object, Type)),
					parameterTypes: [paramType],
					m: typeof(ReflectionHelper_Shared).Module,
					skipVisibility: true);

				var il = dm.GetILGenerator();
				EmitLoadGetterTarget(il, type, needsCast, isValueType);
				ILGen.EmitInstanceCall(il, getMethod, targetKnownNonNull: isValueType);
				if (p.PropertyType.IsValueType) il.Emit(OpCodes.Box, p.PropertyType);
				il.Emit(OpCodes.Ldtoken, p.PropertyType);
				il.Emit(OpCodes.Call, ILGen.GetTypeFromHandleMethod);
				il.Emit(OpCodes.Newobj, ILGen.ValueTupleObjectTypeCtor);
				il.Emit(OpCodes.Ret);

				string key = hasPrefix ? prefix + p.Name : p.Name;
				dictionary.Add(key, dm.CreateDelegate<Func<T, (object, Type)>>());
			}//for

			return dictionary;
		}// GetPropertyGetters<T>()

		static void EmitLoadGetterTarget(ILGenerator il, Type type, bool needsCast, bool isValueType)
		{
			if (needsCast && isValueType)
			{
				il.DeclareLocal(type); // local 0
				il.Emit(OpCodes.Ldarg_0);
				il.Emit(OpCodes.Unbox_Any, type);
				il.Emit(OpCodes.Stloc_0);
				il.Emit(OpCodes.Ldloca_S, (byte)0);
			}
			else
			{
				il.Emit(OpCodes.Ldarg_0);
				if (needsCast) il.Emit(OpCodes.Castclass, type);
			}
		}// EmitLoadGetterTarget()

		internal static Dictionary<string, Action<T, object>> GetPropertySetters<T>(Type type) where T : class
		{
			var props = GetDistinctProperties(type, forSetter: true);
			int count = props.Length;
			var dictionary = new Dictionary<string, Action<T, object>>(count, StringComparer.Ordinal);
			if (count == 0) return dictionary;

			var paramType = typeof(T);
			bool needsCast = type != paramType;
			bool isValueType = type.IsValueType;

			for (int i = 0; i < count; ++i)
			{
				var p = props[i];
				var propertyType = p.PropertyType;
				var setMethod = p.GetSetMethod(nonPublic: true);

				var dm = new DynamicMethod(
					name: "TinyORM_Set_" + type.Name + "_" + p.Name,
					returnType: typeof(void),
					parameterTypes: [paramType, ILGen.ObjectType],
					m: typeof(ReflectionHelper_Shared).Module,
					skipVisibility: true);

				var il = dm.GetILGenerator();
				var setLabel = il.DefineLabel();

				il.Emit(OpCodes.Ldarg_0);
				if (needsCast) il.Emit(isValueType ? OpCodes.Unbox : OpCodes.Castclass, type);

				if (propertyType == ILGen.ObjectType)
				{
					il.Emit(OpCodes.Ldarg_1);
					il.Emit(OpCodes.Dup);
					il.Emit(OpCodes.Ldsfld, ILGen.DbNullValueField);
					il.Emit(OpCodes.Bne_Un_S, setLabel);
					il.Emit(OpCodes.Pop);
					il.Emit(OpCodes.Ldnull);
				}
				else if (!propertyType.IsValueType)
				{
					var isNullLabel = il.DefineLabel();
					il.Emit(OpCodes.Ldarg_1);
					il.Emit(OpCodes.Ldsfld, ILGen.DbNullValueField);
					il.Emit(OpCodes.Beq_S, isNullLabel);

					il.Emit(OpCodes.Ldarg_1);
					il.Emit(OpCodes.Castclass, propertyType);
					il.Emit(OpCodes.Br_S, setLabel);

					il.MarkLabel(isNullLabel);
					il.Emit(OpCodes.Ldnull);
				}
				else
				{
					var isNullLabel = il.DefineLabel();
					il.Emit(OpCodes.Ldarg_1);
					il.Emit(OpCodes.Brfalse_S, isNullLabel);

					il.Emit(OpCodes.Ldarg_1);
					il.Emit(OpCodes.Ldsfld, ILGen.DbNullValueField);
					il.Emit(OpCodes.Beq_S, isNullLabel);

					var nullableUnderlying = Nullable.GetUnderlyingType(propertyType);
					var coreType = nullableUnderlying ?? propertyType;
					il.Emit(OpCodes.Ldarg_1);
					il.Emit(OpCodes.Unbox_Any, coreType.IsEnum ? Enum.GetUnderlyingType(coreType) : coreType);
					if (nullableUnderlying != null)
					{
						il.Emit(OpCodes.Newobj, propertyType.GetConstructor([nullableUnderlying]));
					}

					il.Emit(OpCodes.Br_S, setLabel);

					il.MarkLabel(isNullLabel);
					Dictionary<Type, LocalBuilder> defaultLocals = null;
					ILGen.EmitLoadDefault(il, propertyType, ref defaultLocals);
				}

				il.MarkLabel(setLabel);
				ILGen.EmitInstanceCall(il, setMethod, targetKnownNonNull: isValueType);
				il.Emit(OpCodes.Ret);

				dictionary.Add(p.Name, dm.CreateDelegate<Action<T, object>>());
			}//for

			return dictionary;
		}// GetPropertySetters<T>()

		internal static PropertyInfo[] GetDistinctProperties(Type type, bool forSetter)
		{
			if (type.ContainsGenericParameters) return Array.Empty<PropertyInfo>();

			var source = type.GetProperties(propertyBindingFlags);
			int sourceLength = source.Length;
			if (sourceLength == 0) return Array.Empty<PropertyInfo>();

			var baseType = type.BaseType;
			bool canHaveShadowedBaseProperties = baseType != null && baseType != ILGen.ObjectType && baseType != typeof(ValueType);
			var result = new PropertyInfo[sourceLength];
			int count = 0;

			if (!canHaveShadowedBaseProperties)
			{
				for (int i = 0; i < sourceLength; ++i)
				{
					var p = source[i];
					if (TryResolveBindableProperty(type, ref p, forSetter))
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
					if (p.Name.Contains('.') || p.GetIndexParameters().Length != 0) continue;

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

				int writeIndex = 0;
				for (int i = 0; i < count; ++i)
				{
					var p = result[i];
					if (TryResolveBindableProperty(type, ref p, forSetter))
					{
						result[writeIndex++] = p;
					}
				}//for
				count = writeIndex;
			}

			if (count == 0) return Array.Empty<PropertyInfo>();
			if (count < sourceLength) Array.Resize(ref result, count);
			return result;
		}// GetDistinctProperties()

		static bool TryResolveBindableProperty(Type reflectedType, ref PropertyInfo p, bool forSetter)
		{
			var propertyType = p.PropertyType;
			if (propertyType.IsByRef || propertyType.IsByRefLike || propertyType.IsPointer || propertyType.IsFunctionPointer) return false;
			if (p.Name.Contains('.') || p.GetIndexParameters().Length != 0) return false;

			var target = p;
			var declaringType = p.DeclaringType;
			MethodInfo accessor = forSetter ? target.GetSetMethod(nonPublic: true) : target.GetGetMethod(nonPublic: true);

			if (accessor == null && declaringType != null && declaringType != reflectedType)
			{
				var declaringProp = declaringType.GetProperty(
					p.Name,
					propertyBindingFlags | BindingFlags.DeclaredOnly,
					binder: null,
					returnType: propertyType,
					types: Type.EmptyTypes,
					modifiers: null);

				if (declaringProp != null)
				{
					target = declaringProp;
					accessor = forSetter ? target.GetSetMethod(nonPublic: true) : target.GetGetMethod(nonPublic: true);
				}
			}

			if (accessor == null && declaringType != null)
			{
				var otherAccessor = forSetter ? target.GetGetMethod(nonPublic: true) : target.GetSetMethod(nonPublic: true);
				if (otherAccessor != null && otherAccessor.IsVirtual && (otherAccessor.Attributes & MethodAttributes.NewSlot) == 0)
				{
					var otherBaseDef = otherAccessor.GetBaseDefinition();
					var stopType = otherBaseDef.DeclaringType;
					if (stopType != null)
					{
						var stopProp = stopType.GetProperty(
							p.Name,
							propertyBindingFlags | BindingFlags.DeclaredOnly,
							binder: null,
							returnType: propertyType,
							types: Type.EmptyTypes,
							modifiers: null);

						var stopAccessor = stopProp == null
							? null
							: (forSetter ? stopProp.GetSetMethod(nonPublic: true) : stopProp.GetGetMethod(nonPublic: true));

						if (stopAccessor != null)
						{
							if (stopAccessor.IsVirtual)
							{
								var stopAccessorBaseDef = stopAccessor.GetBaseDefinition();
								for (var cur = declaringType.BaseType; cur != null && stopType.IsAssignableFrom(cur); cur = cur.BaseType)
								{
									if (cur == stopType)
									{
										target = stopProp;
										accessor = stopAccessor;
										break;
									}

									var baseProp = cur.GetProperty(
										p.Name,
										propertyBindingFlags | BindingFlags.DeclaredOnly,
										binder: null,
										returnType: propertyType,
										types: Type.EmptyTypes,
										modifiers: null);

									if (baseProp == null) continue;

									var baseAccessor = forSetter ? baseProp.GetSetMethod(nonPublic: true) : baseProp.GetGetMethod(nonPublic: true);
									if (baseAccessor != null
										&& baseAccessor.IsVirtual
										&& (baseAccessor.Attributes & MethodAttributes.NewSlot) == 0
										&& baseAccessor.GetBaseDefinition() == stopAccessorBaseDef)
									{
										target = baseProp;
										accessor = baseAccessor;
										break;
									}
								}//for
							}
							else
							{
								target = stopProp;
								accessor = stopAccessor;
							}
						}
					}
				}
			}

			if (accessor == null) return false;

			int expectedParamCount = forSetter ? 1 : 0;
			if (accessor.GetParameters().Length != expectedParamCount) return false;

			if (!forSetter && IsRecordEqualityContract(target, accessor)) return false;

			p = target;
			return true;
		}// TryResolveBindableProperty()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static bool IsRecordEqualityContract(PropertyInfo p, MethodInfo getMethod)
		{
			if (p.Name != "EqualityContract" || p.PropertyType != typeof(Type) || getMethod.IsPublic || p.GetSetMethod(nonPublic: true) != null)
			{
				return false;
			}

			if (getMethod.IsDefined(typeof(CompilerGeneratedAttribute), inherit: false)
				|| p.IsDefined(typeof(CompilerGeneratedAttribute), inherit: false))
			{
				return true;
			}

			var baseDef = getMethod.GetBaseDefinition();
			return baseDef != getMethod && baseDef.IsDefined(typeof(CompilerGeneratedAttribute), inherit: false);
		}// IsRecordEqualityContract()

		static Func<T, Dictionary<string, (object, Type)>> CreateObjectToDictionaryDelegate<T>(string prefix) where T : class
		{
			var type = typeof(T);
			var props = GetDistinctProperties(type, forSetter: false);
			if (props.Length == 0)
			{
				return static _ => new Dictionary<string, (object, Type)>(0, StringComparer.Ordinal);
			}

			var dm = new DynamicMethod(
				name: "TinyORM_ObjToDict_" + type.Name,
				returnType: ILGen.ParamDictType,
				parameterTypes: [type],
				m: typeof(ReflectionHelper_Shared).Module,
				skipVisibility: true);

			ILGen.EmitObjectToParamDictionary(dm.GetILGenerator(), type, props, prefix, castArg0FromObject: false, hasExtraCapacityArg: false);
			return dm.CreateDelegate<Func<T, Dictionary<string, (object, Type)>>>();
		}// CreateObjectToDictionaryDelegate<T>()

		static Func<object, Dictionary<string, (object, Type)>> CreateRuntimeObjectToDictionaryDelegate(Type runtimeType, string prefix)
		{
			var props = GetDistinctProperties(runtimeType, forSetter: false);
			if (props.Length == 0)
			{
				return static _ => new Dictionary<string, (object, Type)>(0, StringComparer.Ordinal);
			}

			var dm = new DynamicMethod(
				name: "TinyORM_ObjToDictRuntime_" + runtimeType.Name,
				returnType: ILGen.ParamDictType,
				parameterTypes: [ILGen.ObjectType],
				m: typeof(ReflectionHelper_Shared).Module,
				skipVisibility: true);

			ILGen.EmitObjectToParamDictionary(dm.GetILGenerator(), runtimeType, props, prefix, castArg0FromObject: true, hasExtraCapacityArg: false);
			return dm.CreateDelegate<Func<object, Dictionary<string, (object, Type)>>>();
		}// CreateRuntimeObjectToDictionaryDelegate()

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