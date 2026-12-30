using System;
using System.Collections.Generic;
using System.Reflection;
using System.Reflection.Emit;

namespace SecurityDriven.TinyORM.Utils
{
	internal static class ILGen
	{
		public static readonly Type ObjectType = typeof(object);
		public static readonly Type ParamDictType = typeof(Dictionary<string, (object, Type)>);

		public static readonly FieldInfo DbNullValueField = typeof(DBNull).GetField(nameof(DBNull.Value), BindingFlags.Static | BindingFlags.Public);
		public static readonly MethodInfo GetTypeFromHandleMethod = typeof(Type).GetMethod(nameof(Type.GetTypeFromHandle), BindingFlags.Static | BindingFlags.Public);
		public static readonly MethodInfo StringComparerOrdinalGetter = typeof(StringComparer).GetProperty(nameof(StringComparer.Ordinal), BindingFlags.Static | BindingFlags.Public).GetGetMethod();
		public static readonly ConstructorInfo ValueTupleObjectTypeCtor = typeof(ValueTuple<object, Type>).GetConstructor([ObjectType, typeof(Type)]);
		public static readonly ConstructorInfo ParamDictCtor = ParamDictType.GetConstructor([typeof(int), typeof(IEqualityComparer<string>)]);
		public static readonly MethodInfo ParamDictAddMethod = ParamDictType.GetMethod(nameof(Dictionary<string, (object, Type)>.Add), [typeof(string), typeof((object, Type))]);

		public static void EmitLdcI4(ILGenerator il, int value)
		{
			switch (value)
			{
				case -1: il.Emit(OpCodes.Ldc_I4_M1); break;
				case 0: il.Emit(OpCodes.Ldc_I4_0); break;
				case 1: il.Emit(OpCodes.Ldc_I4_1); break;
				case 2: il.Emit(OpCodes.Ldc_I4_2); break;
				case 3: il.Emit(OpCodes.Ldc_I4_3); break;
				case 4: il.Emit(OpCodes.Ldc_I4_4); break;
				case 5: il.Emit(OpCodes.Ldc_I4_5); break;
				case 6: il.Emit(OpCodes.Ldc_I4_6); break;
				case 7: il.Emit(OpCodes.Ldc_I4_7); break;
				case 8: il.Emit(OpCodes.Ldc_I4_8); break;
				default:
					if (value >= sbyte.MinValue && value <= sbyte.MaxValue)
						il.Emit(OpCodes.Ldc_I4_S, (sbyte)value);
					else
						il.Emit(OpCodes.Ldc_I4, value);
					break;
			}
		}// EmitLdcI4()

		public static void EmitInstanceCall(ILGenerator il, MethodInfo method, bool targetKnownNonNull)
		{
			bool canCallDirectly = targetKnownNonNull
				&& (!method.IsVirtual || method.IsFinal || (method.DeclaringType?.IsSealed ?? false));
			il.Emit(canCallDirectly ? OpCodes.Call : OpCodes.Callvirt, method);
		}// EmitInstanceCall()

		public static void EmitLoadDefault(ILGenerator il, Type type, ref Dictionary<Type, LocalBuilder> defaultLocals)
		{
			if (!type.IsValueType)
			{
				il.Emit(OpCodes.Ldnull);
				return;
			}

			if (type.IsEnum)
			{
				EmitLoadDefault(il, Enum.GetUnderlyingType(type), ref defaultLocals);
				return;
			}

			if (type == typeof(int) || type == typeof(uint)
				|| type == typeof(short) || type == typeof(ushort)
				|| type == typeof(byte) || type == typeof(sbyte)
				|| type == typeof(bool) || type == typeof(char))
			{
				il.Emit(OpCodes.Ldc_I4_0);
				return;
			}

			if (type == typeof(long) || type == typeof(ulong))
			{
				il.Emit(OpCodes.Ldc_I4_0);
				il.Emit(OpCodes.Conv_I8);
				return;
			}

			if (type == typeof(float))
			{
				il.Emit(OpCodes.Ldc_R4, 0f);
				return;
			}

			if (type == typeof(double))
			{
				il.Emit(OpCodes.Ldc_R8, 0d);
				return;
			}

			defaultLocals ??= new Dictionary<Type, LocalBuilder>(4);
			if (!defaultLocals.TryGetValue(type, out var local))
			{
				local = il.DeclareLocal(type);
				defaultLocals.Add(type, local);
			}

			il.Emit(local.LocalIndex <= byte.MaxValue ? OpCodes.Ldloca_S : OpCodes.Ldloca, local);
			il.Emit(OpCodes.Initobj, type);
			il.Emit(OpCodes.Ldloc, local);
		}// EmitLoadDefault()

		public static void EmitObjectToParamDictionary(
			ILGenerator il,
			Type sourceType,
			PropertyInfo[] props,
			string keyPrefix,
			bool castArg0FromObject,
			bool hasExtraCapacityArg)
		{
			var dictLocal = il.DeclareLocal(ParamDictType);
			LocalBuilder typedLocal = null;
			bool isValueType = sourceType.IsValueType;
			if (castArg0FromObject)
			{
				typedLocal = il.DeclareLocal(sourceType);
				il.Emit(OpCodes.Ldarg_0);
				il.Emit(isValueType ? OpCodes.Unbox_Any : OpCodes.Castclass, sourceType);
				il.Emit(OpCodes.Stloc, typedLocal);
			}

			EmitLdcI4(il, props.Length);
			if (hasExtraCapacityArg)
			{
				il.Emit(OpCodes.Ldarg_1);
				il.Emit(OpCodes.Add);
			}
			il.Emit(OpCodes.Call, StringComparerOrdinalGetter);
			il.Emit(OpCodes.Newobj, ParamDictCtor);
			il.Emit(OpCodes.Stloc, dictLocal);

			bool hasPrefix = !string.IsNullOrEmpty(keyPrefix);
			for (int i = 0; i < props.Length; ++i)
			{
				var p = props[i];
				var getMethod = p.GetGetMethod(nonPublic: true);
				string key = hasPrefix ? keyPrefix + p.Name : p.Name;

				il.Emit(OpCodes.Ldloc, dictLocal);
				il.Emit(OpCodes.Ldstr, key);
				if (typedLocal != null)
					il.Emit(isValueType ? OpCodes.Ldloca : OpCodes.Ldloc, typedLocal);
				else
					il.Emit(OpCodes.Ldarg_0);
				EmitInstanceCall(il, getMethod, targetKnownNonNull: true);
				if (p.PropertyType.IsValueType) il.Emit(OpCodes.Box, p.PropertyType);
				il.Emit(OpCodes.Ldtoken, p.PropertyType);
				il.Emit(OpCodes.Call, GetTypeFromHandleMethod);
				il.Emit(OpCodes.Newobj, ValueTupleObjectTypeCtor);
				EmitInstanceCall(il, ParamDictAddMethod, targetKnownNonNull: true);
			}//for

			il.Emit(OpCodes.Ldloc, dictLocal);
			il.Emit(OpCodes.Ret);
		}// EmitObjectToParamDictionary()
	}// class ILGen
}//ns