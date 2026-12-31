using System;
using System.Reflection;
using System.Reflection.Emit;
using System.Runtime.CompilerServices;

namespace SecurityDriven.TinyORM.Utils
{
	public static class New<T> where T : new()
	{
		private static readonly Func<T> s_factory = CreateFactory();

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static T Create() => s_factory();

		public static Func<T> Factory => s_factory;

		private static Func<T> CreateFactory()
		{
			// Preserve functionality in environments without dynamic code support.
			if (!RuntimeFeature.IsDynamicCodeSupported)
				return static () => new T();

			var type = typeof(T);

			var ctor = type.GetConstructor(
				BindingFlags.Instance | BindingFlags.Public,
				binder: null,
				types: Type.EmptyTypes,
				modifiers: null);

			var dm = new DynamicMethod(
				name: "TinyORM_New_" + type.Name,
				returnType: type,
				parameterTypes: Type.EmptyTypes,
				m: typeof(New<T>).Module,
				skipVisibility: true);

			var il = dm.GetILGenerator();

			if (ctor != null)
			{
				// Reference types and structs with an explicit public parameterless constructor.
				il.Emit(OpCodes.Newobj, ctor);
			}
			else
			{
				// Structs without an explicit public parameterless constructor.
				var local = il.DeclareLocal(type);

				il.Emit(OpCodes.Ldloca_S, local);
				il.Emit(OpCodes.Initobj, type);
				il.Emit(OpCodes.Ldloc, local);
			}

			il.Emit(OpCodes.Ret);

			return (Func<T>)dm.CreateDelegate(typeof(Func<T>));
		}// CreateFactory()
	}// class New<T>
}//ns