using System;
using System.Reflection;
using System.Reflection.Emit;

namespace SecurityDriven.TinyORM.Utils
{
	internal static class New<T> where T : new() // very fast zero-closure object/struct factory
	{
		public static readonly Func<T> Instance = CreateFactory();

		static Func<T> CreateFactory()
		{
			var type = typeof(T);
			var ctor = type.GetConstructor(BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic, null, Type.EmptyTypes, null);
			if (ctor != null)
			{
				var dm = new DynamicMethod(
					name: "TinyORM_New_" + type.Name,
					returnType: type,
					parameterTypes: Type.EmptyTypes,
					m: typeof(New<T>).Module,
					skipVisibility: true);

				var il = dm.GetILGenerator();
				il.Emit(OpCodes.Newobj, ctor);
				il.Emit(OpCodes.Ret);
				return dm.CreateDelegate<Func<T>>();
			}

			return static () => default;
		}// CreateFactory()
	}// class New<T>
}//ns