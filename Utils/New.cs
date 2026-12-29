using System;
using System.Linq.Expressions;

namespace SecurityDriven.TinyORM.Utils
{
	internal static class New<T> where T : new() // very fast object/struct factory
	{
		public static readonly Func<T> Instance = CreateFactory();

		static Func<T> CreateFactory()
		{
			var type = typeof(T);
			var ctor = type.GetConstructor(Type.EmptyTypes);
			if (ctor != null)
			{
				return Expression.Lambda<Func<T>>(Expression.New(ctor)).Compile();
			}

			if (type.IsValueType)
			{
				return static () => default;
			}

			return Expression.Lambda<Func<T>>(Expression.New(type)).Compile();
		}// CreateFactory()
	}//class New<T>
}//ns