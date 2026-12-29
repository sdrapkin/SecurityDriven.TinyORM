using System;
using System.Linq.Expressions;
using System.Reflection;
using System.Runtime.CompilerServices;
using Microsoft.Data.SqlClient;

namespace SecurityDriven.TinyORM
{
	internal readonly struct SqlCommandSetWrapper : IDisposable
	{
		const BindingFlags InstanceFlags = BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic;

		static readonly Type s_commandSetType = typeof(SqlCommand).Assembly.GetType("Microsoft.Data.SqlClient.SqlCommandSet")
			?? throw new InvalidOperationException($"{nameof(SqlCommandSetWrapper)}: Could not find [Microsoft.Data.SqlClient.SqlCommandSet].");

		static readonly Func<object> s_commandSetCtor = CreateCtor();
		static readonly Action<object, SqlCommand> s_appendDelegate = CreateAction<SqlCommand>("Append");
		static readonly Action<object> s_disposeDelegate = CreateAction("Dispose");
		static readonly Func<object, int> s_executeNonQueryDelegate = CreateFunc<int>("ExecuteNonQuery");
		static readonly Func<object, int> s_commandCountGetDelegate = CreateFunc<int>("get_CommandCount");
		static readonly Func<object, SqlConnection> s_connectionGetDelegate = CreateFunc<SqlConnection>("get_Connection");
		static readonly Action<object, SqlConnection> s_connectionSetDelegate = CreateAction<SqlConnection>("set_Connection");
		static readonly Action<object, int> s_commandTimeoutSetDelegate = CreateAction<int>("set_CommandTimeout");

		readonly object commandSetInstance;

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public SqlCommandSetWrapper()
		{
			this.commandSetInstance = s_commandSetCtor();
		}//ctor

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public void Dispose()
		{
			if (this.commandSetInstance != null)
			{
				s_disposeDelegate(this.commandSetInstance);
			}
		}// Dispose()

		public int CommandTimeout
		{
			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			set { s_commandTimeoutSetDelegate(this.commandSetInstance, value); }
		}// CommandTimeout

		public int CommandCount
		{
			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			get { return s_commandCountGetDelegate(this.commandSetInstance); }
		}// CommandCount

		public SqlConnection Connection
		{
			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			get { return s_connectionGetDelegate(this.commandSetInstance); }
			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			set { s_connectionSetDelegate(this.commandSetInstance, value); }
		}// Connection

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public int ExecuteNonQuery() => s_executeNonQueryDelegate(this.commandSetInstance);

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public void Append(SqlCommand command) => s_appendDelegate(this.commandSetInstance, command);

		#region Compiled open-instance delegate factories
		static Func<object> CreateCtor()
		{
			var ctorInfo = s_commandSetType.GetConstructor(InstanceFlags, binder: null, Type.EmptyTypes, modifiers: null)
				?? throw new MissingMethodException(s_commandSetType.FullName, ".ctor");

			return Expression.Lambda<Func<object>>(Expression.New(ctorInfo)).Compile();
		}// CreateCtor()

		static Action<object> CreateAction(string methodName)
		{
			var methodInfo = s_commandSetType.GetMethod(methodName, InstanceFlags, binder: null, Type.EmptyTypes, modifiers: null)
				?? throw new MissingMethodException(s_commandSetType.FullName, methodName);

			var instanceParam = Expression.Parameter(typeof(object), "instance");
			var call = Expression.Call(Expression.Convert(instanceParam, s_commandSetType), methodInfo);
			return Expression.Lambda<Action<object>>(call, instanceParam).Compile();
		}// CreateAction()

		static Action<object, TArg> CreateAction<TArg>(string methodName)
		{
			var methodInfo = s_commandSetType.GetMethod(methodName, InstanceFlags, binder: null, new[] { typeof(TArg) }, modifiers: null)
				?? throw new MissingMethodException(s_commandSetType.FullName, methodName);

			var instanceParam = Expression.Parameter(typeof(object), "instance");
			var argParam = Expression.Parameter(typeof(TArg), "arg");
			var call = Expression.Call(Expression.Convert(instanceParam, s_commandSetType), methodInfo, argParam);
			return Expression.Lambda<Action<object, TArg>>(call, instanceParam, argParam).Compile();
		}// CreateAction<TArg>()

		static Func<object, TResult> CreateFunc<TResult>(string methodName)
		{
			var methodInfo = s_commandSetType.GetMethod(methodName, InstanceFlags, binder: null, Type.EmptyTypes, modifiers: null)
				?? throw new MissingMethodException(s_commandSetType.FullName, methodName);

			var instanceParam = Expression.Parameter(typeof(object), "instance");
			var call = Expression.Call(Expression.Convert(instanceParam, s_commandSetType), methodInfo);
			return Expression.Lambda<Func<object, TResult>>(call, instanceParam).Compile();
		}// CreateFunc<TResult>()
		#endregion
	}//struct SqlCommandSetWrapper
}//ns