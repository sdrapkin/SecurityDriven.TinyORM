using System;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Threading;
#if NETSTANDARD2_1_OR_GREATER || NETCOREAPP3_0_OR_GREATER
using System.Threading.Tasks;
#endif
using Microsoft.Data.SqlClient;

namespace SecurityDriven.TinyORM
{
#if NETSTANDARD2_1_OR_GREATER || NETCOREAPP3_0_OR_GREATER
	internal sealed class ConnectionWrapper : IDisposable, IAsyncDisposable
#else
	internal sealed class ConnectionWrapper : IDisposable
#endif
	{
		public readonly SqlConnection Connection;
		int refCount = 1;

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public ConnectionWrapper(SqlConnection connection)
		{
			this.Connection = connection ?? throw new ArgumentNullException(nameof(connection));
		}//ctor

		/// <summary>Lock-free fast-path increment. Returns false if the wrapper has already reached zero references.</summary>
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public bool TryIncrementUseCount()
		{
			int current = Volatile.Read(ref this.refCount);
			while (current > 0)
			{
				int previous = Interlocked.CompareExchange(ref this.refCount, current + 1, current);
				if (previous == current)
				{
					return true;
				}
				current = previous;
			}//while
			return false;
		}//TryIncrementUseCount()

		/// <summary>Wait-free increment for callers holding the container lock while the cache reference is still live.</summary>
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public void IncrementUseCount()
		{
			int count = Interlocked.Increment(ref this.refCount);
			Debug.Assert(count > 1, $"{nameof(ConnectionWrapper)}.{nameof(IncrementUseCount)}() called on a disposed wrapper.");
		}//IncrementUseCount()

		#region IDisposable Members
		/// <summary>Decrements the reference count and, if refcount is 0, disposes the underlying connection.</summary>
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public void Dispose()
		{
			int count = Interlocked.Decrement(ref this.refCount);
			Debug.Assert(count >= 0, $"{nameof(ConnectionWrapper)} was disposed more times than its reference count.");
			if (count == 0)
			{
				this.Connection.Dispose();
			}
		}//Dispose()

#if NETSTANDARD2_1_OR_GREATER || NETCOREAPP3_0_OR_GREATER
		/// <summary>Decrements the reference count and, if refcount is 0, asynchronously disposes the underlying connection.</summary>
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public ValueTask DisposeAsync()
		{
			int count = Interlocked.Decrement(ref this.refCount);
			Debug.Assert(count >= 0, $"{nameof(ConnectionWrapper)} was disposed more times than its reference count.");
			return count == 0
				? this.Connection.DisposeAsync()
				: default;
		}//DisposeAsync()
#endif
		#endregion
	}//class ConnectionWrapper

#if NETSTANDARD2_1_OR_GREATER || NETCOREAPP3_0_OR_GREATER
	internal readonly struct ConnectionLease : IDisposable, IAsyncDisposable
#else
	internal readonly struct ConnectionLease : IDisposable
#endif
	{
		public readonly SqlConnection Connection;
		readonly ConnectionWrapper wrapper;

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public ConnectionLease(SqlConnection connection)
		{
			this.Connection = connection;
			this.wrapper = null;
		}//ctor

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public ConnectionLease(ConnectionWrapper wrapper)
		{
			this.Connection = wrapper.Connection;
			this.wrapper = wrapper;
		}//ctor

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public void Dispose()
		{
			if (this.wrapper != null)
				this.wrapper.Dispose();
			else
				this.Connection.Dispose();
		}//Dispose()

#if NETSTANDARD2_1_OR_GREATER || NETCOREAPP3_0_OR_GREATER
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public ValueTask DisposeAsync()
		{
			return this.wrapper != null
				? this.wrapper.DisposeAsync()
				: this.Connection.DisposeAsync();
		}//DisposeAsync()
#endif
	}//struct ConnectionLease
}//ns