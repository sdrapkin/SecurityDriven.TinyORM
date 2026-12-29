using System;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;

namespace SecurityDriven.TinyORM
{
	internal sealed class ConnectionWrapper : IDisposable, IAsyncDisposable
	{
		public readonly SqlConnection Connection;
		readonly bool ownsConnection;
		int refCount = 1;

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public ConnectionWrapper(SqlConnection connection, bool ownsConnection = true)
		{
			this.Connection = connection ?? throw new ArgumentNullException(nameof(connection));
			this.ownsConnection = ownsConnection;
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
		}// TryIncrementUseCount()

		/// <summary>Wait-free increment for callers holding the container lock while the cache reference is still live.</summary>
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public void IncrementUseCount()
		{
			int count = Interlocked.Increment(ref this.refCount);
			Debug.Assert(count > 1, $"{nameof(ConnectionWrapper)}.{nameof(IncrementUseCount)}() called on a disposed wrapper.");
		}// IncrementUseCount()

		#region IDisposable / IAsyncDisposable Members
		/// <summary>Decrements the reference count and, if refcount is 0 and owned, disposes the underlying connection.</summary>
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public void Dispose()
		{
			int count = Interlocked.Decrement(ref this.refCount);
			Debug.Assert(count >= 0, $"{nameof(ConnectionWrapper)} was disposed more times than its reference count.");
			if (count == 0 && this.ownsConnection)
			{
				this.Connection.Dispose();
			}
		}// Dispose()

		/// <summary>Decrements the reference count and, if refcount is 0 and owned, asynchronously disposes the underlying connection.</summary>
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public ValueTask DisposeAsync()
		{
			int count = Interlocked.Decrement(ref this.refCount);
			Debug.Assert(count >= 0, $"{nameof(ConnectionWrapper)} was disposed more times than its reference count.");
			return (count == 0 && this.ownsConnection)
				? this.Connection.DisposeAsync()
				: default;
		}// DisposeAsync()
		#endregion
	}// class ConnectionWrapper

	internal readonly struct ConnectionLease : IDisposable, IAsyncDisposable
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
		}// Dispose()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public ValueTask DisposeAsync()
		{
			return this.wrapper != null
				? this.wrapper.DisposeAsync()
				: this.Connection.DisposeAsync();
		}// DisposeAsync()
	}// struct ConnectionLease
}//ns