using System;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Threading;
using Microsoft.Data.SqlClient;

namespace SecurityDriven.TinyORM
{
	internal sealed class ConnectionWrapper : IDisposable
	{
		const int CacheAliveBit = 1;
		const int CallerRefUnit = 2;

		public readonly SqlConnection Connection;
		readonly bool ownsConnection;
		int state = CacheAliveBit; // bit 0 = cache ref alive; caller leases add/subtract 2

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public ConnectionWrapper(SqlConnection connection, bool ownsConnection = true)
		{
			ArgumentNullException.ThrowIfNull(connection);
			this.Connection = connection;
			this.ownsConnection = ownsConnection;
		}//ctor

		/// <summary>Lock-free fast-path increment. Returns false once the cache reference has been revoked.</summary>
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public bool TryIncrementUseCount()
		{
			int current = Volatile.Read(ref this.state);
			while ((uint)current < (uint)int.MaxValue && (current & CacheAliveBit) != 0)
			{
				int previous = Interlocked.CompareExchange(ref this.state, current + CallerRefUnit, current);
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
			int count = Interlocked.Add(ref this.state, CallerRefUnit);
			Debug.Assert(count >= CallerRefUnit + CacheAliveBit && (count & CacheAliveBit) != 0,
				$"{nameof(ConnectionWrapper)}.{nameof(IncrementUseCount)}() called on a revoked or disposed wrapper.");
		}// IncrementUseCount()

		/// <summary>
		/// Wait-free single-use release of the cache reference (call inside container SyncLock).
		/// Returns true if the caller must dispose <see cref="Connection"/> outside SyncLock.
		/// </summary>
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public bool RevokeCacheReference()
		{
			int count = Interlocked.Decrement(ref this.state);
			Debug.Assert(count >= 0 && (count & CacheAliveBit) == 0,
				$"{nameof(ConnectionWrapper)}.{nameof(RevokeCacheReference)}() called more than once.");
			return count == 0 && this.ownsConnection;
		}// RevokeCacheReference()

		/// <summary>Decrements the caller reference count and, if no references remain and owned, disposes the underlying connection.</summary>
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public void Dispose()
		{
			int count = Interlocked.Add(ref this.state, -CallerRefUnit);
			Debug.Assert(count >= 0, $"{nameof(ConnectionWrapper)} was disposed more times than its reference count.");
			if (count == 0 && this.ownsConnection)
			{
				this.Connection.Dispose();
			}
		}// Dispose()
	}// class ConnectionWrapper

	internal readonly struct ConnectionLease : IDisposable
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
				this.Connection?.Dispose();
		}// Dispose()
	}// struct ConnectionLease
}//ns