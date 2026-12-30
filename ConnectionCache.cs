using System;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Transactions;
using Microsoft.Data.SqlClient;

namespace SecurityDriven.TinyORM
{
	internal static class ConnectionCache
	{
		internal static readonly ConcurrentDictionary<Transaction, ConnectionWrapperContainer> transactionConnections =
			new ConcurrentDictionary<Transaction, ConnectionWrapperContainer>();

		static readonly Func<Transaction, ConnectionWrapperContainer> _getNewConnectionCache =
			static _ => new ConnectionWrapperContainer();

		static readonly TransactionCompletedEventHandler OnTransactionCompletedAction = OnTransactionCompleted;

		struct LastTransactionCache
		{
			public Transaction Transaction;
			public ConnectionWrapperContainer Container;
		}// struct LastTransactionCache

		[ThreadStatic] static LastTransactionCache t_lastTransaction;

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static ConnectionWrapper GetTransactionLinkedConnection(DbContext db)
		{
			Transaction currentTransaction = Transaction.Current;
			if (currentTransaction == null) return null;

			return GetTransactionLinkedConnection(db, currentTransaction);
		}// GetTransactionLinkedConnection()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static ConnectionWrapper GetTransactionLinkedConnection(DbContext db, Transaction currentTransaction)
		{
			string connectionString = db.connectionString;
			ConnectionWrapperContainer connectionWrapperContainer;

			// Lock-free fast path for both single-connection (common) and multi-connection transactions.
			// Also avoids locking InternalTransaction via TransactionInformation.Status on cache hits.
			ref var last = ref t_lastTransaction;
			if (object.ReferenceEquals(last.Transaction, currentTransaction))
			{
				connectionWrapperContainer = last.Container;
			}
			else if (transactionConnections.TryGetValue(currentTransaction, out connectionWrapperContainer))
			{
				last.Container = connectionWrapperContainer;
				last.Transaction = currentTransaction;
			}
			else
			{
				return GetTransactionLinkedConnectionSlow(db, currentTransaction, connectionString, container: null);
			}

			var fastWrapper = Volatile.Read(ref connectionWrapperContainer.ConnectionWrapper);
			if (fastWrapper != null)
			{
				string cachedConnectionString = connectionWrapperContainer.ConnectionString;
				if (object.ReferenceEquals(cachedConnectionString, connectionString)
					|| string.Equals(cachedConnectionString, connectionString, StringComparison.Ordinal))
				{
					if (fastWrapper.TryIncrementUseCount())
					{
						return fastWrapper;
					}
				}
				else
				{
					var extraWrapper = TryGetExtraConnection(connectionWrapperContainer, connectionString);
					if (extraWrapper != null)
					{
						return extraWrapper;
					}
				}
			}

			return GetTransactionLinkedConnectionSlow(db, currentTransaction, connectionString, connectionWrapperContainer);
		}// GetTransactionLinkedConnection()

		[MethodImpl(MethodImplOptions.NoInlining)]
		static ConnectionWrapper TryGetExtraConnection(ConnectionWrapperContainer container, string connectionString)
		{
			var extraConnections = Volatile.Read(ref container.ExtraConnections);
			if (extraConnections == null) return null;

			for (int i = 0; i < extraConnections.Length; ++i)
			{
				ref readonly var entry = ref extraConnections[i];
				if (object.ReferenceEquals(entry.ConnectionString, connectionString)
					|| string.Equals(entry.ConnectionString, connectionString, StringComparison.Ordinal))
				{
					return entry.Wrapper.TryIncrementUseCount() ? entry.Wrapper : null;
				}
			}//for

			return null;
		}// TryGetExtraConnection()

		[MethodImpl(MethodImplOptions.NoInlining)]
		static ConnectionWrapper GetTransactionLinkedConnectionSlow(
			DbContext db,
			Transaction currentTransaction,
			string connectionString,
			ConnectionWrapperContainer container)
		{
			container ??= GetOrCreateContainer(currentTransaction);

			ConnectionWrapper wrappedConnection = null;
			bool subscribeToCompleted = false;
			bool isCompleted = false;

			lock (container.SyncLock)
			{
				if (container.IsCompleted)
				{
					isCompleted = true;
				}
				else
				{
					wrappedConnection = FindConnectionLocked(container, connectionString);
					if (wrappedConnection == null)
					{
						wrappedConnection = db.GetNewWrappedConnection();
						subscribeToCompleted = AddConnectionLocked(container, connectionString, wrappedConnection);
					}

					wrappedConnection.IncrementUseCount();
				}
			}// release lock

			if (isCompleted)
			{
				ref var last = ref t_lastTransaction;
				if (object.ReferenceEquals(last.Transaction, currentTransaction))
				{
					last = default;
				}
				Throw_TransactionCompletedException(currentTransaction);
			}

			if (subscribeToCompleted)
			{
				SubscribeToTransactionCompleted(currentTransaction, container, wrappedConnection);
			}

			ref var cached = ref t_lastTransaction;
			cached.Container = container;
			cached.Transaction = currentTransaction;

			return wrappedConnection;
		}// GetTransactionLinkedConnectionSlow()

		/// <summary>
		/// Binds an externally managed SqlConnection (e.g., from Dapper or ADO.NET) to the current
		/// ambient Transaction so TinyORM reuses it without disposing it or triggering MSDTC promotion.
		/// </summary>
		internal static void AttachExternalConnection(DbContext db, Transaction currentTransaction, SqlConnection externalConnection)
		{
			if (currentTransaction == null) throw new InvalidOperationException("An ambient TransactionScope is required to attach an external SqlConnection.");
			ArgumentNullException.ThrowIfNull(externalConnection);

			string connectionString = db.connectionString;
			var container = transactionConnections.TryGetValue(currentTransaction, out var existingContainer)
				? existingContainer
				: GetOrCreateContainer(currentTransaction);

			bool subscribeToCompleted = false;
			bool isCompleted = false;

			lock (container.SyncLock)
			{
				if (container.IsCompleted)
				{
					isCompleted = true;
				}
				else
				{
					var existing = FindConnectionLocked(container, connectionString);
					if (existing != null)
					{
						if (!object.ReferenceEquals(existing.Connection, externalConnection))
						{
							Throw_ConnectionAlreadyBoundException();
						}
					}
					else
					{
						var wrapper = new ConnectionWrapper(externalConnection, ownsConnection: false);
						subscribeToCompleted = AddConnectionLocked(container, connectionString, wrapper);
					}
				}
			}// release lock

			if (isCompleted)
			{
				ref var last = ref t_lastTransaction;
				if (object.ReferenceEquals(last.Transaction, currentTransaction))
				{
					last = default;
				}
				Throw_TransactionCompletedException(currentTransaction);
			}

			if (subscribeToCompleted)
			{
				SubscribeToTransactionCompleted(currentTransaction, container, callerOwnedRef: null);
			}

			ref var cached = ref t_lastTransaction;
			cached.Container = container;
			cached.Transaction = currentTransaction;
		}// AttachExternalConnection()

		static ConnectionWrapperContainer GetOrCreateContainer(Transaction currentTransaction)
		{
			TransactionStatus status = currentTransaction.TransactionInformation.Status;
			if (status != TransactionStatus.Active)
			{
				Throw_TransactionNotActiveException(status);
			}

			return transactionConnections.GetOrAdd(key: currentTransaction, valueFactory: _getNewConnectionCache);
		}// GetOrCreateContainer()

		static ConnectionWrapper FindConnectionLocked(ConnectionWrapperContainer container, string connectionString)
		{
			string primaryCs = container.ConnectionString;
			if (primaryCs == null) return null;

			if (object.ReferenceEquals(primaryCs, connectionString)
				|| string.Equals(primaryCs, connectionString, StringComparison.Ordinal))
			{
				Debug.Assert(container.ConnectionWrapper != null);
				return container.ConnectionWrapper;
			}

			var extraConnections = container.ExtraConnections;
			if (extraConnections != null)
			{
				for (int i = 0; i < extraConnections.Length; ++i)
				{
					ref readonly var entry = ref extraConnections[i];
					if (object.ReferenceEquals(entry.ConnectionString, connectionString)
						|| string.Equals(entry.ConnectionString, connectionString, StringComparison.Ordinal))
					{
						return entry.Wrapper;
					}
				}//for
			}

			return null;
		}// FindConnectionLocked()

		static bool AddConnectionLocked(ConnectionWrapperContainer container, string connectionString, ConnectionWrapper wrapper)
		{
			if (container.ConnectionString == null)
			{
				container.ConnectionString = connectionString;
				Volatile.Write(ref container.ConnectionWrapper, wrapper);
				return true; // first connection in container -> subscribe to TransactionCompleted
			}

			// Copy-on-write append so readers stay lock-free
			var extraConnections = container.ExtraConnections;
			int oldLength = extraConnections != null ? extraConnections.Length : 0;
			var newExtraConnections = new ConnectionEntry[oldLength + 1];
			if (oldLength > 0)
			{
				Array.Copy(extraConnections, newExtraConnections, oldLength);
			}
			newExtraConnections[oldLength] = new ConnectionEntry(connectionString, wrapper);
			Volatile.Write(ref container.ExtraConnections, newExtraConnections);
			return false;
		}// AddConnectionLocked()

		static void SubscribeToTransactionCompleted(Transaction currentTransaction, ConnectionWrapperContainer container, ConnectionWrapper callerOwnedRef)
		{
			try
			{
				currentTransaction.TransactionCompleted += OnTransactionCompletedAction;
			}
			catch
			{
				CleanupTransaction(currentTransaction);
				callerOwnedRef?.Dispose();
				throw;
			}

			// If the transaction completed just before subscription, TransactionCompleted
			// fires synchronously and marks the container completed.
			if (Volatile.Read(ref container.IsCompleted))
			{
				callerOwnedRef?.Dispose();
				Throw_TransactionCompletedException(currentTransaction);
			}
		}// SubscribeToTransactionCompleted()

		[DoesNotReturn]
		[MethodImpl(MethodImplOptions.NoInlining)]
		static void Throw_ConnectionAlreadyBoundException() =>
			throw new InvalidOperationException("A different SqlConnection is already bound to this DbContext in the current ambient transaction.");

		[DoesNotReturn]
		[MethodImpl(MethodImplOptions.NoInlining)]
		static void Throw_TransactionCompletedException(Transaction transaction)
		{
			TransactionStatus status;
			try
			{
				status = transaction.TransactionInformation.Status;
			}
			catch (ObjectDisposedException)
			{
				throw new TransactionException(nameof(GetTransactionLinkedConnection) + "() called on an already-completed transaction.");
			}

			Throw_TransactionNotActiveException(status);
		}// Throw_TransactionCompletedException()

		[DoesNotReturn]
		[MethodImpl(MethodImplOptions.NoInlining)]
		static void Throw_TransactionNotActiveException(TransactionStatus transactionStatus)
		{
			if (transactionStatus == TransactionStatus.Aborted)
				throw new TransactionAbortedException(nameof(GetTransactionLinkedConnection) + "() called on an already-aborted transaction.");

			throw new TransactionException($"{nameof(GetTransactionLinkedConnection)}() called on a non-active transaction (Status: {transactionStatus}).");
		}// Throw_TransactionNotActiveException()

		static void OnTransactionCompleted(object sender, TransactionEventArgs e) => CleanupTransaction(e.Transaction);

		internal static void CleanupTransaction(Transaction transaction)
		{
			if (transaction == null) return;

			ref var last = ref t_lastTransaction;
			if (object.ReferenceEquals(last.Transaction, transaction))
			{
				last = default;
			}

			if (transactionConnections.TryRemove(transaction, out var connectionWrapperContainer))
			{
				ConnectionWrapper firstWrapper;
				ConnectionEntry[] extraConnections;

				lock (connectionWrapperContainer.SyncLock)
				{
					Volatile.Write(ref connectionWrapperContainer.IsCompleted, true);
					firstWrapper = connectionWrapperContainer.ConnectionWrapper;
					extraConnections = connectionWrapperContainer.ExtraConnections;
					Volatile.Write(ref connectionWrapperContainer.ConnectionWrapper, null);
					Volatile.Write(ref connectionWrapperContainer.ExtraConnections, null);
				}// release lock

				if (firstWrapper != null)
				{
					try
					{
						firstWrapper.Dispose();
					}
					catch { }
				}

				if (extraConnections != null)
				{
					for (int i = 0; i < extraConnections.Length; ++i)
					{
						try
						{
							extraConnections[i].Wrapper.Dispose();
						}
						catch { }
					}//for
				}
			}
		}// CleanupTransaction()

		internal readonly struct ConnectionEntry
		{
			public readonly string ConnectionString;
			public readonly ConnectionWrapper Wrapper;

			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			public ConnectionEntry(string connectionString, ConnectionWrapper wrapper)
			{
				this.ConnectionString = connectionString;
				this.Wrapper = wrapper;
			}//ctor
		}// struct ConnectionEntry

		internal sealed class ConnectionWrapperContainer
		{
			public readonly Lock SyncLock = new();
			public bool IsCompleted;
			public string ConnectionString;
			public ConnectionWrapper ConnectionWrapper;
			public ConnectionEntry[] ExtraConnections;
		}// class ConnectionWrapperContainer
	}// class ConnectionCache
}//ns