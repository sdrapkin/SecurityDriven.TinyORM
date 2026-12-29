using System;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Transactions;

namespace SecurityDriven.TinyORM
{
	internal static class ConnectionCache
	{
		internal static readonly ConcurrentDictionary<Transaction, ConnectionWrapperContainer> transactionConnections =
			new ConcurrentDictionary<Transaction, ConnectionWrapperContainer>();

		static readonly Func<Transaction, ConnectionWrapperContainer> _getNewConnectionCache =
			static _ => new ConnectionWrapperContainer();

		static readonly TransactionCompletedEventHandler OnTransactionCompletedAction = OnTransactionCompleted;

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

			// Lock-free fast path for both single-connection (common) and multi-connection transactions.
			// Also avoids locking InternalTransaction via TransactionInformation.Status on cache hits.
			if (transactionConnections.TryGetValue(currentTransaction, out var connectionWrapperContainer))
			{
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
						var extraConnections = Volatile.Read(ref connectionWrapperContainer.ExtraConnections);
						if (extraConnections != null)
						{
							for (int i = 0; i < extraConnections.Length; ++i)
							{
								ref readonly var entry = ref extraConnections[i];
								if (object.ReferenceEquals(entry.ConnectionString, connectionString)
									|| string.Equals(entry.ConnectionString, connectionString, StringComparison.Ordinal))
								{
									if (entry.Wrapper.TryIncrementUseCount())
									{
										return entry.Wrapper;
									}
									break;
								}
							}//for
						}
					}
				}
			}

			return GetTransactionLinkedConnectionSlow(db, currentTransaction, connectionString, connectionWrapperContainer);
		}// GetTransactionLinkedConnection()

		[MethodImpl(MethodImplOptions.NoInlining)]
		static ConnectionWrapper GetTransactionLinkedConnectionSlow(
			DbContext db,
			Transaction currentTransaction,
			string connectionString,
			ConnectionWrapperContainer connectionWrapperContainer)
		{
			if (connectionWrapperContainer == null)
			{
				TransactionStatus status = currentTransaction.TransactionInformation.Status;
				if (status != TransactionStatus.Active)
				{
					Throw_TransactionNotActiveException(status);
				}

				connectionWrapperContainer = transactionConnections.GetOrAdd(key: currentTransaction, valueFactory: _getNewConnectionCache);
			}

			ConnectionWrapper wrappedConnection = null;
			bool subscribeToCompleted = false;
			bool isCompleted = false;

			lock (connectionWrapperContainer)
			{
				if (connectionWrapperContainer.IsCompleted)
				{
					isCompleted = true;
				}
				else
				{
					ref var _containerConnectionString = ref connectionWrapperContainer.ConnectionString;
					ref var _containerConnectionWrapper = ref connectionWrapperContainer.ConnectionWrapper;

					if (_containerConnectionString == null)
					{
						wrappedConnection = db.GetNewWrappedConnection();
						_containerConnectionString = connectionString;
						Volatile.Write(ref _containerConnectionWrapper, wrappedConnection);
						subscribeToCompleted = true;
					}
					else if (object.ReferenceEquals(_containerConnectionString, connectionString)
						|| string.Equals(_containerConnectionString, connectionString, StringComparison.Ordinal))
					{
						Debug.Assert(_containerConnectionWrapper != null);
						wrappedConnection = _containerConnectionWrapper;
					}
					else
					{
						var extraConnections = connectionWrapperContainer.ExtraConnections;
						if (extraConnections != null)
						{
							for (int i = 0; i < extraConnections.Length; ++i)
							{
								ref readonly var entry = ref extraConnections[i];
								if (object.ReferenceEquals(entry.ConnectionString, connectionString)
									|| string.Equals(entry.ConnectionString, connectionString, StringComparison.Ordinal))
								{
									wrappedConnection = entry.Wrapper;
									break;
								}
							}//for
						}

						if (wrappedConnection == null)
						{
							// Copy-on-write append so readers stay lock-free
							wrappedConnection = db.GetNewWrappedConnection();
							int oldLength = extraConnections != null ? extraConnections.Length : 0;
							var newExtraConnections = new ConnectionEntry[oldLength + 1];
							if (oldLength > 0)
							{
								Array.Copy(extraConnections, newExtraConnections, oldLength);
							}
							newExtraConnections[oldLength] = new ConnectionEntry(connectionString, wrappedConnection);
							Volatile.Write(ref connectionWrapperContainer.ExtraConnections, newExtraConnections);
						}
					}

					wrappedConnection.IncrementUseCount();
				}
			}// release lock

			if (isCompleted)
			{
				Throw_TransactionCompletedException(currentTransaction);
			}

			if (subscribeToCompleted)
			{
				try
				{
					currentTransaction.TransactionCompleted += OnTransactionCompletedAction;
				}
				catch
				{
					CleanupTransaction(currentTransaction);
					wrappedConnection.Dispose();
					throw;
				}

				// If the transaction completed just before subscription, TransactionCompleted
				// fires synchronously and marks the container completed.
				if (Volatile.Read(ref connectionWrapperContainer.IsCompleted))
				{
					wrappedConnection.Dispose();
					Throw_TransactionCompletedException(currentTransaction);
				}
			}

			return wrappedConnection;
		}// GetTransactionLinkedConnectionSlow()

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

		[MethodImpl(MethodImplOptions.NoInlining)]
		static void Throw_TransactionNotActiveException(TransactionStatus transactionStatus)
		{
			if (transactionStatus == TransactionStatus.Aborted)
				throw new TransactionAbortedException(nameof(GetTransactionLinkedConnection) + "() called on an already-aborted transaction.");

			throw new TransactionException($"{nameof(GetTransactionLinkedConnection)}() called on a non-active transaction (Status: {transactionStatus}).");
		}// Throw_TransactionNotActiveException()

		static void OnTransactionCompleted(object sender, TransactionEventArgs e) => CleanupTransaction(e.Transaction);

		static void CleanupTransaction(Transaction transaction)
		{
			if (transaction == null) return;

			if (transactionConnections.TryRemove(transaction, out var connectionWrapperContainer))
			{
				ConnectionWrapper firstWrapper;
				ConnectionEntry[] extraConnections;

				lock (connectionWrapperContainer)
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
			public bool IsCompleted;
			public string ConnectionString;
			public ConnectionWrapper ConnectionWrapper;
			public ConnectionEntry[] ExtraConnections;
		}// class ConnectionWrapperContainer
	}// class ConnectionCache
}//ns