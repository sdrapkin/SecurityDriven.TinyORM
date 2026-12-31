using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Data;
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
			ConnectionWrapperContainer container;

			// Lock-free fast path for both single-connection (common) and multi-connection transactions.
			// Also avoids locking InternalTransaction via TransactionInformation.Status on cache hits.
			ref var last = ref t_lastTransaction;
			if (object.ReferenceEquals(last.Transaction, currentTransaction))
			{
				container = last.Container;
			}
			else if (transactionConnections.TryGetValue(currentTransaction, out container))
			{
				last.Container = container;
				last.Transaction = currentTransaction;
			}
			else
			{
				return GetTransactionLinkedConnectionSlow(db, currentTransaction, connectionString, container: null);
			}

			var fastWrapper = Volatile.Read(ref container.ConnectionWrapper);
			if (fastWrapper != null)
			{
				if (ConnectionStringsEqual(container.ConnectionString, connectionString))
				{
					if (fastWrapper.TryIncrementUseCount())
					{
						return fastWrapper;
					}
				}
				else
				{
					var extraWrapper = TryGetExtraConnection(container, connectionString);
					if (extraWrapper != null)
					{
						return extraWrapper;
					}
				}
			}

			return GetTransactionLinkedConnectionSlow(db, currentTransaction, connectionString, container);
		}// GetTransactionLinkedConnection()

		[MethodImpl(MethodImplOptions.NoInlining)]
		static ConnectionWrapper TryGetExtraConnection(ConnectionWrapperContainer container, string connectionString)
		{
			var extraConnections = Volatile.Read(ref container.ExtraConnections);
			if (extraConnections == null) return null;

			for (int i = 0; i < extraConnections.Length; ++i)
			{
				ref readonly var entry = ref extraConnections[i];
				if (ConnectionStringsEqual(entry.ConnectionString, connectionString))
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
						AddConnectionLocked(container, connectionString, wrappedConnection);
					}

					wrappedConnection.IncrementUseCount();
				}
			}// release lock

			if (isCompleted)
			{
				ClearLastTransactionIfMatch(container);
				Throw_TransactionCompletedException(currentTransaction);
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
			bool isOpen = ValidateExternalConnection(connectionString, externalConnection);

			if (!transactionConnections.TryGetValue(currentTransaction, out var container))
			{
				container = GetOrCreateContainer(currentTransaction);
			}

			bool isCompleted;
			bool needsEnlist;

			lock (container.SyncLock)
			{
				TryAttachConnectionLocked(container, connectionString, externalConnection, allowDeferredEnlist: isOpen, out isCompleted, out needsEnlist);
			}// release lock

			if (needsEnlist)
			{
				// Enlist outside container.SyncLock to avoid lock-ordering issues with System.Transactions.
				// Idempotent if already enlisted in currentTransaction; throws if bound to another transaction.
				externalConnection.EnlistTransaction(currentTransaction);

				lock (container.SyncLock)
				{
					TryAttachConnectionLocked(container, connectionString, externalConnection, allowDeferredEnlist: false, out isCompleted, out _);
				}// release lock
			}

			if (isCompleted)
			{
				ClearLastTransactionIfMatch(container);
				Throw_TransactionCompletedException(currentTransaction);
			}

			ref var cached = ref t_lastTransaction;
			cached.Container = container;
			cached.Transaction = currentTransaction;
		}// AttachExternalConnection()

		static void TryAttachConnectionLocked(
			ConnectionWrapperContainer container,
			string connectionString,
			SqlConnection externalConnection,
			bool allowDeferredEnlist,
			out bool isCompleted,
			out bool needsEnlist)
		{
			needsEnlist = false;
			if (container.IsCompleted)
			{
				isCompleted = true;
				return;
			}

			isCompleted = false;
			var existing = FindConnectionLocked(container, connectionString);
			if (existing != null)
			{
				if (!object.ReferenceEquals(existing.Connection, externalConnection))
				{
					Throw_ConnectionAlreadyBoundException();
				}
			}
			else if (allowDeferredEnlist)
			{
				needsEnlist = true;
			}
			else
			{
				AddConnectionLocked(container, connectionString, new ConnectionWrapper(externalConnection, ownsConnection: false));
			}
		}// TryAttachConnectionLocked()

		[MethodImpl(MethodImplOptions.NoInlining)]
		static bool ValidateExternalConnection(string dbConnectionString, SqlConnection externalConnection)
		{
			ConnectionState state = externalConnection.State;
			bool isOpen;
			string extDatabase;

			if (state == ConnectionState.Open)
			{
				isOpen = true;
				extDatabase = externalConnection.Database;
			}
			else if (state == ConnectionState.Closed)
			{
				isOpen = false;
				string extConnStr = externalConnection.ConnectionString;
				if (string.IsNullOrWhiteSpace(extConnStr))
				{
					throw new InvalidOperationException("Cannot attach a closed external SqlConnection with an empty ConnectionString.");
				}

				var extBuilder = new SqlConnectionStringBuilder(extConnStr);
				if (!extBuilder.Enlist)
				{
					throw new InvalidOperationException("A closed external SqlConnection must have Enlist=true to participate in the ambient transaction.");
				}
				extDatabase = extBuilder.InitialCatalog;
			}
			else
			{
				throw new InvalidOperationException($"Cannot attach an external SqlConnection in state '{state}'. Connection must be Open or Closed.");
			}

			if (!string.IsNullOrEmpty(extDatabase))
			{
				var dbBuilder = new SqlConnectionStringBuilder(dbConnectionString);
				if (!string.IsNullOrEmpty(dbBuilder.InitialCatalog)
					&& !string.Equals(dbBuilder.InitialCatalog, extDatabase, StringComparison.OrdinalIgnoreCase))
				{
					throw new InvalidOperationException($"External SqlConnection database '{extDatabase}' does not match DbContext database '{dbBuilder.InitialCatalog}'.");
				}
			}

			return isOpen;
		}// ValidateExternalConnection()

		static ConnectionWrapperContainer GetOrCreateContainer(Transaction currentTransaction)
		{
			EnsureTransactionActive(currentTransaction);

			var candidate = new ConnectionWrapperContainer();
			TransactionCompletedEventHandler handler = candidate.OnTransactionCompleted;
			candidate.CompletionHandler = handler;

			// Subscribe before publishing into transactionConnections so a throw here cannot leak
			// and no connection can ever be exposed without an active completion handler.
			try
			{
				currentTransaction.TransactionCompleted += handler;
			}
			catch (ObjectDisposedException)
			{
				Throw_TransactionDisposedException();
			}

			ConnectionWrapperContainer winner = null;
			bool alreadyCompleted = false;

			// Serialize GetOrAdd with CleanupContainer via candidate.SyncLock:
			// - If completion runs first, IsCompleted is true and candidate is never inserted.
			// - If GetOrAdd runs first, insertion happens-before CleanupContainer's TryRemove.
			lock (candidate.SyncLock)
			{
				if (candidate.IsCompleted)
				{
					alreadyCompleted = true;
				}
				else
				{
					winner = transactionConnections.GetOrAdd(currentTransaction, candidate);
				}
			}// release lock

			if (alreadyCompleted)
			{
				ClearLastTransactionIfMatch(currentTransaction);
				Throw_TransactionCompletedException(currentTransaction);
			}

			if (!object.ReferenceEquals(winner, candidate))
			{
				var loserHandler = Interlocked.Exchange(ref candidate.CompletionHandler, null);
				if (loserHandler != null)
				{
					try
					{
						currentTransaction.TransactionCompleted -= loserHandler;
					}
					catch (ObjectDisposedException) { }
				}
				return winner;
			}

			return candidate;
		}// GetOrCreateContainer()

		static ConnectionWrapper FindConnectionLocked(ConnectionWrapperContainer container, string connectionString)
		{
			string primaryCs = container.ConnectionString;
			if (primaryCs == null) return null;

			if (ConnectionStringsEqual(primaryCs, connectionString))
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
					if (ConnectionStringsEqual(entry.ConnectionString, connectionString))
					{
						return entry.Wrapper;
					}
				}//for
			}

			return null;
		}// FindConnectionLocked()

		static void AddConnectionLocked(ConnectionWrapperContainer container, string connectionString, ConnectionWrapper wrapper)
		{
			if (container.ConnectionString == null)
			{
				container.ConnectionString = connectionString;
				Volatile.Write(ref container.ConnectionWrapper, wrapper);
				return;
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
		}// AddConnectionLocked()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static bool ConnectionStringsEqual(string a, string b) =>
			object.ReferenceEquals(a, b) || string.Equals(a, b, StringComparison.Ordinal);

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static void ClearLastTransactionIfMatch(Transaction transaction)
		{
			ref var last = ref t_lastTransaction;
			if (object.ReferenceEquals(last.Transaction, transaction))
			{
				last = default;
			}
		}// ClearLastTransactionIfMatch(Transaction)

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static void ClearLastTransactionIfMatch(ConnectionWrapperContainer container)
		{
			ref var last = ref t_lastTransaction;
			if (object.ReferenceEquals(last.Container, container))
			{
				last = default;
			}
		}// ClearLastTransactionIfMatch(ConnectionWrapperContainer)

		[DoesNotReturn]
		[MethodImpl(MethodImplOptions.NoInlining)]
		static void Throw_ConnectionAlreadyBoundException() =>
			throw new InvalidOperationException("A different SqlConnection is already bound to this DbContext in the current ambient transaction.");

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		internal static void EnsureTransactionActive(Transaction transaction)
		{
			TransactionStatus status;
			try
			{
				status = transaction.TransactionInformation.Status;
			}
			catch (ObjectDisposedException)
			{
				Throw_TransactionDisposedException();
				return;
			}

			if (status != TransactionStatus.Active)
			{
				Throw_TransactionNotActiveException(status);
			}
		}// EnsureTransactionActive()

		[DoesNotReturn]
		[MethodImpl(MethodImplOptions.NoInlining)]
		static void Throw_TransactionDisposedException() =>
			throw new TransactionException("Ambient transaction has already completed.");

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
				Throw_TransactionDisposedException();
				throw;
			}

			Throw_TransactionNotActiveException(status);
		}// Throw_TransactionCompletedException()

		[DoesNotReturn]
		[MethodImpl(MethodImplOptions.NoInlining)]
		static void Throw_TransactionNotActiveException(TransactionStatus transactionStatus)
		{
			if (transactionStatus == TransactionStatus.Aborted)
				throw new TransactionAbortedException("Ambient transaction has already been aborted.");

			throw new TransactionException($"Ambient transaction is no longer active (Status: {transactionStatus}).");
		}// Throw_TransactionNotActiveException()

		internal static void CleanupTransaction(Transaction transaction)
		{
			if (transaction == null) return;

			ClearLastTransactionIfMatch(transaction);

			if (transactionConnections.TryRemove(transaction, out var container))
			{
				CleanupContainer(transaction, container, removeFromCache: false);
			}
		}// CleanupTransaction()

		static void CleanupContainer(Transaction transaction, ConnectionWrapperContainer container, bool removeFromCache)
		{
			ClearLastTransactionIfMatch(container);

			ConnectionWrapper firstWrapper;
			ConnectionEntry[] extraConnections;
			bool disposeFirst = false;
			ulong disposeExtrasMask = 0;
			bool[] disposeExtrasOverflow = null;

			lock (container.SyncLock)
			{
				if (container.IsCompleted) return;

				firstWrapper = container.ConnectionWrapper;
				extraConnections = container.ExtraConnections;
				if (extraConnections != null && extraConnections.Length > 64)
				{
					disposeExtrasOverflow = new bool[extraConnections.Length];
				}

				Volatile.Write(ref container.ConnectionWrapper, null);
				Volatile.Write(ref container.ExtraConnections, null);

				if (firstWrapper != null)
				{
					disposeFirst = firstWrapper.RevokeCacheReference();
				}

				if (extraConnections != null)
				{
					for (int i = 0; i < extraConnections.Length; ++i)
					{
						if (extraConnections[i].Wrapper.RevokeCacheReference())
						{
							if (disposeExtrasOverflow != null)
								disposeExtrasOverflow[i] = true;
							else
								disposeExtrasMask |= 1UL << i;
						}
					}//for
				}

				container.ConnectionString = null;
				container.IsCompleted = true;
			}// release lock

			if (removeFromCache && transaction != null)
			{
				transactionConnections.TryRemove(
					new KeyValuePair<Transaction, ConnectionWrapperContainer>(transaction, container));
			}

			var handler = Interlocked.Exchange(ref container.CompletionHandler, null);
			if (handler != null && transaction != null)
			{
				try
				{
					transaction.TransactionCompleted -= handler;
				}
				catch (ObjectDisposedException) { }
			}

			if (disposeFirst)
			{
				try { firstWrapper.Connection.Dispose(); } catch { }
			}

			if (disposeExtrasMask != 0)
			{
				for (int i = 0; i < extraConnections.Length; ++i)
				{
					if ((disposeExtrasMask & (1UL << i)) != 0)
					{
						try { extraConnections[i].Wrapper.Connection.Dispose(); } catch { }
					}
				}//for
			}
			else if (disposeExtrasOverflow != null)
			{
				for (int i = 0; i < extraConnections.Length; ++i)
				{
					if (disposeExtrasOverflow[i])
					{
						try { extraConnections[i].Wrapper.Connection.Dispose(); } catch { }
					}
				}//for
			}
		}// CleanupContainer()

		internal readonly struct ConnectionEntry(string connectionString, ConnectionWrapper wrapper)
		{
			public readonly string ConnectionString = connectionString;
			public readonly ConnectionWrapper Wrapper = wrapper;
		}// struct ConnectionEntry

		internal sealed class ConnectionWrapperContainer
		{
			public readonly Lock SyncLock = new();
			public TransactionCompletedEventHandler CompletionHandler;
			public bool IsCompleted;
			public string ConnectionString;
			public ConnectionWrapper ConnectionWrapper;
			public ConnectionEntry[] ExtraConnections;

			public void OnTransactionCompleted(object sender, TransactionEventArgs e) =>
				CleanupContainer(e.Transaction ?? sender as Transaction, this, removeFromCache: true);
		}// class ConnectionWrapperContainer
	}// class ConnectionCache
}//ns