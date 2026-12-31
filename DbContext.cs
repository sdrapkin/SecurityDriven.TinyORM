using Microsoft.Data.SqlClient;
using System;
using System.Data;
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using System.Transactions;

namespace SecurityDriven.TinyORM
{
	public sealed partial class DbContext
	{
		internal readonly string connectionString;

		public string ConnectionString
		{
			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			get { return this.connectionString; }
		}// ConnectionString

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		internal DbContext(string connectionString)
		{
			ArgumentNullException.ThrowIfNull(connectionString);
			this.connectionString = connectionString;
		}//ctor

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static DbContext Create(string connectionString) => new DbContext(connectionString);

		#region CreateTransactionScope()
		static readonly TransactionOptions defaultTransactionOptions = new TransactionOptions
		{
			IsolationLevel = System.Transactions.IsolationLevel.ReadCommitted,
			Timeout = TimeSpan.FromSeconds(90)
		};

		/// <summary>
		/// Creates a new TransactionScope if none exists, or joins an existing one.
		/// </summary>
		/// <returns>A new TransactionScope.</returns>
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static TransactionScope CreateTransactionScope() => CreateTransactionScope(TransactionScopeOption.Required, defaultTransactionOptions);

		/// <summary>
		/// Creates a new TransactionScope if none exists, or joins an existing one.
		/// </summary>
		/// <param name="scopeOption">An instance of the TransactionScopeOption enumeration that describes the transaction requirements associated with this transaction scope.</param>
		/// <returns>A new TransactionScope.</returns>
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static TransactionScope CreateTransactionScope(TransactionScopeOption scopeOption) => CreateTransactionScope(scopeOption, defaultTransactionOptions);

		/// <summary>
		/// Creates a new TransactionScope if none exists, or joins an existing one.
		/// Operations sharing an ambient transaction reuse a single <see cref="SqlConnection"/> per connection string,
		/// must execute sequentially, and must all be awaited before completing or disposing the scope.
		/// </summary>
		/// <remarks>
		/// Including <c>Transaction Binding=Explicit Unbind</c> in the connection string is recommended to prevent
		/// SQL Server autocommit on a shared connection after a transaction timeout. User-registered
		/// <see cref="Transaction.TransactionCompleted"/> handlers must not throw, as an unhandled exception prevents
		/// subsequent completion callbacks (including TinyORM's connection cleanup) from running.
		/// </remarks>
		/// <param name="scopeOption">An instance of the TransactionScopeOption enumeration that describes the transaction requirements associated with this transaction scope.</param>
		/// <param name="transactionOptions">A TransactionOptions structure that describes the transaction options to use if a new transaction is created. If an existing transaction is used, the timeout value in this parameter applies to the transaction scope. If that time expires before the scope is disposed, the transaction is aborted.</param>
		/// <returns>A new TransactionScope.</returns>
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static TransactionScope CreateTransactionScope(TransactionScopeOption scopeOption, TransactionOptions transactionOptions)
		{
			if (scopeOption == TransactionScopeOption.Required)
			{
				var current_ts = Transaction.Current;
				if (current_ts != null && current_ts.IsolationLevel != transactionOptions.IsolationLevel)
				{
					transactionOptions.IsolationLevel = current_ts.IsolationLevel;
				}
			}

			return new TransactionScope(scopeOption, transactionOptions, TransactionScopeAsyncFlowOption.Enabled);
		}// CreateTransactionScope()

		[MethodImpl(MethodImplOptions.NoInlining)]
		static void RollbackAmbientTransaction(Transaction ambientTransaction, Exception ex)
		{
			try
			{
				ambientTransaction.Rollback(ex);
			}
			catch { }

			ConnectionCache.CleanupTransaction(ambientTransaction);
		}// RollbackAmbientTransaction()
		#endregion

		#region External SqlConnection / Dapper Transaction Interop
		/// <summary>
		/// Binds an externally managed <see cref="SqlConnection"/> (e.g., from Dapper or ADO.NET) to the current
		/// ambient <see cref="TransactionScope"/> so TinyORM queries targeting the same connection string reuse it without disposing it or triggering unnecessary MSDTC promotion.
		/// </summary>
		/// <remarks>
		/// Call before issuing TinyORM queries for this <see cref="DbContext"/> in the current scope.
		/// <paramref name="connection"/> must be <see cref="ConnectionState.Open"/> (without an active local <see cref="SqlTransaction"/>)
		/// or <see cref="ConnectionState.Closed"/> with <c>Enlist=true</c> (and must remain closed until opened under this ambient transaction).
		/// Including <c>Transaction Binding=Explicit Unbind</c> in the connection string is recommended to prevent autocommit after a transaction timeout
		/// (note that with <c>Explicit Unbind</c>, the caller must close/reopen or explicitly unenlist an externally owned connection before reusing it outside the transaction).
		/// Operations sharing the connection within the scope must execute sequentially.
		/// </remarks>
		public void AttachAmbientConnection(SqlConnection connection)
		{
			ArgumentNullException.ThrowIfNull(connection);
			ConnectionCache.AttachExternalConnection(this, Transaction.Current, connection);
		}// AttachAmbientConnection()

		/// <summary>
		/// Executes a delegate (e.g., Dapper or vanilla ADO.NET) against TinyORM's open, transaction-enlisted
		/// <see cref="SqlConnection"/> without transferring connection ownership or triggering unnecessary MSDTC promotion for operations targeting the same connection string.
		/// The delegate must not dispose the supplied connection, and operations sharing the ambient transaction must execute sequentially.
		/// </summary>
		public async Task<TResult> WithAmbientConnectionAsync<TResult>(
			Func<SqlConnection, CancellationToken, Task<TResult>> actionAsync,
			CancellationToken cancellationToken = default)
		{
			ArgumentNullException.ThrowIfNull(actionAsync);

			var ambientTransaction = Transaction.Current;
			if (cancellationToken.IsCancellationRequested)
			{
				ThrowPreCanceledWithAmbientRollback(ambientTransaction, cancellationToken);
			}

			using var ts = ambientTransaction == null ? CreateTransactionScope() : null;
			var activeTransaction = ambientTransaction ?? Transaction.Current;

			try
			{
				using var connLease = this.GetConnectionLease(activeTransaction);
				var conn = connLease.Connection;

				if (conn.State != ConnectionState.Open)
				{
					await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
				}

				var result = await actionAsync(conn, cancellationToken).ConfigureAwait(false);
				ts?.Complete();
				return result;
			}
			catch (Exception ex) when (activeTransaction != null)
			{
				RollbackAmbientTransaction(activeTransaction, ex);
				throw;
			}
		}// WithAmbientConnectionAsync<TResult>()
		#endregion

		#region CallerIdentity
		Func<CallerIdentity> callerIdentityDelegate = null;
		public Func<CallerIdentity> CallerIdentityDelegate
		{
			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			get { return Volatile.Read(ref this.callerIdentityDelegate) ?? CallerIdentity.AnonymousDelegate; }

			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			set
			{
				ArgumentNullException.ThrowIfNull(value);
				var newCallerIdentityDelegate = object.ReferenceEquals(value, CallerIdentity.AnonymousDelegate) ? null : value;
				Volatile.Write(ref this.callerIdentityDelegate, newCallerIdentityDelegate);
			}
		}// CallerIdentityDelegate

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		byte[] GetCallerIdentityBytes() => Volatile.Read(ref this.callerIdentityDelegate)?.Invoke()?.UserIdAsBytes ?? Array.Empty<byte>();
		#endregion

		#region Connection & Execution Helpers
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		ConnectionLease GetConnectionLease(Transaction ambientTransaction)
		{
			if (ambientTransaction == null)
			{
				return new ConnectionLease(new SqlConnection(this.connectionString));
			}

			return new ConnectionLease(ConnectionCache.GetTransactionLinkedConnection(this, ambientTransaction));
		}// GetConnectionLease()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		internal ConnectionWrapper GetNewWrappedConnection() => new ConnectionWrapper(new SqlConnection(this.connectionString));

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static ValueTask<SqlTransaction> OpenAndBeginTransactionAsync(
			SqlConnection conn,
			Transaction ambientTransaction,
			CancellationToken cancellationToken)
		{
			if (conn.State != ConnectionState.Open)
			{
				Task openTask = conn.OpenAsync(cancellationToken);
				if (!openTask.IsCompletedSuccessfully)
				{
					return AwaitOpenAndBeginTransactionAsync(openTask, conn, ambientTransaction, cancellationToken);
				}
			}

			if (ambientTransaction != null)
			{
				return default;
			}

			ValueTask<DbTransaction> txTask = conn.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken);
			if (txTask.IsCompletedSuccessfully)
			{
				return new ValueTask<SqlTransaction>((SqlTransaction)txTask.Result);
			}

			return AwaitBeginTransactionAsync(txTask);
		}// OpenAndBeginTransactionAsync()

		[MethodImpl(MethodImplOptions.NoInlining)]
		static async ValueTask<SqlTransaction> AwaitOpenAndBeginTransactionAsync(
			Task openTask,
			SqlConnection conn,
			Transaction ambientTransaction,
			CancellationToken cancellationToken)
		{
			await openTask.ConfigureAwait(false);
			if (ambientTransaction != null) return null;
			return (SqlTransaction)await conn.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken).ConfigureAwait(false);
		}// AwaitOpenAndBeginTransactionAsync()

		[MethodImpl(MethodImplOptions.NoInlining)]
		static async ValueTask<SqlTransaction> AwaitBeginTransactionAsync(ValueTask<DbTransaction> txTask) =>
			(SqlTransaction)await txTask.ConfigureAwait(false);

		[MethodImpl(MethodImplOptions.NoInlining)]
		static void CancelAndDisposeIgnoreFailure(SqlCommand comm, SqlDataReader reader)
		{
			try { comm.Cancel(); } catch { }
			try { reader.Dispose(); } catch { }
		}// CancelAndDisposeIgnoreFailure()

		[DoesNotReturn]
		[MethodImpl(MethodImplOptions.NoInlining)]
		static void ThrowPreCanceledWithAmbientRollback(Transaction ambientTransaction, CancellationToken cancellationToken)
		{
			var ex = new OperationCanceledException(cancellationToken);
			if (ambientTransaction != null)
			{
				RollbackAmbientTransaction(ambientTransaction, ex);
			}

			throw ex;
		}// ThrowPreCanceledWithAmbientRollback()

		[DoesNotReturn]
		[MethodImpl(MethodImplOptions.NoInlining)]
		static void ThrowArgumentOutOfRangeException(string paramName) => throw new ArgumentOutOfRangeException(paramName);
		#endregion
	}// partial class DbContext

	public enum StringType
	{
		CHAR = DbType.AnsiStringFixedLength,
		NCHAR = DbType.StringFixedLength,
		VARCHAR = DbType.AnsiString,
		NVARCHAR = DbType.String
	}// enum StringType
}//ns