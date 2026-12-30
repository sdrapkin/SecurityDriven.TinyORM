using Microsoft.Data.SqlClient;
using System;
using System.Collections.Generic;
using System.Data;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using System.Transactions;

namespace SecurityDriven.TinyORM
{
	using Extensions;
	using Utils;

	public sealed class DbContext
	{
		static readonly Task<int> s_zeroIntTask = Task.FromResult(0);

		internal readonly string connectionString;

		public string ConnectionString
		{
			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			get { return this.connectionString; }
		}// ConnectionString

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		internal DbContext(string connectionString)
		{
			this.connectionString = connectionString ?? throw new ArgumentNullException(nameof(connectionString));
		}//ctor

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static DbContext Create(string connectionString) => new DbContext(connectionString);

		#region QueryAsync()
		[OverloadResolutionPriority(-1)]
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public Task<List<RowStore>> QueryAsync<TParamType>(
			string sql,
			TParamType param,
			int? commandTimeout = null,
			bool sqlTextOnly = false,
			CancellationToken cancellationToken = default,
			[CallerMemberName] string callerMemberName = null,
			[CallerFilePath] string callerFilePath = null,
			[CallerLineNumber] int callerLineNumber = 0
		) where TParamType : class
		{
			return InternalQueryAsync(sql: sql, param: param, commandTimeout: commandTimeout, sqlTextOnly: sqlTextOnly, cancellationToken: cancellationToken, callerMemberName: callerMemberName, callerFilePath: callerFilePath, callerLineNumber: callerLineNumber);
		}// QueryAsync<TParamType>()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public Task<List<RowStore>> QueryAsync(
			string sql,
			int? commandTimeout = null,
			bool sqlTextOnly = false,
			CancellationToken cancellationToken = default,
			[CallerMemberName] string callerMemberName = null,
			[CallerFilePath] string callerFilePath = null,
			[CallerLineNumber] int callerLineNumber = 0
		)
		{
			return InternalQueryAsync<string>(sql: sql, param: null, commandTimeout: commandTimeout, sqlTextOnly: sqlTextOnly, cancellationToken: cancellationToken, callerMemberName: callerMemberName, callerFilePath: callerFilePath, callerLineNumber: callerLineNumber);
		}// QueryAsync() - parameterless

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public Task<List<RowStore>> QueryAsync(
			QueryInfo queryInfo,
			int? commandTimeout = null,
			bool sqlTextOnly = false,
			CancellationToken cancellationToken = default,
			[CallerMemberName] string callerMemberName = null,
			[CallerFilePath] string callerFilePath = null,
			[CallerLineNumber] int callerLineNumber = 0
		)
		{
			if (queryInfo == null) ThrowArgumentNullException(nameof(queryInfo));
			return InternalQueryAsync(sql: queryInfo.SQL, param: queryInfo.GetParameterMapOrNull(), commandTimeout: commandTimeout, sqlTextOnly: sqlTextOnly, cancellationToken: cancellationToken, callerMemberName: callerMemberName, callerFilePath: callerFilePath, callerLineNumber: callerLineNumber);
		}// QueryAsync() - QueryInfo

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public Task<List<T>> QueryAsync<TParamType, T>(
			string sql,
			TParamType param,
			Func<T> entityFactory = null,
			int? commandTimeout = null,
			bool sqlTextOnly = false,
			CancellationToken cancellationToken = default,
			[CallerMemberName] string callerMemberName = null,
			[CallerFilePath] string callerFilePath = null,
			[CallerLineNumber] int callerLineNumber = 0
		) where TParamType : class where T : class, new()
		{
			return InternalQueryAsync<TParamType, T>(sql, param, entityFactory, commandTimeout, sqlTextOnly, cancellationToken, callerMemberName, callerFilePath, callerLineNumber);
		}// QueryAsync<TParamType, T>()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public Task<List<T>> QueryAsync<T>(
			string sql,
			object param,
			Func<T> entityFactory = null,
			int? commandTimeout = null,
			bool sqlTextOnly = false,
			CancellationToken cancellationToken = default,
			[CallerMemberName] string callerMemberName = null,
			[CallerFilePath] string callerFilePath = null,
			[CallerLineNumber] int callerLineNumber = 0
		) where T : class, new()
		{
			return InternalQueryAsync<object, T>(sql, param, entityFactory, commandTimeout, sqlTextOnly, cancellationToken, callerMemberName, callerFilePath, callerLineNumber);
		}// QueryAsync<T>() - object param

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public Task<List<T>> QueryAsync<T>(
			string sql,
			Func<T> entityFactory = null,
			int? commandTimeout = null,
			bool sqlTextOnly = false,
			CancellationToken cancellationToken = default,
			[CallerMemberName] string callerMemberName = null,
			[CallerFilePath] string callerFilePath = null,
			[CallerLineNumber] int callerLineNumber = 0
		) where T : class, new()
		{
			return InternalQueryAsync<string, T>(sql, null, entityFactory, commandTimeout, sqlTextOnly, cancellationToken, callerMemberName, callerFilePath, callerLineNumber);
		}// QueryAsync<T>() - parameterless

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public Task<List<T>> QueryAsync<T>(
			QueryInfo queryInfo,
			Func<T> entityFactory = null,
			int? commandTimeout = null,
			bool sqlTextOnly = false,
			CancellationToken cancellationToken = default,
			[CallerMemberName] string callerMemberName = null,
			[CallerFilePath] string callerFilePath = null,
			[CallerLineNumber] int callerLineNumber = 0
		) where T : class, new()
		{
			if (queryInfo == null) ThrowArgumentNullException(nameof(queryInfo));
			return InternalQueryAsync(queryInfo.SQL, queryInfo.GetParameterMapOrNull(), entityFactory, commandTimeout, sqlTextOnly, cancellationToken, callerMemberName, callerFilePath, callerLineNumber);
		}// QueryAsync<T>() - QueryInfo
		#endregion

		#region QueryMultipleAsync()
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public Task<List<List<RowStore>>> QueryMultipleAsync<TParamType>(
			string sql,
			TParamType param,
			int? commandTimeout = null,
			bool sqlTextOnly = false,
			CancellationToken cancellationToken = default,
			[CallerMemberName] string callerMemberName = null,
			[CallerFilePath] string callerFilePath = null,
			[CallerLineNumber] int callerLineNumber = 0
		) where TParamType : class
		{
			return this.InternalQueryMultipleAsync(sql: sql, param: param, commandTimeout: commandTimeout, sqlTextOnly: sqlTextOnly, cancellationToken: cancellationToken, callerMemberName: callerMemberName, callerFilePath: callerFilePath, callerLineNumber: callerLineNumber);
		}// QueryMultipleAsync<TParamType>()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public Task<List<List<RowStore>>> QueryMultipleAsync(
			string sql,
			int? commandTimeout = null,
			bool sqlTextOnly = false,
			CancellationToken cancellationToken = default,
			[CallerMemberName] string callerMemberName = null,
			[CallerFilePath] string callerFilePath = null,
			[CallerLineNumber] int callerLineNumber = 0
		)
		{
			return this.InternalQueryMultipleAsync<string>(sql: sql, param: null, commandTimeout: commandTimeout, sqlTextOnly: sqlTextOnly, cancellationToken: cancellationToken, callerMemberName: callerMemberName, callerFilePath: callerFilePath, callerLineNumber: callerLineNumber);
		}// QueryMultipleAsync() -- parameterless

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public Task<List<List<RowStore>>> QueryMultipleAsync(
			QueryInfo queryInfo,
			int? commandTimeout = null,
			bool sqlTextOnly = false,
			CancellationToken cancellationToken = default,
			[CallerMemberName] string callerMemberName = null,
			[CallerFilePath] string callerFilePath = null,
			[CallerLineNumber] int callerLineNumber = 0
		)
		{
			if (queryInfo == null) ThrowArgumentNullException(nameof(queryInfo));
			return this.InternalQueryMultipleAsync(sql: queryInfo.SQL, param: queryInfo.GetParameterMapOrNull(), commandTimeout: commandTimeout, sqlTextOnly: sqlTextOnly, cancellationToken: cancellationToken, callerMemberName: callerMemberName, callerFilePath: callerFilePath, callerLineNumber: callerLineNumber);
		}// QueryMultipleAsync() - QueryInfo
		#endregion

		#region CommitQueryBatchAsync()
		public Task<int> CommitQueryBatchAsync(
			QueryBatch queryBatch,
			int batchSize = 0,
			CancellationToken cancellationToken = default,
			[CallerMemberName] string callerMemberName = null,
			[CallerFilePath] string callerFilePath = null,
			[CallerLineNumber] int callerLineNumber = 0
		)
		{
			if (queryBatch == null) ThrowArgumentNullException(nameof(queryBatch));
			if (batchSize < 0) ThrowArgumentOutOfRangeException(nameof(batchSize));

			cancellationToken.ThrowIfCancellationRequested();

			if (queryBatch.queryList.Count == 0) return s_zeroIntTask;

			return CommitQueryBatchCoreAsync(queryBatch, batchSize, cancellationToken, callerMemberName, callerFilePath, callerLineNumber);
		}// CommitQueryBatchAsync()

		[System.Diagnostics.CodeAnalysis.SuppressMessage("Microsoft.Security", "CA2100:Review SQL queries for security vulnerabilities")]
		async Task<int> CommitQueryBatchCoreAsync(
			QueryBatch queryBatch,
			int batchSize,
			CancellationToken cancellationToken,
			string callerMemberName,
			string callerFilePath,
			int callerLineNumber)
		{
			var queryList = queryBatch.queryList;
			int queryBatchCount = queryList.Count;
			int effectiveBatchSize = batchSize == 0 ? this.batchSize : batchSize;
			int shortBatchSize = effectiveBatchSize / 3;
			int cumulativeResult = 0;

			byte[] callerIdentity = GetCallerIdentityBytes();
			string codeTraceString = CommandExtensions.MakeCodeTraceString(callerMemberName, callerFilePath, callerLineNumber);
			var ambientTransaction = Transaction.Current;

			try
			{
				using var connLease = this.GetConnectionLease(ambientTransaction);
				var conn = connLease.Connection;

				if (conn.State != ConnectionState.Open)
				{
					await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
				}

				SqlTransaction localTransaction = null;
				if (ambientTransaction == null)
				{
					localTransaction = (SqlTransaction)await conn.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken).ConfigureAwait(false);
				}

				using (localTransaction)
				{
					int offset = 0;
					while (offset < queryBatchCount)
					{
						cancellationToken.ThrowIfCancellationRequested();

						int remaining = queryBatchCount - offset;
						int currentBatchCount = ((long)remaining - effectiveBatchSize <= shortBatchSize) ? remaining : effectiveBatchSize;

						using var sqlBatch = new SqlBatch
						{
							Connection = conn,
							Transaction = localTransaction,
							Timeout = 0 // infinite timeout for all commands in the batch
						};

						var batchCommands = sqlBatch.BatchCommands;
						for (int i = 0; i < currentBatchCount; ++i)
						{
							var element = queryList[offset + i];
							string originalSql = element.Item1;
							string sql = originalSql;
							var batchCommand = new SqlBatchCommand();

							if (element.Item2 != null)
							{
								CommandExtensions.BindParametersFromDictionary(ref sql, batchCommand.Parameters, element.Item2);
							}

							CommandExtensions.SetupMetaParameters(batchCommand.Parameters, callerIdentity, codeTraceString);
							batchCommand.CommandText = CommandExtensions.WrapSqlIfUnmodified(originalSql, sql, isBatch: true);
							batchCommands.Add(batchCommand);
						}//for

						cumulativeResult += await sqlBatch.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
						offset += currentBatchCount;
					}//while

					cancellationToken.ThrowIfCancellationRequested();

					if (localTransaction != null)
					{
						await localTransaction.CommitAsync(cancellationToken).ConfigureAwait(false);
					}
				}// localTransaction
			}
			catch (Exception ex) when (ambientTransaction != null)
			{
				RollbackAmbientTransaction(ambientTransaction, ex);
				throw;
			}

			return cumulativeResult;
		}// CommitQueryBatchCoreAsync()
		#endregion

		#region InternalQueryMultipleAsync()
		public async Task<List<List<RowStore>>> InternalQueryMultipleAsync<TParamType>(
			string sql,
			TParamType param,
			int? commandTimeout = null,
			bool sqlTextOnly = false,
			CancellationToken cancellationToken = default,
			[CallerMemberName] string callerMemberName = null,
			[CallerFilePath] string callerFilePath = null,
			[CallerLineNumber] int callerLineNumber = 0
		) where TParamType : class
		{
			if (sql == null) ThrowArgumentNullException(nameof(sql));
			if (commandTimeout.HasValue && commandTimeout.GetValueOrDefault() < 0)
			{
				ThrowArgumentOutOfRangeException(nameof(commandTimeout));
			}

			var ambientTransaction = Transaction.Current;
			try
			{
				using var connLease = this.GetConnectionLease(ambientTransaction);
				var conn = connLease.Connection;

				if (conn.State != ConnectionState.Open)
				{
					await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
				}

				SqlTransaction localTransaction = null;
				if (ambientTransaction == null)
				{
					localTransaction = (SqlTransaction)await conn.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken).ConfigureAwait(false);
				}

				using (localTransaction)
				{
					List<List<RowStore>> result;
					using (var comm = new SqlCommand(null, conn, localTransaction))
					{
						comm.Setup(sql, param, sqlTextOnly ? null : GetCallerIdentityBytes(), commandTimeout, sqlTextOnly, callerMemberName, callerFilePath, callerLineNumber);

						using var reader = await comm.ExecuteReaderAsync(CommandBehavior.SequentialAccess, cancellationToken).ConfigureAwait(false);
						result = new List<List<RowStore>>(4);
						int resultSetId = 0;

						do
						{
							var rowStoreList = await FetchSingleRowStoreResultSetAsync(reader, resultSetId++, cancellationToken).ConfigureAwait(false);
							result.Add(rowStoreList);
						} while (await reader.NextResultAsync(cancellationToken).ConfigureAwait(false));
					}// comm

					if (localTransaction != null)
					{
						await localTransaction.CommitAsync(cancellationToken).ConfigureAwait(false);
					}

					return result;
				}// localTransaction
			}
			catch (Exception ex) when (ambientTransaction != null)
			{
				RollbackAmbientTransaction(ambientTransaction, ex);
				throw;
			}
		}// InternalQueryMultipleAsync<TParamType>()
		#endregion

		#region InternalQueryAsync()
		public async Task<List<RowStore>> InternalQueryAsync<TParamType>(
			string sql,
			TParamType param,
			int? commandTimeout = null,
			bool sqlTextOnly = false,
			CancellationToken cancellationToken = default,
			[CallerMemberName] string callerMemberName = null,
			[CallerFilePath] string callerFilePath = null,
			[CallerLineNumber] int callerLineNumber = 0
		) where TParamType : class
		{
			if (sql == null) ThrowArgumentNullException(nameof(sql));
			if (commandTimeout.HasValue && commandTimeout.GetValueOrDefault() < 0)
			{
				ThrowArgumentOutOfRangeException(nameof(commandTimeout));
			}

			var ambientTransaction = Transaction.Current;
			try
			{
				using var connLease = this.GetConnectionLease(ambientTransaction);
				var conn = connLease.Connection;

				if (conn.State != ConnectionState.Open)
				{
					await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
				}

				SqlTransaction localTransaction = null;
				if (ambientTransaction == null)
				{
					localTransaction = (SqlTransaction)await conn.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken).ConfigureAwait(false);
				}

				using (localTransaction)
				{
					List<RowStore> result;
					using (var comm = new SqlCommand(null, conn, localTransaction))
					{
						comm.Setup(sql, param, sqlTextOnly ? null : GetCallerIdentityBytes(), commandTimeout, sqlTextOnly, callerMemberName, callerFilePath, callerLineNumber);

						using var reader = await comm.ExecuteReaderAsync(CommandBehavior.SequentialAccess | CommandBehavior.SingleResult, cancellationToken).ConfigureAwait(false);
						if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
						{
							result = new List<RowStore>(0);
						}
						else
						{
							result = new List<RowStore>(capacity: 8);
							var resultSchema = ResultSetSchema.GetOrCreate(reader, resultSetId: 0);
							int fieldCount = resultSchema.FieldNames.Length;

							do
							{
								var rowValues = new object[fieldCount + 1];
								rowValues[fieldCount] = resultSchema;
								reader.GetValues(rowValues);
								result.Add(new RowStore(rowValues));
							} while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false));
						}
					}// comm

					if (localTransaction != null)
					{
						await localTransaction.CommitAsync(cancellationToken).ConfigureAwait(false);
					}

					return result;
				}// localTransaction
			}
			catch (Exception ex) when (ambientTransaction != null)
			{
				RollbackAmbientTransaction(ambientTransaction, ex);
				throw;
			}
		}// InternalQueryAsync<TParamType>()

		// Zero-boxing entity-returning fused fast-path
		public async Task<List<T>> InternalQueryAsync<TParamType, T>(
			string sql,
			TParamType param,
			Func<T> entityFactory,
			int? commandTimeout = null,
			bool sqlTextOnly = false,
			CancellationToken cancellationToken = default,
			[CallerMemberName] string callerMemberName = null,
			[CallerFilePath] string callerFilePath = null,
			[CallerLineNumber] int callerLineNumber = 0
		) where TParamType : class where T : class, new()
		{
			if (sql == null) ThrowArgumentNullException(nameof(sql));
			if (commandTimeout.HasValue && commandTimeout.GetValueOrDefault() < 0)
			{
				ThrowArgumentOutOfRangeException(nameof(commandTimeout));
			}

			var ambientTransaction = Transaction.Current;
			try
			{
				using var connLease = this.GetConnectionLease(ambientTransaction);
				var conn = connLease.Connection;

				if (conn.State != ConnectionState.Open)
				{
					await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
				}

				SqlTransaction localTransaction = null;
				if (ambientTransaction == null)
				{
					localTransaction = (SqlTransaction)await conn.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken).ConfigureAwait(false);
				}

				using (localTransaction)
				{
					List<T> result;
					using (var comm = new SqlCommand(null, conn, localTransaction))
					{
						comm.Setup(sql, param, sqlTextOnly ? null : GetCallerIdentityBytes(), commandTimeout, sqlTextOnly, callerMemberName, callerFilePath, callerLineNumber);

						using var reader = await comm.ExecuteReaderAsync(CommandBehavior.SequentialAccess | CommandBehavior.SingleResult, cancellationToken).ConfigureAwait(false);
						if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
						{
							result = new List<T>(0);
						}
						else
						{
							var entry = SqlDataReaderDeserializer.GetEntry<T>(reader);
							result = new List<T>(capacity: 8);

							if (entityFactory == null)
							{
								var materialize = entry.CreateAndPopulate;
								int rowCount = 0;
								do
								{
									if (rowCount == SqlDataReaderDeserializer.ADAPTIVE_NOTNULL_THRESHOLD)
									{
										materialize = entry.GetAdaptiveCreateAndPopulate(reader);
									}
									++rowCount;
									result.Add(materialize(reader));
								} while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false));
							}
							else
							{
								var populate = entry.GetPopulator();
								int rowCount = 0;
								do
								{
									if (rowCount == SqlDataReaderDeserializer.ADAPTIVE_NOTNULL_THRESHOLD)
									{
										populate = entry.GetAdaptivePopulator(reader);
									}
									++rowCount;
									var entity = entityFactory();
									populate(reader, entity);
									result.Add(entity);
								} while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false));
							}
						}
					}// comm

					if (localTransaction != null)
					{
						await localTransaction.CommitAsync(cancellationToken).ConfigureAwait(false);
					}

					return result;
				}// localTransaction
			}
			catch (Exception ex) when (ambientTransaction != null)
			{
				RollbackAmbientTransaction(ambientTransaction, ex);
				throw;
			}
		}// InternalQueryAsync<TParamType, T>()
		#endregion

		#region FetchSingleRowStoreResultSetAsync()
		internal static async Task<List<RowStore>> FetchSingleRowStoreResultSetAsync(SqlDataReader reader, int resultSetId = 0, CancellationToken cancellationToken = default)
		{
			if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
			{
				return new List<RowStore>(0);
			}

			var rowStoreList = new List<RowStore>(capacity: 8);
			var resultSchema = ResultSetSchema.GetOrCreate(reader, resultSetId);
			int fieldCount = resultSchema.FieldNames.Length;

			do
			{
				var rowValues = new object[fieldCount + 1];
				rowValues[fieldCount] = resultSchema;
				reader.GetValues(rowValues);
				rowStoreList.Add(new RowStore(rowValues));
			} while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false));

			return rowStoreList;
		}// FetchSingleRowStoreResultSetAsync()
		#endregion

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
		/// </summary>
		/// <param name="scopeOption">An instance of the TransactionScopeOption enumeration that describes the transaction requirements associated with this transaction scope.</param>
		/// <param name="transactionOptions">A TransactionOptions structure that describes the transaction options to use if a new transaction is created. If an existing transaction is used, the timeout value in this parameter applies to the transaction scope. If that time expires before the scope is disposed, the transaction is aborted.</param>
		/// <returns>A new TransactionScope.</returns>
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public static TransactionScope CreateTransactionScope(TransactionScopeOption scopeOption, TransactionOptions transactionOptions)
		{
			var current_ts = Transaction.Current;
			if (current_ts == null || scopeOption != TransactionScopeOption.Required || current_ts.IsolationLevel == transactionOptions.IsolationLevel)
			{
				return new TransactionScope(scopeOption, transactionOptions, TransactionScopeAsyncFlowOption.Enabled);
			}

			return new TransactionScope(
				scopeOption,
				new TransactionOptions { IsolationLevel = current_ts.IsolationLevel, Timeout = transactionOptions.Timeout },
				TransactionScopeAsyncFlowOption.Enabled
			);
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
		/// ambient <see cref="TransactionScope"/> so TinyORM queries reuse it without disposing it or triggering MSDTC promotion.
		/// </summary>
		public void AttachAmbientConnection(SqlConnection connection)
		{
			if (connection == null) ThrowArgumentNullException(nameof(connection));
			ConnectionCache.AttachExternalConnection(this, Transaction.Current, connection);
		}// AttachAmbientConnection()

		/// <summary>
		/// Executes a delegate (e.g., Dapper or vanilla ADO.NET) against TinyORM's open, transaction-enlisted
		/// <see cref="SqlConnection"/> without transferring connection ownership or triggering MSDTC promotion.
		/// </summary>
		public async Task<TResult> WithAmbientConnectionAsync<TResult>(
			Func<SqlConnection, CancellationToken, Task<TResult>> actionAsync,
			CancellationToken cancellationToken = default)
		{
			if (actionAsync == null) ThrowArgumentNullException(nameof(actionAsync));

			var ambientTransaction = Transaction.Current;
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
			catch (Exception ex) when (ambientTransaction != null)
			{
				RollbackAmbientTransaction(ambientTransaction, ex);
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
				if (value == null) ThrowArgumentNullException(nameof(value));
				var newCallerIdentityDelegate = (value == CallerIdentity.AnonymousDelegate) ? null : value;
				Volatile.Write(ref this.callerIdentityDelegate, newCallerIdentityDelegate);
			}
		}// CallerIdentityDelegate

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		byte[] GetCallerIdentityBytes() => Volatile.Read(ref this.callerIdentityDelegate)?.Invoke()?.UserIdAsBytes ?? Array.Empty<byte>();
		#endregion

		#region Connection-related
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
		#endregion

		#region SequentialReaderAsync()
		public async Task<bool> SequentialReaderAsync<TParamType>(
			string sql,
			TParamType param,
			Func<SqlDataReader, CancellationToken, Task<bool>> actionAsync,
			int? commandTimeout = null,
			bool sqlTextOnly = false,
			CancellationToken cancellationToken = default,
			[CallerMemberName] string callerMemberName = null,
			[CallerFilePath] string callerFilePath = null,
			[CallerLineNumber] int callerLineNumber = 0
			) where TParamType : class
		{
			if (sql == null) ThrowArgumentNullException(nameof(sql));
			if (actionAsync == null) ThrowArgumentNullException(nameof(actionAsync));
			if (commandTimeout.HasValue && commandTimeout.GetValueOrDefault() < 0)
			{
				ThrowArgumentOutOfRangeException(nameof(commandTimeout));
			}

			var ambientTransaction = Transaction.Current;
			try
			{
				using var connLease = this.GetConnectionLease(ambientTransaction);
				var conn = connLease.Connection;

				if (conn.State != ConnectionState.Open)
				{
					await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
				}

				SqlTransaction localTransaction = null;
				if (ambientTransaction == null)
				{
					localTransaction = (SqlTransaction)await conn.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken).ConfigureAwait(false);
				}

				using (localTransaction)
				{
					bool result;
					using (var comm = new SqlCommand(null, conn, localTransaction))
					{
						comm.Setup(sql, param, sqlTextOnly ? null : GetCallerIdentityBytes(), commandTimeout, sqlTextOnly, callerMemberName, callerFilePath, callerLineNumber);

						var reader = await comm.ExecuteReaderAsync(CommandBehavior.SequentialAccess, cancellationToken).ConfigureAwait(false);
						await using (reader.ConfigureAwait(false))
						{
							result = await actionAsync(reader, cancellationToken).ConfigureAwait(false);
						}
					}// comm

					if (localTransaction != null)
					{
						await localTransaction.CommitAsync(cancellationToken).ConfigureAwait(false);
					}

					return result;
				}// localTransaction
			}
			catch (Exception ex) when (ambientTransaction != null)
			{
				RollbackAmbientTransaction(ambientTransaction, ex);
				throw;
			}
		}// SequentialReaderAsync<TParamType>()

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public Task<bool> SequentialReaderAsync(
			string sql,
			Func<SqlDataReader, CancellationToken, Task<bool>> actionAsync,
			int? commandTimeout = null,
			bool sqlTextOnly = false,
			CancellationToken cancellationToken = default,
			[CallerMemberName] string callerMemberName = null,
			[CallerFilePath] string callerFilePath = null,
			[CallerLineNumber] int callerLineNumber = 0
		)
		{
			return this.SequentialReaderAsync<string>(sql, null, actionAsync, commandTimeout, sqlTextOnly, cancellationToken, callerMemberName, callerFilePath, callerLineNumber);
		}// SequentialReaderAsync()
		#endregion

		#region BatchSize
		const int DEFAULT_BATCH_SIZE = 50;
		volatile int batchSize = DEFAULT_BATCH_SIZE;
		public int BatchSize
		{
			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			get { return this.batchSize; }
			set
			{
				if (value <= 0) ThrowArgumentOutOfRangeException(nameof(value));
				this.batchSize = value;
			}
		}// BatchSize
		#endregion

		[MethodImpl(MethodImplOptions.NoInlining)]
		static void ThrowArgumentNullException(string paramName) => throw new ArgumentNullException(paramName);

		[MethodImpl(MethodImplOptions.NoInlining)]
		static void ThrowArgumentOutOfRangeException(string paramName) => throw new ArgumentOutOfRangeException(paramName);
	}// class DbContext

	public enum StringType
	{
		CHAR = DbType.AnsiStringFixedLength,
		NCHAR = DbType.StringFixedLength,
		VARCHAR = DbType.AnsiString,
		NVARCHAR = DbType.String
	}// enum StringType
}//ns