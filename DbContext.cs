using System;
using System.Collections.Generic;
using System.Data;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using System.Transactions;
using Microsoft.Data.SqlClient;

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
			Func<T> entityFactory,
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
			Func<T> entityFactory,
			int? commandTimeout = null,
			bool sqlTextOnly = false,
			CancellationToken cancellationToken = default,
			[CallerMemberName] string callerMemberName = null,
			[CallerFilePath] string callerFilePath = null,
			[CallerLineNumber] int callerLineNumber = 0
		) where T : class, new()
		{
			return InternalQueryAsync<string, T>(sql, null, entityFactory, commandTimeout, sqlTextOnly, cancellationToken, callerMemberName, callerFilePath, callerLineNumber);
		}// QueryAsync<T>() parameterless

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public Task<List<T>> QueryAsync<T>(
			QueryInfo queryInfo,
			Func<T> entityFactory,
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
		[System.Diagnostics.CodeAnalysis.SuppressMessage("Microsoft.Security", "CA2100:Review SQL queries for security vulnerabilities")]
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

			var queryList = queryBatch.queryList;
			int queryBatchCount = queryList.Count;
			if (queryBatchCount == 0) return s_zeroIntTask;

			int effectiveBatchSize = batchSize == 0 ? this.batchSize : batchSize;
			int shortBatchSize = effectiveBatchSize / 3;
			int cumulativeResult = 0;

			byte[] callerIdentity = GetCallerIdentityBytes();
			var ambientTransaction = Transaction.Current;

			using (var ts = DbContext.CreateTransactionScope(ambientTransaction, commandTimeout: null))
			{
				using (var connLease = this.GetConnectionLease(ambientTransaction))
				{
					var conn = connLease.Connection;
					if (conn.State != ConnectionState.Open) conn.Open();

					int maxBatchBuffer = (int)Math.Min((long)queryBatchCount, (long)effectiveBatchSize + shortBatchSize);
					var batchCommands = new SqlCommand[maxBatchBuffer];
					int offset = 0;

					while (offset < queryBatchCount)
					{
						cancellationToken.ThrowIfCancellationRequested();

						int remaining = queryBatchCount - offset;
						int currentBatchCount = ((long)remaining - effectiveBatchSize <= shortBatchSize) ? remaining : effectiveBatchSize;
						int createdCount = 0;

						try
						{
							using (var sqlCommandSetWrapper = new SqlCommandSetWrapper())
							{
								for (int i = 0; i < currentBatchCount; ++i)
								{
									var element = queryList[offset + i];
									string commandString = string.Concat(CommandExtensions.CMD_HEADER_QUERYBATCH, element.Item1, CommandExtensions.CMD_FOOTER);
									var command = new SqlCommand(commandString);
									batchCommands[createdCount++] = command;

									if (element.Item2 != null)
									{
										command.SetParametersFromDictionary(element.Item2);
									}

									command.SetupMetaParameters(callerIdentity, callerMemberName, callerFilePath, callerLineNumber);
									sqlCommandSetWrapper.Append(command);
								}//for

								sqlCommandSetWrapper.Connection = conn;
								sqlCommandSetWrapper.CommandTimeout = 0; // set infinite timeout for all sql commands in SqlCommandSet
								cumulativeResult += sqlCommandSetWrapper.ExecuteNonQuery();
							}// using SqlCommandSetWrapper
						}
						finally
						{
							for (int i = 0; i < createdCount; ++i)
							{
								batchCommands[i].Dispose();
								batchCommands[i] = null;
							}//for
						}//finally

						offset += currentBatchCount;
					}//while
				}//connLease

				cancellationToken.ThrowIfCancellationRequested();
				ts.Complete();
			}//ts

			return cumulativeResult == 0 ? s_zeroIntTask : Task.FromResult(cumulativeResult);
		}// CommitQueryBatchAsync()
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
			var ambientTransaction = Transaction.Current;
			using (var ts = DbContext.CreateTransactionScope(ambientTransaction, commandTimeout))
			{
				using (var connLease = this.GetConnectionLease(ambientTransaction))
				{
					var conn = connLease.Connection;
					using (var comm = new SqlCommand(null, conn))
					{
						comm.Setup(sql, param, GetCallerIdentityBytes(), commandTimeout, sqlTextOnly, callerMemberName, callerFilePath, callerLineNumber);

						if (conn.State != ConnectionState.Open)
						{
							await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
						}

						using (var reader = await comm.ExecuteReaderAsync(CommandBehavior.Default, cancellationToken).ConfigureAwait(false))
						{
							var result = await FetchMultipleRowStoreResultSetsAsync(reader, cancellationToken).ConfigureAwait(false);
							ts.Complete();
							return result;
						}//reader
					}//comm
				}//connLease
			}//ts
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
			var ambientTransaction = Transaction.Current;
			using (var ts = DbContext.CreateTransactionScope(ambientTransaction, commandTimeout))
			{
				using (var connLease = this.GetConnectionLease(ambientTransaction))
				{
					var conn = connLease.Connection;
					using (var comm = new SqlCommand(null, conn))
					{
						comm.Setup(sql, param, GetCallerIdentityBytes(), commandTimeout, sqlTextOnly, callerMemberName, callerFilePath, callerLineNumber);

						if (conn.State != ConnectionState.Open)
						{
							await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
						}

						using (var reader = await comm.ExecuteReaderAsync(CommandBehavior.SingleResult, cancellationToken).ConfigureAwait(false))
						{
							var result = await FetchSingleRowStoreResultSetAsync(reader, cancellationToken: cancellationToken).ConfigureAwait(false);
							ts.Complete();
							return result;
						}//reader
					}//comm
				}//connLease
			}//ts
		}// InternalQueryAsync<TParamType>()

		// entity-returning fused fast-path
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
			var ambientTransaction = Transaction.Current;
			using (var ts = DbContext.CreateTransactionScope(ambientTransaction, commandTimeout))
			{
				using (var connLease = this.GetConnectionLease(ambientTransaction))
				{
					var conn = connLease.Connection;
					using (var comm = new SqlCommand(null, conn))
					{
						comm.Setup(sql, param, GetCallerIdentityBytes(), commandTimeout, sqlTextOnly, callerMemberName, callerFilePath, callerLineNumber);

						if (conn.State != ConnectionState.Open)
						{
							await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
						}

						using (var reader = await comm.ExecuteReaderAsync(CommandBehavior.SingleResult, cancellationToken).ConfigureAwait(false))
						{
							var result = await FetchSingleEntityResultSetAsync<T>(reader, entityFactory ?? New<T>.Instance, cancellationToken).ConfigureAwait(false);
							ts.Complete();
							return result;
						}//reader
					}//comm
				}//connLease
			}//ts
		}// InternalQueryAsync<TParamType, T>()
		#endregion

		#region FetchSingleEntityResultSetAsync()
		internal static async Task<List<T>> FetchSingleEntityResultSetAsync<T>(SqlDataReader reader, Func<T> entityFactory, CancellationToken cancellationToken = default) where T : class, new()
		{
			if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
			{
				return new List<T>(0);
			}

			var rowStoreList = new List<T>(capacity: 8);
			var rowEntity = entityFactory();
			int fieldCount = reader.FieldCount;

			var rowValues = new object[fieldCount];
			reader.GetValues(rowValues);

			var slots = new SetterSlot<T>[fieldCount];
			int slotCount = 0;
			var setters = ReflectionHelper_Setter<T>.Setters;
			for (int i = 0; i < fieldCount; ++i)
			{
				var fieldName = reader.GetName(i);
				if (setters.TryGetValue(fieldName, out var setter))
				{
					setter(rowEntity, rowValues[i]);
					slots[slotCount++] = new SetterSlot<T>(i, setter);
				}
			}//for

			rowStoreList.Add(rowEntity);

			if (slotCount == 0)
			{
				while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
				{
					rowStoreList.Add(entityFactory());
				}//while
			}
			else
			{
				while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
				{
					rowEntity = entityFactory();
					reader.GetValues(rowValues);

					for (int i = 0; i < slotCount; ++i)
					{
						ref readonly var slot = ref slots[i];
						slot.Setter(rowEntity, rowValues[slot.ColumnIndex]);
					}//for

					rowStoreList.Add(rowEntity);
				}//while
			}

			return rowStoreList;
		}// FetchSingleEntityResultSetAsync()
		#endregion

		#region FetchMultipleRowStoreResultSetsAsync()
		internal static async Task<List<List<RowStore>>> FetchMultipleRowStoreResultSetsAsync(SqlDataReader reader, CancellationToken cancellationToken = default)
		{
			var resultSetList = new List<List<RowStore>>(4);
			int resultSetId = 0;

			do
			{
				var rowStoreList = await FetchSingleRowStoreResultSetAsync(reader, resultSetId++, cancellationToken).ConfigureAwait(false);
				resultSetList.Add(rowStoreList);
			} while (await reader.NextResultAsync(cancellationToken).ConfigureAwait(false));

			return resultSetList;
		}// FetchMultipleRowStoreResultSetsAsync()
		#endregion

		#region FetchSingleRowStoreResultSetAsync()
		internal static async Task<List<RowStore>> FetchSingleRowStoreResultSetAsync(SqlDataReader reader, int resultSetId = 0, CancellationToken cancellationToken = default)
		{
			if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
			{
				return new List<RowStore>(0);
			}

			var rowStoreList = new List<RowStore>(capacity: 8);
			int fieldCount = reader.FieldCount;
			var fieldMap = new Dictionary<string, int>(fieldCount, StringComparer.Ordinal);
			var fieldNames = new string[fieldCount];
			for (int i = 0; i < fieldNames.Length; ++i)
			{
				string fieldName = reader.GetName(i);
#if NETCOREAPP2_0_OR_GREATER || NETSTANDARD2_1_OR_GREATER
				fieldMap.TryAdd(fieldName, i);
#else
				if (!fieldMap.ContainsKey(fieldName))
				{
					fieldMap.Add(fieldName, i);
				}
#endif
				fieldNames[i] = fieldName;
			}//for
			var resultSchema = new ResultSetSchema(resultSetId, fieldMap, fieldNames);

			var rowValues = new object[fieldCount + 1];
			rowValues[fieldCount] = resultSchema;
			reader.GetValues(rowValues);
			rowStoreList.Add(new RowStore(rowValues));

			while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
			{
				rowValues = new object[fieldCount + 1];
				rowValues[fieldCount] = resultSchema;
				reader.GetValues(rowValues);
				rowStoreList.Add(new RowStore(rowValues));
			}//while

			return rowStoreList;
		}// FetchSingleRowStoreResultSetAsync()
		#endregion

		#region CreateTransactionScope()
		static readonly TransactionOptions defaultTransactionOptions = new TransactionOptions
		{
			IsolationLevel = System.Transactions.IsolationLevel.ReadCommitted,
			Timeout = TimeSpan.FromSeconds(90)
		};

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		static TransactionScope CreateTransactionScope(Transaction currentTransaction, int? commandTimeout)
		{
			TransactionOptions options;
			if (commandTimeout == null)
			{
				options = defaultTransactionOptions;
			}
			else
			{
				int timeout = commandTimeout.Value;
				if (timeout < 0) ThrowArgumentOutOfRangeException(nameof(commandTimeout));

				options = new TransactionOptions
				{
					IsolationLevel = defaultTransactionOptions.IsolationLevel,
					Timeout = timeout == 0 ? TransactionManager.MaximumTimeout : TimeSpan.FromSeconds(timeout)
				};
			}

			if (currentTransaction == null || currentTransaction.IsolationLevel == options.IsolationLevel)
			{
				return new TransactionScope(TransactionScopeOption.Required, options, TransactionScopeAsyncFlowOption.Enabled);
			}

			return new TransactionScope(
				TransactionScopeOption.Required,
				new TransactionOptions { IsolationLevel = currentTransaction.IsolationLevel, Timeout = options.Timeout },
				TransactionScopeAsyncFlowOption.Enabled
			);
		}// CreateTransactionScope(Transaction, int?)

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
		byte[] GetCallerIdentityBytes() => Volatile.Read(ref this.callerIdentityDelegate)?.Invoke()?.UserIdAsBytes ?? Util.ZeroLengthArray<byte>.Value;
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
			if (actionAsync == null) ThrowArgumentNullException(nameof(actionAsync));

			bool result;
			var ambientTransaction = Transaction.Current;
			using (var ts = DbContext.CreateTransactionScope(ambientTransaction, commandTimeout))
			{
				using (var connLease = this.GetConnectionLease(ambientTransaction))
				{
					var conn = connLease.Connection;
					using (var comm = new SqlCommand(null, conn))
					{
						comm.Setup(sql, param, GetCallerIdentityBytes(), commandTimeout, sqlTextOnly, callerMemberName, callerFilePath, callerLineNumber);

						if (conn.State != ConnectionState.Open)
						{
							await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
						}

						using (var reader = await comm.ExecuteReaderAsync(CommandBehavior.SequentialAccess, cancellationToken).ConfigureAwait(false))
						{
							result = await actionAsync(reader, cancellationToken).ConfigureAwait(false);
						}//reader
					}//comm
					ts.Complete();
				}//connLease
			}//ts
			return result;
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
		int batchSize = DEFAULT_BATCH_SIZE;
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