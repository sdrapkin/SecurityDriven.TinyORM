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

	public sealed partial class DbContext
	{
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
		) where TParamType : class =>
			InternalQueryAsync(sql: sql, param: param, commandTimeout: commandTimeout, sqlTextOnly: sqlTextOnly, cancellationToken: cancellationToken, callerMemberName: callerMemberName, callerFilePath: callerFilePath, callerLineNumber: callerLineNumber);

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public Task<List<RowStore>> QueryAsync(
			string sql,
			int? commandTimeout = null,
			bool sqlTextOnly = false,
			CancellationToken cancellationToken = default,
			[CallerMemberName] string callerMemberName = null,
			[CallerFilePath] string callerFilePath = null,
			[CallerLineNumber] int callerLineNumber = 0
		) =>
			InternalQueryAsync<string>(sql: sql, param: null, commandTimeout: commandTimeout, sqlTextOnly: sqlTextOnly, cancellationToken: cancellationToken, callerMemberName: callerMemberName, callerFilePath: callerFilePath, callerLineNumber: callerLineNumber);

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
			ArgumentNullException.ThrowIfNull(queryInfo);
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
		) where TParamType : class where T : class, new() =>
			InternalQueryAsync<TParamType, T>(sql, param, entityFactory, commandTimeout, sqlTextOnly, cancellationToken, callerMemberName, callerFilePath, callerLineNumber);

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
		) where T : class, new() =>
			InternalQueryAsync<object, T>(sql, param, entityFactory, commandTimeout, sqlTextOnly, cancellationToken, callerMemberName, callerFilePath, callerLineNumber);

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
		) where T : class, new() =>
			InternalQueryAsync<string, T>(sql, null, entityFactory, commandTimeout, sqlTextOnly, cancellationToken, callerMemberName, callerFilePath, callerLineNumber);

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
			ArgumentNullException.ThrowIfNull(queryInfo);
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
		) where TParamType : class =>
			this.InternalQueryMultipleAsync(sql: sql, param: param, commandTimeout: commandTimeout, sqlTextOnly: sqlTextOnly, cancellationToken: cancellationToken, callerMemberName: callerMemberName, callerFilePath: callerFilePath, callerLineNumber: callerLineNumber);

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public Task<List<List<RowStore>>> QueryMultipleAsync(
			string sql,
			int? commandTimeout = null,
			bool sqlTextOnly = false,
			CancellationToken cancellationToken = default,
			[CallerMemberName] string callerMemberName = null,
			[CallerFilePath] string callerFilePath = null,
			[CallerLineNumber] int callerLineNumber = 0
		) =>
			this.InternalQueryMultipleAsync<string>(sql: sql, param: null, commandTimeout: commandTimeout, sqlTextOnly: sqlTextOnly, cancellationToken: cancellationToken, callerMemberName: callerMemberName, callerFilePath: callerFilePath, callerLineNumber: callerLineNumber);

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
			ArgumentNullException.ThrowIfNull(queryInfo);
			return this.InternalQueryMultipleAsync(sql: queryInfo.SQL, param: queryInfo.GetParameterMapOrNull(), commandTimeout: commandTimeout, sqlTextOnly: sqlTextOnly, cancellationToken: cancellationToken, callerMemberName: callerMemberName, callerFilePath: callerFilePath, callerLineNumber: callerLineNumber);
		}// QueryMultipleAsync() - QueryInfo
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
			ArgumentNullException.ThrowIfNull(sql);
			if (commandTimeout.GetValueOrDefault() < 0)
			{
				ThrowArgumentOutOfRangeException(nameof(commandTimeout));
			}

			var ambientTransaction = Transaction.Current;
			try
			{
				cancellationToken.ThrowIfCancellationRequested();

				using var connLease = this.GetConnectionLease(ambientTransaction);
				var conn = connLease.Connection;

				using var localTransaction = await OpenAndBeginTransactionAsync(conn, ambientTransaction, cancellationToken).ConfigureAwait(false);

				List<List<RowStore>> result;
				using (var comm = new SqlCommand(null, conn, localTransaction))
				{
					comm.Setup(sql, param, sqlTextOnly ? null : GetCallerIdentityBytes(), commandTimeout, sqlTextOnly, callerMemberName, callerFilePath, callerLineNumber);

					var reader = await comm.ExecuteReaderAsync(CommandBehavior.SequentialAccess, cancellationToken).ConfigureAwait(false);
					try
					{
						result = new List<List<RowStore>>(4);
						int resultSetId = 0;

						do
						{
							var rowStoreList = await FetchSingleRowStoreResultSetAsync(reader, resultSetId++, cancellationToken).ConfigureAwait(false);
							result.Add(rowStoreList);
						} while (await reader.NextResultAsync(cancellationToken).ConfigureAwait(false));
					}
					catch
					{
						CancelAndDisposeIgnoreFailure(comm, reader);
						reader = null;
						throw;
					}
					finally
					{
						reader?.Dispose();
					}
				}// comm

				if (localTransaction != null)
				{
					await localTransaction.CommitAsync(cancellationToken).ConfigureAwait(false);
				}

				return result;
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
			ArgumentNullException.ThrowIfNull(sql);
			if (commandTimeout.GetValueOrDefault() < 0)
			{
				ThrowArgumentOutOfRangeException(nameof(commandTimeout));
			}

			var ambientTransaction = Transaction.Current;
			try
			{
				cancellationToken.ThrowIfCancellationRequested();

				using var connLease = this.GetConnectionLease(ambientTransaction);
				var conn = connLease.Connection;

				using var localTransaction = await OpenAndBeginTransactionAsync(conn, ambientTransaction, cancellationToken).ConfigureAwait(false);

				List<RowStore> result;
				using (var comm = new SqlCommand(null, conn, localTransaction))
				{
					comm.Setup(sql, param, sqlTextOnly ? null : GetCallerIdentityBytes(), commandTimeout, sqlTextOnly, callerMemberName, callerFilePath, callerLineNumber);

					var reader = await comm.ExecuteReaderAsync(CommandBehavior.SequentialAccess | CommandBehavior.SingleResult, cancellationToken).ConfigureAwait(false);
					try
					{
						if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
						{
							result = new List<RowStore>(0);
						}
						else
						{
							result = new List<RowStore>(capacity: 8);
							var resultSchema = ResultSetSchema.GetOrCreate(reader, resultSetId: 0);
							int fieldCount = resultSchema.FieldNames.Length;

							for (; ; )
							{
								Task<bool> pendingRead = DrainRowStores(reader, result, resultSchema, fieldCount, cancellationToken);
								if (pendingRead == null || !await pendingRead.ConfigureAwait(false))
								{
									break;
								}
							}//for
						}
					}
					catch
					{
						CancelAndDisposeIgnoreFailure(comm, reader);
						reader = null;
						throw;
					}
					finally
					{
						reader?.Dispose();
					}
				}// comm

				if (localTransaction != null)
				{
					await localTransaction.CommitAsync(cancellationToken).ConfigureAwait(false);
				}

				return result;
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
			ArgumentNullException.ThrowIfNull(sql);
			if (commandTimeout.GetValueOrDefault() < 0)
			{
				ThrowArgumentOutOfRangeException(nameof(commandTimeout));
			}

			var ambientTransaction = Transaction.Current;
			try
			{
				cancellationToken.ThrowIfCancellationRequested();

				using var connLease = this.GetConnectionLease(ambientTransaction);
				var conn = connLease.Connection;

				using var localTransaction = await OpenAndBeginTransactionAsync(conn, ambientTransaction, cancellationToken).ConfigureAwait(false);

				List<T> result;
				using (var comm = new SqlCommand(null, conn, localTransaction))
				{
					comm.Setup(sql, param, sqlTextOnly ? null : GetCallerIdentityBytes(), commandTimeout, sqlTextOnly, callerMemberName, callerFilePath, callerLineNumber);

					var reader = await comm.ExecuteReaderAsync(CommandBehavior.SequentialAccess | CommandBehavior.SingleResult, cancellationToken).ConfigureAwait(false);
					try
					{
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
								for (; ; )
								{
									Task<bool> pendingRead = DrainEntities(reader, result, entry, ref materialize, cancellationToken);
									if (pendingRead == null || !await pendingRead.ConfigureAwait(false))
									{
										break;
									}
								}//for
							}
							else
							{
								var populate = entry.GetPopulator();
								for (; ; )
								{
									Task<bool> pendingRead = DrainEntitiesWithFactory(reader, result, entry, entityFactory, ref populate, cancellationToken);
									if (pendingRead == null || !await pendingRead.ConfigureAwait(false))
									{
										break;
									}
								}//for
							}
						}
					}
					catch
					{
						CancelAndDisposeIgnoreFailure(comm, reader);
						reader = null;
						throw;
					}
					finally
					{
						reader?.Dispose();
					}
				}// comm

				if (localTransaction != null)
				{
					await localTransaction.CommitAsync(cancellationToken).ConfigureAwait(false);
				}

				return result;
			}
			catch (Exception ex) when (ambientTransaction != null)
			{
				RollbackAmbientTransaction(ambientTransaction, ex);
				throw;
			}
		}// InternalQueryAsync<TParamType, T>()

		[MethodImpl(MethodImplOptions.NoInlining)]
		static Task<bool> DrainRowStores(
			SqlDataReader reader,
			List<RowStore> result,
			ResultSetSchema resultSchema,
			int fieldCount,
			CancellationToken cancellationToken)
		{
			int allocLength = fieldCount + 1;
			for (; ; )
			{
				var rowValues = new object[allocLength];
				rowValues[fieldCount] = resultSchema;
				reader.GetValues(rowValues);
				result.Add(new RowStore(rowValues));

				Task<bool> readTask = reader.ReadAsync(cancellationToken);
				if (!readTask.IsCompletedSuccessfully)
				{
					return readTask;
				}
				if (!readTask.Result)
				{
					return null;
				}
			}//for
		}// DrainRowStores()

		[MethodImpl(MethodImplOptions.NoInlining)]
		static Task<bool> DrainEntities<T>(
			SqlDataReader reader,
			List<T> result,
			SqlDataReaderDeserializer.SchemaEntry<T> entry,
			ref Func<SqlDataReader, T> materialize,
			CancellationToken cancellationToken) where T : class, new()
		{
			var mat = materialize;
			for (; ; )
			{
				if (result.Count == SqlDataReaderDeserializer.ADAPTIVE_NOTNULL_THRESHOLD)
				{
					mat = entry.GetAdaptiveCreateAndPopulate(reader);
					materialize = mat;
				}
				result.Add(mat(reader));

				Task<bool> readTask = reader.ReadAsync(cancellationToken);
				if (!readTask.IsCompletedSuccessfully)
				{
					return readTask;
				}
				if (!readTask.Result)
				{
					return null;
				}
			}//for
		}// DrainEntities<T>()

		[MethodImpl(MethodImplOptions.NoInlining)]
		static Task<bool> DrainEntitiesWithFactory<T>(
			SqlDataReader reader,
			List<T> result,
			SqlDataReaderDeserializer.SchemaEntry<T> entry,
			Func<T> entityFactory,
			ref Action<SqlDataReader, T> populate,
			CancellationToken cancellationToken) where T : class, new()
		{
			var pop = populate;
			for (; ; )
			{
				if (result.Count == SqlDataReaderDeserializer.ADAPTIVE_NOTNULL_THRESHOLD)
				{
					pop = entry.GetAdaptivePopulator(reader);
					populate = pop;
				}
				var entity = entityFactory();
				pop(reader, entity);
				result.Add(entity);

				Task<bool> readTask = reader.ReadAsync(cancellationToken);
				if (!readTask.IsCompletedSuccessfully)
				{
					return readTask;
				}
				if (!readTask.Result)
				{
					return null;
				}
			}//for
		}// DrainEntitiesWithFactory<T>()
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

			for (; ; )
			{
				Task<bool> pendingRead = DrainRowStores(reader, rowStoreList, resultSchema, fieldCount, cancellationToken);
				if (pendingRead == null || !await pendingRead.ConfigureAwait(false))
				{
					break;
				}
			}//for

			return rowStoreList;
		}// FetchSingleRowStoreResultSetAsync()
		#endregion

		#region SequentialReaderAsync()
		/// <summary>
		/// Executes <paramref name="sql"/> with <see cref="CommandBehavior.SequentialAccess"/> and passes the open
		/// <see cref="SqlDataReader"/> to <paramref name="actionAsync"/> inside the current ambient transaction or a new local transaction.
		/// </summary>
		/// <remarks>
		/// <paramref name="actionAsync"/> should drain all result sets before returning normally; returning early while unread rows remain
		/// causes <see cref="System.Data.Common.DbDataReader.Dispose()"/> to synchronously drain the remaining stream. To abort a large stream early without
		/// draining, cancel via <paramref name="cancellationToken"/> or throw <see cref="OperationCanceledException"/> (which cancels the underlying command
		/// and rolls back the local transaction or any active ambient <see cref="TransactionScope"/>).
		/// </remarks>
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
			ArgumentNullException.ThrowIfNull(sql);
			ArgumentNullException.ThrowIfNull(actionAsync);
			if (commandTimeout.GetValueOrDefault() < 0)
			{
				ThrowArgumentOutOfRangeException(nameof(commandTimeout));
			}

			var ambientTransaction = Transaction.Current;
			try
			{
				cancellationToken.ThrowIfCancellationRequested();

				using var connLease = this.GetConnectionLease(ambientTransaction);
				var conn = connLease.Connection;

				using var localTransaction = await OpenAndBeginTransactionAsync(conn, ambientTransaction, cancellationToken).ConfigureAwait(false);

				bool result;
				using (var comm = new SqlCommand(null, conn, localTransaction))
				{
					comm.Setup(sql, param, sqlTextOnly ? null : GetCallerIdentityBytes(), commandTimeout, sqlTextOnly, callerMemberName, callerFilePath, callerLineNumber);

					var reader = await comm.ExecuteReaderAsync(CommandBehavior.SequentialAccess, cancellationToken).ConfigureAwait(false);
					try
					{
						result = await actionAsync(reader, cancellationToken).ConfigureAwait(false);
					}
					catch
					{
						CancelAndDisposeIgnoreFailure(comm, reader);
						reader = null;
						throw;
					}
					finally
					{
						reader?.Dispose();
					}
				}// comm

				if (localTransaction != null)
				{
					await localTransaction.CommitAsync(cancellationToken).ConfigureAwait(false);
				}

				return result;
			}
			catch (Exception ex) when (ambientTransaction != null)
			{
				RollbackAmbientTransaction(ambientTransaction, ex);
				throw;
			}
		}// SequentialReaderAsync<TParamType>()

		/// <inheritdoc cref="SequentialReaderAsync{TParamType}(string, TParamType, Func{SqlDataReader, CancellationToken, Task{bool}}, int?, bool, CancellationToken, string, string, int)"/>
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
		) =>
			this.SequentialReaderAsync<string>(sql, null, actionAsync, commandTimeout, sqlTextOnly, cancellationToken, callerMemberName, callerFilePath, callerLineNumber);
		#endregion
	}// partial class DbContext
}//ns