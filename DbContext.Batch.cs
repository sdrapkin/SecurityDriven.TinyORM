using Microsoft.Data.SqlClient;
using System;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using System.Transactions;

namespace SecurityDriven.TinyORM
{
	using Extensions;

	public sealed partial class DbContext
	{
		static readonly Task<int> s_zeroIntTask = Task.FromResult(0);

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

		#region CommitQueryBatchAsync()
		/// <summary>
		/// Executes all queued statements in <paramref name="queryBatch"/> inside the current ambient transaction or a new local transaction.
		/// <paramref name="batchSize"/> is a target batch size; a small trailing remainder (up to one third of the batch size) is merged into the preceding batch.
		/// Each batch executes with an infinite command timeout (<c>0</c>); use <paramref name="cancellationToken"/> to bound execution time.
		/// Do not mutate <paramref name="queryBatch"/> or its parameter dictionaries until the returned task completes.
		/// </summary>
		public Task<int> CommitQueryBatchAsync(
			QueryBatch queryBatch,
			int batchSize = 0,
			CancellationToken cancellationToken = default,
			[CallerMemberName] string callerMemberName = null,
			[CallerFilePath] string callerFilePath = null,
			[CallerLineNumber] int callerLineNumber = 0
		)
		{
			ArgumentNullException.ThrowIfNull(queryBatch);
			if (batchSize < 0) ThrowArgumentOutOfRangeException(nameof(batchSize));

			if (cancellationToken.IsCancellationRequested) return HandlePreCanceledIntTask(cancellationToken);

			if (queryBatch.queryList.Count == 0) return s_zeroIntTask;

			return CommitQueryBatchCoreAsync(queryBatch, batchSize, cancellationToken, callerMemberName, callerFilePath, callerLineNumber);
		}// CommitQueryBatchAsync()

		async Task<int> CommitQueryBatchCoreAsync(
			QueryBatch queryBatch,
			int batchSize,
			CancellationToken cancellationToken,
			string callerMemberName,
			string callerFilePath,
			int callerLineNumber)
		{
			int queryBatchCount = queryBatch.queryList.Count;
			int effectiveBatchSize = batchSize == 0 ? this.batchSize : batchSize;
			int shortBatchSize = effectiveBatchSize / 3;
			int cumulativeResult = 0;

			var ambientTransaction = Transaction.Current;

			try
			{
				byte[] callerIdentity = GetCallerIdentityBytes();
				string codeTraceString = CommandExtensions.MakeCodeTraceString(callerMemberName, callerFilePath, callerLineNumber);
				using var connLease = this.GetConnectionLease(ambientTransaction);
				var conn = connLease.Connection;

				using var localTransaction = await OpenAndBeginTransactionAsync(conn, ambientTransaction, cancellationToken).ConfigureAwait(false);

				int offset = 0;
				while (offset < queryBatchCount)
				{
					cancellationToken.ThrowIfCancellationRequested();
					if (ambientTransaction != null)
					{
						ConnectionCache.EnsureTransactionActive(ambientTransaction);
					}

					int remaining = queryBatchCount - offset;
					int currentBatchCount = ((long)remaining - effectiveBatchSize <= shortBatchSize) ? remaining : effectiveBatchSize;

					using var sqlBatch = new SqlBatch
					{
						Connection = conn,
						Transaction = localTransaction,
						Timeout = 0 // infinite timeout for all commands in the batch
					};

					PopulateSqlBatch(sqlBatch, queryBatch, offset, currentBatchCount, callerIdentity, codeTraceString);

					cumulativeResult += await sqlBatch.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
					offset += currentBatchCount;
				}//while

				cancellationToken.ThrowIfCancellationRequested();

				if (localTransaction != null)
				{
					await localTransaction.CommitAsync(cancellationToken).ConfigureAwait(false);
				}
			}
			catch (Exception ex) when (ambientTransaction != null)
			{
				RollbackAmbientTransaction(ambientTransaction, ex);
				throw;
			}

			return cumulativeResult;
		}// CommitQueryBatchCoreAsync()

		[SuppressMessage("Microsoft.Security", "CA2100:Review SQL queries for security vulnerabilities")]
		[MethodImpl(MethodImplOptions.NoInlining)]
		static void PopulateSqlBatch(
			SqlBatch sqlBatch,
			QueryBatch queryBatch,
			int offset,
			int count,
			byte[] callerIdentity,
			string codeTraceString)
		{
			var slice = CollectionsMarshal.AsSpan(queryBatch.queryList).Slice(offset, count);
			var batchCommands = sqlBatch.BatchCommands;

			for (int i = 0; i < slice.Length; ++i)
			{
				ref readonly var element = ref slice[i];
				string sql = CommandExtensions.GetWrappedSql(element.Item1, isBatch: true);
				var batchCommand = new SqlBatchCommand();
				var batchParameters = batchCommand.Parameters;

				if (element.Item2 != null)
				{
					CommandExtensions.BindParametersFromDictionary(ref sql, batchParameters, element.Item2);
				}

				CommandExtensions.SetupMetaParameters(batchParameters, callerIdentity, codeTraceString);
				batchCommand.CommandText = sql;
				batchCommands.Add(batchCommand);
			}//for
		}// PopulateSqlBatch()

		[MethodImpl(MethodImplOptions.NoInlining)]
		static Task<int> HandlePreCanceledIntTask(CancellationToken cancellationToken)
		{
			var ambientTransaction = Transaction.Current;
			if (ambientTransaction != null)
			{
				RollbackAmbientTransaction(ambientTransaction, new OperationCanceledException(cancellationToken));
			}

			return Task.FromCanceled<int>(cancellationToken);
		}// HandlePreCanceledIntTask()
		#endregion
	}// partial class DbContext
}//ns