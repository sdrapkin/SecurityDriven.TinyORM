using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using System.Transactions;
using Microsoft.Data.SqlClient;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace SecurityDriven.TinyORM.Tests
{
	using SecurityDriven.TinyORM;
	using SecurityDriven.TinyORM.Extensions;
	using SecurityDriven.TinyORM.Helpers;

	[TestClass]
	public class SanityTests
	{
		static Version tinyormVersion;
		static DbContext db;
		static DbContext marsdb;

		[ClassInitialize]
		public static void Initialize(TestContext testContext)
		{
			tinyormVersion = typeof(DbContext).Assembly.GetName().Version;
			db = TestHelper.Db;
			marsdb = TestHelper.MarsDb;
		}

		[TestMethod]
		public void VersionTest()
		{
			var assembly = typeof(TinyORM.DbContext).Assembly;
			FileVersionInfo fvi = FileVersionInfo.GetVersionInfo(assembly.Location);
			const string expectedProductVersion = "3.0.0";
			const string expectedFileVersion = expectedProductVersion + ".0";

			Assert.IsTrue(fvi.ProductVersion.StartsWith(expectedProductVersion, StringComparison.Ordinal));
			Assert.AreEqual(expectedFileVersion, fvi.FileVersion);

			assembly.GetModules()[0].GetPEKind(out var kind, out _);
			Assert.AreEqual(System.Reflection.PortableExecutableKinds.ILOnly, kind);
		}// VersionTest()

		[TestMethod]
		public async Task ConnectionTest()
		{
			var results = await db.QueryAsync("select [Answer] = 1 + 2, [Guid] = NEWID() UNION ALL SELECT 5, 0x");
			Assert.AreEqual(2, results.Count);

			var firstRow = results[0];
			const int expectedFirst = 3;
			Assert.AreEqual(expectedFirst, (int)(firstRow as dynamic).Answer);
			Assert.AreEqual(expectedFirst, (int)firstRow["Answer"]);
			Assert.AreEqual(expectedFirst, (int)firstRow[0]);
			Assert.IsInstanceOfType<FieldNotFound>(firstRow["NonExistentColumn"]);
			Assert.IsInstanceOfType<FieldNotFound>((firstRow as dynamic).NonExistentColumn);
			Assert.AreEqual(2, firstRow.Schema.FieldMap.Count);

			var secondRow = results[1];
			Assert.AreEqual(5, (int)secondRow["Answer"]);
			Assert.AreNotEqual((Guid)firstRow["Guid"], (Guid)secondRow["Guid"]);
			Assert.AreEqual(Guid.Empty, (Guid)secondRow["Guid"]);
			Console.WriteLine(nameof(tinyormVersion) + ": " + tinyormVersion);
		}// ConnectionTest()

		public class POCO
		{
			public int Answer { get; set; }
		}

		[TestMethod]
		public async Task SanityTest()
		{
			{
				var query = await db.QueryAsync("select [Answer] = @a + @b", new { @a = 123, @b = 2 });
				Assert.AreEqual(125, (int)query.First()["Answer"]);

				var rows = await db.QueryAsync("select [Answer] = 2 + 3");
				const int expectedAnswer = 5;
				Assert.AreEqual(expectedAnswer, (int)rows[0]["Answer"]);
				Assert.AreEqual(expectedAnswer, (int)rows[0][0]);

				var poco = rows[0].ToObject<POCO>();
				var poco_via_factory = rows[0].ToObject(() => new POCO());
				Assert.AreEqual(expectedAnswer, poco.Answer);
				Assert.AreEqual(expectedAnswer, poco_via_factory.Answer);
			}

			{
				List<RowStore> ids = await db.QueryAsync("select [Answer] = object_id from sys.objects where is_ms_shipped = 1;");
				var pocoArray = ids.ToObjectArray<POCO>();
				var pocoArray_via_factory = ids.ToObjectArray(() => new POCO());
				Assert.AreEqual(ids.Count, pocoArray.Length);
				Assert.AreEqual(ids.Count, pocoArray_via_factory.Length);
				for (int i = 0; i < pocoArray.Length; ++i)
				{
					Assert.IsGreaterThan(0, (int)ids[i]["Answer"]);
					Assert.IsGreaterThan(0, pocoArray[i].Answer);
					Assert.IsGreaterThan(0, pocoArray_via_factory[i].Answer);
				}
			}

			{
				List<POCO> pocoList = await db.QueryAsync<POCO>("select [Answer] = object_id from sys.objects where is_ms_shipped = 1;");
				Assert.IsNotEmpty(pocoList);
				foreach (var poco in pocoList)
				{
					Assert.IsGreaterThan(0, poco.Answer);
				}
			}

			int low = 10, high = 40;
			{
				var ids1 = await db.QueryAsync("select [Answer] = object_id from sys.objects where object_id between @low and @high;",
					new { @low = low, @high = high });

				Assert.IsNotEmpty(ids1);
				foreach (var row in ids1)
					Assert.IsTrue((int)row["Answer"] >= low && (int)row["Answer"] <= high);
			}
			{
				var ids2 = await db.QueryAsync("select [Answer] = object_id from sys.objects where object_id in (@range)",
					new { @range = Enumerable.Range(low, high - low) });

				Assert.IsNotEmpty(ids2);
				foreach (var row in ids2)
					Assert.IsTrue((int)row["Answer"] >= low && (int)row["Answer"] <= high);
			}
			{
				var emptyResult = await db.QueryAsync("select [Answer] = object_id from sys.objects where object_id = @id",
					new { @id = default(int?) });
				Assert.IsEmpty(emptyResult);
			}
			{
				var parameters = new Dictionary<string, (object, Type)>
				{
					{ "@low", low.WithType() },
					{ "@high", high.WithType() }
				};

				var ids = await db.QueryAsync("select [Answer] = object_id from sys.objects where object_id between @low and @high;", parameters);
				foreach (var row in ids)
					Assert.IsTrue((int)row["Answer"] >= low && (int)row["Answer"] <= high);
			}
			{
				var rows = await db.QueryAsync("select [Answer] = 2 + 3");
				Assert.IsNotInstanceOfType<FieldNotFound>(rows[0]["Answer"]);
				Assert.IsInstanceOfType<FieldNotFound>(rows[0]["answer"]);
			}
		}

		[TestMethod]
		public async Task SanityTestTransactions()
		{
			const string sql = "SELECT [TID]=transaction_id FROM sys.dm_tran_current_transaction; SELECT [TIL]=transaction_isolation_level FROM sys.dm_exec_sessions WHERE session_id = @@SPID";
			{
				var (q1_tid, q1_til) = await db.QueryMultipleAsync(sql);
				var (q2_tid, q2_til) = await db.QueryMultipleAsync(sql);

				Assert.AreEqual((short)2, (short)q1_til[0]["TIL"]);
				Assert.AreEqual((short)2, (short)q2_til[0]["TIL"]);
				Assert.AreNotEqual((long)q1_tid[0]["TID"], (long)q2_tid[0]["TID"]);
			}
			{
				using var ts = DbContext.CreateTransactionScope();
				var (q1_tid, q1_til) = await db.QueryMultipleAsync(sql);
				var (q2_tid, q2_til) = await db.QueryMultipleAsync(sql);

				Assert.AreEqual((short)2, (short)q1_til[0]["TIL"]);
				Assert.AreEqual((short)2, (short)q2_til[0]["TIL"]);
				Assert.AreEqual((long)q1_tid[0]["TID"], (long)q2_tid[0]["TID"]);

				ts.Complete();
			}
			{
				using var ts = DbContext.CreateTransactionScope(
					TransactionScopeOption.Required,
					new TransactionOptions { IsolationLevel = IsolationLevel.Serializable });

				var (q1_tid, q1_til) = await db.QueryMultipleAsync(sql);
				var (q2_tid, q2_til) = await db.QueryMultipleAsync(sql);

				Assert.AreEqual((short)4, (short)q1_til[0]["TIL"]);
				Assert.AreEqual((short)4, (short)q2_til[0]["TIL"]);
				Assert.AreEqual((long)q1_tid[0]["TID"], (long)q2_tid[0]["TID"]);

				ts.Complete();
			}
		}

		[TestMethod]
		public async Task SanityTestConcurrentIndependentTransactions()
		{
			using var outerScope = DbContext.CreateTransactionScope();

			// Enlist the outer scope first (also warms the pool) so we can verify both RequiresNew scopes are truly distinct
			long outerTid = (long)(await db.QueryAsync("SELECT [TID] = CURRENT_TRANSACTION_ID();").ConfigureAwait(false))[0]["TID"];

			var sw = Stopwatch.StartNew();

			var q1Task = Task.Run(async () =>
			{
				using var ts1 = DbContext.CreateTransactionScope(TransactionScopeOption.RequiresNew);
				var result = await db.QueryAsync("WAITFOR DELAY '00:00:00.350'; SELECT [Answer] = 2, [TID] = CURRENT_TRANSACTION_ID();").ConfigureAwait(false);
				ts1.Complete();
				return result;
			});

			var q2Task = Task.Run(async () =>
			{
				using var ts2 = DbContext.CreateTransactionScope(TransactionScopeOption.RequiresNew);
				var result = await db.QueryAsync("WAITFOR DELAY '00:00:00.350'; SELECT [Answer] = 3, [TID] = CURRENT_TRANSACTION_ID();").ConfigureAwait(false);
				ts2.Complete();
				return result;
			});

			await Task.WhenAll(q1Task, q2Task).ConfigureAwait(false);
			sw.Stop();

			var r1 = q1Task.Result[0];
			var r2 = q2Task.Result[0];
			long tid1 = (long)r1["TID"];
			long tid2 = (long)r2["TID"];

			Assert.AreEqual(5, (int)r1["Answer"] + (int)r2["Answer"]);
			Assert.AreNotEqual(outerTid, tid1);
			Assert.AreNotEqual(outerTid, tid2);
			Assert.AreNotEqual(tid1, tid2);

			Console.WriteLine($"{sw.Elapsed.TotalMilliseconds:F1} ms");
			Assert.IsGreaterThanOrEqualTo(TimeSpan.FromMilliseconds(300), sw.Elapsed, $"Completed too fast: {sw.Elapsed}");
			Assert.IsLessThan(TimeSpan.FromMilliseconds(650), sw.Elapsed, $"Expected ~350ms parallel execution, took {sw.Elapsed}");

			outerScope.Complete();
		}// SanityTestConcurrentIndependentTransactions()

		[TestMethod]
		public async Task SanityTestQueryTimeouts()
		{
			// 1. Infinite timeout (0) and query finishing under an explicit timeout both succeed
			{
				var instant = await db.QueryAsync("SELECT [Answer] = 123;", commandTimeout: 0).ConfigureAwait(false);
				Assert.AreEqual(123, (int)instant[0]["Answer"]);

				long start = Stopwatch.GetTimestamp();
				var result = await db.QueryAsync("WAITFOR DELAY '00:00:00.200'; SELECT [Answer] = 123;", commandTimeout: 2).ConfigureAwait(false);
				var elapsed = Stopwatch.GetElapsedTime(start);

				Assert.AreEqual(123, (int)result[0]["Answer"]);
				Assert.IsGreaterThanOrEqualTo(TimeSpan.FromMilliseconds(180), elapsed, $"Completed too fast: {elapsed}");
				Assert.IsLessThan(TimeSpan.FromSeconds(1.5), elapsed, $"Took too long: {elapsed}");
			}

			// 2. Query exceeding commandTimeout (minimum 1s in SqlClient) aborts early with SqlClient timeout error (-2)
			{
				long start = Stopwatch.GetTimestamp();
				var ex = await Assert.ThrowsExactlyAsync<SqlException>(async () =>
				{
					await db.QueryAsync("WAITFOR DELAY '00:00:05'; SELECT [Answer] = 123;", commandTimeout: 1).ConfigureAwait(false);
				});
				var elapsed = Stopwatch.GetElapsedTime(start);

				Assert.AreEqual(-2, ex.Number, $"Expected SqlClient timeout error (-2), got {ex.Number}: {ex.Message}");
				Assert.IsLessThan(TimeSpan.FromSeconds(3.0), elapsed, $"Expected ~1s timeout abort, took {elapsed}");
			}
		}// SanityTestQueryTimeouts()

		[TestMethod]
		public async Task SanityTestBatchedQueries()
		{
			{
				var batch1 = QueryBatch.Create();
				for (int i = 0; i < 50; ++i)
					batch1.AddQuery("select [Answer] = 2;");

				int result1 = await db.CommitQueryBatchAsync(batch1);
				Assert.AreEqual(-1, result1);

				var batch2 = QueryBatch.Create();
				for (int i = 0; i < 65; ++i)
					batch2.AddQuery("select [Answer] = 2;");

				int result2 = await db.CommitQueryBatchAsync(batch2);
				Assert.AreEqual(-1, result2);
			}
			{
				var batch3 = QueryBatch.Create();
				for (int i = 0; i < 70; ++i)
					batch3.AddQuery("select [Answer] = 2;");

				int result3 = await db.CommitQueryBatchAsync(batch3);
				Assert.AreEqual(-2, result3);
			}
			{
				var batch1 = QueryBatch.Create();
				var batch2 = QueryBatch.Create();
				for (int i = 0; i < 40; ++i)
				{
					batch1.AddQuery("select [Answer] = 1;");
					batch2.AddQuery("select [Answer] = 2;");
				}
				batch2.Append(batch1);
				int result = await db.CommitQueryBatchAsync(QueryBatch.Create(new[] { batch1, batch2 }));
				Assert.AreEqual(-3, result);
			}
			{
				var batch = QueryBatch.Create();
				for (int i = 0; i < 43; ++i)
					batch.AddQuery("select [Answer] = 1;");

				int result = await db.CommitQueryBatchAsync(queryBatch: batch, batchSize: 10);
				Assert.AreEqual(-4, result);
			}
			{
				var dbTemp = DbContext.Create(db.ConnectionString);
				var batch = QueryBatch.Create();
				for (int i = 0; i < 43; ++i)
					batch.AddQuery("select [Answer] = 1;");

				dbTemp.BatchSize = 10;
				int result = await dbTemp.CommitQueryBatchAsync(batch);
				Assert.AreEqual(-4, result);
			}
			{
				var queryBatch = QueryBatch.Create();
				var queryInfo = QueryInfo.Create("declare @foo table(id int not null); insert @foo values (@id), (@id), (@id);", new { id = 37 });
				queryBatch.AddQuery(queryInfo);
				int result = await db.CommitQueryBatchAsync(queryBatch);
				Assert.AreEqual(3, result);
			}
		}

		[TestMethod]
		public async Task NullTest()
		{
			const int expectedAnswer = 123;
			var rows = await db.QueryAsync($"select {expectedAnswer} as Answer union all select null");
			var row0 = rows[0];
			var row1 = rows[1];

			Assert.AreEqual(expectedAnswer, (int?)row0["Answer"]);
			Assert.IsNull((int?)row1["Answer"]);
			Assert.AreEqual(expectedAnswer, (int?)row0[0]);
			Assert.IsNull((int?)row1[0]);

			var objects = rows.ToObjectArray<NullTestObject>();
			Assert.AreEqual(2, objects.Length);
			Assert.AreEqual(expectedAnswer, objects[0].Answer);
			Assert.IsNull(objects[1].Answer);

			var directObjects = await db.QueryAsync<NullTestObject>($"select {expectedAnswer} as Answer union all select null");
			Assert.AreEqual(2, directObjects.Count);
			Assert.AreEqual(expectedAnswer, directObjects[0].Answer);
			Assert.IsNull(directObjects[1].Answer);
		}// NullTest()

		#region POCOs
		class NullTestObject
		{
			public int? Answer { get; set; }
		}
		class BasicType
		{
			public string Value { get; set; }
		}
		class Product
		{
			public int Id { get; set; }
			public string Name { get; set; }
			public Category Category { get; set; }
		}
		class Category
		{
			public int Id { get; set; }
			public string Name { get; set; }
			public string Description { get; set; }
		}
		class Person
		{
			public int PersonId { get; set; }
			public string Name { get; set; }
			public string Occupation { get; private set; }
			public int NumberOfLegs = 2;
			public Address Address { get; set; }
		}
		class Address
		{
			public int AddressId { get; set; }
			public string Name { get; set; }
			public int PersonId { get; set; }
		}
		#endregion

		[TestMethod]
		public async Task TestBasicStringUsageAsync()
		{
			var query = await db.QueryAsync("select 'abc' as [Value] union all select @txt", new { txt = "def" });
			var array = query.Select(r => r["Value"] as string).ToArray();
			CollectionAssert.AreEqual(new[] { "abc", "def" }, array);
		}

		[TestMethod]
		public async Task TestBasicStringUsageQueryFirstAsync()
		{
			var query = await db.QueryAsync("select 'abc' as [Value] union all select @txt", new { txt = "def" });
			var str = query.First()["Value"] as string;
			Assert.AreEqual("abc", str);
		}

		[TestMethod]
		public async Task TestBasicStringUsageQueryFirstOrDefaultAsync()
		{
			var query = await db.QueryAsync("select null as [Value] union all select @txt", new { txt = "def" });
			var str = query.FirstOrDefault()["Value"] as string;
			Assert.IsNull(str);
		}

		[TestMethod]
		public async Task TestBasicStringUsageQuerySingleAsync()
		{
			var query = await db.QueryAsync("select 'abc' as [Value]");
			var str = query.Single()["Value"] as string;
			Assert.AreEqual("abc", str);
		}

		[TestMethod]
		public async Task TestBasicStringUsageQuerySingleOrDefaultAsync()
		{
			var query = await db.QueryAsync("select null as [Value]");
			var str = query.Single()["Value"] as string;
			Assert.IsNull(str);
		}

		[TestMethod]
		public async Task TestLongOperationWithCancellation()
		{
			// Ensure pooled connection + JIT are warm so cancellation fires mid-query (SqlException), not during OpenAsync
			await db.QueryAsync("SELECT 1;");

			using var cancel = new CancellationTokenSource(TimeSpan.FromMilliseconds(50));
			var ex = await Assert.ThrowsExactlyAsync<SqlException>(async () =>
			{
				await db.QueryAsync("waitfor delay '00:00:05'; select 1", cancellationToken: cancel.Token);
			});
			Assert.IsTrue(
				ex.Errors.Cast<SqlError>().Any(e => e.Message.Contains("cancel", StringComparison.OrdinalIgnoreCase)),
				$"Expected cancellation SqlError, got: {ex.Message}");
		}

		[TestMethod]
		public async Task TestQueryDynamicAsync()
		{
			var row = (await db.QueryAsync("select 'abc' as [Value]")).Single();
			string value = row["Value"] as string;
			Assert.AreEqual("abc", value);
		}

		[TestMethod]
		public async Task TestClassWithStringUsageAsync()
		{
			var query = await db.QueryAsync("select 'abc' as [Value], 123 as [IntValue] union all select @txt, 456", new { txt = "def" });
			var arr = query.ToObjectArray<BasicType>();
			CollectionAssert.AreEqual(new[] { "abc", "def" }, arr.Select(x => x.Value).ToArray());
		}

		[TestMethod]
		public async Task TestExecuteAsync()
		{
			var queryBatch = QueryBatch.Create();
			queryBatch.AddQuery("declare @foo table(id int not null); insert @foo values (@id), (@id), (@id);", new { id = 37 });
			var val = await db.CommitQueryBatchAsync(queryBatch);
			Assert.AreEqual(3, val);
		}

		[TestMethod]
		public async Task TestQueryMultipleWithDestructuring()
		{
			const string sql = @"select 1 as Id, 'abc' as Name; select 2 as Id, 'def' as Name";
			var (products, categories) = await db.QueryMultipleAsync(sql);

			Product product = products.First().ToObject<Product>();
			Category category = categories.First().ToObject<Category>();
			Assert.AreEqual(1, product.Id);
			Assert.AreEqual("abc", product.Name);
			Assert.AreEqual(2, category.Id);
			Assert.AreEqual("def", category.Name);
		}

		[TestMethod]
		public async Task TestMultiAsync()
		{
			var (q1, q2, q3) = await db.QueryMultipleAsync("select 1; select 2; select 3");
			Assert.AreEqual(1, (int)q1.Single()[0]);
			Assert.AreEqual(0, q1.Single().Schema.ResultSetId);

			Assert.AreEqual(2, (int)q2.Single()[0]);
			Assert.AreEqual(1, q2.Single().Schema.ResultSetId);

			Assert.AreEqual(3, (int)q3.Single()[0]);
			Assert.AreEqual(2, q3.Single().Schema.ResultSetId);
		}

		[TestMethod]
		public async Task TestMultiAsyncViaFirstOrDefault()
		{
			var (q1, q2, q3, q4, q5) = await db.QueryMultipleAsync("select 1; select 2; select 3; select 4; select 5");
			Assert.AreEqual(1, (int)q1.FirstOrDefault()[0]);
			Assert.AreEqual(2, (int)q2.Single()[0]);
			Assert.AreEqual(3, (int)q3.FirstOrDefault()[0]);
			Assert.AreEqual(4, (int)q4.Single()[0]);
			Assert.AreEqual(5, (int)q5.FirstOrDefault()[0]);
		}

		[TestMethod]
		public async Task TestSequentialReaderAsync()
		{
			var dt = new System.Data.DataTable();
			var result = await db.SequentialReaderAsync("select 3 as [three], 4 as [four]", async (reader, ct) =>
			{
				dt.Load(reader);
				return await Task.FromResult(true);
			});
			Assert.IsTrue(result);
			Assert.AreEqual(2, dt.Columns.Count);
			Assert.AreEqual("three", dt.Columns[0].ColumnName);
			Assert.AreEqual("four", dt.Columns[1].ColumnName);
			Assert.AreEqual(1, dt.Rows.Count);
			Assert.AreEqual(3, (int)dt.Rows[0][0]);
			Assert.AreEqual(4, (int)dt.Rows[0][1]);
		}

		[TestMethod]
		public async Task TestQueryAsyncAsTextOnly()
		{
			using var ts = DbContext.CreateTransactionScope();
			await db.QueryAsync("create table #literal1 (id int not null, foo int not null)", sqlTextOnly: true);
			const string sqlInsert = "insert #literal1 (id,foo) values (@id, @foo)";
			await db.QueryAsync(sqlInsert, new { id = 123, foo = 456 });
			foreach (var p in new[] { new { id = 1, foo = 2 }, new { id = 3, foo = 4 } })
				await db.QueryAsync(sqlInsert, p);

			var count = (int)((dynamic)(await db.QueryAsync("select [Count]=count(1) from #literal1 where id=@foo", new { foo = 123 })).Single()).Count;
			Assert.AreEqual(1, count);
			int sum = (int)(await db.QueryAsync("select [Sum]=sum(id) + sum(foo) from #literal1")).Single()["Sum"];
			Assert.AreEqual(123 + 456 + 1 + 2 + 3 + 4, sum);

			ts.Complete();
		}

		[TestMethod]
		public async Task TestXACT_ABORT()
		{
			var sanity = await db.QueryAsync("SELECT 2 + 2;");
			Assert.AreEqual(4, (int)sanity[0][0]);

			await Assert.ThrowsExactlyAsync<TransactionAbortedException>(async () =>
			{
				using var ts = DbContext.CreateTransactionScope();
				try { await db.QueryAsync("something that is definitely not valid T-SQL"); }
				catch (Exception ex)
				{
					Assert.IsInstanceOfType<SqlException>(ex);
				}

				await db.QueryAsync("select 1 + 2");
				ts.Complete();
			});
		}

		[TestMethod]
		public async Task LiteralInAsync()
		{
			using var ts = DbContext.CreateTransactionScope();
			await db.QueryAsync("create table #literalin(id int not null);", sqlTextOnly: true);
			await db.QueryAsync("insert #literalin (id) values (@id1), (@id2), (@id3)", new { id1 = 1, id2 = 2, id3 = 3 });

			int count = (int)(await db.QueryAsync("select count(1) from #literalin where id in (@ids)", new { ids = new[] { 1, 3, 4 } }))[0][0];
			Assert.AreEqual(2, count);
			ts.Complete();
		}

		[TestMethod]
		public async Task RunSequentialVersusParallelAsync()
		{
			const int paramCount = 2090;
			const int expectedSum = (paramCount - 1) * paramCount / 2;

			var sqlBuilder = new StringBuilder();
			var sumSqlBuilder = new StringBuilder("select @id$0");
			var @params = new Dictionary<string, (object, Type)>(paramCount);
			for (int i = 0; i < paramCount; ++i)
			{
				sqlBuilder.Append($"select @id${i};");
				if (i > 0) sumSqlBuilder.Append($"+@id${i}");
				@params.Add($"@id${i}", (i, typeof(int)));
			}
			sumSqlBuilder.Append(';');

			string sql = sqlBuilder.ToString();
			string sumSql = sumSqlBuilder.ToString();

			long t0 = Stopwatch.GetTimestamp();
			var r1 = await db.QueryAsync(sql, @params);
			Console.WriteLine($"Regular (cold compile): {Stopwatch.GetElapsedTime(t0).TotalMilliseconds:F1} ms");
			Assert.AreEqual(0, (int)r1[0][0]);

			long t1 = Stopwatch.GetTimestamp();
			var r2 = await marsdb.QueryAsync(sql, @params);
			Console.WriteLine($"MARS (plan cached, new pool): {Stopwatch.GetElapsedTime(t1).TotalMilliseconds:F1} ms");
			Assert.AreEqual(0, (int)r2[0][0]);

			long t2 = Stopwatch.GetTimestamp();
			var r3 = await db.QueryAsync(sql, @params);
			Console.WriteLine($"Regular (warm): {Stopwatch.GetElapsedTime(t2).TotalMilliseconds:F1} ms");
			Assert.AreEqual(0, (int)r3[0][0]);

			long t3 = Stopwatch.GetTimestamp();
			var r4 = await db.QueryAsync(sumSql, @params);
			Console.WriteLine($"Single SELECT sum (2090 params): {Stopwatch.GetElapsedTime(t3).TotalMilliseconds:F1} ms");
			Assert.AreEqual(expectedSum, (int)r4[0][0]);
		}

		[TestMethod]
		public async Task TestExecuteScalarAsync()
		{
			Assert.AreEqual(123, (int)(await db.QueryAsync("select 123"))[0][0]);
			Assert.AreEqual(123, (int)(long)(await db.QueryAsync("select cast(123 as bigint)"))[0][0]);
			Assert.AreEqual(123L, (long)(int)(await db.QueryAsync("select 123"))[0][0]);
			Assert.AreEqual(123L, (long)(await db.QueryAsync("select cast(123 as bigint)"))[0][0]);

			long? kNull = (int?)(await db.QueryAsync("select @i", new { i = typeof(long?) }))[0][0];
			Assert.IsNull(kNull);

			await Assert.ThrowsExactlyAsync<InvalidCastException>(async () =>
			{
				int? _ = (int?)(await db.QueryAsync("select @i", new { i = (long?)123 }))[0][0];
			});

			long? kPromoted = (int?)(await db.QueryAsync("select @i", new { i = (int?)123 }))[0][0];
			Assert.AreEqual(123L, kPromoted);

			int? mNull = (int?)(await db.QueryAsync("select @i", new { i = typeof(long) }))[0][0];
			Assert.IsNull(mNull);

			await Assert.ThrowsExactlyAsync<InvalidCastException>(async () =>
			{
				int? _ = (int?)(await db.QueryAsync("select @i", new { i = (long)123 }))[0][0];
			});

			Assert.IsNull((int?)(await db.QueryAsync("select @i", new { i = default(long?) }))[0][0]);
			Assert.IsNull((long?)(await db.QueryAsync("select @i", new { i = default(long?) }))[0][0]);
		}

		[TestMethod]
		public async Task TestSupportForDynamicParametersOutputExpressionsAsync()
		{
			var bob = new Person { Name = "bob", PersonId = 1, Address = new Address { PersonId = 2 } };

			var p = new
			{
				bob.PersonId,
				bob.Occupation,
				bob.NumberOfLegs,
				AddressName = bob.Address.Name,
				AddressPersonId = bob.Address.PersonId
			};
			var result = await db.QueryAsync(@"
				SET @Occupation = 'grillmaster' 
				SET @PersonId = @PersonId + 1 
				SET @NumberOfLegs = @NumberOfLegs - 1
				SET @AddressName = 'bobs burgers'
				SET @AddressPersonId = @PersonId
				SELECT
					@Occupation [Occupation],
					@PersonId [PersonId],
					@NumberOfLegs [NumberOfLegs],
					@AddressName [AddressName],
					@AddressPersonId [AddressPersonId]", p);

			Assert.AreEqual("grillmaster", (string)result.First()["Occupation"]);
			Assert.AreEqual(2, (int)result.First()["PersonId"]);
			Assert.AreEqual(1, (int)result.First()["NumberOfLegs"]);
			Assert.AreEqual("bobs burgers", (string)result.First()["AddressName"]);
			Assert.AreEqual(2, (int)result.First()["AddressPersonId"]);
		}

		[TestMethod]
		public async Task TestDynamicParameters()
		{
			var parameters = new Dictionary<string, (object, Type)>();
			for (int i = 0; i < 10; ++i)
			{
				var pval = i % 3 == 0 ? default(int?) : i;
				parameters.Add("p" + i, pval.WithType());
			}

			var sql =
				@"SELECT * FROM
				(
					VALUES
						(@p0, @p1),
						(@p2, @p3),
						(@p4 ,@p5),
						(@p6, @p7),
						(@p8 ,@p9)
				) t(Col1, Col2);";

			var query = await db.QueryAsync(sql, parameters);

			Assert.IsTrue((int?)query[0]["Col1"] == null && (int?)query[0]["Col2"] == 1);
			Assert.IsTrue((int?)query[1]["Col1"] == 2 && (int?)query[1]["Col2"] == null);
			Assert.IsTrue((int?)query[2]["Col1"] == 4 && (int?)query[2]["Col2"] == 5);
			Assert.IsTrue((int?)query[3]["Col1"] == null && (int?)query[3]["Col2"] == 7);
			Assert.IsTrue((int?)query[4]["Col1"] == 8 && (int?)query[4]["Col2"] == null);
		}

		[TestMethod]
		public async Task TestSubsequentQueriesSuccessAsync()
		{
			for (int i = 0; i < 2; ++i)
			{
				Assert.IsEmpty((await db.QueryAsync("select 1 as [Id] where 1 = 0")).ToObjectArray<AsyncFoo0>());
				Assert.IsEmpty((await db.QueryAsync(QueryInfo.Create("select 1 as [Id] where 1 = 0"))).ToObjectArray<AsyncFoo1>());
				Assert.IsEmpty((await db.QueryAsync(QueryInfo.Create("select 1 as [Id] where 1 = 0"))).ToObjectArray<AsyncFoo2>());
			}
		}

		class AsyncFoo0 { public int Id { get; set; } }
		class AsyncFoo1 { public int Id { get; set; } }
		class AsyncFoo2 { public int Id { get; set; } }

		[TestMethod]
		public async Task TestSchemaChangedViaFirstOrDefaultAsync()
		{
			using var ts = DbContext.CreateTransactionScope();
			await db.QueryAsync("create table #dog(Age int, Name nvarchar(max)) insert #dog values(1, 'Alf')", sqlTextOnly: true);
			try
			{
				var d = (await db.QueryAsync("select * from #dog", sqlTextOnly: true)).ToObjectArray<Dog>()[0];
				Assert.AreEqual("Alf", d.Name);
				Assert.AreEqual(1, d.Age);

				await db.QueryAsync("alter table #dog drop column Name", sqlTextOnly: true);
				d = (await db.QueryAsync("select * from #dog")).ToObjectArray<Dog>()[0];
				Assert.IsNull(d.Name);
				Assert.AreEqual(1, d.Age);
			}
			finally
			{
				await db.QueryAsync("drop table #dog", sqlTextOnly: true);
			}
			ts.Complete();
		}

		class Dog
		{
			public int Age { get; set; }
			public string Name { get; set; }
		}

		[TestMethod]
		public async Task TestAtEscaping()
		{
			var id = (await db.QueryAsync(@"
                declare @@Name int
                select @@Name = @Id+1
                select @@Name
                ", new { Id = 1, Name = default(string) })).Single();

			Assert.AreEqual(2, (int)id[0]);
		}

		[TestMethod]
		public async Task QueryAsyncShouldThrowException()
		{
			try
			{
				await db.QueryMultipleAsync("select 1 union all select 2; RAISERROR('after select', 16, 1);").ConfigureAwait(false);
				Assert.Fail("Expected SqlException");
			}
			catch (SqlException ex) when (ex.Message == "after select") { }
		}

		[TestMethod]
		public async Task TestQueryMultipleBuffered()
		{
			var (a, b, c, d) = await db.QueryMultipleAsync("select 1; select 2; select @x; select 4", new { x = 3 });

			Assert.AreEqual(1, (int)a.Single()[0]);
			Assert.AreEqual(2, (int)b.Single()[0]);
			Assert.AreEqual(3, (int)c.Single()[0]);
			Assert.AreEqual(4, (int)d.Single()[0]);
		}

		[TestMethod]
		public async Task TestEmptyParameterObject()
		{
			var result = await db.QueryAsync("select 1;", new { });
			Assert.AreEqual(1, (int)result.Single()[0]);
		}

		[TestMethod]
		public async Task TestTransactionScopes_and_ParallelQueries()
		{
			var sw = Stopwatch.StartNew();

			using (var outer_ts = DbContext.CreateTransactionScope(TransactionScopeOption.Required, new TransactionOptions { IsolationLevel = IsolationLevel.RepeatableRead }))
			{
				var tasks = new List<Task<List<RowStore>>>();
				for (int i = 1; i <= 5; ++i)
				{
					int j = i;
					tasks.Add(Task.Run(async () =>
					{
						using var ts = DbContext.CreateTransactionScope(
							TransactionScopeOption.RequiresNew,
							new TransactionOptions { IsolationLevel = (j % 2 == 0 ? IsolationLevel.ReadCommitted : IsolationLevel.Serializable) });
						var result = await db.QueryAsync($"WAITFOR DELAY '00:00:00.250'; select [Answer]={j}, [TID] = CURRENT_TRANSACTION_ID(), transaction_isolation_level from sys.dm_exec_sessions where session_id = @@spid;").ConfigureAwait(false);
						ts.Complete();
						return result;
					}));
				}

				await Task.WhenAll(tasks).ConfigureAwait(false);
				Assert.AreEqual(15, tasks.Sum(t => (int)t.Result[0]["Answer"]));
				Assert.AreEqual(5, tasks.Select(t => (long)t.Result[0]["TID"]).Distinct().Count());

				for (int i = 1; i <= 5; ++i)
					Assert.AreEqual((short)(i % 2 == 0 ? 2 : 4), (short)tasks[i - 1].Result[0]["transaction_isolation_level"]);

				outer_ts.Complete();
			}

			sw.Stop();
			Assert.IsLessThan(TimeSpan.FromMilliseconds(900), sw.Elapsed, $"Took {sw.Elapsed}");
		}// TestTransactionScopes_and_ParallelQueries()

		[TestMethod]
		public async Task TestTVP()
		{
			const string typeName = "__GuidTable_Sanity";
			try
			{
				await db.QueryAsync($"BEGIN TRY CREATE TYPE {typeName} AS TABLE (Id UNIQUEIDENTIFIER PRIMARY KEY CLUSTERED); END TRY BEGIN CATCH END CATCH");

				const int COUNT = 3000;
				var data = Enumerable.Range(0, COUNT).Select(_ => Guid.NewGuid()).ToArray();
				var tvp = data.AsTVP(typeName);
				var result = await db.QueryAsync("select * from @tvp", new { tvp });
				Guid[] guids = result.Select(row => (Guid)row["Id"]).ToArray();

				Assert.HasCount(COUNT, guids);
			}
			finally
			{
				await db.QueryAsync($"DROP TYPE IF EXISTS {typeName};");
			}
		}// TestTVP()

		[TestMethod]
		public async Task Test_Version_PropName()
		{
			var p = new
			{
				Id = new Guid("cf9fad7a-9775-28b9-7693-11e6ea3b1484"),
				Name = "John",
				BirthDate = new DateTime(1975, 03, 17),
				Version = Environment.TickCount
			};

			using var ts = DbContext.CreateTransactionScope();
			await db.QueryAsync("create table #Person (Id uniqueidentifier primary key, Name nvarchar(50), BirthDate datetime2, Version timestamp);", sqlTextOnly: true);
			var query = QB.Upsert(
				p,
				tableName: "#Person",
				excludedInsertProperties: n => n == "Version",
				includedUpdateProperties: n => n != "Version" && n != "Id");

			var batch = QueryBatch.Create();
			batch.AddQuery(query);
			await db.CommitQueryBatchAsync(batch);

			dynamic row = (await db.QueryAsync("select * from #Person;")).Single();
			Assert.AreEqual(p.Id, (Guid)row.Id);
			Assert.AreEqual(p.Name, (string)row.Name);
			Assert.AreEqual(p.BirthDate, (DateTime)row.BirthDate);
			await db.QueryAsync("drop table #Person;");
			ts.Complete();
		}// Test_Version_PropName()

		[TestMethod]
		public void Test_QB_Insert_Update()
		{
			var person = new
			{
				Id = new Guid("cf9fad7a-9775-28b9-7693-11e6ea3b1484"),
				Name = "John",
				BirthDate = new DateTime(1975, 03, 17),
				Version = Environment.TickCount
			};

			const string tableName = "CustomTableName";
			string n1 = nameof(person.Id), n2 = nameof(person.Name), n3 = nameof(person.BirthDate), n4 = nameof(person.Version);
			string p1 = $"@#{n1}", p2 = $"@#{n2}", p3 = $"@#{n3}", p4 = $"@#{n4}", p5 = $"@w@{n1}";

			{
				var query = QB.Insert(person, tableName: tableName.AsSqlName());
				Assert.AreEqual($"INSERT [{tableName}] ([{n1}],[{n2}],[{n3}],[{n4}]) VALUES ({p1},{p2},{p3},{p4})", query.SQL);
				Assert.HasCount(4, query.ParameterMap);
				Assert.AreEqual((person.Id, typeof(Guid)), query.ParameterMap[p1]);
				Assert.AreEqual((person.Name, typeof(string)), query.ParameterMap[p2]);
				Assert.AreEqual((person.BirthDate, typeof(DateTime)), query.ParameterMap[p3]);
				Assert.AreEqual((person.Version, typeof(int)), query.ParameterMap[p4]);
			}
			{
				var query = QB.Insert(person, excludedProperties: n => n == nameof(person.Version), tableName: tableName.AsSqlName());
				Assert.AreEqual($"INSERT [{tableName}] ([{n1}],[{n2}],[{n3}]) VALUES ({p1},{p2},{p3})", query.SQL);
				Assert.HasCount(3, query.ParameterMap);
			}
			{
				var query = QB.Update(person, tableName: tableName.AsSqlName());
				Assert.AreEqual($"UPDATE [{tableName}] SET [{n1}]={p1},[{n2}]={p2},[{n3}]={p3},[{n4}]={p4} WHERE [{n1}]={p5}", query.SQL);
				Assert.HasCount(5, query.ParameterMap);
				Assert.AreEqual((person.Id, typeof(Guid)), query.ParameterMap[p5]);
			}
			{
				var query = QB.Update(person, includedProperties: n => n == nameof(person.Name), tableName: tableName.AsSqlName());
				Assert.AreEqual($"UPDATE [{tableName}] SET [{n2}]={p2} WHERE [{n1}]={p5}", query.SQL);
				Assert.HasCount(2, query.ParameterMap);
			}
			{
				var query = QB.Update(person, includedProperties: n => n != nameof(person.Id) && n != nameof(person.Version), tableName: tableName.AsSqlName());
				Assert.AreEqual($"UPDATE [{tableName}] SET [{n2}]={p2},[{n3}]={p3} WHERE [{n1}]={p5}", query.SQL);
				Assert.HasCount(3, query.ParameterMap);
			}
		}// Test_QB_Insert_Update()

		public enum Stage : byte
		{
			StageOne = 1,
			StageTwo = 2
		}

		[TestMethod]
		public async Task NullableCustomEnumTests()
		{
			const string Name = nameof(Name);
			const string StageCol = nameof(Stage);
			{
				var sql = $"SELECT [{Name}] = @name, [{StageCol}] = @stage;";
				long start = Stopwatch.GetTimestamp();
				var result = (await db.QueryAsync(sql, new { @name = "Stan", @stage = (Stage?)null }).ConfigureAwait(false))[0];
				Console.WriteLine($"[db.QueryAsync] {Stopwatch.GetElapsedTime(start).TotalMilliseconds:F3} ms");

				Assert.AreEqual("Stan", (string)result[Name]);
				Assert.IsNull((Stage?)result[StageCol]);
			}
			{
				var sql = $"SELECT [{StageCol}] = @stage;";
				long start = Stopwatch.GetTimestamp();
				bool verified = await db.SequentialReaderAsync(
					sql,
					new { @stage = (Stage?)null },
					(reader, _) =>
					{
						var col = reader.GetColumnSchema()[0];
						Assert.AreEqual("tinyint", col.DataTypeName);
						Assert.AreEqual(1, col.ColumnSize);
						Assert.AreEqual(true, col.AllowDBNull);
						return Task.FromResult(true);
					}).ConfigureAwait(false);
				Console.WriteLine($"[db.SequentialReaderAsync] {Stopwatch.GetElapsedTime(start).TotalMilliseconds:F3} ms");

				Assert.IsTrue(verified);
			}
		}// NullableCustomEnumTests()

	}// class SanityTests
}//ns