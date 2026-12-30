using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Data.SqlTypes;
using System.Linq;
using System.Threading.Tasks;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace SecurityDriven.TinyORM.Tests
{
	using SecurityDriven.TinyORM;
	using SecurityDriven.TinyORM.Extensions;
	using SecurityDriven.TinyORM.Helpers;

	[TestClass]
	public class HelpersAndSnapshotTests
	{
		static readonly DbContext db = TestHelper.Db;

		#region Snapshot Tests
		sealed class UserEntity
		{
			public int Id { get; set; }
			public string Name { get; set; }
			public int? Age { get; set; }
			public decimal Balance { get; set; }
			public object Tag { get; set; }
		}

		sealed class EmptyEntity { }

		[TestMethod]
		public void Snapshot_SameTypeZeroBoxingDiff_0_1_2_And3PlusChanges()
		{
			var u = new UserEntity { Id = 1, Name = "Alice", Age = 30, Balance = 100.50m, Tag = DBNull.Value };
			var snap = Snapshot.Create(u);

			// 0 changes -> exact NoDifference sentinel (including DBNull == null normalization!)
			u.Tag = null;
			Assert.AreSame(Snapshot.NoDifference, snap.Diff(u));

			// 1 change
			u.Name = "Alice2";
			var diff1 = snap.Diff(u);
			Assert.IsTrue(diff1(nameof(UserEntity.Name)));
			Assert.IsFalse(diff1(nameof(UserEntity.Age)));
			Assert.IsFalse(diff1(nameof(UserEntity.Id)));

			// 2 changes (nullable value type + reference type)
			u.Age = null;
			var diff2 = snap.Diff(u);
			Assert.IsTrue(diff2(nameof(UserEntity.Name)));
			Assert.IsTrue(diff2(nameof(UserEntity.Age)));
			Assert.IsFalse(diff2(nameof(UserEntity.Balance)));

			// 3+ changes (HashSet path)
			u.Balance = 250.75m;
			u.Tag = "vip";
			var diff4 = snap.Diff(u);
			Assert.IsTrue(diff4(nameof(UserEntity.Name)));
			Assert.IsTrue(diff4(nameof(UserEntity.Age)));
			Assert.IsTrue(diff4(nameof(UserEntity.Balance)));
			Assert.IsTrue(diff4(nameof(UserEntity.Tag)));
			Assert.IsFalse(diff4(nameof(UserEntity.Id)));

			// Snapshot-to-Snapshot diff
			var snap2 = Snapshot.Create(u);
			Assert.AreSame(Snapshot.NoDifference, snap.Diff(snap));
			var snapDiff = snap.Diff(snap2);
			Assert.IsTrue(snapDiff(nameof(UserEntity.Name)));
			Assert.IsTrue(snapDiff(nameof(UserEntity.Balance)));
			Assert.IsFalse(snapDiff(nameof(UserEntity.Id)));

			// Empty object
			Assert.AreSame(Snapshot.NoDifference, Snapshot.Create(new EmptyEntity()).Diff(new EmptyEntity()));
		}

		[TestMethod]
		public async Task Snapshot_RowStoreDiff_DBNullNormalization_AndEndToEndQBPartialUpdate()
		{
			using var ts = DbContext.CreateTransactionScope();
			await db.QueryAsync(
				"CREATE TABLE #users (Id int NOT NULL PRIMARY KEY, Name nvarchar(50), Age int NULL, Balance decimal(18,2));",
				sqlTextOnly: true);
			await db.QueryAsync("INSERT #users VALUES (1, N'Alice', NULL, 100.00);");

			var row = (await db.QueryAsync("SELECT Id, Name, Age, Balance FROM #users WHERE Id = 1;")).Single();
			var rowSnap = Snapshot.Create(row);

			var entity = row.ToObject<UserEntity>();
			// Regression: SQL NULL (DBNull.Value in RowStore) vs C# null must NOT report a difference!
			Assert.AreSame(Snapshot.NoDifference, rowSnap.Diff(entity));
			Assert.AreSame(Snapshot.NoDifference, rowSnap.Diff(row));

			// Mutate only Balance and push a partial UPDATE via QB.Update + Snapshot.Diff
			entity.Balance = 999.95m;
			var changedPredicate = rowSnap.Diff(entity);
			Assert.IsTrue(changedPredicate(nameof(UserEntity.Balance)));
			Assert.IsFalse(changedPredicate(nameof(UserEntity.Name)));

			var updateQuery = QB.Update(entity, includedProperties: changedPredicate, tableName: "#users");
			Assert.AreEqual("UPDATE #users SET [Balance]=@#Balance WHERE [Id]=@w@Id", updateQuery.SQL);
			await db.QueryAsync(updateQuery);

			var updatedRow = (await db.QueryAsync("SELECT Id, Name, Age, Balance FROM #users WHERE Id = 1;")).Single();
			Assert.AreEqual(999.95m, (decimal)updatedRow["Balance"]);
			Assert.AreEqual("Alice", (string)updatedRow["Name"]);
			Assert.IsNull(updatedRow["Age"]);

			// Diff original snapshot against updated RowStore (same FieldNames reference fast-path)
			var rowDiff = rowSnap.Diff(updatedRow);
			Assert.IsTrue(rowDiff("Balance"));
			Assert.IsFalse(rowDiff("Name"));

			ts.Complete();
		}
		#endregion

		#region QB Tests
		sealed class NoIdEntity
		{
			public string Code { get; set; }
			public string Title { get; set; }
		}

		sealed class Wide66Entity
		{
			public int P01 { get; set; }
			public int P02 { get; set; }
			public int P03 { get; set; }
			public int P04 { get; set; }
			public int P05 { get; set; }
			public int P06 { get; set; }
			public int P07 { get; set; }
			public int P08 { get; set; }
			public int P09 { get; set; }
			public int P10 { get; set; }
			public int P11 { get; set; }
			public int P12 { get; set; }
			public int P13 { get; set; }
			public int P14 { get; set; }
			public int P15 { get; set; }
			public int P16 { get; set; }
			public int P17 { get; set; }
			public int P18 { get; set; }
			public int P19 { get; set; }
			public int P20 { get; set; }
			public int P21 { get; set; }
			public int P22 { get; set; }
			public int P23 { get; set; }
			public int P24 { get; set; }
			public int P25 { get; set; }
			public int P26 { get; set; }
			public int P27 { get; set; }
			public int P28 { get; set; }
			public int P29 { get; set; }
			public int P30 { get; set; }
			public int P31 { get; set; }
			public int P32 { get; set; }
			public int P33 { get; set; }
			public int P34 { get; set; }
			public int P35 { get; set; }
			public int P36 { get; set; }
			public int P37 { get; set; }
			public int P38 { get; set; }
			public int P39 { get; set; }
			public int P40 { get; set; }
			public int P41 { get; set; }
			public int P42 { get; set; }
			public int P43 { get; set; }
			public int P44 { get; set; }
			public int P45 { get; set; }
			public int P46 { get; set; }
			public int P47 { get; set; }
			public int P48 { get; set; }
			public int P49 { get; set; }
			public int P50 { get; set; }
			public int P51 { get; set; }
			public int P52 { get; set; }
			public int P53 { get; set; }
			public int P54 { get; set; }
			public int P55 { get; set; }
			public int P56 { get; set; }
			public int P57 { get; set; }
			public int P58 { get; set; }
			public int P59 { get; set; }
			public int P60 { get; set; }
			public int P61 { get; set; }
			public int P62 { get; set; }
			public int P63 { get; set; }
			public int P64 { get; set; }
			public int P65 { get; set; }
			public int P66 { get; set; }
		}

		[TestMethod]
		public void QB_AsSqlName_Delete_CustomWhereParam_Upsert_WideEntity_AndGuards()
		{
			// AsSqlName escaping
			Assert.AreEqual("[Users]", "Users".AsSqlName());
			Assert.AreEqual("[Bad]]Name]", "Bad]Name".AsSqlName());
			Assert.AreEqual("[UserEntity]", new UserEntity().AsSqlName());
			Assert.ThrowsExactly<ArgumentNullException>(() => ((string)null).AsSqlName());

			// Delete without & with whereParam (POCO & Dictionary)
			var delNoParam = QB.Delete("[Users]", "Active = 0");
			Assert.AreEqual("DELETE FROM [Users] WHERE Active = 0", delNoParam.SQL);
			Assert.IsEmpty(delNoParam.ParameterMap);

			var delPoco = QB.Delete("[Users]", "Id = @id", new { id = 42 });
			Assert.AreEqual("DELETE FROM [Users] WHERE Id = @id", delPoco.SQL);
			Assert.AreEqual(42, (int)delPoco.ParameterMap["@id"].Item1);

			var dictWhere = new Dictionary<string, (object, Type)> { { "@k", ("abc", typeof(string)) } };
			var delDict = QB.Delete("[Users]", "Code = @k", dictWhere);
			Assert.AreSame(dictWhere, delDict.ParameterMap);

			Assert.ThrowsExactly<ArgumentNullException>(() => QB.Delete(null, "1=1"));
			Assert.ThrowsExactly<ArgumentNullException>(() => QB.Delete("[Users]", ""));

			// Update with custom whereSql + whereParam
			var updCustom = QB.Update(
				new NoIdEntity { Code = "A1", Title = "New" },
				whereSql: "[Code] = @oldCode",
				whereParam: new { oldCode = "A0" },
				includedProperties: n => n == nameof(NoIdEntity.Title),
				tableName: "[Items]");
			Assert.AreEqual("UPDATE [Items] SET [Title]=@#Title WHERE [Code] = @oldCode", updCustom.SQL);
			Assert.AreEqual("New", (string)updCustom.ParameterMap["@#Title"].Item1);
			Assert.AreEqual("A0", (string)updCustom.ParameterMap["@oldCode"].Item1);

			// Upsert with 0 updated columns emits insert-only MERGE (no WHEN MATCHED clause)
			var upsertInsertOnly = QB.Upsert(
				new UserEntity { Id = 1, Name = "A" },
				includedUpdateProperties: _ => false);
			Assert.IsFalse(upsertInsertOnly.SQL.Contains("WHEN MATCHED", StringComparison.Ordinal));
			Assert.IsTrue(upsertInsertOnly.SQL.Contains("WHEN NOT MATCHED THEN", StringComparison.Ordinal));

			// > 64 properties fallback (bool[] path instead of ulong bitmask)
			var wide = new Wide66Entity { P01 = 1, P65 = 65, P66 = 66 };
			var wideInsert = QB.Insert(wide, excludedProperties: n => n == nameof(Wide66Entity.P65));
			Assert.HasCount(65, wideInsert.ParameterMap);
			Assert.IsTrue(wideInsert.SQL.Contains("[P66]", StringComparison.Ordinal));
			Assert.IsFalse(wideInsert.SQL.Contains("[P65]", StringComparison.Ordinal));

			// Guards on empty types, missing Id, and all-excluded predicates
			Assert.ThrowsExactly<ArgumentNullException>(() => QB.Insert<UserEntity>(null));
			Assert.ThrowsExactly<ArgumentException>(() => QB.Insert(new EmptyEntity()));
			Assert.ThrowsExactly<ArgumentException>(() => QB.Insert(new UserEntity(), excludedProperties: _ => true));
			Assert.ThrowsExactly<ArgumentException>(() => QB.Update(new NoIdEntity()));
			Assert.ThrowsExactly<ArgumentException>(() => QB.Update(new UserEntity(), includedProperties: _ => false));
			Assert.ThrowsExactly<ArgumentException>(() => QB.Upsert(new EmptyEntity()));
		}
		#endregion

		#region SequentialGuid Tests
		[TestMethod]
		public void SequentialGuid_Monotonic_Unique_AccurateUtc_AndSqlGuidSortOrder()
		{
			var before = DateTime.UtcNow.AddSeconds(-1);
			const int count = 5000;
			var guids = new Guid[count];

			for (int i = 0; i < count; ++i)
			{
				guids[i] = SequentialGuid.NewSequentialGuid();
			}

			var after = DateTime.UtcNow.AddSeconds(2);
			long prevTicks = 0;

			for (int i = 0; i < count; ++i)
			{
				DateTime extracted = guids[i].ExtractDateTimeUtc();
				Assert.AreEqual(DateTimeKind.Utc, extracted.Kind);
				Assert.IsTrue(extracted >= before && extracted <= after, $"Extracted {extracted:O} outside [{before:O}, {after:O}]");

				if (i > 0)
				{
					// Wall-clock timestamps are non-decreasing; same-tick ties are disambiguated by 64-bit random bits
					Assert.IsTrue(prevTicks <= extracted.Ticks,
						$"Extracted timestamp moved backward at index {i}: {prevTicks} > {extracted.Ticks}");

					// Whenever the 100ns timestamp advances, SQL Server uniqueidentifier sort order must be strictly increasing
					if (prevTicks < extracted.Ticks)
					{
						Assert.IsLessThan(0, new SqlGuid(guids[i - 1]).CompareTo(new SqlGuid(guids[i])),
							$"SQL sort order violated at index {i}: {guids[i - 1]} vs {guids[i]}");
					}
				}

				prevTicks = extracted.Ticks;
			}

			Assert.AreEqual(count, guids.Distinct().Count(), "Duplicate SequentialGuid detected in tight single-thread loop.");

			// Deterministic 100ns SqlGuid sort-order check across the 16-bit rollover (bytes 8..9 -> bytes 10..15)
			long boundaryStartTicks = (DateTime.UtcNow.Ticks & ~0xFFFFL) | 0xFF9CL;
			Guid prevExplicit = SequentialGuid.NewSequentialGuid(new DateTime(boundaryStartTicks, DateTimeKind.Utc));
			for (int i = 1; i < 200; ++i)
			{
				var ts = new DateTime(boundaryStartTicks + i, DateTimeKind.Utc);
				Guid curExplicit = SequentialGuid.NewSequentialGuid(ts);
				Assert.AreEqual(ts, curExplicit.ExtractDateTimeUtc());
				Assert.IsLessThan(0, new SqlGuid(prevExplicit).CompareTo(new SqlGuid(curExplicit)),
					$"SQL sort order violated at 100ns step {i}: {prevExplicit} vs {curExplicit}");
				prevExplicit = curExplicit;
			}

			// Multi-threaded uniqueness stress test
			const int threads = 8;
			const int perThread = 5000;
			var bag = new ConcurrentBag<Guid>();

			Parallel.For(0, threads, _ =>
			{
				for (int i = 0; i < perThread; ++i)
				{
					bag.Add(SequentialGuid.NewSequentialGuid());
				}
			});

			Assert.AreEqual(threads * perThread, bag.Distinct().Count(), "Duplicate SequentialGuid detected under concurrency.");
		}

		[TestMethod]
		public async Task SequentialGuid_OrderMatchesSqlServerClusteredIndexOrder()
		{
			const int count = 200;
			// Step 100ns at a time across the 0xFFFF -> 0x10000 carry boundary to exercise all 8 timestamp bytes in SQL Server
			long startTicks = (DateTime.UtcNow.Ticks & ~0xFFFFL) | 0xFF9CL;
			var generated = new Guid[count];
			for (int i = 0; i < count; ++i)
			{
				generated[i] = SequentialGuid.NewSequentialGuid(new DateTime(startTicks + i, DateTimeKind.Utc));
			}

			using var ts = DbContext.CreateTransactionScope();
			await db.QueryAsync("CREATE TABLE #sg (Seq int NOT NULL, Id uniqueidentifier NOT NULL PRIMARY KEY CLUSTERED);", sqlTextOnly: true);

			var batch = QueryBatch.Create(count);
			for (int i = 0; i < count; ++i)
			{
				batch.AddQuery("INSERT #sg VALUES (@seq, @id);", new { seq = i, id = generated[i] });
			}
			await db.CommitQueryBatchAsync(batch);

			// ORDER BY Id uses SQL Server's native uniqueidentifier sort order and must return Seq = 0..199 in exact order
			var rows = await db.QueryAsync("SELECT Seq FROM #sg ORDER BY Id;");
			var orderedSeqs = rows.Select(r => (int)r["Seq"]).ToArray();
			CollectionAssert.AreEqual(Enumerable.Range(0, count).ToArray(), orderedSeqs);

			ts.Complete();
		}
		#endregion
	}// class HelpersAndSnapshotTests
}//ns