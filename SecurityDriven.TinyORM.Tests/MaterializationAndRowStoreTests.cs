using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace SecurityDriven.TinyORM.Tests
{
	using SecurityDriven.TinyORM;
	using SecurityDriven.TinyORM.Extensions;

	[TestClass]
	public class MaterializationAndRowStoreTests
	{
		static readonly DbContext db = TestHelper.Db;

		sealed class SameTypeFilterAndEntity
		{
			public int Id { get; set; }
			public string Name { get; set; }
		}

		sealed class PrivateAndInitEntity
		{
			public int Id { get; init; }
			public string Secret { get; private set; }
			public int ReadOnlyProp => 999;
		}

		class BaseEntity
		{
			public int Id { get; set; }
			public object Payload { get; set; }
		}

		sealed class DerivedShadowEntity : BaseEntity
		{
			public new string Payload { get; set; }
		}

		sealed class StrictEntity
		{
			public int A { get; set; }
			public string B { get; set; }
			public int C { get; set; }
		}

		sealed class WideOptionalEntity
		{
			public int Present { get; set; }
			public int M1 { get; set; }
			public int M2 { get; set; }
			public int M3 { get; set; }
			public int M4 { get; set; }
			public int M5 { get; set; }
			public int M6 { get; set; }
			public int M7 { get; set; }
			public int M8 { get; set; }
			public int M9 { get; set; }
		}

		sealed class CustomFactoryEntity
		{
			public int Id { get; set; }
			public bool CreatedByFactory { get; set; }
		}

		[TestMethod]
		public async Task QueryAsync_SameTypeParamAndResult_ResolvesToTypedEntityOverload()
		{
			// Verifies [OverloadResolutionPriority(-1)] on QueryAsync<TParamType>(string, TParamType)
			var filter = new SameTypeFilterAndEntity { Id = 7, Name = "Bond" };
			List<SameTypeFilterAndEntity> results = await db.QueryAsync<SameTypeFilterAndEntity>(
				"SELECT [Id] = @Id, [Name] = @Name;",
				filter);

			Assert.HasCount(1, results);
			Assert.AreEqual(7, results[0].Id);
			Assert.AreEqual("Bond", results[0].Name);
		}

		[TestMethod]
		public async Task QueryAsync_PrivateSet_Init_AndShadowedDerivedProperties()
		{
			var e1 = (await db.QueryAsync<PrivateAndInitEntity>(
				"SELECT [Id] = 42, [Secret] = N'top-secret', [ReadOnlyProp] = 1, [ExtraIgnored] = 99;")).Single();
			Assert.AreEqual(42, e1.Id);
			Assert.AreEqual("top-secret", e1.Secret);
			Assert.AreEqual(999, e1.ReadOnlyProp);

			var e2 = (await db.QueryAsync<DerivedShadowEntity>(
				"SELECT [Id] = 5, [Payload] = N'derived-string';")).Single();
			Assert.AreEqual(5, e2.Id);
			Assert.AreEqual("derived-string", e2.Payload);

			// Verify same behavior via RowStore.ToObject<T>()
			var rs = (await db.QueryAsync("SELECT [Id] = 5, [Payload] = N'derived-string';")).Single();
			var e2ViaRowStore = rs.ToObject<DerivedShadowEntity>();
			Assert.AreEqual("derived-string", e2ViaRowStore.Payload);
		}

		[TestMethod]
		public async Task QueryAsync_DirectEntity_HandlesSchemaEvolution_AndCustomFactory()
		{
			using var ts = DbContext.CreateTransactionScope();
			await db.QueryAsync("CREATE TABLE #evolve (Id int, Name nvarchar(50)); INSERT #evolve VALUES (1, N'Alpha');", sqlTextOnly: true);

			// First schema: (Id, Name)
			var r1 = (await db.QueryAsync<SameTypeFilterAndEntity>("SELECT * FROM #evolve;", sqlTextOnly: true)).Single();
			Assert.AreEqual(1, r1.Id);
			Assert.AreEqual("Alpha", r1.Name);

			// Alter schema: drop Name -> cache must detect schema change and re-emit cleanly
			await db.QueryAsync("ALTER TABLE #evolve DROP COLUMN Name;", sqlTextOnly: true);
			var r2 = (await db.QueryAsync<SameTypeFilterAndEntity>("SELECT * FROM #evolve;", sqlTextOnly: true)).Single();
			Assert.AreEqual(1, r2.Id);
			Assert.IsNull(r2.Name);

			// Custom entityFactory path
			var r3 = (await db.QueryAsync<CustomFactoryEntity>(
				"SELECT [Id] = Id FROM #evolve;",
				entityFactory: () => new CustomFactoryEntity { CreatedByFactory = true },
				sqlTextOnly: true)).Single();
			Assert.AreEqual(1, r3.Id);
			Assert.IsTrue(r3.CreatedByFactory);

			// Empty result set
			var empty = await db.QueryAsync<SameTypeFilterAndEntity>("SELECT Id FROM #evolve WHERE 1 = 0;");
			Assert.IsEmpty(empty);

			ts.Complete();
		}

		[TestMethod]
		public async Task ParallelMaterialization_OverThreshold_ToObjectArray_And_ToMappedObjectArray()
		{
			// Generate 1,200 rows (> PARALLEL_TO_OBJECT_THRESHOLD = 512)
			const int rowCount = 1200;
			const string sql = @"
				WITH N(n) AS (
					SELECT 1 UNION ALL SELECT n + 1 FROM N WHERE n < 1200
				)
				SELECT [Id] = n, [Name] = CONCAT(N'Item_', n)
				FROM N
				OPTION (MAXRECURSION 1200);";

			var rows = await db.QueryAsync(sql);
			Assert.HasCount(rowCount, rows);

			var objArr = rows.ToObjectArray<SameTypeFilterAndEntity>();
			Assert.HasCount(rowCount, objArr);
			Assert.AreEqual(1, objArr[0].Id);
			Assert.AreEqual("Item_1", objArr[0].Name);
			Assert.AreEqual(rowCount, objArr[^1].Id);
			Assert.AreEqual($"Item_{rowCount}", objArr[^1].Name);

			var factoryArr = rows.ToObjectArray(() => new CustomFactoryEntity { CreatedByFactory = true });
			Assert.HasCount(rowCount, factoryArr);
			Assert.IsTrue(factoryArr.All(x => x.CreatedByFactory));
			Assert.AreEqual(rowCount, factoryArr[^1].Id);

			var mappedArr = rows.ToMappedObjectArray(r => new SameTypeFilterAndEntity { Id = (int)r["Id"] * 2, Name = (string)r["Name"] });
			Assert.HasCount(rowCount, mappedArr);
			Assert.AreEqual(2, mappedArr[0].Id);
			Assert.AreEqual(rowCount * 2, mappedArr[^1].Id);

			// Direct zero-boxing QueryAsync<T>
			var directList = await db.QueryAsync<SameTypeFilterAndEntity>(sql);
			Assert.HasCount(rowCount, directList);
			Assert.AreEqual(rowCount, directList[^1].Id);
			Assert.AreEqual($"Item_{rowCount}", directList[^1].Name);
		}

		[TestMethod]
		public async Task RowStore_ToCheckedObject_Validation_OptionalProps_AndDuplicateColumns()
		{
			// 1. All properties matched (fast path)
			var fullRow = (await db.QueryAsync("SELECT [A] = 1, [B] = N'ok', [C] = 3;")).Single();
			var strict = fullRow.ToCheckedObject<StrictEntity>();
			Assert.AreEqual(1, strict.A);
			Assert.AreEqual("ok", strict.B);
			Assert.AreEqual(3, strict.C);

			// 2. Missing required property throws
			var partialRow = (await db.QueryAsync("SELECT [A] = 1, [B] = N'ok';")).Single();
			Assert.ThrowsExactly<Exception>(() => partialRow.ToCheckedObject<StrictEntity>());

			// 3. Missing property marked optional (<= 8 optional properties linear path)
			var allowedPartial = partialRow.ToCheckedObject<StrictEntity>(optionalProperties: ["C"]);
			Assert.AreEqual(1, allowedPartial.A);
			Assert.AreEqual("ok", allowedPartial.B);
			Assert.AreEqual(0, allowedPartial.C);

			// 4. > 8 optional properties (HashSet path)
			var wideRow = (await db.QueryAsync("SELECT [Present] = 77;")).Single();
			var wide = wideRow.ToCheckedObject<WideOptionalEntity>(
				optionalProperties: ["M1", "M2", "M3", "M4", "M5", "M6", "M7", "M8", "M9"]);
			Assert.AreEqual(77, wide.Present);

			Assert.ThrowsExactly<Exception>(() => wideRow.ToCheckedObject<WideOptionalEntity>(
				optionalProperties: ["M1", "M2", "M3", "M4", "M5", "M6", "M7", "M8"]));

			// 5. Duplicate column names in result set (checked uses first column; no crash on schema construction)
			var dupRow = (await db.QueryAsync("SELECT [A] = 10, [B] = N'first', [C] = 30, [A] = 999;")).Single();
			var fromDup = dupRow.ToCheckedObject<StrictEntity>();
			Assert.AreEqual(10, fromDup.A);
			Assert.AreEqual("first", fromDup.B);
			Assert.AreEqual(30, fromDup.C);
		}

		[TestMethod]
		public async Task RowStore_Dictionary_Dynamic_Mutation_AndCrossQuerySchemaCache()
		{
			const string sql = "SELECT [Id] = 1, [Name] = N'Alice', [Note] = CAST(NULL AS nvarchar(20));";
			var r1 = (await db.QueryAsync(sql)).Single();
			var r2 = (await db.QueryAsync(sql)).Single();

			// Cross-query ResultSetSchema cache returns the exact same immutable schema instance
			Assert.AreSame(r1.Schema, r2.Schema);
			Assert.AreNotEqual(r1, r2);
			var r1Copy = r1;
			Assert.IsTrue(r1 == r1Copy);
			Assert.IsTrue(r1 != r2);

			// Dictionary surface
			Assert.AreEqual(3, r1.Count);
			Assert.IsTrue(r1.ContainsKey("Name"));
			Assert.IsFalse(r1.ContainsKey("Missing"));
			Assert.IsTrue(r1.TryGetValue("Name", out var nameVal));
			Assert.AreEqual("Alice", nameVal);
			Assert.IsTrue(r1.TryGetValue("Note", out var noteVal));
			Assert.IsNull(noteVal);
			Assert.IsFalse(r1.TryGetValue("Missing", out var missingVal));
			Assert.IsInstanceOfType<FieldNotFound>(missingVal);

			CollectionAssert.AreEqual(new[] { "Id", "Name", "Note" }, r1.Keys.ToArray());
			CollectionAssert.AreEqual(new object[] { 1, "Alice", null }, r1.Values.ToArray());

			var kvps = r1.ToList();
			Assert.HasCount(3, kvps);
			Assert.AreEqual("Id", kvps[0].Key);
			Assert.AreEqual(1, kvps[0].Value);
			Assert.IsNull(kvps[2].Value);

			// Bounds check on int indexer (must not expose hidden trailing ResultSetSchema slot!)
			Assert.ThrowsExactly<IndexOutOfRangeException>(() => _ = r1[3]);
			Assert.ThrowsExactly<IndexOutOfRangeException>(() => _ = r1[-1]);

			// String setter & dynamic setter
			r1["Name"] = "Bob";
			Assert.AreEqual("Bob", (string)r1["Name"]);
			r1["Name"] = null;
			Assert.IsNull(r1["Name"]);
			Assert.ThrowsExactly<ArgumentException>(() => r1["NoSuchCol"] = 123);

			dynamic dyn = r2;
			Assert.AreEqual("Alice", (string)dyn.Name);
			dyn.Name = "Charlie";
			Assert.AreEqual("Charlie", (string)r2["Name"]);
			Assert.IsInstanceOfType<FieldNotFound>(dyn.NoSuchCol);
		}
	}// class MaterializationAndRowStoreTests
}//ns