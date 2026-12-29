using System;
using System.Collections.Generic;
using System.Data;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using Microsoft.Data.SqlClient.Server;
using Microsoft.Data.SqlTypes;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace SecurityDriven.TinyORM.Tests
{
	using SecurityDriven.TinyORM;
	using SecurityDriven.TinyORM.Extensions;
	using SecurityDriven.TinyORM.Helpers;
	using SecurityDriven.TinyORM.Utils;

	[TestClass]
	public class EdgeCaseAndStressTests
	{
		static readonly DbContext db = TestHelper.Db;

		#region ReflectionHelper_* Direct Tests
		public enum Color : short { Unknown = 0, Red = 1, Blue = 2 }

		sealed class ReflectionTarget
		{
			public int Id { get; set; }
			public string Name { get; set; }
			public Color FavoriteColor { get; set; }
			public Color? OptionalColor { get; set; }
			public object Tag { get; set; }
			public int PrivateBacked { get; private set; }
		}

		[TestMethod]
		public void ReflectionHelpers_Getters_ParameterizedGetters_Setters_AndObjectToDictionary()
		{
			var target = new ReflectionTarget
			{
				Id = 10,
				Name = "Tiny",
				FavoriteColor = Color.Red,
				OptionalColor = Color.Blue,
				Tag = "meta"
			};

			// ReflectionHelper_Getter<T>
			var getters = ReflectionHelper_Getter<ReflectionTarget>.Getters;
			Assert.AreEqual((10, typeof(int)), getters[nameof(ReflectionTarget.Id)](target));
			Assert.AreEqual(("Tiny", typeof(string)), getters[nameof(ReflectionTarget.Name)](target));
			Assert.AreEqual((Color.Red, typeof(Color)), getters[nameof(ReflectionTarget.FavoriteColor)](target));

			// ReflectionHelper_ParameterizedGetter<T>
			var paramGetters = ReflectionHelper_ParameterizedGetter<ReflectionTarget>.Getters;
			Assert.AreEqual((10, typeof(int)), paramGetters["@Id"](target));
			Assert.AreEqual(("Tiny", typeof(string)), paramGetters["@Name"](target));

			// ReflectionHelper_Shared.ObjectToDictionary & ObjectToDictionary_Parameterized (including object-typed dispatch)
			var dict = ReflectionHelper_Shared.ObjectToDictionary(target);
			Assert.AreEqual((10, typeof(int)), dict["Id"]);
			Assert.AreEqual((Color.Blue, typeof(Color?)), dict["OptionalColor"]);

			var pDict = ReflectionHelper_Shared.ObjectToDictionary_Parameterized((object)target);
			Assert.AreEqual(("Tiny", typeof(string)), pDict["@Name"]);

			// ReflectionHelper_Setter<T> (non-null, null, DBNull.Value, enum, nullable enum, private set)
			var setters = ReflectionHelper_Setter<ReflectionTarget>.Setters;
			setters["Id"](target, 99);
			setters["PrivateBacked"](target, 777);
			setters["FavoriteColor"](target, (short)Color.Blue);
			setters["OptionalColor"](target, DBNull.Value);
			setters["Name"](target, DBNull.Value);
			setters["Tag"](target, DBNull.Value);

			Assert.AreEqual(99, target.Id);
			Assert.AreEqual(777, target.PrivateBacked);
			Assert.AreEqual(Color.Blue, target.FavoriteColor);
			Assert.IsNull(target.OptionalColor);
			Assert.IsNull(target.Name);
			Assert.IsNull(target.Tag);

			setters["Id"](target, DBNull.Value);
			setters["FavoriteColor"](target, null);
			setters["OptionalColor"](target, (short)Color.Red);
			Assert.AreEqual(0, target.Id);
			Assert.AreEqual(Color.Unknown, target.FavoriteColor);
			Assert.AreEqual(Color.Red, target.OptionalColor);
		}
		#endregion

		#region Cache Overflow & Multi-Type Materialization Tests
		sealed class MultiProjectionEntity
		{
			public int C0 { get; set; }
			public int C1 { get; set; }
			public int C2 { get; set; }
			public int C3 { get; set; }
			public int C4 { get; set; }
			public int C5 { get; set; }
			public int C6 { get; set; }
			public int C7 { get; set; }
			public int C8 { get; set; }
			public int C9 { get; set; }
			public int C10 { get; set; }
		}

		sealed class NoDefaultCtorEntity
		{
			public int Seed { get; }
			public int Id { get; set; }
			public string Name { get; set; }

			public NoDefaultCtorEntity(int seed) => this.Seed = seed;
		}

		sealed class AlternateViewA { public int Id { get; set; } }
		sealed class AlternateViewB { public string Name { get; set; } }

		[TestMethod]
		public async Task SchemaCaches_OverflowBeyondLinearLimit_AndMultiTypeConcurrentAccess()
		{
			// 12 distinct projections (> MAX_LINEAR_ENTRIES = 8) exercise ConcurrentDictionary overflow
			// in both SqlDataReaderDeserializer and RowValuesMaterializer under concurrency.
			var tasks = Enumerable.Range(0, 12).Select(async i =>
			{
				string sql = i < 11
					? $"SELECT [C{i}] = {i + 100};"
					: "SELECT [C0] = 1, [C1] = 2, [C2] = 3;";

				var direct = (await db.QueryAsync<MultiProjectionEntity>(sql)).Single();
				var viaRowStore = (await db.QueryAsync(sql)).Single().ToObject<MultiProjectionEntity>();

				if (i == 0)
				{
					Assert.AreEqual(100, direct.C0);
					Assert.AreEqual(100, viaRowStore.C0);
				}
				else if (i == 10)
				{
					Assert.AreEqual(110, direct.C10);
					Assert.AreEqual(110, viaRowStore.C10);
				}
				else if (i == 11)
				{
					Assert.AreEqual(1, direct.C0);
					Assert.AreEqual(2, direct.C1);
					Assert.AreEqual(3, direct.C2);
					Assert.AreEqual(3, viaRowStore.C2);
				}
			});

			await Task.WhenAll(tasks);
		}

		[TestMethod]
		public async Task RowStore_NoDefaultCtorFactory_AndMultipleTargetTypesOnSameSchema()
		{
			var row = (await db.QueryAsync("SELECT [Id] = 15, [Name] = N'CustomCtor';")).Single();

			// Exercises TypeCache<T>.DefaultCtor == null path in ResultSetSchema.cs
			var obj = row.ToObject(() => new NoDefaultCtorEntity(seed: 42));
			Assert.AreEqual(42, obj.Seed);
			Assert.AreEqual(15, obj.Id);
			Assert.AreEqual("CustomCtor", obj.Name);

			var checkedObj = row.ToCheckedObject(() => new NoDefaultCtorEntity(seed: 99));
			Assert.AreEqual(99, checkedObj.Seed);
			Assert.AreEqual(15, checkedObj.Id);
			Assert.AreEqual("CustomCtor", checkedObj.Name);

			// Exercises ResultSetSchema.extraPlans (same schema materialized into 3 distinct types)
			var a = row.ToObject<AlternateViewA>();
			var b = row.ToObject<AlternateViewB>();
			Assert.AreEqual(15, a.Id);
			Assert.AreEqual("CustomCtor", b.Name);
		}

		[TestMethod]
		public async Task DynamicRowStore_SameCallSiteAcrossMultipleSchemas()
		{
			var r1 = (await db.QueryAsync("SELECT [X] = 1, [Y] = 2;")).Single();
			var r2 = (await db.QueryAsync("SELECT [Y] = 20, [X] = 10;")).Single();
			var r3 = (await db.QueryAsync("SELECT [Z] = 30;")).Single();

			static object ReadX(dynamic row) => row.X;

			// Call twice per schema to exercise MemberCache seenSchema -> cachedEntry promotion and schema switch
			Assert.AreEqual(1, (int)ReadX(r1));
			Assert.AreEqual(1, (int)ReadX(r1));
			Assert.AreEqual(10, (int)ReadX(r2));
			Assert.AreEqual(10, (int)ReadX(r2));
			Assert.IsInstanceOfType<FieldNotFound>(ReadX(r3));
			Assert.IsInstanceOfType<FieldNotFound>(ReadX(r3));
		}

		[TestMethod]
		public void DefaultRowStore_SafeNoOpBehavior()
		{
			RowStore empty = default;
			Assert.AreEqual(0, empty.Count);
			Assert.IsEmpty(empty.Values.ToArray());
			Assert.IsEmpty(empty.ToList());
			Assert.AreSame(Snapshot.NoDifference, Snapshot.Create(empty).Diff(empty));
		}
		#endregion

		#region Parameter & SQL Edge Cases
		sealed class NvarcharJsonTarget
		{
			public SqlJson AsSqlJson { get; set; }
			public JsonDocument AsJsonDoc { get; set; }
		}

		[TestMethod]
		public async Task ParameterEdgeCases_RepeatedInList_UnprefixedDictKey_NullableDbString_SqlParameter_AndNvarcharJson()
		{
			// 1. Same @ids used twice in SQL, @@ids untouched, and unprefixed Dictionary key "ids"
			var dict = new Dictionary<string, (object, Type)>
			{
				{ "ids", (new[] { 2, 4 }, typeof(int[])) }
			};
			var rows = await db.QueryAsync(@"
				DECLARE @@ids int = 99;
				SELECT [A] = v, [Sys] = @@ids
				FROM (VALUES (1), (2), (3), (4)) t(v)
				WHERE v IN (@ids) AND (v IN (@ids) OR v = 0)
				ORDER BY v;", dict);

			CollectionAssert.AreEqual(new[] { 2, 4 }, rows.Select(r => (int)r["A"]).ToArray());
			Assert.AreEqual(99, (int)rows[0]["Sys"]);

			// 2. Nullable DbString? (non-null and null)
			(string, StringType)? nonNullDbStr = "ansi".VARCHAR();
			(string, StringType)? nullDbStr = null;
			var dbStrRow = (await db.QueryAsync(
				"SELECT [V] = @a, [T] = CAST(SQL_VARIANT_PROPERTY(@a, 'BaseType') AS nvarchar(32)), [N] = @b;",
				new { a = nonNullDbStr, b = nullDbStr })).Single();
			Assert.AreEqual("ansi", (string)dbStrRow["V"]);
			Assert.AreEqual("varchar", (string)dbStrRow["T"]);
			Assert.IsNull(dbStrRow["N"]);

			// 3. SqlParameter passthrough (including unnamed parameter receiving property name)
			var customParam = new SqlParameter(string.Empty, SqlDbType.Decimal)
			{
				Precision = 10,
				Scale = 4,
				Value = 123.4567m
			};
			var decRow = (await db.QueryAsync("SELECT [D] = @d;", new { d = customParam })).Single();
			Assert.AreEqual(123.4567m, (decimal)decRow["D"]);

			// 4. SqlJson & JsonDocument materialized from plain nvarchar column (non-json column fallback)
			const string jsonSql = """SELECT [AsSqlJson] = N'{"k":1}', [AsJsonDoc] = N'{"k":2}';""";
			var directJson = (await db.QueryAsync<NvarcharJsonTarget>(jsonSql)).Single();
			var rowStoreJson = (await db.QueryAsync(jsonSql)).Single().ToObject<NvarcharJsonTarget>();
			try
			{
				Assert.AreEqual("""{"k":1}""", directJson.AsSqlJson.Value);
				Assert.AreEqual(2, directJson.AsJsonDoc.RootElement.GetProperty("k").GetInt32());
				Assert.AreEqual("""{"k":1}""", rowStoreJson.AsSqlJson.Value);
				Assert.AreEqual(2, rowStoreJson.AsJsonDoc.RootElement.GetProperty("k").GetInt32());
			}
			finally
			{
				directJson.AsJsonDoc?.Dispose();
				rowStoreJson.AsJsonDoc?.Dispose();
			}
		}

		[TestMethod]
		public async Task StreamingSqlDataRecordTvp_ViaSqlParameterPassthrough()
		{
			const string tvpType = "__StreamingIntTvp_Edge";
			try
			{
				await db.QueryAsync($"BEGIN TRY CREATE TYPE {tvpType} AS TABLE (Id INT NOT NULL); END TRY BEGIN CATCH END CATCH");

				static IEnumerable<SqlDataRecord> GenerateRecords()
				{
					var meta = new SqlMetaData("Id", SqlDbType.Int);
					for (int i = 1; i <= 5; ++i)
					{
						var rec = new SqlDataRecord(meta);
						rec.SetInt32(0, i * 10);
						yield return rec;
					}
				}

				var tvpParam = new SqlParameter(string.Empty, SqlDbType.Structured)
				{
					TypeName = tvpType,
					Value = GenerateRecords()
				};

				var rows = await db.QueryAsync("SELECT Id FROM @tvp ORDER BY Id;", new { tvp = tvpParam });
				CollectionAssert.AreEqual(new[] { 10, 20, 30, 40, 50 }, rows.Select(r => (int)r["Id"]).ToArray());
			}
			finally
			{
				await db.QueryAsync($"DROP TYPE IF EXISTS {tvpType};");
			}
		}
		#endregion

		#region Snapshot, QB, QueryInfo, QueryBatch & DbContext Guards
		sealed class SmallDto { public int Id { get; set; } public string Name { get; set; } }
		sealed class LargeDto { public int Id { get; set; } public string Name { get; set; } public int Extra { get; set; } }

		[TestMethod]
		public async Task Snapshot_DuplicateColumns_CrossType_AndBoxedRowStore()
		{
			// Duplicate column names in RowStore -> CreateFromDuplicateColumnRowStore
			var dupRow = (await db.QueryAsync("SELECT [Id] = 1, [Name] = N'First', [Id] = 999;")).Single();
			var dupSnap = Snapshot.Create(dupRow);
			Assert.AreSame(Snapshot.NoDifference, dupSnap.Diff(dupRow));

			// Boxed RowStore passed as object
			object boxedRow = dupRow;
			var boxedSnap = Snapshot.Create(boxedRow);
			Assert.AreSame(Snapshot.NoDifference, boxedSnap.Diff(boxedRow));

			// Cross-type Snapshot.Diff (both directions: smaller vs larger & larger vs smaller)
			var sSmall = Snapshot.Create(new SmallDto { Id = 1, Name = "A" });
			var sLarge = Snapshot.Create(new LargeDto { Id = 1, Name = "B", Extra = 99 });

			var diffSL = sSmall.Diff(sLarge);
			Assert.IsTrue(diffSL("Name"));
			Assert.IsFalse(diffSL("Id"));
			Assert.IsFalse(diffSL("Extra"));

			var diffLS = sLarge.Diff(sSmall);
			Assert.IsTrue(diffLS("Name"));
			Assert.IsFalse(diffLS("Id"));
			Assert.IsFalse(diffLS("Extra"));

			// Snapshot(POCO) diffed against RowStore (different names array -> slow map path)
			var pocoSnap = Snapshot.Create(new SmallDto { Id = 1, Name = "Changed" });
			var pocoVsRow = pocoSnap.Diff(dupRow);
			Assert.IsTrue(pocoVsRow("Name"));
			Assert.IsFalse(pocoVsRow("Id"));
		}

		sealed class UpsertRow
		{
			public int Id { get; set; }
			public string Code { get; set; }
			public string Label { get; set; }
		}

		[TestMethod]
		public async Task QB_UpsertInsertAndUpdateRoundTrip_UpdateFromDictionary_AndDelete()
		{
			using var ts = DbContext.CreateTransactionScope();
			await db.QueryAsync("CREATE TABLE #up (Id int NOT NULL PRIMARY KEY, Code nvarchar(20) NOT NULL, Label nvarchar(50));", sqlTextOnly: true);

			// 1. Upsert -> Insert (WHEN NOT MATCHED)
			var item = new UpsertRow { Id = 1, Code = "K1", Label = "Initial" };
			await db.QueryAsync(QB.Upsert(item, tableName: "#up", mergeOnSql: "S.Code=T.Code"));

			// 2. Upsert -> Update (WHEN MATCHED on custom mergeOnSql)
			item.Label = "Updated";
			await db.QueryAsync(QB.Upsert(item, tableName: "#up", includedUpdateProperties: n => n == nameof(UpsertRow.Label), mergeOnSql: "S.Code=T.Code"));

			var afterUpsert = (await db.QueryAsync<UpsertRow>("SELECT Id, Code, Label FROM #up WHERE Id = 1;")).Single();
			Assert.AreEqual("Updated", afterUpsert.Label);

			// 3. QB.Update from Dictionary (UpdateFromDictionary path)
			var updateDict = new Dictionary<string, (object, Type)>
			{
				{ "Id", (1, typeof(int)) },
				{ "Label", ("FromDict", typeof(string)) }
			};
			var dictUpdateQuery = QB.Update<UpsertRow>(obj: null, includedProperties: n => n == "Label", tableName: "#up", dict: updateDict);
			await db.QueryAsync(dictUpdateQuery);

			var afterDictUpdate = (await db.QueryAsync<UpsertRow>("SELECT Id, Code, Label FROM #up WHERE Id = 1;")).Single();
			Assert.AreEqual("FromDict", afterDictUpdate.Label);

			// 4. QB.Delete executed live
			await db.QueryAsync(QB.Delete("#up", "[Id] = @id", new { id = 1 }));
			Assert.IsEmpty(await db.QueryAsync("SELECT Id FROM #up;"));

			ts.Complete();
		}

		[TestMethod]
		public async Task QueryInfo_LazyParameterMap_QueryBatchLazyAppend_AndGuards()
		{
			// Lazy QueryInfo.ParameterMap allocation (s_emptySentinel CAS)
			var qi = QueryInfo.Create("SELECT [V] = @v;");
			qi.ParameterMap.Add("@v", (1234, typeof(int)));
			Assert.AreEqual(1234, (int)(await db.QueryAsync(qi)).Single()["V"]);

			// QueryMultipleAsync(QueryInfo) & QueryAsync<TParamType, T> explicit overload
			var (m1, m2) = await db.QueryMultipleAsync(QueryInfo.Create("SELECT @v; SELECT @v + 1;", new { v = 5 }));
			Assert.AreEqual(5, (int)m1.Single()[0]);
			Assert.AreEqual(6, (int)m2.Single()[0]);

			var explicitTwoType = await db.QueryAsync<SmallDto, SmallDto>(
				"SELECT [Id] = @Id, [Name] = @Name;",
				new SmallDto { Id = 8, Name = "TwoArgs" });
			Assert.AreEqual(8, explicitTwoType.Single().Id);

			// QueryBatch.Append(IEnumerable<QueryBatch>) with lazy iterator (non-IReadOnlyList)
			static IEnumerable<QueryBatch> LazyBatches()
			{
				yield return QueryBatch.Create().AddQuery("SELECT 1;");
				yield return QueryBatch.Create().AddQuery("SELECT 2;");
			}
			var combined = QueryBatch.Create(LazyBatches());
			Assert.AreEqual(2, combined.Count);
			Assert.AreEqual(-1, await db.CommitQueryBatchAsync(combined));

			// SequentialReaderAsync returning false
			bool seqResult = await db.SequentialReaderAsync("SELECT 1;", (_, _) => Task.FromResult(false));
			Assert.IsFalse(seqResult);

			// Argument & state guards
			Assert.ThrowsExactly<ArgumentNullException>(() => DbContext.Create(null));
			Assert.ThrowsExactly<ArgumentOutOfRangeException>(() => DbContext.Create(TestHelper.ConnectionString).BatchSize = 0);
			await Assert.ThrowsExactlyAsync<ArgumentOutOfRangeException>(async () => await db.QueryAsync("SELECT 1;", commandTimeout: -1));
			await Assert.ThrowsExactlyAsync<ArgumentOutOfRangeException>(async () => await db.QueryAsync<SmallDto>("SELECT 1;", commandTimeout: -1));
			await Assert.ThrowsExactlyAsync<ArgumentOutOfRangeException>(async () => await db.QueryMultipleAsync("SELECT 1;", commandTimeout: -1));
			await Assert.ThrowsExactlyAsync<ArgumentNullException>(async () => await db.SequentialReaderAsync("SELECT 1;", null));
			await Assert.ThrowsExactlyAsync<ArgumentNullException>(async () => await db.QueryAsync((QueryInfo)null));
			await Assert.ThrowsExactlyAsync<ArgumentNullException>(async () => await db.QueryAsync<SmallDto>((QueryInfo)null));
			await Assert.ThrowsExactlyAsync<ArgumentNullException>(async () => await db.QueryMultipleAsync((QueryInfo)null));
		}
		#endregion
	}// class EdgeCaseAndStressTests
}//ns