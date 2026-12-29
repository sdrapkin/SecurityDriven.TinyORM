using System;
using System.Collections.Generic;
using System.Data.SqlTypes;
using System.IO;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;
using System.Xml;
using Microsoft.Data.SqlClient;
using Microsoft.Data.SqlTypes;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace SecurityDriven.TinyORM.Tests
{
	using SecurityDriven.TinyORM;
	using SecurityDriven.TinyORM.Extensions;

	[TestClass]
	public class ParameterAndTypeTests
	{
		static readonly DbContext db = TestHelper.Db;

		public enum ByteStatus : byte { Inactive = 0, Active = 1 }
		public enum ShortStatus : short { Low = -10, High = 200 }
		public enum IntStatus : int { None = 0, Ready = 42 }
		public enum LongStatus : long { Small = 1L, Huge = 10_000_000_000L }

		class AllClassicTypesRow
		{
			public bool BoolVal { get; set; }
			public bool? NullBoolVal { get; set; }
			public byte ByteVal { get; set; }
			public byte? NullByteVal { get; set; }
			public short ShortVal { get; set; }
			public short? NullShortVal { get; set; }
			public int IntVal { get; set; }
			public int? NullIntVal { get; set; }
			public long LongVal { get; set; }
			public long? NullLongVal { get; set; }
			public float FloatVal { get; set; }
			public float? NullFloatVal { get; set; }
			public double DoubleVal { get; set; }
			public double? NullDoubleVal { get; set; }
			public decimal DecimalVal { get; set; }
			public decimal? NullDecimalVal { get; set; }
			public Guid GuidVal { get; set; }
			public Guid? NullGuidVal { get; set; }
			public DateTime DateTimeVal { get; set; }
			public DateTime? NullDateTimeVal { get; set; }
			public DateTimeOffset DateTimeOffsetVal { get; set; }
			public DateTimeOffset? NullDateTimeOffsetVal { get; set; }
			public TimeSpan TimeSpanVal { get; set; }
			public TimeSpan? NullTimeSpanVal { get; set; }
			public DateOnly DateOnlyVal { get; set; }
			public DateOnly? NullDateOnlyVal { get; set; }
			public TimeOnly TimeOnlyVal { get; set; }
			public TimeOnly? NullTimeOnlyVal { get; set; }
			public char CharVal { get; set; }
			public char? NullCharVal { get; set; }
			public string StringVal { get; set; }
			public string NullStringVal { get; set; }
			public byte[] BinaryVal { get; set; }
			public byte[] NullBinaryVal { get; set; }
			public ByteStatus ByteEnumVal { get; set; }
			public ByteStatus? NullByteEnumVal { get; set; }
			public ShortStatus ShortEnumVal { get; set; }
			public IntStatus IntEnumVal { get; set; }
			public LongStatus LongEnumVal { get; set; }
			public LongStatus? NullLongEnumVal { get; set; }
			public object VariantVal { get; set; }
			public object NullVariantVal { get; set; }
		}

		[TestMethod]
		public async Task ClassicSqlTypes_RoundTrip_DirectAndRowStore()
		{
			var expected = new AllClassicTypesRow
			{
				BoolVal = true,
				NullBoolVal = null,
				ByteVal = 250,
				NullByteVal = null,
				ShortVal = -12345,
				NullShortVal = null,
				IntVal = 987654321,
				NullIntVal = null,
				LongVal = 1234567890123456789L,
				NullLongVal = null,
				FloatVal = 3.25f,
				NullFloatVal = null,
				DoubleVal = 3.14159265358979,
				NullDoubleVal = null,
				DecimalVal = 1234567890.123456m,
				NullDecimalVal = null,
				GuidVal = Guid.NewGuid(),
				NullGuidVal = null,
				// Pre-1753 + 100ns tick precision: proves DateTime & DateTime? bind as datetime2 (not datetime!)
				DateTimeVal = new DateTime(1600, 2, 29, 13, 45, 59, DateTimeKind.Unspecified).AddTicks(1234567),
				NullDateTimeVal = null,
				DateTimeOffsetVal = new DateTimeOffset(2026, 12, 29, 13, 30, 15, TimeSpan.FromHours(-5)),
				NullDateTimeOffsetVal = null,
				TimeSpanVal = new TimeSpan(0, 14, 22, 33, 456),
				NullTimeSpanVal = null,
				DateOnlyVal = new DateOnly(1582, 10, 15),
				NullDateOnlyVal = null,
				TimeOnlyVal = new TimeOnly(23, 59, 58, 123),
				NullTimeOnlyVal = null,
				CharVal = 'Z',
				NullCharVal = null,
				StringVal = "Hello TinyORM v3 — Unicode 日本語",
				NullStringVal = null,
				BinaryVal = new byte[] { 0xDE, 0xAD, 0xBE, 0xEF },
				NullBinaryVal = null,
				ByteEnumVal = ByteStatus.Active,
				NullByteEnumVal = null,
				ShortEnumVal = ShortStatus.High,
				IntEnumVal = IntStatus.Ready,
				LongEnumVal = LongStatus.Huge,
				NullLongEnumVal = null,
				VariantVal = 42,
				NullVariantVal = null
			};

			const string sql = @"
				SELECT
					[BoolVal] = @BoolVal,
					[NullBoolVal] = @NullBoolVal,
					[ByteVal] = @ByteVal,
					[NullByteVal] = @NullByteVal,
					[ShortVal] = @ShortVal,
					[NullShortVal] = @NullShortVal,
					[IntVal] = @IntVal,
					[NullIntVal] = @NullIntVal,
					[LongVal] = @LongVal,
					[NullLongVal] = @NullLongVal,
					[FloatVal] = @FloatVal,
					[NullFloatVal] = @NullFloatVal,
					[DoubleVal] = @DoubleVal,
					[NullDoubleVal] = @NullDoubleVal,
					[DecimalVal] = @DecimalVal,
					[NullDecimalVal] = @NullDecimalVal,
					[GuidVal] = @GuidVal,
					[NullGuidVal] = @NullGuidVal,
					[DateTimeVal] = @DateTimeVal,
					[NullDateTimeVal] = @NullDateTimeVal,
					[DateTimeOffsetVal] = @DateTimeOffsetVal,
					[NullDateTimeOffsetVal] = @NullDateTimeOffsetVal,
					[TimeSpanVal] = @TimeSpanVal,
					[NullTimeSpanVal] = @NullTimeSpanVal,
					[DateOnlyVal] = @DateOnlyVal,
					[NullDateOnlyVal] = @NullDateOnlyVal,
					[TimeOnlyVal] = @TimeOnlyVal,
					[NullTimeOnlyVal] = @NullTimeOnlyVal,
					[CharVal] = @CharVal,
					[NullCharVal] = @NullCharVal,
					[StringVal] = @StringVal,
					[NullStringVal] = @NullStringVal,
					[BinaryVal] = @BinaryVal,
					[NullBinaryVal] = @NullBinaryVal,
					[ByteEnumVal] = @ByteEnumVal,
					[NullByteEnumVal] = @NullByteEnumVal,
					[ShortEnumVal] = @ShortEnumVal,
					[IntEnumVal] = @IntEnumVal,
					[LongEnumVal] = @LongEnumVal,
					[NullLongEnumVal] = @NullLongEnumVal,
					[VariantVal] = @VariantVal,
					[NullVariantVal] = @NullVariantVal;";

			// 1. Direct zero-boxing SqlDataReaderDeserializer path
			var direct = (await db.QueryAsync<AllClassicTypesRow>(sql, expected)).Single();
			AssertClassicTypesEqual(expected, direct);

			// 2. RowStore -> RowValuesMaterializer path
			var viaRowStore = (await db.QueryAsync(sql, expected)).Single().ToObject<AllClassicTypesRow>();
			AssertClassicTypesEqual(expected, viaRowStore);

			// 3. Dictionary parameter path (GenerateParameter)
			var viaQueryInfo = (await db.QueryAsync<AllClassicTypesRow>(QueryInfo.Create(sql, expected))).Single();
			AssertClassicTypesEqual(expected, viaQueryInfo);
		}

		static void AssertClassicTypesEqual(AllClassicTypesRow expected, AllClassicTypesRow actual)
		{
			Assert.AreEqual(expected.BoolVal, actual.BoolVal);
			Assert.IsNull(actual.NullBoolVal);
			Assert.AreEqual(expected.ByteVal, actual.ByteVal);
			Assert.IsNull(actual.NullByteVal);
			Assert.AreEqual(expected.ShortVal, actual.ShortVal);
			Assert.IsNull(actual.NullShortVal);
			Assert.AreEqual(expected.IntVal, actual.IntVal);
			Assert.IsNull(actual.NullIntVal);
			Assert.AreEqual(expected.LongVal, actual.LongVal);
			Assert.IsNull(actual.NullLongVal);
			Assert.AreEqual(expected.FloatVal, actual.FloatVal);
			Assert.IsNull(actual.NullFloatVal);
			Assert.AreEqual(expected.DoubleVal, actual.DoubleVal);
			Assert.IsNull(actual.NullDoubleVal);
			Assert.AreEqual(expected.DecimalVal, actual.DecimalVal);
			Assert.IsNull(actual.NullDecimalVal);
			Assert.AreEqual(expected.GuidVal, actual.GuidVal);
			Assert.IsNull(actual.NullGuidVal);
			Assert.AreEqual(expected.DateTimeVal, actual.DateTimeVal);
			Assert.IsNull(actual.NullDateTimeVal);
			Assert.AreEqual(expected.DateTimeOffsetVal, actual.DateTimeOffsetVal);
			Assert.IsNull(actual.NullDateTimeOffsetVal);
			Assert.AreEqual(expected.TimeSpanVal, actual.TimeSpanVal);
			Assert.IsNull(actual.NullTimeSpanVal);
			Assert.AreEqual(expected.DateOnlyVal, actual.DateOnlyVal);
			Assert.IsNull(actual.NullDateOnlyVal);
			Assert.AreEqual(expected.TimeOnlyVal, actual.TimeOnlyVal);
			Assert.IsNull(actual.NullTimeOnlyVal);
			Assert.AreEqual(expected.CharVal, actual.CharVal);
			Assert.IsNull(actual.NullCharVal);
			Assert.AreEqual(expected.StringVal, actual.StringVal);
			Assert.IsNull(actual.NullStringVal);
			CollectionAssert.AreEqual(expected.BinaryVal, actual.BinaryVal);
			Assert.IsNull(actual.NullBinaryVal);
			Assert.AreEqual(expected.ByteEnumVal, actual.ByteEnumVal);
			Assert.IsNull(actual.NullByteEnumVal);
			Assert.AreEqual(expected.ShortEnumVal, actual.ShortEnumVal);
			Assert.AreEqual(expected.IntEnumVal, actual.IntEnumVal);
			Assert.AreEqual(expected.LongEnumVal, actual.LongEnumVal);
			Assert.IsNull(actual.NullLongEnumVal);
			Assert.AreEqual(expected.VariantVal, actual.VariantVal);
			Assert.IsNull(actual.NullVariantVal);
		}

		[TestMethod]
		public async Task NullableDateTime_BindsAsDateTime2_Pre1753AndNull()
		{
			// Regression: old TinyORM bound DateTime? as datetime (out-of-range before 1753-01-01)
			DateTime? pre1753 = new DateTime(1500, 5, 10, 12, 34, 56).AddTicks(7654321);
			DateTime? nullDt = null;

			var row = (await db.QueryAsync(
				"SELECT [V] = @v, [T] = CAST(SQL_VARIANT_PROPERTY(@v, 'BaseType') AS nvarchar(32)), [N] = @n;",
				new { v = pre1753, n = nullDt })).Single();

			Assert.AreEqual(pre1753.Value, (DateTime)row["V"]);
			Assert.AreEqual("datetime2", (string)row["T"]);
			Assert.IsNull(row["N"]);
		}

		[TestMethod]
		public async Task DbString_AllStringTypes_NullAndMaxPromotion()
		{
			// Regression: old TinyORM checked `parameterValue is ValueType` before DbString (ValueTuple), crashing SqlClient!
			string longAnsi = new string('A', 9000);     // > 8000 -> varchar(max)
			string longUnicode = new string('Ж', 5000);  // > 4000 -> nvarchar(max)

			var p = new
			{
				vc = "hello".VARCHAR(),
				nvc = "привет".NVARCHAR(),
				c = "abc".CHAR(),
				nc = "def".NCHAR(),
				nullVc = ((string)null).VARCHAR(),
				nullNvc = ((string)null).NVARCHAR(),
				maxAnsi = longAnsi.VARCHAR(),
				maxUnicode = longUnicode.NVARCHAR()
			};

			const string sql = @"
				SELECT
					[vc] = @vc,
					[vcType] = CAST(SQL_VARIANT_PROPERTY(@vc, 'BaseType') AS nvarchar(32)),
					[nvc] = @nvc,
					[nvcType] = CAST(SQL_VARIANT_PROPERTY(@nvc, 'BaseType') AS nvarchar(32)),
					[c] = @c,
					[cType] = CAST(SQL_VARIANT_PROPERTY(@c, 'BaseType') AS nvarchar(32)),
					[nc] = @nc,
					[ncType] = CAST(SQL_VARIANT_PROPERTY(@nc, 'BaseType') AS nvarchar(32)),
					[nullVc] = @nullVc,
					[nullNvc] = @nullNvc,
					[maxAnsi] = @maxAnsi,
					[maxAnsiLen] = LEN(@maxAnsi),
					[maxUnicode] = @maxUnicode,
					[maxUnicodeLen] = LEN(@maxUnicode);";

			// Test both compiled DynamicMethod binder AND Dictionary (GenerateParameter) path
			foreach (var row in new[]
			{
				(await db.QueryAsync(sql, p)).Single(),
				(await db.QueryAsync(QueryInfo.Create(sql, p))).Single()
			})
			{
				Assert.AreEqual("hello", (string)row["vc"]);
				Assert.AreEqual("varchar", (string)row["vcType"]);
				Assert.AreEqual("привет", (string)row["nvc"]);
				Assert.AreEqual("nvarchar", (string)row["nvcType"]);
				Assert.AreEqual("abc", ((string)row["c"]).TrimEnd());
				Assert.AreEqual("char", (string)row["cType"]);
				Assert.AreEqual("def", ((string)row["nc"]).TrimEnd());
				Assert.AreEqual("nchar", (string)row["ncType"]);
				Assert.IsNull(row["nullVc"]);
				Assert.IsNull(row["nullNvc"]);
				Assert.AreEqual(longAnsi, (string)row["maxAnsi"]);
				Assert.AreEqual(9000, (long)row["maxAnsiLen"]);
				Assert.AreEqual(longUnicode, (string)row["maxUnicode"]);
				Assert.AreEqual(5000, (long)row["maxUnicodeLen"]);
			}
		}

		class SqlSpecialTypesRow
		{
			public SqlXml XmlVal { get; set; }
			public SqlXml NullXmlVal { get; set; }
			public SqlBytes BytesVal { get; set; }
			public SqlBytes NullBytesVal { get; set; }
			public SqlChars CharsVal { get; set; }
			public SqlChars NullCharsVal { get; set; }
		}

		[TestMethod]
		public async Task SqlXml_SqlBytes_SqlChars_RoundTrip()
		{
			var xml = new SqlXml(XmlReader.Create(new StringReader("<root><item id=\"1\">ok</item></root>")));
			var bytes = new SqlBytes(new byte[] { 1, 2, 3, 4 });
			var chars = new SqlChars("TinyORM".ToCharArray());

			var p = new
			{
				XmlVal = xml,
				NullXmlVal = (SqlXml)null,
				BytesVal = bytes,
				NullBytesVal = (SqlBytes)null,
				CharsVal = chars,
				NullCharsVal = (SqlChars)null
			};

			const string sql = @"
				SELECT
					[XmlVal] = @XmlVal,
					[NullXmlVal] = @NullXmlVal,
					[BytesVal] = @BytesVal,
					[NullBytesVal] = @NullBytesVal,
					[CharsVal] = @CharsVal,
					[NullCharsVal] = @NullCharsVal;";

			var direct = (await db.QueryAsync<SqlSpecialTypesRow>(sql, p)).Single();
			Assert.AreEqual("<root><item id=\"1\">ok</item></root>", direct.XmlVal.Value);
			Assert.IsNull(direct.NullXmlVal);
			CollectionAssert.AreEqual(new byte[] { 1, 2, 3, 4 }, direct.BytesVal.Buffer);
			Assert.IsNull(direct.NullBytesVal);
			Assert.AreEqual("TinyORM", new string(direct.CharsVal.Buffer, 0, (int)direct.CharsVal.Length));
			Assert.IsNull(direct.NullCharsVal);

			// Also verify RowStore -> ToObject<T>() conversion path (xml comes back as string in GetValues)
			var viaRowStore = (await db.QueryAsync(sql, p)).Single().ToObject<SqlSpecialTypesRow>();
			Assert.AreEqual("<root><item id=\"1\">ok</item></root>", viaRowStore.XmlVal.Value);
			Assert.IsNull(viaRowStore.NullXmlVal);
			CollectionAssert.AreEqual(new byte[] { 1, 2, 3, 4 }, viaRowStore.BytesVal.Buffer);
			Assert.IsNull(viaRowStore.NullBytesVal);
			Assert.AreEqual("TinyORM", new string(viaRowStore.CharsVal.Buffer, 0, (int)viaRowStore.CharsVal.Length));
			Assert.IsNull(viaRowStore.NullCharsVal);
		}

		[TestMethod]
		public async Task InList_PrefixCollision_EmptyList_SingleElement_AndNullElements()
		{
			using var ts = DbContext.CreateTransactionScope();
			await db.QueryAsync("CREATE TABLE #items (Id int NOT NULL, GroupId int NOT NULL);", sqlTextOnly: true);
			await db.QueryAsync("INSERT #items VALUES (1, 10), (2, 20), (3, 10), (4, 30);");

			// Regression: old TinyORM used string.Replace("@id", ...), corrupting @id2 and @identifier!
			var rows = await db.QueryAsync(
				"SELECT Id FROM #items WHERE Id IN (@id) AND GroupId = @id2 AND Id <= @identifier ORDER BY Id;",
				new { id = new[] { 1, 2, 3 }, id2 = 10, identifier = 100 });
			CollectionAssert.AreEqual(new[] { 1, 3 }, rows.Select(r => (int)r["Id"]).ToArray());

			// Empty enumerable must expand safely to (SELECT TOP 0 0) and return 0 rows
			var empty = await db.QueryAsync("SELECT Id FROM #items WHERE Id IN (@ids);", new { ids = Array.Empty<int>() });
			Assert.IsEmpty(empty);

			// Single-element enumerable
			var single = await db.QueryAsync("SELECT Id FROM #items WHERE Id IN (@ids);", new { ids = new[] { 4 } });
			Assert.AreEqual(4, (int)single.Single()["Id"]);

			// Lazy IEnumerable<T> (non-IList) + null elements inside nullable collection
			static IEnumerable<int?> LazyIds()
			{
				yield return 1;
				yield return null;
				yield return 4;
			}
			var withNulls = await db.QueryAsync("SELECT Id FROM #items WHERE Id IN (@ids) ORDER BY Id;", new { ids = LazyIds() });
			CollectionAssert.AreEqual(new[] { 1, 4 }, withNulls.Select(r => (int)r["Id"]).ToArray());

			ts.Complete();
		}

		[TestMethod]
		public async Task AsTVP_Empty_Nullable_Enum_List_AndObjectArray()
		{
			const string intTvpName = "__IntTvp_Test";
			try
			{
				await db.QueryAsync($"BEGIN TRY CREATE TYPE {intTvpName} AS TABLE (Id INT NULL); END TRY BEGIN CATCH END CATCH");

				// 1. Empty array
				var emptyTvp = Array.Empty<int>().AsTVP(intTvpName);
				Assert.IsEmpty(await db.QueryAsync("SELECT Id FROM @tvp;", new { tvp = emptyTvp }));

				// 2. Nullable<int>[] (Regression: old TinyORM threw DataTable doesn't support Nullable<T>!)
				var nullableArr = new int?[] { 10, null, 30 };
				var nullableRows = await db.QueryAsync("SELECT Id FROM @tvp;", new { tvp = nullableArr.AsTVP(intTvpName) });
				CollectionAssert.AreEqual(nullableArr, nullableRows.Select(r => (int?)r["Id"]).ToArray());

				// 3. List<IntStatus> (enum -> underlying int)
				var enumList = new List<IntStatus> { IntStatus.None, IntStatus.Ready };
				var enumRows = await db.QueryAsync("SELECT Id FROM @tvp;", new { tvp = enumList.AsTVP(intTvpName) });
				CollectionAssert.AreEqual(new[] { 0, 42 }, enumRows.Select(r => (int)r["Id"]).ToArray());

				// 4. object[] with leading nulls
				var objArr = new object[] { null, 7, 8 };
				var objRows = await db.QueryAsync("SELECT Id FROM @tvp;", new { tvp = objArr.AsTVP(intTvpName) });
				CollectionAssert.AreEqual(new int?[] { null, 7, 8 }, objRows.Select(r => (int?)r["Id"]).ToArray());
			}
			finally
			{
				await db.QueryAsync($"DROP TYPE IF EXISTS {intTvpName};");
			}
		}

		[TestMethod]
		public async Task ObjectTypedParam_WorksInQuery_QueryInfo_AndQueryBatch()
		{
			// Regression: passing an object-typed variable holding an anonymous/POCO type
			object param = new { a = 10, b = 32 };

			var r1 = await db.QueryAsync("SELECT [Sum] = @a + @b;", param);
			Assert.AreEqual(42, (int)r1[0]["Sum"]);

			var qi = QueryInfo.Create("SELECT [Sum] = @a + @b;", param);
			var r2 = await db.QueryAsync(qi);
			Assert.AreEqual(42, (int)r2[0]["Sum"]);

			var batch = QueryBatch.Create();
			batch.AddQuery("DECLARE @t TABLE (v int); INSERT @t VALUES (@a), (@b);", param);
			Assert.AreEqual(2, await db.CommitQueryBatchAsync(batch));
		}

		[TestMethod]
		public async Task TypedNullSentinels_PreserveSqlType()
		{
			const string sql = @"
		SELECT [b] = @b, [d] = @d, [c] = @c INTO #nullTypes;
		SELECT
			c.name AS [ColumnName],
			t.name AS [TypeName],
			c.max_length AS [MaxLength]
		FROM tempdb.sys.columns c
		JOIN tempdb.sys.types t ON c.user_type_id = t.user_type_id
		WHERE c.object_id = OBJECT_ID('tempdb..#nullTypes');";

			var rows = await db.QueryAsync(
				sql,
				new { b = typeof(byte[]), d = typeof(DateOnly), c = typeof(char) });

			var byName = rows.ToDictionary(
				r => (string)r["ColumnName"],
				r => (TypeName: (string)r["TypeName"], MaxLength: (short)r["MaxLength"]),
				StringComparer.Ordinal);

			Assert.AreEqual(("varbinary", (short)-1), byName["b"]);
			Assert.AreEqual(("date", (short)3), byName["d"]);
			Assert.AreEqual(("nchar", (short)2), byName["c"]);
		}

		[TestMethod]
		public async Task CallerIdentity_PropagatesContextInfo_AndResetsAfterQuery()
		{
			var userId = Guid.NewGuid();
			var customDb = DbContext.Create(TestHelper.ConnectionString);
			customDb.CallerIdentityDelegate = () => new CallerIdentity(userId);

			var rows = await customDb.QueryAsync("SELECT [CI] = CONTEXT_INFO();");
			var ci = (byte[])rows[0]["CI"];
			Assert.IsNotNull(ci);
			Assert.IsGreaterThanOrEqualTo(16, ci.Length);

			var extractedGuid = new Guid(ci.AsSpan(0, 16));
			Assert.AreEqual(userId, extractedGuid);

			string traceText = Encoding.ASCII.GetString(ci, 16, ci.Length - 16).TrimEnd('\0');
			Assert.IsTrue(traceText.Contains(nameof(CallerIdentity_PropagatesContextInfo_AndResetsAfterQuery), StringComparison.Ordinal),
				$"Expected method name in CONTEXT_INFO trace, got: '{traceText}'");

			// Verify Anonymous resets cleanly
			customDb.CallerIdentityDelegate = CallerIdentity.AnonymousDelegate;
			Assert.AreSame(CallerIdentity.AnonymousDelegate, customDb.CallerIdentityDelegate);
			Assert.ThrowsExactly<ArgumentNullException>(() => customDb.CallerIdentityDelegate = null);
		}

		#region SQL Server 2025 (ver17) Native JSON & Vector Tests
		class Sql2025JsonRow
		{
			public int Id { get; set; }
			public SqlJson AsSqlJson { get; set; }
			public JsonDocument AsJsonDoc { get; set; }
			public byte[] AsUtf8Bytes { get; set; }
			public string AsString { get; set; }
			public SqlJson NullJson { get; set; }
		}

		[TestMethod]
		public async Task SqlServer2025_NativeJson_RoundTrip()
		{
			if (await TestHelper.GetSqlServerMajorVersionAsync() < 17)
			{
				Assert.Inconclusive("Native JSON data type requires SQL Server 2025 (major version 17+).");
			}

			const string payload = """{"name":"TinyORM","version":3,"fast":true}""";
			using var jsonDoc = JsonDocument.Parse(payload);

			using var ts = DbContext.CreateTransactionScope();
			await db.QueryAsync("CREATE TABLE #j (Id int NOT NULL, Doc json NULL);", sqlTextOnly: true);

			// Insert via .JSON(), SqlJson, JsonDocument, and null
			await db.QueryAsync("INSERT #j VALUES (1, @d);", new { d = payload.JSON() });
			await db.QueryAsync("INSERT #j VALUES (2, @d);", new { d = jsonDoc });
			await db.QueryAsync("INSERT #j VALUES (3, @d);", new { d = (SqlJson)null });

			const string selectSql = @"
				SELECT
					Id,
					[AsSqlJson] = Doc,
					[AsJsonDoc] = Doc,
					[AsUtf8Bytes] = Doc,
					[AsString] = Doc,
					[NullJson] = CAST(NULL AS json)
				FROM #j ORDER BY Id;";

			var rows = await db.QueryAsync<Sql2025JsonRow>(selectSql);
			Assert.HasCount(3, rows);

			try
			{
				Assert.AreEqual(1, rows[0].Id);
				Assert.IsFalse(rows[0].AsSqlJson.IsNull);
				Assert.AreEqual("TinyORM", rows[0].AsJsonDoc.RootElement.GetProperty("name").GetString());
				Assert.AreEqual(3, JsonDocument.Parse(rows[0].AsUtf8Bytes).RootElement.GetProperty("version").GetInt32());
				Assert.IsTrue(rows[0].AsString.Contains("TinyORM", StringComparison.Ordinal));
				Assert.IsNull(rows[0].NullJson);

				Assert.AreEqual(2, rows[1].Id);
				Assert.IsTrue(rows[1].AsJsonDoc.RootElement.GetProperty("fast").GetBoolean());

				Assert.AreEqual(3, rows[2].Id);
				Assert.IsNull(rows[2].AsSqlJson);
				Assert.IsNull(rows[2].AsJsonDoc);
				Assert.IsNull(rows[2].AsUtf8Bytes);
				Assert.IsNull(rows[2].AsString);
			}
			finally
			{
				foreach (var r in rows) r.AsJsonDoc?.Dispose();
			}

			ts.Complete();
		}

		class Sql2025VectorRow
		{
			public int Id { get; set; }
			public SqlVector<float> Embedding { get; set; }
			public SqlVector<float>? NullableEmbedding { get; set; }
		}

		[TestMethod]
		public async Task SqlServer2025_NativeVectorFloat32_RoundTrip()
		{
			if (await TestHelper.GetSqlServerMajorVersionAsync() < 17)
			{
				Assert.Inconclusive("Native VECTOR data type requires SQL Server 2025 (major version 17+).");
			}

			var v1 = new SqlVector<float>(new float[] { 1.0f, 2.5f, -3.25f });
			var vNull = SqlVector<float>.CreateNull(3);

			using var ts = DbContext.CreateTransactionScope();
			await db.QueryAsync("CREATE TABLE #v (Id int NOT NULL, Embedding vector(3) NULL);", sqlTextOnly: true);

			await db.QueryAsync("INSERT #v VALUES (1, @e);", new { e = v1 });
			await db.QueryAsync("INSERT #v VALUES (2, @e);", new { e = vNull });

			var rows = await db.QueryAsync<Sql2025VectorRow>(
				"SELECT Id, Embedding, [NullableEmbedding] = Embedding FROM #v ORDER BY Id;");

			Assert.HasCount(2, rows);
			Assert.IsFalse(rows[0].Embedding.IsNull);
			CollectionAssert.AreEqual(new float[] { 1.0f, 2.5f, -3.25f }, rows[0].Embedding.Memory.ToArray());
			Assert.IsTrue(rows[0].NullableEmbedding.HasValue);
			CollectionAssert.AreEqual(new float[] { 1.0f, 2.5f, -3.25f }, rows[0].NullableEmbedding.Value.Memory.ToArray());

			Assert.IsNull(rows[1].NullableEmbedding);
			Assert.IsTrue(rows[1].Embedding.IsNull);

			// Verify server-side VECTOR_DISTANCE works with TinyORM vector parameter
			var distRow = (await db.QueryAsync(
				"SELECT [Dist] = VECTOR_DISTANCE('euclidean', Embedding, @q) FROM #v WHERE Id = 1;",
				new { q = v1 })).Single();
			Assert.AreEqual(0.0, (double)distRow["Dist"], 1e-6);

			ts.Complete();
		}

		class Sql2025VectorHalfRow
		{
			public int Id { get; set; }
			public SqlVector<Half>? Embedding { get; set; }
		}

		[TestMethod]
		public async Task SqlServer2025_NativeVectorFloat16_RoundTrip()
		{
			if (await TestHelper.GetSqlServerMajorVersionAsync() < 17)
			{
				Assert.Inconclusive("Native VECTOR(n, float16) requires SQL Server 2025 (major version 17+).");
			}

			var previewRows = await db.QueryAsync(
				"SELECT CAST(value AS int) AS [Enabled] FROM sys.database_scoped_configurations WHERE name = N'PREVIEW_FEATURES';");
			if (previewRows.Count == 0 || (int)previewRows[0]["Enabled"] != 1)
			{
				Assert.Inconclusive("Enable PREVIEW_FEATURES on the test database (`ALTER DATABASE SCOPED CONFIGURATION SET PREVIEW_FEATURES = ON;`) to test vector(n, float16).");
			}

			var vHalf = new SqlVector<Half>(new Half[] { (Half)1.0f, (Half)0.5f, (Half)(-2.0f) });

			const string sql = @"
		DECLARE @vh TABLE (Id int NOT NULL, Embedding vector(3, float16) NULL);
		INSERT @vh VALUES (1, @e), (2, NULL);
		SELECT Id, Embedding FROM @vh ORDER BY Id;";

			var rows = await db.QueryAsync<Sql2025VectorHalfRow>(sql, new { e = vHalf });

			Assert.HasCount(2, rows);
			Assert.IsTrue(rows[0].Embedding.HasValue);
			CollectionAssert.AreEqual(new Half[] { (Half)1.0f, (Half)0.5f, (Half)(-2.0f) }, rows[0].Embedding.Value.Memory.ToArray());
			Assert.IsNull(rows[1].Embedding);
		}
		#endregion
	}// class ParameterAndTypeTests
}//ns