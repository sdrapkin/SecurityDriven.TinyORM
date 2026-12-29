using System;
using System.IO;
using System.Threading.Tasks;
using Microsoft.Extensions.Configuration;

namespace SecurityDriven.TinyORM.Tests
{
	internal static class TestHelper
	{
		public static readonly string ConnectionString;
		public static readonly string MarsConnectionString;
		public static readonly DbContext Db;
		public static readonly DbContext MarsDb;

		static int s_sqlMajorVersion = -1;

		static TestHelper()
		{
			var currentDirectory = Directory.GetCurrentDirectory();
			ConnectionString = new ConfigurationBuilder()
				.AddXmlFile(Path.Combine(currentDirectory, "App.config"))
				.Build()
				.GetConnectionString("add:Test:connectionString");

			if (string.IsNullOrWhiteSpace(ConnectionString))
			{
				throw new InvalidOperationException("Connection string 'Test' was not found in App.config.");
			}

			MarsConnectionString = ConnectionString + ";MultipleActiveResultSets=True";
			Db = DbContext.Create(ConnectionString);
			MarsDb = DbContext.Create(MarsConnectionString);
		}//cctor

		public static async Task<int> GetSqlServerMajorVersionAsync()
		{
			if (s_sqlMajorVersion > 0) return s_sqlMajorVersion;

			var rows = await Db.QueryAsync("SELECT CAST(SERVERPROPERTY('ProductMajorVersion') AS int) AS [MajorVersion];").ConfigureAwait(false);
			s_sqlMajorVersion = (int)rows[0]["MajorVersion"];
			return s_sqlMajorVersion;
		}// GetSqlServerMajorVersionAsync()
	}// class TestHelper
}//ns