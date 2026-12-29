using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Linq;

using org.apache.calcite.jdbc;
using org.apache.calcite.runtime;

using Xunit;

namespace Apache.Calcite.Adapter.AdoNet.Tests
{

    /// <summary>
    /// Tests <c>bit</c> columns and conditions pushed down to SQL Server.
    /// </summary>
    /// <remarks>
    /// To Calcite a <c>BOOLEAN</c> column is a condition and a condition is a value. SQL Server refuses a <c>bit</c>
    /// where it expects a condition and a condition where it expects a value, and has no type named <c>BOOLEAN</c>.
    /// </remarks>
    public class SqlServerBooleanTests
    {

        const string SqlClient = "sqlclient";
        const string Odbc = "odbc";
        const string OleDb = "oledb";

        static SqlServerBooleanTests()
        {
            ikvm.runtime.Startup.addBootClassPathAssembly(typeof(AdoSchemaFactory).Assembly);
            ikvm.runtime.Startup.addBootClassPathAssembly(typeof(CalciteJdbc41Factory).Assembly);
            java.lang.Class.forName("org.apache.calcite.jdbc.Driver");
        }

        /// <summary>
        /// Initializes a new instance.
        /// </summary>
        public SqlServerBooleanTests()
        {
            if (SqlServerFixture.IsAvailable == false)
                Assert.Skip("No SQL Server LocalDB instance is reachable on this machine.");
        }

        /// <summary>
        /// Returns the fixture's database through a provider, skipping where its driver is absent.
        /// </summary>
        static DbDataSource Source(string provider)
        {
            switch (provider)
            {
                case Odbc:
                    if (SqlServerFixture.OdbcDriver is null)
                        Assert.Skip("No SQL Server ODBC driver is installed.");

                    return SqlServerFixture.Shared.OdbcDataSource;
                case OleDb:
                    if (SqlServerFixture.OleDbProvider is null)
                        Assert.Skip("No SQL Server OLE DB provider is registered.");

                    return SqlServerFixture.Shared.OleDbDataSource;
                default:
                    return SqlServerFixture.Shared.DataSource;
            }
        }

        /// <summary>
        /// Runs a query against <c>dbo.FLAGS</c>'s database.
        /// </summary>
        /// <param name="sql">The statement.</param>
        /// <param name="parameter">The value of the statement's one parameter, or <see langword="null"/> for none.</param>
        /// <param name="provider">The provider the database is reached through.</param>
        /// <returns>The first column of each row, in order, and the last statement sent to the server.</returns>
        static (string Rows, string Statement) Run(string sql, bool? parameter = null, string provider = SqlClient)
        {
            var properties = new java.util.Properties();
            properties.setProperty("lex", "JAVA");
            properties.setProperty("caseSensitive", "false");

            var generated = new GeneratedSql();
            var handle = Hook.QUERY_PLAN.addThread(generated);

            try
            {
                using var connection = java.sql.DriverManager.getConnection("jdbc:calcite:", properties);
                var root = ((CalciteConnection)connection).getRootSchema();
                root.add("ADO", AdoSchema.Create(root, "ADO", Source(provider), null, "dbo"));

                using var statement = connection.prepareStatement(sql);
                if (parameter is bool value)
                    statement.setBoolean(1, value);

                var results = statement.executeQuery();
                var rows = new List<string>();
                while (results.next())
                    rows.Add(results.getObject(1)?.ToString()?.ToLowerInvariant() ?? "null");

                return (string.Join(",", rows), generated.Statements.LastOrDefault() ?? "");
            }
            finally
            {
                handle.close();
            }
        }

        /// <summary>
        /// A condition over <c>bit</c> columns finds its rows, and the server is the one that tests it. A null flag
        /// satisfies neither a column nor its negation.
        /// </summary>
        /// <param name="condition">The condition.</param>
        /// <param name="expected">The rows it holds for.</param>
        [Theory]
        [InlineData("A", "1,3,5")]
        [InlineData("NOT A", "2,4,6")]
        [InlineData("A = TRUE", "1,3,5")]
        [InlineData("A = FALSE", "2,4,6")]
        [InlineData("A <> TRUE", "2,4,6")]
        [InlineData("B", "1,2")]
        [InlineData("NOT B", "3,4")]
        [InlineData("B IS TRUE", "1,2")]
        [InlineData("B IS NOT TRUE", "3,4,5,6")]
        [InlineData("B IS FALSE", "3,4")]
        [InlineData("B IS NOT FALSE", "1,2,5,6")]
        [InlineData("B IS NULL", "5,6")]
        [InlineData("A = B", "1,4")]
        [InlineData("A AND NOT B", "3")]
        [InlineData("A OR B", "1,2,3,5")]
        [InlineData("NOT (A AND B)", "2,3,4,6")]
        [InlineData("A AND ID > 1", "3,5")]
        [InlineData("(ID > 3) = A", "2,5")]
        [InlineData("(ID > 3) = B", "3")]
        [InlineData("(A AND B) IS NULL", "5")]
        [InlineData("CASE WHEN ID > 3 THEN A ELSE B END", "1,2,5")]
        public void AConditionOverABitHoldsForItsRows(string condition, string expected)
        {
            var (rows, statement) = Run($"SELECT ID FROM ADO.FLAGS WHERE {condition} ORDER BY ID");

            Assert.Equal(expected, rows);
            Assert.Contains("WHERE", statement);
        }

        /// <summary>
        /// A <c>bit</c> column compared with a parameter finds its rows on the server.
        /// </summary>
        [Theory]
        [InlineData("A = CAST(? AS BOOLEAN)", true, "1,3,5")]
        [InlineData("A = CAST(? AS BOOLEAN)", false, "2,4,6")]
        [InlineData("B <> CAST(? AS BOOLEAN)", true, "3,4")]
        [InlineData("CAST(? AS BOOLEAN) AND B", true, "1,2")]
        public void ABitComparedWithAParameterFindsItsRows(string condition, bool parameter, string expected)
        {
            var (rows, statement) = Run($"SELECT ID FROM ADO.FLAGS WHERE {condition} ORDER BY ID", parameter);

            Assert.Equal(expected, rows);
            Assert.Contains("WHERE", statement);
            Assert.DoesNotContain("BOOLEAN", statement);
        }

        /// <summary>
        /// A condition selected as a value reads as a boolean, and as null where it is unknown.
        /// </summary>
        [Theory]
        [InlineData("A AND B", "true,false,false,false,null,false")]
        [InlineData("ID > 3", "false,false,false,true,true,true")]
        [InlineData("B IS NULL", "false,false,false,false,true,true")]
        [InlineData("CASE WHEN B THEN 'y' ELSE 'n' END", "y,y,n,n,n,n")]
        [InlineData("CASE WHEN ID > 3 THEN TRUE ELSE A END", "true,false,true,true,true,true")]
        [InlineData("CASE WHEN ID > 3 THEN CAST(NULL AS BOOLEAN) ELSE B END", "true,true,false,null,null,null")]
        public void AConditionCanBeSelected(string expression, string expected)
        {
            Assert.Equal(expected, Run($"SELECT {expression} FROM ADO.FLAGS ORDER BY ID").Rows);
        }

        /// <summary>
        /// A <c>bit</c> column decides a join, a subquery, an ordering and a grouping.
        /// </summary>
        [Theory]
        [InlineData("SELECT X.ID FROM ADO.FLAGS X JOIN ADO.FLAGS Y ON X.ID = Y.ID AND (X.A OR Y.B) ORDER BY X.ID", "1,2,3,5")]
        [InlineData("SELECT X.ID FROM ADO.FLAGS X WHERE EXISTS (SELECT 1 FROM ADO.FLAGS Y WHERE Y.ID = X.ID AND Y.B) ORDER BY X.ID", "1,2")]
        [InlineData("SELECT ID FROM ADO.FLAGS ORDER BY A, ID", "2,4,6,1,3,5")]
        [InlineData("SELECT COUNT(*) FROM ADO.FLAGS GROUP BY A HAVING A", "3")]
        [InlineData("SELECT ID FROM ADO.FLAGS WHERE A ORDER BY ID OFFSET 1 ROWS FETCH NEXT 1 ROWS ONLY", "3")]
        public void ABitCanStandInOtherClauses(string sql, string expected)
        {
            Assert.Equal(expected, Run(sql).Rows);
        }

        /// <summary>
        /// A window function runs on the server, whatever its frame and with a flag or a condition among its keys.
        /// </summary>
        /// <param name="expression">The window function.</param>
        /// <param name="expected">Its value in each row, in order.</param>
        [Theory]
        [InlineData("SUM(ID) OVER (PARTITION BY A ORDER BY ID)", "1,2,4,6,9,12")]
        [InlineData("SUM(ID) OVER (ORDER BY ID ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)", "1,3,5,7,9,11")]
        [InlineData("COUNT(*) OVER (PARTITION BY ID > 4)", "4,4,4,4,2,2")]
        public void AWindowFunctionRunsOnTheServer(string expression, string expected)
        {
            var (rows, statement) = Run($"SELECT {expression} FROM ADO.FLAGS ORDER BY ID");

            Assert.Equal(expected, rows);
            Assert.Contains("OVER", statement);
        }

        /// <summary>
        /// The generic providers reach the same server, so they need the same statement.
        /// </summary>
        [Theory]
        [InlineData(Odbc, "A", "1,3,5")]
        [InlineData(OleDb, "A", "1,3,5")]
        [InlineData(Odbc, "(ID > 3) = B", "3")]
        [InlineData(OleDb, "(ID > 3) = B", "3")]
        public void AGenericProviderIsSentTheSame(string provider, string condition, string expected)
        {
            Assert.Equal(expected, Run($"SELECT ID FROM ADO.FLAGS WHERE {condition} ORDER BY ID", provider: provider).Rows);
        }

    }

}
