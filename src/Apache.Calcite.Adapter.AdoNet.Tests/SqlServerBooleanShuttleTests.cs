using Apache.Calcite.Adapter.AdoNet.Metadata;

using org.apache.calcite.rel.type;
using org.apache.calcite.sql;
using org.apache.calcite.sql.parser;
using org.apache.calcite.sql.pretty;
using org.apache.calcite.sql.type;

using Xunit;

namespace Apache.Calcite.Adapter.AdoNet.Tests
{

    /// <summary>
    /// Tests what <see cref="SqlServerBooleanShuttle"/> writes, without a server. <see cref="SqlServerBooleanTests"/>
    /// runs the same rewrite against one.
    /// </summary>
    public class SqlServerBooleanShuttleTests
    {

        static readonly RelDataTypeFactory Types = new SqlTypeFactoryImpl(RelDataTypeSystem.DEFAULT);

        /// <summary>
        /// Parses a statement and writes it as the adapter does for a product.
        /// </summary>
        static string Write(string productName, string sql)
        {
            var dialect = AdoSqlDialects.For(productName, "15.0");
            var statement = SqlParser.create(sql).parseQuery();
            var writer = new SqlPrettyWriter(SqlPrettyWriter.config().withDialect(dialect));
            SqlServerBooleanShuttle.Rewrite(statement, dialect, Types).unparse(writer, 0, 0);
            return writer.toString().ReplaceLineEndings(" ");
        }

        /// <summary>
        /// A column standing as a condition is compared with 1.
        /// </summary>
        [Theory]
        [InlineData("A", "[A] = 1")]
        [InlineData("NOT A", "NOT [A] = 1")]
        [InlineData("A AND ID > 1", "[A] = 1 AND [ID] > 1")]
        [InlineData("A = B", "[A] = [B]")]
        [InlineData("A IS NULL", "[A] IS NULL")]
        [InlineData("A IS NOT TRUE", "CASE WHEN [A] = 1 THEN 1 ELSE 0 END = 0")]
        [InlineData("ID > 3 AND NULL", "[ID] > 3 AND NULL = 1")]
        [InlineData("ID > 3 AND UNKNOWN", "[ID] > 3 AND NULL = 1")]
        public void AColumnStandingAsAConditionIsCompared(string condition, string expected)
        {
            Assert.EndsWith("WHERE " + expected, Write("Microsoft SQL Server", $"SELECT ID FROM FLAGS WHERE {condition}"));
        }

        /// <summary>
        /// A condition standing as a value becomes a <c>CASE</c> that is null where the condition is unknown.
        /// </summary>
        [Fact]
        public void AConditionStandingAsAValueBecomesACase()
        {
            Assert.EndsWith(
                "WHERE CAST(CASE WHEN [ID] > 3 THEN 1 WHEN NOT [ID] > 3 THEN 0 ELSE NULL END AS BIT) = [A]",
                Write("Microsoft SQL Server", "SELECT ID FROM FLAGS WHERE (ID > 3) = A"));
        }

        /// <summary>
        /// A window keeps its frame, and a condition among its keys becomes a value.
        /// </summary>
        /// <param name="window">The window.</param>
        /// <param name="expected">The window written.</param>
        [Theory]
        [InlineData("ORDER BY ID ROWS BETWEEN 1 PRECEDING AND CURRENT ROW", "ORDER BY [ID] ROWS BETWEEN 1 PRECEDING AND CURRENT ROW")]
        [InlineData("ORDER BY ID RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", "ORDER BY [ID] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW")]
        [InlineData("PARTITION BY ID > 3", "PARTITION BY CAST(CASE WHEN [ID] > 3 THEN 1 WHEN NOT [ID] > 3 THEN 0 ELSE NULL END AS BIT)")]
        public void AWindowKeepsItsFrame(string window, string expected)
        {
            Assert.Contains("OVER (" + expected + ")", Write("Microsoft SQL Server", $"SELECT SUM(ID) OVER ({window}) FROM FLAGS"));
        }

        /// <summary>
        /// A statement in another product's dialect is written as Calcite writes it.
        /// </summary>
        [Fact]
        public void AnotherDialectIsLeftAlone()
        {
            Assert.EndsWith("WHERE \"A\"", Write("PostgreSQL", "SELECT ID FROM FLAGS WHERE A"));
        }

    }

}
