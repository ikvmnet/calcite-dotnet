using org.apache.calcite.rel.type;
using org.apache.calcite.sql;
using org.apache.calcite.sql.dialect;
using org.apache.calcite.sql.fun;
using org.apache.calcite.sql.parser;
using org.apache.calcite.sql.type;
using org.apache.calcite.sql.util;

namespace Apache.Calcite.Adapter.AdoNet.Metadata
{

    /// <summary>
    /// Rewrites a statement for a server that keeps conditions and values apart, as SQL Server does.
    /// </summary>
    /// <remarks>
    /// <para>
    /// To Calcite a <c>BOOLEAN</c> column is a condition and a comparison is a value. T-SQL has no boolean type an
    /// expression can have: a <c>bit</c> is a number, refused where a condition is expected, and a condition is refused
    /// where a value is. Whether a node is one or the other depends on where it stands, which its unparsing cannot see.
    /// </para>
    /// <para>
    /// So a value standing where a condition is expected is compared with 1, and a condition standing where a value is
    /// expected becomes a <c>CASE</c> cast to the dialect's type for <c>BOOLEAN</c>. Both keep an unknown unknown.
    /// <see cref="visit(SqlCall)"/> and its siblings rewrite a node standing as a value, and <see cref="Condition"/> one
    /// standing as a condition.
    /// </para>
    /// </remarks>
    sealed class SqlServerBooleanShuttle : SqlShuttle
    {

        /// <summary>
        /// Rewrites a statement if it is written in SQL Server's dialect.
        /// </summary>
        /// <param name="statement">The statement Calcite generated.</param>
        /// <param name="dialect">The dialect it is written in.</param>
        /// <param name="typeFactory">The type factory the cast's type is made by.</param>
        /// <returns>The statement to write; <paramref name="statement"/> itself in any other dialect.</returns>
        public static SqlNode Rewrite(SqlNode statement, SqlDialect dialect, RelDataTypeFactory typeFactory)
        {
            return dialect is MssqlSqlDialect
                ? (SqlNode)statement.accept(new SqlServerBooleanShuttle(dialect.getCastSpec(typeFactory.createSqlType(SqlTypeName.BOOLEAN))))
                : statement;
        }

        readonly SqlNode _type;

        /// <summary>
        /// Initializes a new instance.
        /// </summary>
        /// <param name="type">The type a condition's value is cast to.</param>
        SqlServerBooleanShuttle(SqlNode type)
        {
            _type = type;
        }

        /// <summary>
        /// Returns the literal 1 or 0, which is how a <c>bit</c>'s value is written.
        /// </summary>
        static SqlNode Bit(bool value)
        {
            return SqlLiteral.createExactNumeric(value ? "1" : "0", SqlParserPos.ZERO);
        }

        /// <summary>
        /// Returns whether T-SQL takes a node as a condition, and so refuses it as a value.
        /// </summary>
        static bool IsCondition(SqlNode node)
        {
            switch (node.getKind().name())
            {
                case nameof(SqlKind.AND):
                case nameof(SqlKind.OR):
                case nameof(SqlKind.NOT):
                case nameof(SqlKind.EQUALS):
                case nameof(SqlKind.NOT_EQUALS):
                case nameof(SqlKind.LESS_THAN):
                case nameof(SqlKind.LESS_THAN_OR_EQUAL):
                case nameof(SqlKind.GREATER_THAN):
                case nameof(SqlKind.GREATER_THAN_OR_EQUAL):
                case nameof(SqlKind.IS_DISTINCT_FROM):
                case nameof(SqlKind.IS_NOT_DISTINCT_FROM):
                case nameof(SqlKind.IS_NULL):
                case nameof(SqlKind.IS_NOT_NULL):
                case nameof(SqlKind.IS_TRUE):
                case nameof(SqlKind.IS_NOT_TRUE):
                case nameof(SqlKind.IS_FALSE):
                case nameof(SqlKind.IS_NOT_FALSE):
                case nameof(SqlKind.LIKE):
                case nameof(SqlKind.BETWEEN):
                case nameof(SqlKind.IN):
                case nameof(SqlKind.NOT_IN):
                case nameof(SqlKind.SOME):
                case nameof(SqlKind.ALL):
                case nameof(SqlKind.EXISTS):
                    return true;
                default:
                    return false;
            }
        }

        /// <summary>
        /// Rewrites a node standing where a condition is expected.
        /// </summary>
        /// <param name="node">The node, or <see langword="null"/> where the clause is absent.</param>
        /// <returns>The condition.</returns>
        /// <remarks>
        /// T-SQL has no <c>IS TRUE</c> or <c>IS FALSE</c>, so each is a comparison of a <c>CASE</c> that takes an
        /// unknown for the other answer.
        /// </remarks>
        SqlNode? Condition(SqlNode? node)
        {
            // the dialect writes TRUE or FALSE here as a condition of its own, (1 = 1), but NULL as a bare value
            if (node is null || (node is SqlLiteral literal && literal.getValue() is not null))
                return node;

            if (IsCondition(node) == false)
                return SqlStdOperatorTable.EQUALS.createCall(SqlParserPos.ZERO, (SqlNode)node.accept(this), Bit(true));

            var call = (SqlCall)node;
            switch (call.getKind().name())
            {
                case nameof(SqlKind.AND):
                case nameof(SqlKind.OR):
                case nameof(SqlKind.NOT):
                    var operands = new java.util.ArrayList();
                    for (int i = 0; i < call.operandCount(); i++)
                        operands.add(Condition(call.operand(i)));

                    return call.getOperator().createCall(call.getParserPosition(), operands);
                case nameof(SqlKind.IS_TRUE):
                    return Is(Condition(call.operand(0))!, true);
                case nameof(SqlKind.IS_NOT_TRUE):
                    return Is(Condition(call.operand(0))!, false);
                case nameof(SqlKind.IS_FALSE):
                    return Is(Not(Condition(call.operand(0))!), true);
                case nameof(SqlKind.IS_NOT_FALSE):
                    return Is(Not(Condition(call.operand(0))!), false);
                default:
                    return (SqlNode)base.visit(call);
            }
        }

        /// <summary>
        /// Returns the condition that another condition holds, or that it does not, an unknown not holding.
        /// </summary>
        static SqlNode Is(SqlNode condition, bool holds)
        {
            var value = new SqlCase(SqlParserPos.ZERO, null, SqlNodeList.of(condition), SqlNodeList.of(Bit(true)), Bit(false));
            return SqlStdOperatorTable.EQUALS.createCall(SqlParserPos.ZERO, value, Bit(holds));
        }

        /// <summary>
        /// Returns the negation of a condition.
        /// </summary>
        static SqlNode Not(SqlNode condition)
        {
            return SqlStdOperatorTable.NOT.createCall(SqlParserPos.ZERO, condition);
        }

        /// <inheritdoc />
        public override SqlNode visit(SqlLiteral literal)
        {
            if (literal.getTypeName()?.name() != nameof(SqlTypeName.BOOLEAN))
                return (SqlNode)base.visit(literal);

            // UNKNOWN is a BOOLEAN literal with no value, which the dialect writes as nothing at all
            return literal.getValue() is java.lang.Boolean value
                ? Bit(value.booleanValue())
                : SqlLiteral.createNull(literal.getParserPosition());
        }

        /// <summary>
        /// Rewrites the partition and order keys of a window, which are values.
        /// </summary>
        /// <param name="window">The window.</param>
        /// <returns>The window to write.</returns>
        /// <remarks>
        /// The other operands stay as they are: whether the frame is in rows and whether it may be partial are held as
        /// <c>BOOLEAN</c> literals that <see cref="SqlWindow"/> reads back, not values the statement writes.
        /// </remarks>
        SqlNode Window(SqlWindow window)
        {
            var operands = window.getOperandList().toArray(new SqlNode[0]);
            var copy = System.Array.ConvertAll(operands, o => (SqlNode)o);
            copy[2] = (SqlNode)copy[2].accept(this);
            copy[3] = (SqlNode)copy[3].accept(this);
            return window.getOperator().createCall(null, window.getParserPosition(), copy);
        }

        /// <inheritdoc />
        public override SqlNode visit(SqlCall call)
        {
            if (call is SqlSelect select)
            {
                // read before the copy, which may be the select itself
                var where = Condition(select.getWhere());
                var having = Condition(select.getHaving());

                var copy = (SqlSelect)base.visit(select);
                copy.setWhere(where);
                copy.setHaving(having);
                return copy;
            }

            if (call is SqlWindow window)
                return Window(window);

            if (call is SqlJoin join)
            {
                return new SqlJoin(
                    join.getParserPosition(),
                    (SqlNode)join.getLeft().accept(this),
                    join.isNaturalNode(),
                    join.getJoinTypeNode(),
                    (SqlNode)join.getRight().accept(this),
                    join.getConditionTypeNode(),
                    join.getConditionType().name() == nameof(JoinConditionType.ON) ? Condition(join.getCondition()) : join.getCondition());
            }

            if (call is SqlCase cases)
            {
                // CASE x WHEN y compares values; CASE WHEN c tests conditions
                var whens = new SqlNodeList(SqlParserPos.ZERO);
                for (int i = 0; i < cases.getWhenOperands().size(); i++)
                {
                    var when = cases.getWhenOperands().get(i);
                    whens.add(cases.getValueOperand() is null ? Condition(when) : (SqlNode)when.accept(this));
                }

                return new SqlCase(
                    cases.getParserPosition(),
                    (SqlNode?)cases.getValueOperand()?.accept(this),
                    whens,
                    (SqlNodeList)cases.getThenOperands().accept(this),
                    (SqlNode?)cases.getElseOperand()?.accept(this));
            }

            if (IsCondition(call))
            {
                var condition = Condition(call)!;
                var value = new SqlCase(
                    SqlParserPos.ZERO,
                    null,
                    SqlNodeList.of(condition, Not(condition)),
                    SqlNodeList.of(Bit(true), Bit(false)),
                    SqlLiteral.createNull(SqlParserPos.ZERO));

                return SqlStdOperatorTable.CAST.createCall(SqlParserPos.ZERO, value, _type);
            }

            return (SqlNode)base.visit(call);
        }

    }

}
