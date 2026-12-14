using System;

using org.apache.calcite.runtime;

namespace Apache.Calcite.Extensions.Runtime
{

    /// <summary>
    /// A row an uncollect produces: a <c>FlatLists.ComparableList</c> whose fields are read without being cast.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Works around an Apache Calcite defect, CALCITE-8026, rather than porting Calcite.
    /// <c>SqlFunctions.flatUncollectRows</c> builds each output row with <c>FlatLists.of(List)</c>, which above six
    /// fields is a <c>FlatLists.ComparableListImpl</c>, and that class's <c>get</c> casts every field to
    /// <c>Comparable</c>.
    /// A pass-through field holding a collection is not one, so reading it throws: a stacked uncollect reading
    /// its collection field (<c>flatUncollectRows</c>, <c>inputRow.get(collectionIndex)</c>), and any node
    /// above reading the field. <c>EnumerableConvention</c> fails the same way once
    /// <c>CoreRules.CORRELATE_UNCOLLECT_MERGE</c> has merged two <c>UNNEST</c>s into stacked pass-through
    /// uncollects, which <c>TopDownGeneralDecorrelator</c> does on its own.
    /// </para>
    /// <para>
    /// The fields are held as they are and handed out as they are. Ordering is
    /// <c>FlatLists.ComparableListImpl.compareTo</c>'s: field by field, a null first, and a shorter list first
    /// when one is a prefix of the other; it casts only when it compares, as Calcite's does.
    /// </para>
    /// </remarks>
    /// <param name="fields">The row's fields, which the row owns.</param>
    sealed class UncollectRow(object?[] fields) : java.util.AbstractList, FlatLists.ComparableList
    {

        readonly object?[] fields = fields ?? throw new ArgumentNullException(nameof(fields));

        /// <inheritdoc />
        public override object? get(int index)
        {
            if (index < 0 || index >= fields.Length)
                throw new java.lang.IndexOutOfBoundsException($"Index: {index}, Size: {fields.Length}");

            return fields[index];
        }

        /// <inheritdoc />
        public override int size() => fields.Length;

        /// <inheritdoc />
        public override object[] toArray() => (object[])fields.Clone();

        /// <summary>
        /// Orders this row against another list, as <c>FlatLists.ComparableListImpl</c> does.
        /// </summary>
        /// <param name="other">The list to compare with.</param>
        /// <returns>A negative number, zero or a positive number as this row orders before, equal to or after
        /// <paramref name="other"/>.</returns>
        public int compareTo(object? other)
        {
            var list = (java.util.List)other!;
            var size = Math.Min(fields.Length, list.size());

            for (var i = 0; i < size; i++)
            {
                var a = fields[i];
                var b = list.get(i);

                if (ReferenceEquals(a, b))
                    continue;
                if (a is null)
                    return -1;
                if (b is null)
                    return 1;

                // IKVM maps java.lang.Comparable onto IComparable, so this is the field's own compareTo
                var c = ((IComparable)a).CompareTo(b);
                if (c != 0)
                    return c;
            }

            return fields.Length - list.size();
        }

        /// <inheritdoc />
        public int CompareTo(object? other) => compareTo(other);

        /// <summary>
        /// Re-wraps the rows of an uncollect's function as <see cref="UncollectRow"/>s.
        /// </summary>
        /// <param name="function">The function <c>SqlFunctions.flatUncollect</c> returned, mapping an input row to
        /// a linq4j <c>Enumerable</c> of its output rows.</param>
        /// <returns>A function mapping an input row to the same rows, each one an <see cref="UncollectRow"/>; a row
        /// that is not a list, which a one-field output yields, is handed on as it is.</returns>
        public static org.apache.calcite.linq4j.function.Function1 Rewrap(org.apache.calcite.linq4j.function.Function1 function)
        {
            ArgumentNullException.ThrowIfNull(function);

            return new Linq4j.Function.DelegateFunction1<object?, object?>(row =>
                ((org.apache.calcite.linq4j.Enumerable)function.apply(row)).select(
                    new Linq4j.Function.DelegateFunction1<object?, object?>(r => r is java.util.List list ? new UncollectRow(list.toArray()) : r)));
        }

    }

}
