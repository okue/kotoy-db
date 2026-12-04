package kotoy.sql.calcite

import kotoy.storage.KeyValueReader
import org.apache.calcite.DataContext
import org.apache.calcite.linq4j.Enumerable
import org.apache.calcite.linq4j.Linq4j
import org.apache.calcite.plan.RelOptUtil
import org.apache.calcite.rel.type.RelDataTypeFactory
import org.apache.calcite.rex.*
import org.apache.calcite.schema.FilterableTable
import org.apache.calcite.schema.impl.AbstractTable
import org.apache.calcite.sql.SqlKind
import org.apache.calcite.sql.type.SqlTypeName

class KeyValueTable(private val store: KeyValueReader) : AbstractTable(), FilterableTable {
    override fun getRowType(factory: RelDataTypeFactory) = factory.builder()
        .add("K", SqlTypeName.VARCHAR).add("V", SqlTypeName.VARCHAR).build()

    override fun scan(root: DataContext, filters: MutableList<RexNode>): Enumerable<Array<Any?>> {
        var low: String? = null
        var high: String? = null
        val builder = RexBuilder(root.typeFactory)
        for (filter in filters.flatMap { RelOptUtil.conjunctions(RexUtil.expandSearch(builder, null, it)) }) {
            val expr = filter as? RexCall ?: continue
            if (expr.operands.size != 2) continue
            val column = expr.operands[0] as? RexInputRef ?: continue
            val operand = expr.operands[1]
            if (column.index != 0 || operand.type.sqlTypeName !in setOf(SqlTypeName.CHAR, SqlTypeName.VARCHAR)) continue
            val key = when (operand) {
                is RexLiteral -> operand.getValueAs(String::class.java)
                is RexDynamicParam -> root.get("?${operand.index}") as? String
                else -> null
            } ?: continue
            when (expr.kind) {
                SqlKind.EQUALS -> { low = maxOf(low ?: key, key); high = minOf(high ?: key, key) }
                SqlKind.GREATER_THAN, SqlKind.GREATER_THAN_OR_EQUAL -> low = maxOf(low ?: key, key)
                SqlKind.LESS_THAN, SqlKind.LESS_THAN_OR_EQUAL -> high = minOf(high ?: key, key)
                else -> Unit
            }
        }
        // The store returns an inclusive candidate range. Calcite checks all residual conditions.
        if (low != null && low == high) {
            val value = store.get(low) ?: return Linq4j.emptyEnumerable()
            return Linq4j.singletonEnumerable(arrayOf<Any?>(low, value))
        }
        return Linq4j.asEnumerable(store.scan(low, high).map { (k, v) -> arrayOf<Any?>(k, v) })
    }
}
