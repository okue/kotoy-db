package kotoy.sql.calcite

import kotoy.storage.KeyValueStore
import org.apache.calcite.sql.*
import org.apache.calcite.sql.parser.SqlParser

/** Returns the affected row count for a write, or null for a JDBC query. */
class KeyValueDml(private val store: KeyValueStore) {
    fun execute(sql: String, params: List<Any?>): Int? {
        // Keep ordinary SELECTs on the existing single-parse JDBC path.
        if (sql.trimStart().startsWith("SELECT", ignoreCase = true)) return null
        val parser = SqlParser.create(sql)
        val statement = parser.parseStmt()

        fun text(node: SqlNode): String = when (node) {
            is SqlCharStringLiteral -> node.nlsString.value
            is SqlDynamicParam -> params.getOrNull(node.index) as? String
                ?: error("Expected a string for parameter ${node.index + 1}")
            else -> error("Expected a string literal or parameter")
        }

        fun key(condition: SqlNode?): String {
            require(condition is SqlCall && condition.kind == SqlKind.EQUALS &&
                name(condition.operandList.first()) == "K") { "Expected WHERE k = <key>" }
            return text(condition.operand(1))
        }

        if (statement !is SqlInsert && statement !is SqlUpdate && statement !is SqlDelete) return null
        require(params.size == countParameters(statement)) { "SQL parameter count mismatch" }
        return when (statement) {
            is SqlInsert -> {
                require(name(statement.targetTable) == "KV" && !statement.isUpsert) { "Expected INSERT INTO kv" }
                val columns = statement.targetColumnList?.map(::name) ?: listOf("K", "V")
                require(columns.size == 2 && columns.toSet() == setOf("K", "V")) { "Expected columns k and v" }
                val values = statement.source as? SqlCall
                val row = values?.operandList?.singleOrNull() as? SqlCall
                require(values?.kind == SqlKind.VALUES && row?.kind == SqlKind.ROW && row.operandCount() == 2) {
                    "Expected VALUES with one (key, value) row"
                }
                val fields = columns.zip(row.operandList.map(::text)).toMap()
                require(store.putIfAbsent(fields.getValue("K"), fields.getValue("V"))) { "Duplicate key" }
                1
            }
            is SqlUpdate -> {
                require(name(statement.targetTable) == "KV" && statement.alias == null &&
                    name(statement.targetColumnList.singleOrNull()) == "V") { "Expected UPDATE kv SET v = <value>" }
                val changed = store.updateIfPresent(key(statement.condition), text(statement.sourceExpressionList.single()))
                if (changed) 1 else 0
            }
            is SqlDelete -> {
                require(name(statement.targetTable) == "KV" && statement.alias == null) { "Expected DELETE FROM kv" }
                if (store.updateIfPresent(key(statement.condition), null)) 1 else 0
            }
            else -> error("Unexpected statement")
        }
    }

    private fun name(node: SqlNode?): String? = (node as? SqlIdentifier)?.takeIf { it.isSimple }?.simple

    private fun countParameters(node: SqlNode?): Int = when (node) {
        is SqlDynamicParam -> 1
        is SqlCall -> node.operandList.sumOf(::countParameters)
        is SqlNodeList -> node.sumOf(::countParameters)
        else -> 0
    }
}
