package kotoy.sql

import kotoy.sql.calcite.KeyValueDml
import kotoy.sql.calcite.KeyValueTable

import kotoy.storage.KeyValueReader
import kotoy.storage.KeyValueStore
import org.apache.calcite.jdbc.CalciteConnection
import java.sql.DriverManager
import java.sql.PreparedStatement

data class QueryResult(val columns: List<String>, val rows: List<List<Any?>>)

class SqlSession(private val store: KeyValueReader) : AutoCloseable {
    private val dml = (store as? KeyValueStore)?.let(::KeyValueDml)
    private val jdbc = lazy {
        val conn = DriverManager.getConnection("jdbc:calcite:")
        conn.unwrap(CalciteConnection::class.java).rootSchema.add("KV", KeyValueTable(store))
        conn
    }

    private var lastQuery: Pair<String, PreparedStatement>? = null

    private fun prepare(sql: String): PreparedStatement {
        lastQuery?.let { (previous, stmt) ->
            if (previous == sql) return stmt
            stmt.close()
            lastQuery = null
        }
        return jdbc.value.prepareStatement(sql).also { lastQuery = sql to it }
    }

    fun query(sql: String, bindings: List<Any?>): QueryResult {
        if (sql.contains("limit", ignoreCase = true)) {
            orderedKeyQuery(store, sql, bindings)?.let { return it }
        }
        val count = dml?.execute(sql, bindings)
        if (count != null) return QueryResult(listOf("ROWCOUNT"), listOf(listOf(count)))
        val stmt = prepare(sql)
        require(bindings.size == stmt.parameterMetaData.parameterCount) { "SQL parameter count mismatch" }
        try {
            bindings.forEachIndexed { index, value -> stmt.setObject(index + 1, value) }
            return store.consistentRead {
                stmt.executeQuery().use { rs ->
                    val meta = rs.metaData
                    val indices = 1..meta.columnCount
                    val columns = indices.map { meta.getColumnLabel(it) }
                    val rows = buildList { while (rs.next()) add(indices.map { rs.getObject(it) }) }
                    QueryResult(columns, rows)
                }
            }
        } catch (e: Exception) {
            lastQuery = null
            stmt.close()
            throw e
        }
    }

    override fun close() {
        try {
            lastQuery?.second?.close()
        } finally {
            lastQuery = null
            if (jdbc.isInitialized()) jdbc.value.close()
        }
    }
}
