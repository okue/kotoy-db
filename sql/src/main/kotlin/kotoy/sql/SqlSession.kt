package kotoy.sql

import kotoy.sql.calcite.KeyValueDml
import kotoy.sql.calcite.KeyValueTable

import kotoy.storage.TableRecords
import kotoy.storage.WritableTableRecords
import kotoy.storage.KeyValueReader
import kotoy.storage.KeyValueStore
import org.apache.calcite.jdbc.CalciteConnection
import java.sql.DriverManager
import java.sql.PreparedStatement

data class QueryResult(val columns: List<String>, val rows: List<List<Any?>>)

data class SqlColumn(val name: String, val type: String)
data class SqlTable(val name: String, val columns: List<SqlColumn>)

class SqlSession(private val store: KeyValueReader) : AutoCloseable {
    private val dml = (store as? KeyValueStore)?.let(::KeyValueDml)
    private val jdbc = lazy {
        val conn = DriverManager.getConnection("jdbc:calcite:")
        conn.unwrap(CalciteConnection::class.java).rootSchema.add("KV", KeyValueTable(store))
        conn
    }

    private var lastQuery: Pair<String, PreparedStatement>? = null

    private var registered = emptyMap<String, String>()

    private fun refreshSchema() {
        val records = store as? TableRecords ?: return
        val current = records.tableRecords("schema/")
        if (current == registered) return
        val schema = jdbc.value.unwrap(CalciteConnection::class.java).rootSchema
        lastQuery?.second?.close()
        lastQuery = null
        for (key in registered.keys - current.keys) schema.removeTable(key.removePrefix("schema/"))
        for ((key, body) in current) {
            if (registered[key] == body) continue
            val name = key.removePrefix("schema/")
            schema.add(name, CatalogTable(records, TableDefinition.parse(name, body)))
        }
        registered = current
    }

    fun tables(): List<SqlTable> = store.consistentRead {
        refreshSchema()
        val connection = jdbc.value.unwrap(CalciteConnection::class.java)
        val schema = connection.rootSchema
        schema.tableNames.sorted().map { name ->
            val fields = requireNotNull(schema.getTable(name)).getRowType(connection.typeFactory).fieldList
            SqlTable(name, fields.map { SqlColumn(it.name, it.type.sqlTypeName.name) })
        }
    }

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
        return store.consistentRead { execute(sql, bindings) }
    }

    private fun execute(sql: String, bindings: List<Any?>): QueryResult {
        if (store is WritableTableRecords) {
            val record = TableWrites.plan(store, sql, bindings)
            if (record != null) {
                store.insertTableRecord(record)
                return QueryResult(listOf("ROWCOUNT"), listOf(listOf(if (record.key.startsWith("schema/")) 0 else 1)))
            }
        }
        val count = dml?.execute(sql, bindings)
        if (count != null) return QueryResult(listOf("ROWCOUNT"), listOf(listOf(count)))
        refreshSchema()
        val stmt = prepare(sql)
        require(bindings.size == stmt.parameterMetaData.parameterCount) { "SQL parameter count mismatch" }
        try {
            bindings.forEachIndexed { index, value -> stmt.setObject(index + 1, value) }
            return stmt.executeQuery().use { rs ->
                val meta = rs.metaData
                val indices = 1..meta.columnCount
                val columns = indices.map { meta.getColumnLabel(it) }
                val rows = buildList { while (rs.next()) add(indices.map { rs.getObject(it) }) }
                QueryResult(columns, rows)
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
