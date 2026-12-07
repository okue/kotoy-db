package kotoy.sql

import com.fasterxml.jackson.databind.ObjectMapper
import kotoy.storage.Mutation
import kotoy.storage.TableRecords
import org.apache.calcite.DataContext
import org.apache.calcite.linq4j.Linq4j
import org.apache.calcite.rel.type.RelDataTypeFactory
import org.apache.calcite.schema.ScannableTable
import org.apache.calcite.schema.impl.AbstractTable
import org.apache.calcite.sql.*
import org.apache.calcite.sql.parser.SqlParser
import org.apache.calcite.sql.type.SqlTypeName

private val json = ObjectMapper()
private const val identifier = "[A-Za-z][A-Za-z0-9_]*"
private val create = Regex("""CREATE\s+TABLE\s+($identifier)\s*\(([^()]*)\)""", RegexOption.IGNORE_CASE)
private val column = Regex("""($identifier)\s+(VARCHAR|INTEGER|BIGINT)(\s+PRIMARY\s+KEY)?""", RegexOption.IGNORE_CASE)

internal data class Column(val name: String, val type: SqlTypeName, val primary: Boolean)

internal class TableDefinition(val name: String, val columns: List<Column>) {
    val rowPrefix = "rows/$name/"

    fun encode() = columns.joinToString(",") { "${it.name} ${it.type.name}" + if (it.primary) " PRIMARY KEY" else "" }

    companion object {
        fun parse(name: String, body: String): TableDefinition {
            require(name !in setOf("KV", "METADATA")) { "Reserved table name: $name" }
            val columns = body.split(',').map {
                val fields = requireNotNull(column.matchEntire(it.trim())) { "Expected column name and VARCHAR, INTEGER or BIGINT" }
                Column(fields.groupValues[1].uppercase(), SqlTypeName.valueOf(fields.groupValues[2].uppercase()),
                    fields.groupValues[3].isNotEmpty())
            }
            require(columns.distinctBy { it.name }.size == columns.size) { "Duplicate column name" }
            require(columns.count { it.primary } == 1) { "Declare one column PRIMARY KEY" }
            return TableDefinition(name, columns)
        }
    }
}

internal class CatalogTable(private val records: TableRecords, private val def: TableDefinition) : AbstractTable(), ScannableTable {
    override fun getRowType(factory: RelDataTypeFactory) = factory.builder().apply {
        for (col in def.columns) add(col.name, col.type).nullable(!col.primary)
    }.build()

    override fun scan(root: DataContext) = Linq4j.asEnumerable(records.tableRecords(def.rowPrefix).values.map { encoded ->
        val row = json.readTree(encoded)
        def.columns.mapIndexed { i, col ->
            val value = row.get(i)
            when {
                value.isNull -> null
                col.type == SqlTypeName.INTEGER -> value.intValue()
                col.type == SqlTypeName.BIGINT -> value.longValue()
                else -> value.textValue()
            }
        }.toTypedArray<Any?>()
    })
}

/** A catalog write inserts exactly one record. Callers serialize planning and insertion. */
object TableWrites {
    fun plan(records: TableRecords, sql: String, params: List<Any?>): Mutation? {
        val statement = sql.trim().removeSuffix(";").trimEnd()
        if (statement.startsWith("CREATE", true)) {
            val match = requireNotNull(create.matchEntire(statement)) { "Expected CREATE TABLE name (column type PRIMARY KEY, ...)" }
            require(params.isEmpty()) { "CREATE TABLE takes no parameters" }
            val name = match.groupValues[1].uppercase()
            val definition = TableDefinition.parse(name, match.groupValues[2])
            require(records.tableRecord("schema/$name") == null) { "Table already exists: $name" }
            return Mutation("schema/$name", definition.encode())
        }
        if (!statement.startsWith("INSERT", true)) return null
        val insert = SqlParser.create(statement).parseStmt() as SqlInsert
        fun name(node: SqlNode) = (node as? SqlIdentifier)?.takeIf { it.isSimple }?.simple
            ?: throw IllegalArgumentException("Expected an unqualified name")
        val table = name(insert.targetTable)
        if (table == "KV") return null
        val definition = TableDefinition.parse(table, requireNotNull(records.tableRecord("schema/$table")) { "Unknown table: $table" })
        val names = insert.targetColumnList?.map(::name) ?: definition.columns.map { it.name }
        require(names.distinct().size == names.size && names.all { n -> definition.columns.any { it.name == n } }) { "Invalid INSERT columns" }
        val values = insert.source as? SqlCall
        val row = values?.operandList?.singleOrNull() as? SqlCall
        require(values?.kind == SqlKind.VALUES && row?.kind == SqlKind.ROW && row.operandCount() == names.size) { "Expected a single VALUES row" }
        val operands = names.zip(row.operandList).toMap()
        require(row.operandList.count { it is SqlDynamicParam } == params.size) { "SQL parameter count mismatch" }
        val fields = definition.columns.map { col ->
            val operand = operands[col.name]
            val value = when (operand) {
                null -> null
                is SqlDynamicParam -> params[operand.index]
                is SqlCharStringLiteral -> operand.nlsString.value
                is SqlNumericLiteral -> operand.bigDecimalValue()
                is SqlLiteral -> if (operand.value == null) null else throw IllegalArgumentException("Unsupported literal")
                else -> throw IllegalArgumentException("Expected literal or parameter")
            }
            when {
                value == null -> { require(!col.primary) { "Missing primary key" }; null }
                col.type == SqlTypeName.VARCHAR -> { require(value is String) { "Expected VARCHAR for ${col.name}" }; value }
                else -> {
                    require(value is Number) { "Expected integer for ${col.name}" }
                    val number = value.toString().toBigDecimal()
                    if (col.type == SqlTypeName.INTEGER) number.intValueExact() else number.longValueExact()
                }
            }
        }
        val key = definition.rowPrefix + fields[definition.columns.indexOfFirst { it.primary }]
        require(records.tableRecord(key) == null) { "Duplicate primary key" }
        return Mutation(key, json.writeValueAsString(fields))
    }
}
