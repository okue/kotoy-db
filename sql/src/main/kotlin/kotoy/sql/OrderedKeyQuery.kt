package kotoy.sql

import kotoy.storage.KeyValueReader

// Fixed projection and bound string parameters only. Calcite handles other SQL.
private const val bounds = """(?:K\s+BETWEEN\s+\?\s+AND\s+\?|K\s*>=\s*\?\s+AND\s+K\s*<=\s*\?)"""
private val orderedKeys = Regex(
    """(?i)\s*SELECT\s+K\s*,\s*V\s+FROM\s+KV""" +
        """(?:\s+WHERE\s+(?<bounds>$bounds)(?:\s+AND\s+(?<value>V\s*=\s*\?))?)?""" +
        """\s+ORDER\s+BY\s+K(?:\s+(?<direction>ASC|DESC))?\s+LIMIT\s+(?<limit>[0-9]+)\s*"""
)

internal fun orderedKeyQuery(store: KeyValueReader, sql: String, bindings: List<Any?>): QueryResult? {
    val groups = orderedKeys.matchEntire(sql)?.groups ?: return null
    val limit = groups["limit"]?.value?.toIntOrNull() ?: return null
    val count = when {
        groups["value"] != null -> 3
        groups["bounds"] != null -> 2
        else -> 0
    }
    if (bindings.size != count || bindings.any { it !is String }) return null
    val descending = groups["direction"]?.value.equals("DESC", ignoreCase = true)
    val entries = store.orderedScan(
        bindings.getOrNull(0) as String?, bindings.getOrNull(1) as String?,
        descending, limit, bindings.getOrNull(2) as String?
    )
    return QueryResult(listOf("K", "V"), entries.map { (k, v) -> listOf(k, v) })
}
