package kotoy.partition

import com.fasterxml.jackson.databind.JsonNode
import kotoy.sql.Query
import kotoy.sql.ScanSpec
import kotoy.sql.scanSpec
import kotoy.storage.RocksReplica
import kotoy.topology.json

/** The most items one query request reads unless it says otherwise, and the most it may ask for. */
internal const val SCAN_LIMIT = 1000
private const val MAX_SCAN_LIMIT = 100_000

/** Where a query's scan stopped: the indexed path it reads through (null: the items themselves) and the last key it read there. */
internal data class ScanPosition(val index: String?, val key: String)

/**
 * A query's part of a doc_read. The member that answers runs WHERE on the items it scans and reduces the
 * matches as [spec] says, so only that answer travels back. The scan resumes after [after] and reads at
 * most [scanLimit] entries; the reply's `next` then says where to resume.
 */
internal class ItemFilter(val query: Query, val parameters: Map<String, JsonNode>, val spec: ScanSpec, val after: ScanPosition?, val scanLimit: Int)

/** The query fields of a doc_read command, or null when it carries no query. */
internal fun itemFilter(command: JsonNode): ItemFilter? {
    val text = command.get("query")?.takeUnless { it.isNull }?.textValue() ?: return null
    val query = Query.parse(text)
    val parameters = command.path("parameters").fields().asSequence().associate { it.key to it.value }
    val missing = query.parameterNames - parameters.keys
    require(missing.isEmpty()) { "No value for query parameter ${missing.first()}" }
    val after = command.get("after")?.takeUnless { it.isNull }?.let { node ->
        val key = node.get("key")
        require(key != null && key.isTextual) { "Expected after.key" }
        ScanPosition(node.get("index")?.takeUnless { it.isNull }?.textValue(), key.textValue())
    }
    val scanLimit = command.path("scan_limit").asInt(SCAN_LIMIT)
    require(scanLimit in 1..MAX_SCAN_LIMIT) { "Expected scan_limit from 1 to $MAX_SCAN_LIMIT" }
    return ItemFilter(query, parameters, query.scanSpec(parameters, command), after, scanLimit)
}

/**
 * Item reads and queries of one state of a replica, through a [RocksReplica.View]. A read takes the view
 * where it stands (at its place in the log, or at what a member has applied) and may run later on another
 * thread: applies go on meanwhile, and the read still sees that one state. Close it when done.
 */
internal class DocumentReads(private val view: RocksReplica.View, private val options: PartitionOptions) : AutoCloseable {
    val lsn: Long get() = view.record("lsn")?.toLong() ?: 0L
    val global: Long get() = view.record("global")?.toLong() ?: 0L
    /** The epoch of the history this state belongs to: after a failover, an LSN may name another write in another epoch. */
    val epoch: Long get() = view.record("epoch")?.let { json.readTree(it).path("epoch").asLong() } ?: 0L

    /**
     * A doc_read one member serves without the log. With `min_lsn` and `min_epoch` (Session consistency), a
     * member that has not reached that LSN, or is still in an earlier epoch, answers only `behind`.
     */
    fun read(command: JsonNode): Map<String, Any?> {
        val minimum = command.path("min_lsn").asLong(0)
        if (lsn < minimum || epoch < command.path("min_epoch").asLong(0)) return mapOf("behind" to lsn)
        return items(command.get("key")?.textValue(), command.get("prefix")?.textValue(), itemFilter(command))
    }

    /**
     * One item by [key], or the items under [prefix], or a query's answer over them when [filter] is set.
     * Never throws for a condition of the data: a read applied from the log must not stop the state machine.
     */
    fun items(key: String?, prefix: String?, filter: ItemFilter?): Map<String, Any?> {
        if (key != null) {
            val items = view.get(key)?.let { mapOf(key to it) } ?: emptyMap()
            return mapOf("lsn" to lsn, "global" to global, "epoch" to epoch, "items" to items)
        }
        val start = checkNotNull(prefix)
        if (filter != null) return query(start, filter)
        val items = LinkedHashMap<String, String>()
        view.visitItems(start, false, start.dropLast(1) + "\u0001") { key, value, _ ->
            if (key.startsWith(start)) items[key] = value
            true
        }
        return mapOf("lsn" to lsn, "global" to global, "epoch" to epoch, "items" to items)
    }

    /**
     * Scans [prefix] for a query, through an index or over the items, and reduces the matches as the
     * filter's spec says. The scan reads at most [ItemFilter.scanLimit] entries, so that one request stays
     * short and holds little in memory; `next` says where the following request resumes. `scanned` counts
     * the items read.
     */
    private fun query(prefix: String, filter: ItemFilter): Map<String, Any?> {
        val after = filter.after
        val index = if (after == null) bestIndex(prefix, filter) else after.index?.let {
            indexOn(prefix, filter, it) ?: return mapOf("lsn" to lsn, "global" to global, "epoch" to epoch,
                "error" to "The index on $it went away while the query was paging; run the query again from its first page")
        }
        val scan = filter.spec.begin()
        var visited = 0
        var scanned = 0
        var stoppedAt: String? = null
        // One entry visited at [position]: an item to offer when it lies under the prefix. [last] says that
        // the scan holds nothing after it, so a stop there leaves nothing to resume. False stops the scan.
        fun step(position: String, key: String, value: String?, last: Boolean): Boolean {
            visited++
            var wanted = true
            if (value != null && key.startsWith(prefix)) {
                scanned++
                wanted = scan.offer(key, json.readTree(value))
            }
            if (!wanted || visited >= filter.scanLimit) {
                if (!last) stoppedAt = position
                return false
            }
            return true
        }
        if (index == null) {
            view.visitItems(after?.key ?: prefix, after != null, prefix.dropLast(1) + "\u0001") { key, value, last -> step(key, key, value, last) }
        } else {
            for ((i, range) in index.bounds.withIndex()) {
                val (low, high) = range
                val resume = after?.key
                if (resume != null && resume > high) continue
                val (from, exclusive) = if (resume != null && resume >= low) resume to true else low to false
                var going = true
                view.visitIndex(from, exclusive, high) { entry, last ->
                    val key = IndexKeys.itemKey(entry)
                    going = step(entry, key, if (key.startsWith(prefix)) view.get(key) else null, last && i == index.bounds.lastIndex)
                    going
                }
                if (!going) break
            }
        }
        return mapOf("lsn" to lsn, "global" to global, "epoch" to epoch, "index" to index?.path, "scanned" to scanned,
            "next" to stoppedAt?.let { mapOf("index" to index?.path, "key" to it) }, "result" to scan.result())
    }

    /**
     * An index scan: the indexed [path], the index key ranges to read ([bounds], sorted and apart, so one
     * position orders the whole scan) and whether they are all equalities.
     */
    private class IndexPlan(val path: String, val bounds: List<Pair<String, String>>, val equality: Boolean)

    /** The most selective index [filter] can use under [prefix], or null when none narrows it. Equality beats a range. */
    private fun bestIndex(prefix: String, filter: ItemFilter): IndexPlan? =
        options.indexes[prefix.substringBefore('\u0000')].orEmpty().mapNotNull { indexOn(prefix, filter, it) }
            .minByOrNull { if (it.equality) 0 else 1 }

    /** The scan of the index on [path] for [filter]; null when there is no such index or the query cannot use it. */
    private fun indexOn(prefix: String, filter: ItemFilter, path: String): IndexPlan? {
        val container = prefix.substringBefore('\u0000')
        if (path !in options.indexes[container].orEmpty()) return null
        val ranges = filter.query.indexRanges(path.removePrefix("/").split("/"), filter.parameters) ?: return null
        // Equal values (IN ('a', 'a'), 1 and 1.0) give equal bounds; distinct values give ranges that never overlap.
        val bounds = ranges.mapNotNull { IndexKeys.bounds(container, path, it) }.distinct().sortedBy { it.first }
        return IndexPlan(path, bounds, ranges.all { it.low != null && it.low == it.high })
    }

    override fun close() = view.close()
}
