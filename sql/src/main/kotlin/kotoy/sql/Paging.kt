package kotoy.sql

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.JsonNodeFactory
import com.fasterxml.jackson.databind.node.ObjectNode
import java.security.MessageDigest
import java.util.Base64
import java.util.PriorityQueue

private val mapper = ObjectMapper()

/** What a partition can work out on its own before the driver merges; it follows from how the query makes rows. */
enum class QueryShape {
    /** Rows in scan order. A partition returns its first matches, and the next page resumes where the scan stopped. */
    STREAM,
    /** ORDER BY. A partition returns its first matches in that order after the last row of the previous page. */
    ORDERED,
    /** DISTINCT. A partition returns one match per distinct row. */
    DISTINCT,
    /** Aggregates or GROUP BY. A partition returns, per group, its first match and the aggregates so far. */
    AGGREGATE,
}

/** A match and where it stands in the result: its ORDER BY values, partition and item key. A cursor has no [doc]. */
internal class Ranked(val values: List<JsonNode?>, val partition: Int, val key: String, val doc: JsonNode?)

/** One group of an aggregated query: its first match and an accumulator per aggregate. */
internal class Group(val first: JsonNode, val accumulators: List<Accumulator>) {
    fun merge(later: Group): Group {
        accumulators.zip(later.accumulators).forEach { (mine, theirs) -> mine.merge(theirs) }
        return this
    }
}

private fun Query.newGroup(first: JsonNode) = Group(first, aggregates.map { Accumulator(it.name) })

/**
 * One partition's share of a query request, read from the fields the driver adds to it:
 *
 * - `limit`: STREAM returns at most this many matches; ORDERED returns its first this many.
 * - `cursor`: ORDERED returns only matches after this position, where the previous page stopped.
 * - `partition`: the number of the partition asked, which places its matches among the others'.
 *
 * DISTINCT and aggregated queries take every match the scan meets.
 */
class ScanSpec internal constructor(
    internal val query: Query,
    internal val parameters: Map<String, JsonNode>,
    internal val limit: Int?,
    internal val cursor: Ranked?,
    internal val partition: Int,
) {
    /** A fresh reduction for one scan. */
    fun begin(): PartitionScan = PartitionScan(this)
}

/** Reads a partition's [ScanSpec] from a scan request. Throws [QueryException] for a malformed one. */
fun Query.scanSpec(parameters: Map<String, JsonNode>, request: JsonNode): ScanSpec {
    val limit = request.get("limit")?.takeUnless { it.isNull }?.let {
        if (!it.canConvertToInt() || it.intValue() <= 0) throw QueryException("Expected a positive limit")
        it.intValue()
    }
    val cursor = request.get("cursor")?.takeUnless { it.isNull }?.let { parseCursor(it, orderBy.size) }
    return ScanSpec(this, parameters, limit, cursor, request.path("partition").asInt(0))
}

/**
 * What one partition makes of the items it scans for one request, fed in scan order. Only the reduced
 * answer stays in memory: at most `limit` matches, one match per distinct row, or one entry per group.
 */
class PartitionScan internal constructor(private val spec: ScanSpec) {
    private val query = spec.query
    private val parameters = spec.parameters
    /** STREAM; ORDERED without a limit. */
    private val matches = ArrayList<Ranked>()
    /** ORDERED with a limit: the first `limit` matches, the last of them on top. */
    private val best = PriorityQueue(query.ranking.reversed())
    /** DISTINCT: row → the match that gives it first. */
    private val rows = LinkedHashMap<String, Ranked>()
    /** AGGREGATE: group key → group. */
    private val groups = LinkedHashMap<String, Group>()

    /** Takes the next scanned item. Returns false once this request needs no more items. */
    fun offer(key: String, doc: JsonNode): Boolean {
        if (!query.matches(doc, parameters)) return true
        when (query.shape) {
            QueryShape.STREAM -> {
                matches += Ranked(emptyList(), spec.partition, key, doc)
                return spec.limit == null || matches.size < spec.limit
            }
            QueryShape.ORDERED -> {
                val ranked = Ranked(query.orderValues(doc, parameters), spec.partition, key, doc)
                if (spec.cursor != null && query.ranking.compare(ranked, spec.cursor) <= 0) return true
                if (spec.limit == null) matches += ranked else {
                    best += ranked
                    if (best.size > spec.limit) best.poll()
                }
            }
            QueryShape.DISTINCT -> {
                val row = query.row(doc, parameters) ?: return true
                val ranked = Ranked(query.orderValues(doc, parameters), spec.partition, key, doc)
                rows.merge(canonical(listOf(row)), ranked) { kept, next -> query.earlier(kept, next) }
            }
            QueryShape.AGGREGATE -> {
                val group = groups.getOrPut(query.groupKey(doc, parameters)) { query.newGroup(doc) }
                query.aggregates.forEachIndexed { i, aggregate -> group.accumulators[i].add(eval(aggregate.arg, Scope(doc, parameters))) }
            }
        }
        return true
    }

    /** The answer: `{"items": [[item key, item], ...]}`, or `{"groups": [{"key", "first", "aggregates"}, ...]}`. */
    fun result(): ObjectNode {
        val result = JsonNodeFactory.instance.objectNode()
        if (query.shape == QueryShape.AGGREGATE) {
            val list = result.putArray("groups")
            for ((key, group) in groups) list.addObject().put("key", key).also {
                it.set<JsonNode>("first", group.first)
                it.putArray("aggregates").addAll(group.accumulators.map(Accumulator::toJson))
            }
            return result
        }
        val chosen = when (query.shape) {
            QueryShape.ORDERED -> (if (spec.limit == null) matches else best.toList()).sortedWith(query.ranking)
            QueryShape.DISTINCT -> rows.values.toList()
            else -> matches
        }
        val list = result.putArray("items")
        for (ranked in chosen) list.addArray().add(ranked.key).add(ranked.doc)
        return result
    }
}

/**
 * Of two matches giving the same row, the one the result shows it for: the first in ORDER BY order, or
 * without ORDER BY the one met first.
 */
private fun Query.earlier(kept: Ranked, next: Ranked): Ranked =
    if (orderBy.isNotEmpty() && ranking.compare(next, kept) < 0) next else kept

/** How the driver reaches partitions for a [QueryPager]. */
interface PartitionReader {
    /**
     * Sends one scan request to [partition] and returns the reply: `result` from [PartitionScan.result],
     * and `next`, to send back as `after`, while the partition has more to scan.
     */
    fun read(partition: Int, request: ObjectNode): JsonNode

    /** Runs [tasks] at once and returns their results in order. */
    fun <T> all(tasks: List<() -> T>): List<T>
}

/** One page of rows, and the token for the next page; null after the last. */
class QueryPage(val rows: List<JsonNode>, val continuation: String?)

/**
 * Runs one page of a query over the partitions a driver chose, merging what each returns:
 *
 * - STREAM reads the partitions in turn and stops once the page is full. The token keeps the partition and
 *   scan position to resume from.
 * - ORDERED asks every partition at once for its first matches after the token's cursor, as many as the
 *   page needs, and merges them.
 * - DISTINCT and aggregated queries read every partition to the end for each page, then cut the page out of
 *   the rows. Only the distinct rows or the groups stay in memory.
 *
 * A partition answers one request with at most what its scan limit lets it read; the pager asks again from
 * the `next` position it returns. [pageSize] null means one page with every row. The token is tied to the
 * query, its parameters and [scope], so that it cannot resume a different query.
 */
class QueryPager(
    private val query: Query,
    private val parameters: Map<String, JsonNode>,
    private val pageSize: Int?,
    continuation: String?,
    scope: String,
) {
    private val fingerprint = fingerprint(scope, query, parameters)
    private val token = continuation?.let { PageToken.decode(it, fingerprint, query.orderBy.size) } ?: PageToken(0, 0, null, null)
    /** Rows of the whole result that OFFSET skips, and where LIMIT and TOP end it, counted over every page. */
    private val start = query.offset ?: 0L
    private val end = plus(start, minOf(query.limit ?: Long.MAX_VALUE, query.top ?: Long.MAX_VALUE))
    private val capacity = pageSize?.toLong() ?: Long.MAX_VALUE

    init {
        require(pageSize == null || pageSize > 0) { "Expected a positive page size" }
    }

    fun page(targets: List<Int>, reader: PartitionReader): QueryPage = when (query.shape) {
        QueryShape.STREAM -> stream(targets, reader)
        QueryShape.ORDERED -> ordered(targets, reader)
        QueryShape.DISTINCT -> slice(distinctRows(targets, reader))
        QueryShape.AGGREGATE -> slice(groupRows(targets, reader))
    }

    private fun stream(targets: List<Int>, reader: PartitionReader): QueryPage {
        val rows = ArrayList<JsonNode>()
        var position = token.position
        var target = token.target
        var after = token.after
        while (target < targets.size && position < end && rows.size < capacity) {
            // Every match yields a row at most, so asking for what is left of the page never overshoots it.
            val wanted = minOf(plus(capacity - rows.size, maxOf(0, start - position)), end - position)
            val partition = targets[target]
            val reply = reader.read(partition, request(partition, wanted, after, null))
            for (item in reply.path("result").path("items")) {
                val row = query.row(item[1], parameters) ?: continue
                if (position >= start) rows.add(row)
                position++
            }
            after = reply.get("next")?.takeUnless { it.isNull }
            if (after == null) target++
        }
        val more = target < targets.size && position < end
        return QueryPage(rows, if (more) PageToken(position, target, after, null).encode(fingerprint) else null)
    }

    private fun ordered(targets: List<Int>, reader: PartitionReader): QueryPage {
        var position = token.position
        val wanted = minOf(plus(capacity, maxOf(0, start - position)), end - position)
        if (wanted <= 0 || targets.isEmpty()) return QueryPage(emptyList(), null)
        // When the page, not LIMIT or TOP, ends the request, one match more shows whether another page
        // follows, so that the last page is never empty.
        val limit = plus(wanted, if (wanted < end - position) 1 else 0).takeIf { it < Int.MAX_VALUE }?.toInt()
        val firsts = reader.all(targets.map { partition ->
            {
                var kept = emptyList<Ranked>()
                scanToEnd(reader, partition, request(partition, limit?.toLong(), null, token.cursor)) { result ->
                    val chunk = result.path("items").map { Ranked(query.orderValues(it[1], parameters), partition, it[0].textValue(), it[1]) }
                    kept = merge(kept, chunk.sortedWith(query.ranking), limit)
                }
                kept
            }
        })
        val merged = firsts.fold(emptyList<Ranked>()) { all, more -> merge(all, more, limit) }
        val rows = ArrayList<JsonNode>()
        var cursor = token.cursor
        var used = 0
        for (ranked in merged) {
            if (rows.size >= capacity || position >= end) break
            used++
            cursor = Ranked(ranked.values, ranked.partition, ranked.key, null)
            val row = query.row(checkNotNull(ranked.doc), parameters) ?: continue
            if (position >= start) rows.add(row)
            position++
        }
        // Fewer matches than asked for means none is left after them.
        val complete = limit == null || merged.size < limit
        val more = position < end && (used < merged.size || !complete)
        return QueryPage(rows, if (more) PageToken(position, 0, null, cursor).encode(fingerprint) else null)
    }

    private fun distinctRows(targets: List<Int>, reader: PartitionReader): List<JsonNode> {
        val perPartition = reader.all(targets.map { partition ->
            {
                val firsts = LinkedHashMap<String, Pair<Ranked, JsonNode>>()
                scanToEnd(reader, partition, request(partition, null, null, null)) { result ->
                    for (item in result.path("items")) {
                        val row = query.row(item[1], parameters) ?: continue
                        val ranked = Ranked(query.orderValues(item[1], parameters), partition, item[0].textValue(), item[1])
                        firsts.merge(canonical(listOf(row)), ranked to row) { kept, next -> if (query.earlier(kept.first, next.first) === kept.first) kept else next }
                    }
                }
                firsts
            }
        })
        val firsts = LinkedHashMap<String, Pair<Ranked, JsonNode>>()
        for (partition in perPartition) for ((key, first) in partition) {
            firsts.merge(key, first) { kept, next -> if (query.earlier(kept.first, next.first) === kept.first) kept else next }
        }
        val ordered = if (query.orderBy.isEmpty()) firsts.values.toList() else firsts.values.sortedWith { a, b -> query.ranking.compare(a.first, b.first) }
        return ordered.map { it.second }
    }

    private fun groupRows(targets: List<Int>, reader: PartitionReader): List<JsonNode> {
        val perPartition = reader.all(targets.map { partition ->
            {
                val groups = LinkedHashMap<String, Group>()
                scanToEnd(reader, partition, request(partition, null, null, null)) { result ->
                    for (node in result.path("groups")) {
                        val aggregates = node.path("aggregates")
                        if (aggregates.size() != query.aggregates.size) throw QueryException("Invalid partial aggregates")
                        val group = Group(node.path("first"), query.aggregates.mapIndexed { i, aggregate -> Accumulator.parse(aggregate.name, aggregates[i]) })
                        groups.merge(node.path("key").textValue(), group, Group::merge)
                    }
                }
                groups
            }
        })
        val groups = LinkedHashMap<String, Group>()
        for (partition in perPartition) for ((key, group) in partition) groups.merge(key, group, Group::merge)
        // An aggregate without GROUP BY returns one row even for no items: COUNT is 0.
        if (query.groupBy.isEmpty() && groups.isEmpty()) groups[""] = query.newGroup(emptyObject())
        val rows = groups.values.mapNotNull { group -> query.groupRow(group.first, parameters, group.accumulators.map(Accumulator::result)) }
        return if (query.distinct) rows.distinctBy { canonical(listOf(it)) } else rows
    }

    /** The page out of rows the whole result holds, after OFFSET and within LIMIT and TOP. */
    private fun slice(all: List<JsonNode>): QueryPage {
        val total = minOf(end, all.size.toLong())
        val from = maxOf(token.position, start).coerceAtMost(total)
        val to = minOf(total, plus(from, capacity))
        return QueryPage(all.subList(from.toInt(), to.toInt()), if (to < total) PageToken(to, 0, null, null).encode(fingerprint) else null)
    }

    /** Reads [partition] to the end of its scan, one request after another, handing each `result` to [each]. */
    private fun scanToEnd(reader: PartitionReader, partition: Int, request: ObjectNode, each: (JsonNode) -> Unit) {
        var after: JsonNode? = null
        do {
            val chunk = request.deepCopy()
            after?.let { chunk.set<JsonNode>("after", it) }
            val reply = reader.read(partition, chunk)
            each(reply.path("result"))
            after = reply.get("next")?.takeUnless { it.isNull }
        } while (after != null)
    }

    private fun request(partition: Int, limit: Long?, after: JsonNode?, cursor: Ranked?): ObjectNode {
        val request = JsonNodeFactory.instance.objectNode().put("partition", partition)
        limit?.takeIf { it < Int.MAX_VALUE }?.let { request.put("limit", it.toInt()) }
        after?.let { request.set<JsonNode>("after", it) }
        cursor?.let { request.set<JsonNode>("cursor", cursorJson(it)) }
        return request
    }

    /** Merges two lists sorted by [Query.ranking], keeping the first [limit] (all when null). */
    private fun merge(a: List<Ranked>, b: List<Ranked>, limit: Int?): List<Ranked> {
        val size = minOf(a.size + b.size, limit ?: Int.MAX_VALUE)
        val out = ArrayList<Ranked>(size)
        var i = 0
        var j = 0
        while (out.size < size) {
            out += if (j >= b.size || (i < a.size && query.ranking.compare(a[i], b[j]) <= 0)) a[i++] else b[j++]
        }
        return out
    }
}

private fun plus(a: Long, b: Long): Long = if (b > Long.MAX_VALUE - a) Long.MAX_VALUE else a + b

private fun fingerprint(scope: String, query: Query, parameters: Map<String, JsonNode>): String {
    val values = parameters.toSortedMap().values.toList()
    val text = scope + "\u0000" + query.text + "\u0000" + parameters.keys.sorted() + "\u0000" + canonical(values)
    val digest = MessageDigest.getInstance("SHA-256").digest(text.toByteArray())
    return Base64.getUrlEncoder().withoutPadding().encodeToString(digest.copyOf(12))
}

/** ORDER BY values, partition and item key of where a page stopped; an `undefined` value is `{}`. */
private fun cursorJson(cursor: Ranked): ObjectNode = JsonNodeFactory.instance.objectNode().also { node ->
    val values = node.putArray("values")
    cursor.values.forEach { value -> values.addObject().also { if (value != null) it.set<JsonNode>("v", value) } }
    node.put("partition", cursor.partition).put("key", cursor.key)
}

private fun parseCursor(node: JsonNode, size: Int): Ranked {
    val values = node.path("values")
    val key = node.get("key")
    if (!values.isArray || values.size() != size || key == null || !key.isTextual || !node.path("partition").canConvertToInt()) {
        throw QueryException("Invalid query cursor")
    }
    return Ranked(values.map { it.get("v") }, node.path("partition").intValue(), key.textValue(), null)
}

/** Where the next page starts: rows of the result already passed, and the scan or ORDER BY position. */
private class PageToken(val position: Long, val target: Int, val after: JsonNode?, val cursor: Ranked?) {
    fun encode(fingerprint: String): String {
        val node = JsonNodeFactory.instance.objectNode().put("query", fingerprint).put("position", position).put("target", target)
        after?.let { node.set<JsonNode>("after", it) }
        cursor?.let { node.set<JsonNode>("cursor", cursorJson(it)) }
        return Base64.getUrlEncoder().withoutPadding().encodeToString(mapper.writeValueAsBytes(node))
    }

    companion object {
        fun decode(text: String, fingerprint: String, orderBySize: Int): PageToken {
            val node = try {
                mapper.readTree(Base64.getUrlDecoder().decode(text))
            } catch (_: Exception) {
                throw QueryException("Invalid continuation token")
            }
            if (node?.path("query")?.textValue() != fingerprint) throw QueryException("The continuation token belongs to another query or other parameters")
            val position = node.path("position")
            val target = node.path("target")
            if (!position.canConvertToLong() || position.longValue() < 0 || !target.canConvertToInt() || target.intValue() < 0) {
                throw QueryException("Invalid continuation token")
            }
            return PageToken(position.longValue(), target.intValue(), node.get("after")?.takeUnless { it.isNull },
                node.get("cursor")?.takeUnless { it.isNull }?.let { parseCursor(it, orderBySize) })
        }
    }
}
