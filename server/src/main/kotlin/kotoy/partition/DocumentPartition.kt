package kotoy.partition

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode
import kotoy.storage.Mutation
import kotoy.storage.MutationBatch
import kotoy.storage.RocksReplica
import kotoy.sql.Query
import kotoy.topology.json
import kotoy.topology.string

/** One operation of a document batch. A null if-match accepts any current version. */
internal data class DocOp(val kind: String, val key: String, val doc: String?, val ifMatch: Long?)

/** The final values written by one LSN, as the write region recorded them. A null value deletes the item. */
internal data class FeedEntry(val ts: Long, val writes: MutationBatch)

/**
 * Bounded staleness: every other region must trail the write region by fewer than [versions] LSNs,
 * and the oldest write it lacks must be younger than [millis]. Otherwise a write is refused.
 */
internal data class Bound(val versions: Long, val millis: Long)

/**
 * A query's WHERE clause and parameter values. Each replica applies it to the items it scans, so only
 * matching items travel back; [limit] stops the scan once that many matched.
 */
internal data class ItemFilter(val query: Query, val parameters: Map<String, JsonNode>, val limit: Int?)

/** The `query`, `parameters` and `limit` of a doc_read command, or null when it carries no query. */
internal fun itemFilter(command: JsonNode): ItemFilter? {
    val text = command.get("query")?.takeUnless { it.isNull }?.textValue() ?: return null
    val query = Query.parse(text)
    val parameters = command.path("parameters").fields().asSequence().associate { it.key to it.value }
    val missing = query.parameterNames - parameters.keys
    require(missing.isEmpty()) { "No value for query parameter ${missing.first()}" }
    val limit = command.get("limit")?.takeUnless { it.isNull }?.intValue()?.also { require(it > 0) { "Expected a positive limit" } }
    return ItemFilter(query, parameters, limit)
}

private val empty = MutationBatch(emptyList())
private const val FEED = "feed/"
private const val ACK = "ack/"

internal fun feedKey(lsn: Long) = FEED + "%020d".format(lsn)

private fun batch(values: Map<String, String?>) = MutationBatch(values.map { (key, value) -> Mutation(key, value) })

/** Adds the system properties every replica stores with an item. */
internal fun stamp(doc: String, lsn: Long, ts: Long): String {
    val node = json.readTree(doc) as ObjectNode
    node.put("_lsn", lsn).put("_ts", ts)
    return json.writeValueAsString(node)
}

/**
 * The replica of one physical partition in one region.
 *
 * The write region numbers successful writes 1, 2, 3, ... (the LSN) and keeps each one in a change feed.
 * Other regions replay the feed in LSN order, so every region holds a prefix of the same history, and
 * acknowledge to the write region how far they got. `global` is the lowest acknowledged LSN: every region
 * has applied it. The write region computes it; the others learn it from the feed.
 * The first write or replay fixes the role, so a replica never accepts local writes and the write region
 * never accepts replays.
 */
internal class DocumentPartition(private val replica: RocksReplica) {
    val lsn: Long get() = replica.record("lsn")?.toLong() ?: 0L
    val global: Long get() = replica.record("global")?.toLong() ?: 0L
    val mode: String? get() = replica.record("mode")

    /** The LSN [region] has acknowledged. Only the write region tracks this. */
    fun acked(region: String): Long = replica.record(ACK + region)?.toLong() ?: 0L

    private fun acks(): Map<String, Long> =
        replica.records(ACK, false, ACK + "\uFFFF", 64).entries.associate { (key, value) -> key.removePrefix(ACK) to value.toLong() }

    /** How far the slowest of [regions] trails: in LSNs, and the age in ms of the oldest write it lacks. */
    fun lag(regions: List<String>, now: Long): Pair<Long, Long> {
        val head = lsn
        val slowest = minOf(head, regions.minOfOrNull(::acked) ?: head)
        if (slowest == head) return 0L to 0L
        val oldest = replica.record(feedKey(slowest + 1))?.let { json.readTree(it).path("ts").asLong() } ?: now
        return (head - slowest) to maxOf(0L, now - oldest)
    }

    fun write(position: Long, command: ReplicatedCommand.DocWrite): Map<String, Any?> {
        val original = replica.receipt(command.id)
        if (original == null && mode != "replica") {
            throttled(command)?.let { result ->
                // No receipt: a retry with the same request ID is judged again.
                replica.applyWrite(position, empty, empty, null, "")
                return mapOf("index" to position, "result" to json.valueToTree<JsonNode>(result))
            }
        }
        val receipt = if (original != null) {
            replica.applyWrite(position, empty, empty, command.id, original.result)
        } else {
            val (result, writes, records) = plan(command)
            replica.applyWrite(position, writes, records, command.id, json.writeValueAsString(result))
        }
        return mapOf("index" to receipt.index, "result" to json.readTree(receipt.result))
    }

    /** Refuses a write that would let some region trail by K writes or T ms. The command's clock is "now". */
    private fun throttled(command: ReplicatedCommand.DocWrite): Map<String, Any?>? {
        val bound = command.bound ?: return null
        val (versions, millis) = lag(command.regions, command.ts)
        if (versions < bound.versions && millis < bound.millis) return null
        return mapOf("status" to "throttled", "lag" to mapOf("versions" to versions, "millis" to millis))
    }

    private fun plan(command: ReplicatedCommand.DocWrite): Triple<Map<String, Any?>, MutationBatch, MutationBatch> {
        if (mode == "replica") return Triple(mapOf("status" to "not_write_region"), empty, empty)
        val next = lsn + 1
        val writes = LinkedHashMap<String, String?>()
        val results = ArrayList<String>()
        for (op in command.ops) {
            val current = replica.get(op.key)
            val currentLsn = current?.let { json.readTree(it).path("_lsn").asLong() }
            results += when {
                op.kind == "create" && current != null -> "conflict"
                op.kind in setOf("replace", "delete") && current == null -> "not_found"
                op.ifMatch != null && op.ifMatch != currentLsn -> "precondition_failed"
                else -> "ok"
            }
            writes[op.key] = op.doc?.let { stamp(it, next, command.ts) }
        }
        val failure = results.firstOrNull { it != "ok" }
        if (failure != null) return Triple(mapOf("status" to failure, "results" to results), empty, empty)
        val records = linkedMapOf<String, String?>(
            "lsn" to next.toString(),
            feedKey(next) to json.writeValueAsString(mapOf("ts" to command.ts, "writes" to writes)),
        )
        if (mode == null) records["mode"] = "writer"
        // With no other region (a single-region account), every region has applied the write once it commits.
        if (command.regions.isEmpty()) records["global"] = next.toString()
        return Triple(mapOf("status" to "ok", "lsn" to next, "ts" to command.ts, "results" to results),
            batch(writes), batch(records))
    }

    fun replicate(position: Long, command: ReplicatedCommand.DocReplicate): Map<String, Any?> {
        if (mode == "writer") {
            replica.applyWrite(position, empty, empty, null, "")
            return mapOf("index" to position, "status" to "not_replica", "lsn" to lsn)
        }
        var applied = lsn
        var status = "ok"
        val writes = LinkedHashMap<String, String?>()
        val records = LinkedHashMap<String, String?>()
        for ((offset, entry) in command.entries.withIndex()) {
            val entryLsn = command.first + offset
            if (entryLsn <= applied) continue
            if (entryLsn != applied + 1) {
                status = "gap"
                break
            }
            val values = entry.writes.mutations.associate { it.key to it.value }
            writes.putAll(values)
            records[feedKey(entryLsn)] = json.writeValueAsString(mapOf("ts" to entry.ts, "writes" to values))
            applied = entryLsn
        }
        records["lsn"] = applied.toString()
        records["global"] = minOf(applied, maxOf(global, command.global)).toString()
        if (mode == null) records["mode"] = "replica"
        replica.applyWrite(position, batch(writes), batch(records), null, "")
        return mapOf("index" to position, "status" to status, "lsn" to applied)
    }

    /** Records how far one region got, and raises `global` to the lowest LSN every region has acknowledged. */
    fun ack(position: Long, command: ReplicatedCommand.DocAck): Map<String, Any?> {
        if (mode == "replica") {
            replica.applyWrite(position, empty, empty, null, "")
            return mapOf("index" to position, "status" to "not_write_region")
        }
        val head = lsn
        val acked = minOf(head, maxOf(acked(command.region), command.lsn))
        val lowest = (command.regions - command.region).minOfOrNull(::acked)?.let { minOf(it, acked) } ?: acked
        val value = maxOf(global, minOf(head, lowest))
        replica.applyWrite(position, empty,
            batch(mapOf(ACK + command.region to acked.toString(), "global" to value.toString())), null, "")
        return mapOf("index" to position, "status" to "ok", "global" to value)
    }

    fun read(position: Long, command: ReplicatedCommand.DocRead): Map<String, Any?> {
        replica.applyWrite(position, empty, empty, null, "")
        return snapshot(command.key, command.prefix, command.filter)
    }

    /** Query evaluation never throws, so a read applied from the log cannot stop the state machine. */
    private fun snapshot(key: String?, prefix: String?, filter: ItemFilter?): Map<String, Any?> {
        val items = if (key != null) {
            replica.get(key)?.let { mapOf(key to it) } ?: emptyMap()
        } else {
            val start = checkNotNull(prefix)
            val scanned = replica.scan(start, start.dropLast(1) + "\u0001").filterKeys { it.startsWith(start) }
            if (filter == null) scanned else matching(scanned, filter)
        }
        return mapOf("lsn" to lsn, "global" to global, "items" to items)
    }

    private fun matching(items: Map<String, String>, filter: ItemFilter): Map<String, String> {
        val matched = LinkedHashMap<String, String>()
        for ((key, value) in items) {
            if (filter.limit != null && matched.size >= filter.limit) break
            if (filter.query.matches(json.readTree(value), filter.parameters)) matched[key] = value
        }
        return matched
    }

    /**
     * Whether a parked read has news for its caller: for `doc_feed`, an LSN after `after`;
     * for `doc_status`, a global of at least `min_global`.
     */
    fun ready(command: JsonNode): Boolean = when (command.string("op")) {
        "doc_feed" -> lsn > command.path("after").asLong(0)
        "doc_status" -> global >= command.path("min_global").asLong(0)
        else -> true
    }

    /** Reads served by one replica without the log. They may lag the region's leader. */
    fun staleRead(command: JsonNode): Map<String, Any?> = when (command.string("op")) {
        "doc_status" -> mapOf("lsn" to lsn, "global" to global, "mode" to mode, "acks" to acks(),
            "applied" to replica.lastApplied)
        "doc_read" -> {
            val minimum = command.path("min_lsn").asLong(0)
            if (lsn < minimum) mapOf("behind" to lsn)
            else snapshot(command.get("key")?.textValue(), command.get("prefix")?.textValue(), itemFilter(command))
        }
        "doc_feed" -> {
            val after = command.path("after").asLong(0)
            val limit = command.path("limit").asInt(64).coerceIn(1, 256)
            val entries = replica.records(feedKey(after), true, feedKey(Long.MAX_VALUE), limit).map { (key, value) ->
                val entry = json.readTree(value) as ObjectNode
                entry.put("lsn", key.removePrefix(FEED).toLong())
            }
            mapOf("lsn" to lsn, "global" to global, "entries" to entries)
        }
        else -> error("Unknown document read")
    }
}
