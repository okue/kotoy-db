package kotoy.partition

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode
import kotoy.storage.Mutation
import kotoy.storage.MutationBatch
import kotoy.storage.RocksReplica
import kotoy.topology.json
import kotoy.topology.string
import java.util.UUID

/** One operation of a document batch. A null if-match accepts any current version. */
internal data class DocOp(val kind: String, val key: String, val doc: String?, val ifMatch: Long?)

/**
 * The final values written by one LSN, as the write region recorded them. A null value deletes the item.
 * [epoch] is the epoch it was written in; [id] and [result] are the request and its reply, so that every
 * region can answer a retry the same way after a failover.
 */
internal data class FeedEntry(val ts: Long, val writes: MutationBatch, val epoch: Long = 0, val id: UUID? = null,
    val result: String? = null)

/** One epoch in a replica's history: the first LSN written in it. */
internal data class EpochStart(val epoch: Long, val first: Long)

/** Reads a history as [DocumentPartition.history] gives it. */
internal fun epochHistory(node: JsonNode) = node.map { EpochStart(it.path("epoch").asLong(), it.path("first").asLong()) }

internal data class PartitionState(val lsn: Long, val global: Long, val epoch: Long, val writer: String?, val mode: String?)

/**
 * Bounded staleness: every other region must trail the write region by fewer than [versions] LSNs,
 * and the oldest write it lacks must be younger than [millis]. Otherwise a write is refused.
 */
internal data class Bound(val versions: Long, val millis: Long)

private val empty = MutationBatch(emptyList())
private const val FEED = "feed/"
private const val ACK = "ack/"
private const val LOST = "lost/"

internal fun feedKey(lsn: Long) = FEED + "%020d".format(lsn)
/** An undone write, by the epoch that undid it and its LSN: a later failover may undo another write at the same LSN. */
private fun lostKey(epoch: Long, lsn: Long) = LOST + "%020d/%020d".format(epoch, lsn)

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
 *
 * Roles change only through epochs. Epoch 0 is the account's first write region, fixed by the first write
 * or replay. A failover starts a later epoch ([epoch]): the new write region continues from its LSN, and
 * every other region undoes the LSNs where its entries differ from the new write region's, by restoring
 * the values each feed entry recorded before it (`before`), and replays the rest from the new write region.
 * Usually those are the LSNs above the new write region's, which only the old write region had. A region
 * that missed an epoch, or a new write region that did, also differ below it: each replica keeps the epochs
 * its entries were written in ([history]), and the two agree up to the end of the latest epoch both wrote
 * in. The undone entries stay under `lost/`.
 * Feed entries are dropped once every region applied them and [PartitionOptions.feedRetention] newer
 * ones exist, so the undone ones are always still there.
 */
internal class DocumentPartition(private val replica: RocksReplica, private val options: PartitionOptions = PartitionOptions()) {
    val lsn: Long get() = replica.record("lsn")?.toLong() ?: 0L
    val global: Long get() = replica.record("global")?.toLong() ?: 0L
    val mode: String? get() = replica.record("mode")

    /** The current epoch: `{"epoch": n, "writer": region, "start": lsn}`, or null in epoch 0. */
    private fun epochRecord(): JsonNode? = replica.record("epoch")?.let(json::readTree)
    val epoch: Long get() = epochRecord()?.path("epoch")?.asLong() ?: 0L
    private val fenced: Boolean get() = replica.record("fenced") != null

    /**
     * The epochs this replica's entries were written in, oldest first. Each epoch has one write region, which
     * numbers its writes once, so two replicas whose entries at an LSN come from the same epoch hold the same
     * write there, and the same entries before it.
     */
    fun history(): List<EpochStart> = replica.record("history")?.let { epochHistory(json.readTree(it)) } ?: emptyList()

    /** Adds [epoch] to [history] when [lsn], written in it, is the first such LSN. */
    private fun extend(history: List<EpochStart>, epoch: Long, lsn: Long) =
        if (history.lastOrNull()?.epoch == epoch) history else history + EpochStart(epoch, lsn)

    /**
     * The last LSN where this replica's entries and those of a replica with [theirs] history, ending at [end],
     * are the same: the end of the latest epoch both have entries from, in the shorter of the two.
     */
    private fun agreed(theirs: List<EpochStart>, end: Long): Long {
        val mine = history()
        val epoch = mine.lastOrNull { entry -> theirs.any { it.epoch == entry.epoch } }?.epoch ?: return 0L
        fun last(history: List<EpochStart>, head: Long): Long {
            val next = history.indexOfFirst { it.epoch == epoch } + 1
            return if (next < history.size) history[next].first - 1 else head
        }
        return minOf(last(mine, lsn), last(theirs, end))
    }

    /** What a replicator needs: how far this replica got, its epoch and that epoch's write region (null in epoch 0). */
    fun state() = PartitionState(lsn, global, epoch, epochRecord()?.path("writer")?.asText(), mode)

    /** The LSN [region] has acknowledged; before its first acknowledgement, global (which it surely has). */
    fun acked(region: String): Long = replica.record(ACK + region)?.toLong() ?: global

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

    // ---- secondary indexes ----

    /** The index entries of [key] holding [doc]; none for a deleted item or an unindexed container. */
    private fun indexEntries(key: String, doc: String?): Set<String> {
        if (doc == null) return emptySet()
        val container = key.substringBefore('\u0000')
        val paths = options.indexes[container].orEmpty()
        if (paths.isEmpty()) return emptySet()
        val node = json.readTree(doc)
        return paths.mapNotNull { path -> IndexKeys.entry(container, path, node.at(path), key) }.toSet()
    }

    /** Item mutations and the index entries they add and remove, from the values stored now. */
    private fun changes(values: Map<String, String?>): Pair<MutationBatch, MutationBatch> {
        val index = HashMap<String, String?>()
        for ((key, value) in values) {
            val removed = indexEntries(key, replica.get(key))
            val added = indexEntries(key, value)
            for (entry in removed - added) index[entry] = null
            for (entry in added - removed) index[entry] = ""
        }
        return batch(values) to batch(index)
    }

    /** Rebuilds the indexes when the indexed paths differ from those they were built for. */
    fun ensureIndexes() {
        val definition = IndexKeys.DEFINITION + json.writeValueAsString(options.indexes.toSortedMap())
        val built = replica.indexEntries(IndexKeys.DEFINITION, false, IndexKeys.DEFINITION + "\uFFFF", 1).firstOrNull()
        if (built == definition) return
        val entries = HashSet<String>()
        entries += definition
        for ((key, value) in replica.scan()) entries += indexEntries(key, value)
        replica.rebuildIndexes(entries)
    }

    // ---- writes ----

    private fun refusal(command: ReplicatedCommand.DocWrite): Map<String, Any?>? = when {
        mode == "replica" || command.epoch != epoch -> mapOf("status" to "not_write_region") + epochInfo()
        fenced -> mapOf("status" to "fenced") + epochInfo()
        command.noLease -> mapOf("status" to "no_lease") + epochInfo()
        else -> throttled(command)
    }

    private fun epochInfo(): Map<String, Any?> =
        mapOf("epoch" to epoch, "writer" to epochRecord()?.path("writer")?.asText())

    fun write(position: Long, command: ReplicatedCommand.DocWrite): Map<String, Any?> {
        val original = replica.receipt(command.id)
        if (original != null) {
            replica.applyWrite(position, empty, empty, command.id, original.result)
            return mapOf("index" to original.index, "result" to json.readTree(original.result))
        }
        refusal(command)?.let { result ->
            // No receipt: a retry with the same request ID is judged again, perhaps by another region.
            replica.applyWrite(position, empty, empty, null, "")
            return mapOf("index" to position, "result" to json.valueToTree<JsonNode>(result))
        }
        val (result, writes, records) = plan(command)
        val text = json.writeValueAsString(result)
        val (items, index) = changes(writes)
        if (result["status"] == "ok") {
            val next = result["lsn"] as Long
            records[feedKey(next)] = json.writeValueAsString(mapOf("ts" to command.ts, "writes" to writes,
                "before" to writes.keys.associateWith { replica.get(it) }, "epoch" to epoch,
                "id" to command.id.toString(), "result" to text))
            val history = history()
            extend(history, epoch, next).let { if (it != history) records["history"] = json.writeValueAsString(it) }
        }
        val receipt = replica.applyWrite(position, items, batch(records), command.id, text, index)
        return mapOf("index" to receipt.index, "result" to json.readTree(receipt.result))
    }

    /** Refuses a write that would let some region trail by K writes or T ms. The command's clock is "now". */
    private fun throttled(command: ReplicatedCommand.DocWrite): Map<String, Any?>? {
        val bound = command.bound ?: return null
        val (versions, millis) = lag(command.regions, command.ts)
        if (versions < bound.versions && millis < bound.millis) return null
        return mapOf("status" to "throttled", "lag" to mapOf("versions" to versions, "millis" to millis))
    }

    private fun plan(command: ReplicatedCommand.DocWrite): Triple<Map<String, Any?>, Map<String, String?>, MutableMap<String, String?>> {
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
        if (failure != null) return Triple(mapOf("status" to failure, "results" to results), emptyMap(), LinkedHashMap())
        val records = linkedMapOf<String, String?>("lsn" to next.toString())
        if (mode == null) records["mode"] = "writer"
        // With no other region (a single-region account), every region has applied the write once it commits.
        val everywhere = if (command.regions.isEmpty()) next else global
        if (command.regions.isEmpty()) records["global"] = next.toString()
        trim(records, next, everywhere)
        return Triple(mapOf("status" to "ok", "lsn" to next, "epoch" to epoch, "ts" to command.ts, "results" to results), writes, records)
    }

    /**
     * Drops feed entries every region has applied, keeping the newest [PartitionOptions.feedRetention].
     * At most 256 go per apply, so one log entry stays small.
     */
    private fun trim(records: MutableMap<String, String?>, lsn: Long, global: Long) {
        val start = replica.record("feed_start")?.toLong() ?: 1L
        val cutoff = minOf(global, lsn - options.feedRetention)
        if (cutoff < start) return
        val end = minOf(cutoff, start + 255)
        for (entry in start..end) records[feedKey(entry)] = null
        records["feed_start"] = (end + 1).toString()
    }

    fun replicate(position: Long, command: ReplicatedCommand.DocReplicate): Map<String, Any?> {
        if (mode == "writer" || command.epoch != epoch) {
            replica.applyWrite(position, empty, empty, null, "")
            return mapOf("index" to position, "status" to if (mode == "writer") "not_replica" else "stale_epoch",
                "lsn" to lsn, "epoch" to epoch)
        }
        var applied = lsn
        var status = "ok"
        val pending = LinkedHashMap<String, String?>()
        val records = LinkedHashMap<String, String?>()
        val receipts = LinkedHashMap<UUID, String?>()
        val known = history()
        var history = known
        for ((offset, entry) in command.entries.withIndex()) {
            val entryLsn = command.first + offset
            if (entryLsn <= applied) continue
            if (entryLsn != applied + 1) {
                status = "gap"
                break
            }
            val values = entry.writes.mutations.associate { it.key to it.value }
            val before = values.keys.associateWith { if (it in pending) pending[it] else replica.get(it) }
            pending.putAll(values)
            records[feedKey(entryLsn)] = json.writeValueAsString(mapOf("ts" to entry.ts, "writes" to values,
                "before" to before, "epoch" to entry.epoch, "id" to entry.id?.toString(), "result" to entry.result))
            if (entry.id != null && entry.result != null) receipts[entry.id] = entry.result
            history = extend(history, entry.epoch, entryLsn)
            applied = entryLsn
        }
        if (history != known) records["history"] = json.writeValueAsString(history)
        val global = minOf(applied, maxOf(global, command.global))
        records["lsn"] = applied.toString()
        records["global"] = global.toString()
        if (mode == null) records["mode"] = "replica"
        trim(records, applied, global)
        val (items, index) = changes(pending)
        replica.applyWrite(position, items, batch(records), null, "", index, receipts)
        return mapOf("index" to position, "status" to status, "lsn" to applied)
    }

    /** Records how far one region got, and raises `global` to the lowest LSN every region has acknowledged. */
    fun ack(position: Long, command: ReplicatedCommand.DocAck): Map<String, Any?> {
        if (mode == "replica" || command.epoch != epoch) {
            replica.applyWrite(position, empty, empty, null, "")
            return mapOf("index" to position, "status" to "not_write_region", "epoch" to epoch)
        }
        val head = lsn
        val acked = minOf(head, maxOf(acked(command.region), command.lsn))
        val lowest = (command.regions - command.region).minOfOrNull(::acked)?.let { minOf(it, acked) } ?: acked
        val value = maxOf(global, minOf(head, lowest))
        val records = linkedMapOf<String, String?>(ACK + command.region to acked.toString(), "global" to value.toString())
        trim(records, head, value)
        replica.applyWrite(position, empty, batch(records), null, "")
        return mapOf("index" to position, "status" to "ok", "global" to value)
    }

    // ---- failover ----

    /** Stops or resumes local writes ahead of a planned failover; replies with the last LSN written. */
    fun fence(position: Long, command: ReplicatedCommand.DocFence): Map<String, Any?> {
        if (mode == "replica" || command.epoch != epoch) {
            replica.applyWrite(position, empty, empty, null, "")
            return mapOf("index" to position, "status" to "not_write_region", "lsn" to lsn) + epochInfo()
        }
        replica.applyWrite(position, empty, batch(mapOf("fenced" to if (command.fenced) "1" else null)), null, "")
        return mapOf("index" to position, "status" to "ok", "lsn" to lsn, "epoch" to epoch)
    }

    /** Starts a later epoch; see [ReplicatedCommand.DocEpoch]. Replies with the LSN the epoch starts after. */
    fun startEpoch(position: Long, command: ReplicatedCommand.DocEpoch): Map<String, Any?> {
        fun unchanged(status: String) = replica.applyWrite(position, empty, empty, null, "").let {
            mapOf("index" to position, "status" to status, "lsn" to lsn, "epoch" to epoch)
        }
        if (command.epoch <= epoch) return unchanged("stale_epoch")
        val head = lsn
        val writer = command.role == "writer"
        if (writer && head < command.start) return unchanged("behind")
        val start = if (writer) head else command.start
        // A replica keeps what it shares with the new write region. That ends at the new write region's LSN, or
        // earlier when this replica missed an epoch, or the new write region did, and the two hold other writes.
        val kept = if (writer) head else agreed(command.history, command.start)
        val values = LinkedHashMap<String, String?>()
        val records = LinkedHashMap<String, String?>()
        val receipts = LinkedHashMap<UUID, String?>()
        // Undo, newest first, what the new write region does not have.
        for (undone in head downTo kept + 1) {
            val text = replica.record(feedKey(undone)) ?: return unchanged("cannot_undo")
            val entry = json.readTree(text)
            entry.path("before").fields().forEach { (key, value) -> values[key] = value.textValue() }
            entry.get("id")?.textValue()?.let { receipts[UUID.fromString(it)] = null }
            records[feedKey(undone)] = null
            records[lostKey(command.epoch, undone)] = json.writeValueAsString((entry as ObjectNode).put("lsn", undone)
                .put("undoneInEpoch", command.epoch))
        }
        if (writer) acks().keys.forEach { records[ACK + it] = null }
        records["epoch"] = json.writeValueAsString(mapOf("epoch" to command.epoch, "writer" to command.writer, "start" to start))
        records["mode"] = command.role
        records["fenced"] = null
        // It replays the rest from the new write region's feed.
        records["lsn"] = kept.toString()
        records["global"] = minOf(global, kept).toString()
        if (kept < head) records["history"] = json.writeValueAsString(history().filter { it.first <= kept })
        val (items, index) = changes(values)
        replica.applyWrite(position, items, batch(records), null, "", index, receipts)
        return mapOf("index" to position, "status" to "ok", "start" to start, "undone" to head - kept, "epoch" to command.epoch,
            "history" to history())
    }

    // ---- reads ----

    /** Gives a log read its place at [position]. The member that answers it reads [reads], taken right after. */
    fun pass(position: Long) {
        replica.applyWrite(position, empty, empty, null, "")
    }

    /** The replica as it is now, to read on any thread while applies go on; close it when done. */
    fun reads() = DocumentReads(replica.view(), options)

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
            "applied" to replica.lastApplied, "epoch" to (epochRecord() ?: mapOf("epoch" to 0)),
            "fenced" to fenced, "feedStart" to (replica.record("feed_start")?.toLong() ?: 1L),
            "lost" to replica.records(LOST, false, LOST + "\uFFFF", 10_000).size, "history" to history())
        "doc_read" -> reads().use { it.read(command) }
        "doc_feed" -> {
            val after = command.path("after").asLong(0)
            val limit = command.path("limit").asInt(64).coerceIn(1, 256)
            val entries = replica.records(feedKey(after), true, feedKey(Long.MAX_VALUE), limit).map { (key, value) ->
                val entry = json.readTree(value) as ObjectNode
                entry.remove("before")
                entry.put("lsn", key.removePrefix(FEED).toLong())
            }
            mapOf("lsn" to lsn, "global" to global, "entries" to entries, "epoch" to epoch, "mode" to mode)
        }
        "doc_lost" -> {
            // Pages in the order of the epochs that undid them; `after` is the `cursor` of the last entry read.
            val after = command.get("after")?.takeUnless { it.isNull }?.textValue()
            val limit = command.path("limit").asInt(50).coerceIn(1, 500)
            mapOf("entries" to replica.records(LOST + (after ?: ""), after != null, LOST + "\uFFFF", limit).map { (key, value) ->
                (json.readTree(value) as ObjectNode).apply { remove("before"); put("cursor", key.removePrefix(LOST)) }
            })
        }
        else -> error("Unknown document read")
    }
}
