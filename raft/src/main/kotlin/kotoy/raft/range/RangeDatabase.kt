package kotoy.raft.range

import kotoy.raft.json
import kotoy.storage.KeyValueReader
import kotoy.sql.SqlSession
import java.nio.ByteBuffer
import java.security.MessageDigest
import java.util.UUID

internal data class Placement(val start: String = "", val group: String = "")
internal data class Predicate(val low: String? = null, val high: String? = null, val digest: String = "")
internal data class Transaction(
    val writes: Map<String, String?> = emptyMap(),
    val observed: Map<String, String?> = emptyMap(),
    val predicates: List<Predicate> = emptyList(),
    val single: Boolean = false,
)
internal data class Split(val boundary: String = "", val destination: String = "")
internal data class Operation(
    val id: String = "", val transaction: Transaction? = null, val split: Split? = null,
    val decision: String? = null,
)
internal data class Catalog(
    val epoch: Long = 1, val sequence: Long = 0, val ranges: List<Placement> = emptyList(),
    val active: Operation? = null,
) {
    fun owner(key: String) = ranges.last { it.start <= key }.group
}
internal data class Outcome(val epoch: Long = 0, val sequence: Long = 0, val result: String = "")
internal data class Scan(val rows: Map<String, String>, val digest: String)
private data class Participant(val sequence: Long = 0, val prepared: Map<String, String?>? = null)

/**
 * The catalog serializes changes. An unfinished operation contains everything any gateway needs to finish it.
 * Optimistic readers validate the catalog again after reading participants, so they never publish a partial commit.
 */
internal class RangeDatabase(private val home: String, private val groups: Map<String, RangeGroup>) {
    private val coordinator = groups.getValue(home)
    private val prefix = "$home/"
    private val catalogKey = prefix + "catalog"
    private val participantKey = prefix + "participant"
    private val data = prefix + "data/"
    private val endOfData = prefix + "data0"
    private val initial = Catalog(ranges = listOf(Placement("", home)))

    private fun encode(value: Any): String = json.writeValueAsString(value)
    private fun load(raw: String?): Catalog = raw?.let { json.readValue(it, Catalog::class.java) } ?: initial
    private fun receiptKey(id: UUID) = prefix + "result/" + id
    private fun completed(id: UUID): Outcome? = coordinator.get(receiptKey(id))?.let { json.readValue(it, Outcome::class.java) }

    private fun ready(): Pair<String?, Catalog> {
        while (true) {
            val raw = coordinator.get(catalogKey)
            val state = load(raw)
            if (state.active == null) return raw to state
            advance(checkNotNull(raw), state, state.active)
        }
    }

    fun catalog() = ready().second

    fun receipt(id: UUID): Outcome? {
        completed(id)?.let { return it }
        ready()
        return completed(id)
    }

    private fun <T> read(epoch: Long?, action: (Catalog) -> T): T {
        while (true) {
            val (before, state) = ready()
            require(epoch == null || state.epoch == epoch) { "stale_epoch" }
            val result = action(state)
            if (coordinator.get(catalogKey) == before) return result
        }
    }

    fun get(key: String, epoch: Long? = null) = read(epoch) { state ->
        groups.getValue(state.owner(key)).get(data + key)
    }

    private fun walk(state: Catalog, low: String?, high: String?, limit: Int, visit: (String, String) -> Unit) {
        var remaining = limit
        for ((i, range) in state.ranges.withIndex()) {
            if (remaining == 0) break
            val stop = state.ranges.getOrNull(i + 1)?.start
            val start = maxOf(range.start, low ?: "")
            if ((high != null && start > high) || (stop != null && start >= stop)) continue
            val end = listOfNotNull(high, stop).minOrNull()?.let { data + it } ?: endOfData
            var cursor = data + start
            var exclusive = false
            while (remaining > 0) {
                val page = groups.getValue(range.group).page(cursor, exclusive, end, minOf(32, remaining))
                if (page.isEmpty()) break
                for ((physical, value) in page) {
                    val key = physical.removePrefix(data)
                    if (stop != null && key >= stop) break
                    visit(key, value)
                    remaining--
                }
                cursor = page.keys.last()
                if (cursor >= end) break
                exclusive = true
            }
        }
    }

    private fun scanAt(state: Catalog, low: String?, high: String?, limit: Int, collect: Boolean): Scan {
        val digest = MessageDigest.getInstance("SHA-256")
        val rows = linkedMapOf<String, String>()
        walk(state, low, high, limit) { key, value ->
            for (field in listOf(key, value)) {
                val bytes = field.encodeToByteArray()
                digest.update(ByteBuffer.allocate(4).putInt(bytes.size).array())
                digest.update(bytes)
            }
            if (collect) rows[key] = value
        }
        return Scan(rows, java.util.HexFormat.of().formatHex(digest.digest()))
    }

    fun scan(low: String?, high: String?, limit: Int, epoch: Long? = null): Scan {
        require(limit >= 0)
        return read(epoch) { scanAt(it, low, high, limit, true) }
    }

    fun query(sql: String, params: List<Any?>) = read(null) { state ->
        require(sql.trimStart().startsWith("SELECT", ignoreCase = true)) { "Expected SELECT" }
        val reader = object : KeyValueReader {
            override fun get(key: String) = groups.getValue(state.owner(key)).get(data + key)
            override fun scan(low: String?, high: String?) = buildMap {
                walk(state, low, high, Int.MAX_VALUE) { key, value -> put(key, value) }
            }
            override fun <T> consistentRead(read: () -> T) = read()
        }
        SqlSession(reader).use { it.query(sql, params) }
    }

    fun commit(id: UUID, epoch: Long, tx: Transaction): Outcome {
        for ((key, value) in tx.observed) checkRecord(key, value)
        for ((key, value) in tx.writes) checkRecord(key, value)
        for (p in tx.predicates) {
            p.low?.let { checkRecord(it, null) }
            p.high?.let { checkRecord(it, null) }
            require(p.digest.matches(Regex("[0-9a-f]{64}")))
        }
        val op = Operation(id.toString(), transaction = tx)
        require(encode(op).encodeToByteArray().size <= 32 * 1024) { "Range transaction exceeds 32 KiB" }
        return submit(id, epoch, op)
    }

    private fun checkRecord(key: String, value: String?) {
        require(key.encodeToByteArray(throwOnInvalidSequence = true).size <= 4096) { "Range key exceeds 4 KiB" }
        value?.encodeToByteArray(throwOnInvalidSequence = true)
    }

    fun split(id: UUID, epoch: Long, boundary: String, destination: String): Outcome {
        require(boundary.isNotEmpty())
        checkRecord(boundary, null)
        require(destination in groups) { "Missing destination group" }
        return submit(id, epoch, Operation(id.toString(), split = Split(boundary, destination)))
    }

    private fun submit(id: UUID, epoch: Long, op: Operation): Outcome {
        while (true) {
            val (raw, state) = ready()
            completed(id)?.let { return it }
            val split = op.split
            val exceedsCatalogSize = split != null && encode(state.ranges + Placement(split.boundary, split.destination))
                .encodeToByteArray().size > 16 * 1024
            val error = when {
                state.epoch != epoch -> "stale_epoch"
                exceedsCatalogSize -> "catalog_full"
                split != null && state.ranges.any { it.start == split.boundary || it.group == split.destination } -> "invalid_split"
                op.transaction?.single == true && touchedGroups(state, op.transaction).size > 1 -> "cross_range"
                else -> null
            }
            val guard = mapOf(catalogKey to raw, receiptKey(id) to null)
            if (error != null) {
                val outcome = Outcome(state.epoch, state.sequence, error)
                if (coordinator.compare(guard, mapOf(receiptKey(id) to encode(outcome)))) return outcome
            } else {
                val next = state.copy(sequence = Math.incrementExact(state.sequence), active = op)
                coordinator.compare(guard, mapOf(catalogKey to encode(next)))
            }
        }
    }

    private fun touchedGroups(state: Catalog, tx: Transaction): Set<String> = buildSet {
        (tx.writes.keys + tx.observed.keys).forEach { add(state.owner(it)) }
        for (range in tx.predicates) for ((i, place) in state.ranges.withIndex()) {
            val stop = state.ranges.getOrNull(i + 1)?.start
            if ((range.high == null || place.start <= range.high) &&
                (range.low == null || stop == null || stop > range.low)) add(place.group)
        }
    }

    private fun advance(raw: String, state: Catalog, op: Operation) {
        val split = op.split
        if (split != null) {
            migrate(raw, state, op, split)
            return
        }
        val tx = checkNotNull(op.transaction)
        val partitions = tx.writes.entries.groupBy { state.owner(it.key) }
        if (op.decision == null) {
            for ((owner, entries) in partitions) {
                prepare(groups.getValue(owner), state.sequence, entries.associate { data + it.key to it.value })
            }
            val matches = tx.observed.all { (key, value) -> groups.getValue(state.owner(key)).get(data + key) == value } &&
                tx.predicates.all { scanAt(state, it.low, it.high, Int.MAX_VALUE, false).digest == it.digest }
            val decided = state.copy(active = op.copy(decision = if (matches) "ok" else "conflict"))
            coordinator.compare(mapOf(catalogKey to raw), mapOf(catalogKey to encode(decided)))
            return
        }
        for (owner in partitions.keys) resolve(groups.getValue(owner), state.sequence, op.decision == "ok")
        finish(raw, state, op, op.decision)
    }

    private fun prepare(group: RangeGroup, seq: Long, writes: Map<String, String?>) {
        while (true) {
            val raw = group.get(participantKey)
            if (participant(raw).sequence >= seq) return
            if (group.compare(mapOf(participantKey to raw), mapOf(participantKey to encode(Participant(seq, writes))))) return
        }
    }

    private fun participant(raw: String?) = raw?.let { json.readValue(it, Participant::class.java) } ?: Participant()

    private fun resolve(group: RangeGroup, seq: Long, commit: Boolean) {
        while (true) {
            val raw = group.get(participantKey)
            val record = participant(raw)
            if (record.sequence > seq || record.prepared == null) return
            check(record.sequence == seq)
            val updates = if (commit) record.prepared else emptyMap()
            if (group.compare(mapOf(participantKey to raw), updates + (participantKey to encode(Participant(seq))))) return
        }
    }

    private fun finish(raw: String, state: Catalog, op: Operation, status: String) {
        val complete = state.copy(active = null)
        coordinator.compare(mapOf(catalogKey to raw), mapOf(catalogKey to encode(complete),
            receiptKey(UUID.fromString(op.id)) to encode(Outcome(complete.epoch, complete.sequence, status))))
    }

    private fun migrate(raw: String, state: Catalog, op: Operation, split: Split) {
        val source = groups.getValue(state.owner(split.boundary))
        val target = groups.getValue(split.destination)
        val page = source.page(data + split.boundary, false, endOfData, 1)
        if (page.isEmpty()) {
            val ranges = (state.ranges + Placement(split.boundary, split.destination)).sortedBy { it.start }
            finish(raw, state.copy(epoch = state.epoch + 1, ranges = ranges), op, "ok")
            return
        }
        // Each source group owns one contiguous interval. A copied row is removed only after the target acknowledges it.
        val row = page.entries.single()
        if (moveRow(target, state.sequence, row.key, row.value)) moveRow(source, state.sequence, row.key, null)
    }

    private fun moveRow(group: RangeGroup, seq: Long, key: String, value: String?): Boolean {
        val raw = group.get(participantKey)
        if (participant(raw).sequence > seq) return false
        return group.compare(mapOf(participantKey to raw), mapOf(participantKey to encode(Participant(seq)), key to value))
    }
}
