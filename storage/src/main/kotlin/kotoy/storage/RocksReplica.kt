package kotoy.storage

import org.rocksdb.ColumnFamilyDescriptor
import org.rocksdb.ColumnFamilyHandle
import org.rocksdb.ColumnFamilyOptions
import org.rocksdb.DBOptions
import org.rocksdb.Options
import org.rocksdb.ReadOptions
import org.rocksdb.RocksDB
import org.rocksdb.RocksIterator
import org.rocksdb.Snapshot
import org.rocksdb.WriteBatch
import org.rocksdb.WriteOptions
import java.nio.ByteBuffer
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID
import java.util.concurrent.Semaphore

/** The first result of a request, kept so that a retry with the same request ID returns it again. */
data class RequestReceipt(val index: Long, val result: String)

/**
 * The state of one member of one Raft group, in its own RocksDB directory.
 *
 * - The default column family holds the items, keyed in JVM string order (UTF-16BE).
 * - The `kotoy-replication-v1` column family holds the applied log position, request receipts, the
 *   records of the partition (LSN, change feed, acknowledgements) and the secondary index entries.
 *
 * Every apply writes items, records and the applied position in one synchronous WriteBatch, so a crash
 * never leaves them out of step. An apply that only moves the position (a read, a barrier, a Ratis metadata
 * entry) is not synced: a crash may lose it, and replaying the log moves the position again. Log indexes
 * start at one. Long reads go through a [View], which needs no lock.
 */
class RocksReplica private constructor(
    private val db: RocksDB,
    private val handles: List<ColumnFamilyHandle>,
    private val syncWrites: WriteOptions,
) : AutoCloseable {
    companion object {
        private const val METADATA_FAMILY = "kotoy-replication-v1"
        private val positionKey = "last-applied".encodeToByteArray()
        /** Single-byte namespaces in the metadata family. */
        private const val RECEIPTS: Byte = 1
        private const val RECORDS: Byte = 2
        private const val INDEX: Byte = 3

        /** Opens the replica in [directory], creating it when the directory is empty. */
        fun open(directory: Path): RocksReplica {
            RocksDB.loadLibrary()
            Files.createDirectories(directory)
            val create = Files.list(directory).use { it.findAny().isEmpty }
            if (!create) {
                require(Files.isRegularFile(directory.resolve("CURRENT"))) { "Expected a replica database" }
                Options().use { options ->
                    val families = RocksDB.listColumnFamilies(options, directory.toString())
                    require(families.any { it.contentEquals(METADATA_FAMILY.encodeToByteArray()) }) {
                        "Expected replication metadata column family"
                    }
                }
            }
            DBOptions().use { options ->
                options.setCreateIfMissing(create).setCreateMissingColumnFamilies(create)
                ColumnFamilyOptions().use { family ->
                    val descriptors = listOf(
                        ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY, family),
                        ColumnFamilyDescriptor(METADATA_FAMILY.encodeToByteArray(), family),
                    )
                    val handles = mutableListOf<ColumnFamilyHandle>()
                    val db = RocksDB.open(options, directory.toString(), descriptors, handles)
                    return RocksReplica(db, handles, WriteOptions().setSync(true))
                }
            }
        }
    }

    private var closed = false

    /** For a batch that only moves the applied position; a later synced write makes it durable too. */
    private val positionOnly = WriteOptions()

    /** One permit per open [View]: [close] takes them all, so the database outlives every view. */
    private val views = Semaphore(Int.MAX_VALUE)

    /** The last applied log index, or 0 before the first. */
    val lastApplied: Long
        @Synchronized get() {
            check(!closed)
            val bytes = db.get(handles[1], positionKey) ?: return 0L
            check(bytes.size == Long.SIZE_BYTES) { "Invalid applied index" }
            return ByteBuffer.wrap(bytes).long.also { check(it > 0) { "Invalid applied index" } }
        }

    @Synchronized
    fun get(key: String): String? {
        check(!closed)
        return db.get(encodedKey(key))?.decodeToString()
    }

    /** All reads in the callback see a single state: no apply runs in between. */
    @Synchronized
    fun <T> consistentRead(read: () -> T): T {
        check(!closed)
        return read()
    }

    /** Live items in JVM string order, including both bounds. Null bounds are open. */
    @Synchronized
    fun scan(low: String? = null, high: String? = null): Map<String, String> {
        check(!closed)
        val lower = low?.let(::encodedKey)
        val upper = high?.let(::encodedKey)
        return db.newIterator().use { cursor ->
            if (lower == null) cursor.seekToFirst() else cursor.seek(lower)
            val result = linkedMapOf<String, String>()
            while (cursor.isValid) {
                val key = cursor.key()
                if (upper != null && java.util.Arrays.compareUnsigned(key, upper) > 0) break
                result[key.toString(Charsets.UTF_16BE)] = cursor.value().decodeToString()
                cursor.next()
            }
            cursor.status()
            result
        }
    }

    /** Pages one single-byte namespace of the metadata family, both bounds included unless start is exclusive. */
    private fun metadataPage(namespace: Byte, start: String, exclusive: Boolean, end: String, limit: Int): Map<String, String> {
        check(!closed)
        val first = byteArrayOf(namespace) + encodedKey(start)
        val last = byteArrayOf(namespace) + encodedKey(end)
        return db.newIterator(handles[1]).use { cursor ->
            val result = linkedMapOf<String, String>()
            cursor.seek(first)
            if (exclusive && cursor.isValid && first.contentEquals(cursor.key())) cursor.next()
            while (cursor.isValid && result.size < limit) {
                val key = cursor.key()
                if (java.util.Arrays.compareUnsigned(key, last) > 0) break
                result[String(key, 1, key.size - 1, Charsets.UTF_16BE)] = cursor.value().decodeToString()
                cursor.next()
            }
            cursor.status()
            result
        }
    }

    private fun receiptKey(id: UUID): ByteArray = ByteBuffer.allocate(17)
        .put(RECEIPTS).putLong(id.mostSignificantBits).putLong(id.leastSignificantBits).array()

    @Synchronized
    fun receipt(requestId: UUID): RequestReceipt? {
        check(!closed)
        val bytes = db.get(handles[1], receiptKey(requestId)) ?: return null
        check(bytes.size >= Long.SIZE_BYTES) { "Invalid request receipt" }
        return RequestReceipt(ByteBuffer.wrap(bytes).long, bytes.decodeToString(Long.SIZE_BYTES, bytes.size,
            throwOnInvalidSequence = true))
    }

    private fun nextIndex(index: Long): Boolean {
        require(index > 0) { "Log index must be positive" }
        val previous = lastApplied
        if (index <= previous) return false
        require(index == previous + 1) { "Expected log index ${previous + 1}, received $index" }
        return true
    }

    private fun persist(index: Long, append: (WriteBatch) -> Unit) {
        WriteBatch().use { write ->
            append(write)
            val options = if (write.count() == 0) positionOnly else syncWrites
            write.put(handles[1], positionKey, ByteBuffer.allocate(Long.SIZE_BYTES).putLong(index).array())
            db.write(options, write)
        }
    }

    /** Applies item mutations at [index]. Returns false for an already applied index; a gap fails unchanged. */
    @Synchronized
    fun apply(index: Long, batch: MutationBatch): Boolean {
        if (!nextIndex(index)) return false
        persist(index) { it.append(batch) }
        return true
    }

    private fun recordKey(key: String) = byteArrayOf(RECORDS) + encodedKey(key)

    /** One record of the partition, such as `lsn` or `feed/00000000000000000042`. */
    @Synchronized
    fun record(key: String): String? {
        check(!closed)
        return db.get(handles[1], recordKey(key))?.decodeToString()
    }

    /** Records from [start] to [end] in key order, at most [limit] of them. */
    @Synchronized
    fun records(start: String, exclusive: Boolean, end: String, limit: Int) =
        metadataPage(RECORDS, start, exclusive, end, limit)

    private fun indexKey(key: String) = byteArrayOf(INDEX) + encodedKey(key)

    /** Secondary index entries from [start] (unless [exclusive]) to [end] in key order, at most [limit] of them. */
    @Synchronized
    fun indexEntries(start: String, exclusive: Boolean, end: String, limit: Int): List<String> =
        metadataPage(INDEX, start, exclusive, end, limit).keys.toList()

    /**
     * The replica as it is now, to read from any thread without holding the replica: applies go on
     * meanwhile, and the view keeps showing this state (a RocksDB snapshot). Close it soon after use;
     * [close] waits for the views still open.
     */
    @Synchronized
    fun view(): View {
        check(!closed)
        views.acquireUninterruptibly()
        return View(db.snapshot)
    }

    /** One state of the replica, from [view]. Use it from one thread at a time. */
    inner class View internal constructor(private val snapshot: Snapshot) : AutoCloseable {
        private val options = ReadOptions().setSnapshot(snapshot)
        private var open = true

        fun get(key: String): String? {
            check(open)
            return db.get(options, encodedKey(key))?.decodeToString()
        }

        /** One record of the partition, as [RocksReplica.record] reads it. */
        fun record(key: String): String? {
            check(open)
            return db.get(handles[1], options, recordKey(key))?.decodeToString()
        }

        /**
         * Hands items to [visit] in key order, from [start] (left out when [exclusive]) through [end], until
         * [visit] returns false. `last` tells [visit] that no item follows in the range. Only the current
         * item is in memory.
         */
        fun visitItems(start: String, exclusive: Boolean, end: String, visit: (key: String, value: String, last: Boolean) -> Boolean) {
            check(open)
            visit(db.newIterator(options), byteArrayOf(), start, exclusive, end) { key, value, last -> visit(key, value.decodeToString(), last) }
        }

        /** Like [visitItems], over secondary index entries; [visit] may read items with [get]. */
        fun visitIndex(start: String, exclusive: Boolean, end: String, visit: (entry: String, last: Boolean) -> Boolean) {
            check(open)
            visit(db.newIterator(handles[1], options), byteArrayOf(INDEX), start, exclusive, end) { key, _, last -> visit(key, last) }
        }

        override fun close() {
            if (!open) return
            open = false
            options.close()
            db.releaseSnapshot(snapshot)
            views.release()
        }
    }

    private fun visit(cursor: RocksIterator, namespace: ByteArray, start: String, exclusive: Boolean, end: String,
                      visit: (key: String, value: ByteArray, last: Boolean) -> Boolean) = cursor.use {
        val first = namespace + encodedKey(start)
        val bound = namespace + encodedKey(end)
        fun current(): ByteArray? = if (cursor.isValid) cursor.key().takeIf { java.util.Arrays.compareUnsigned(it, bound) <= 0 } else null
        cursor.seek(first)
        if (exclusive && cursor.isValid && first.contentEquals(cursor.key())) cursor.next()
        var key = current()
        while (key != null) {
            val value = cursor.value()
            // Look one entry ahead, so that a caller stopping at the last one knows nothing is left.
            cursor.next()
            val following = current()
            if (!visit(String(key, namespace.size, key.size - namespace.size, Charsets.UTF_16BE), value, following == null)) break
            key = following
        }
        cursor.status()
    }

    /**
     * Replaces every secondary index entry with [entries], in one batch. The entries derive from the
     * items alone, so this changes no applied position: the caller rebuilds when the indexed paths change.
     */
    @Synchronized
    fun rebuildIndexes(entries: Collection<String>) {
        check(!closed)
        WriteBatch().use { write ->
            write.deleteRange(handles[1], byteArrayOf(INDEX), byteArrayOf((INDEX + 1).toByte()))
            for (entry in entries) write.put(handles[1], indexKey(entry), ByteArray(0))
            db.write(syncWrites, write)
        }
    }

    /**
     * Applies item mutations and partition records at [index] in one batch. With a request ID, a repeated
     * request changes nothing and returns its first receipt; without one, the result is not stored.
     * A request ID identifies one logical operation throughout the lifetime of this group.
     * [indexes] adds (non-null value) or removes secondary index entries. [receipts] stores or, for null,
     * removes the receipts of requests another member of the account applied first.
     */
    @Synchronized
    fun applyWrite(index: Long, items: MutationBatch, records: MutationBatch, requestId: UUID?,
        result: String, indexes: MutationBatch = MutationBatch(emptyList()),
        receipts: Map<UUID, String?> = emptyMap()): RequestReceipt {
        val update = { write: WriteBatch ->
            write.append(items)
            for ((key, value) in records.mutations) {
                if (value == null) write.delete(handles[1], recordKey(key))
                else write.put(handles[1], recordKey(key), value.encodeToByteArray())
            }
            for ((key, value) in indexes.mutations) {
                if (value == null) write.delete(handles[1], indexKey(key)) else write.put(handles[1], indexKey(key), ByteArray(0))
            }
            for ((id, stored) in receipts) {
                if (stored == null) write.delete(handles[1], receiptKey(id))
                else {
                    val bytes = stored.encodeToByteArray(throwOnInvalidSequence = true)
                    write.put(handles[1], receiptKey(id), ByteBuffer.allocate(Long.SIZE_BYTES + bytes.size).putLong(index).put(bytes).array())
                }
            }
        }
        if (requestId != null) return persistRequest(index, requestId, result, update)
        if (nextIndex(index)) persist(index, update)
        return RequestReceipt(index, result)
    }

    private fun persistRequest(index: Long, requestId: UUID, result: String, update: (WriteBatch) -> Unit): RequestReceipt {
        val next = nextIndex(index)
        val original = receipt(requestId)
        if (!next) {
            check(original != null && original.index <= index) { "Applied index has no matching request receipt" }
            return original
        }
        persist(index) { write ->
            if (original == null) {
                val bytes = result.encodeToByteArray(throwOnInvalidSequence = true)
                val record = ByteBuffer.allocate(Long.SIZE_BYTES + bytes.size).putLong(index).put(bytes)
                update(write)
                write.put(handles[1], receiptKey(requestId), record.array())
            }
        }
        return original ?: RequestReceipt(index, result)
    }

    /** Writes a RocksDB checkpoint (hard links where possible) into [destination]. */
    @Synchronized
    fun checkpoint(destination: Path) {
        check(!closed)
        org.rocksdb.Checkpoint.create(db).use { it.createCheckpoint(destination.toString()) }
    }

    @Synchronized
    override fun close() {
        if (closed) return
        closed = true
        // Views read on other threads, without the lock: the database goes only once they are closed.
        views.acquireUninterruptibly(Int.MAX_VALUE)
        handles.forEach { it.close() }
        db.close()
        syncWrites.close()
        positionOnly.close()
    }
}

private fun encodedKey(key: String): ByteArray {
    validatedKeySize(key)
    return key.toByteArray(Charsets.UTF_16BE)
}

private fun WriteBatch.append(batch: MutationBatch) {
    for ((key, value) in batch.mutations) {
        val bytes = key.toByteArray(Charsets.UTF_16BE)
        if (value == null) delete(bytes) else put(bytes, value.toByteArray(Charsets.UTF_8))
    }
}
