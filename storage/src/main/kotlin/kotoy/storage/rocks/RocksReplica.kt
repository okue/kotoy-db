package kotoy.storage.rocks

import kotoy.storage.Mutation
import kotoy.storage.ReplicaRead
import kotoy.storage.RequestReceipt
import kotoy.storage.MutationBatch
import kotoy.storage.ReplicatedStateMachine
import org.rocksdb.ColumnFamilyDescriptor
import org.rocksdb.ColumnFamilyHandle
import org.rocksdb.ColumnFamilyOptions
import org.rocksdb.DBOptions
import org.rocksdb.Options
import org.rocksdb.RocksDB
import org.rocksdb.WriteBatch
import org.rocksdb.WriteOptions
import java.nio.ByteBuffer
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID

/** Opens a replica state directory. The default column family holds user keys. */
class RocksReplica private constructor(
    private val db: RocksDB,
    private val handles: List<ColumnFamilyHandle>,
    private val syncWrites: WriteOptions,
) : ReplicatedStateMachine {
    companion object {
        private const val METADATA_FAMILY = "kotoy-replication-v1"
        private val positionKey = "last-applied".encodeToByteArray()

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

    override val lastApplied: Long
        @Synchronized get() {
            check(!closed)
            val bytes = db.get(handles[1], positionKey) ?: return 0L
            check(bytes.size == Long.SIZE_BYTES) { "Invalid applied index" }
            return ByteBuffer.wrap(bytes).long.also { check(it > 0) { "Invalid applied index" } }
        }

    @Synchronized
    override fun get(key: String): String? {
        check(!closed)
        return db.get(encodedKey(key))?.decodeToString()
    }

    @Synchronized
    override fun <T> consistentRead(read: () -> T): T {
        check(!closed)
        return read()
    }

    @Synchronized
    override fun scan(low: String?, high: String?): Map<String, String> {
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

    @Synchronized
    override fun readAtLeast(key: String, minimumIndex: Long): ReplicaRead? {
        require(minimumIndex >= 0)
        val applied = lastApplied
        return if (applied < minimumIndex) null else ReplicaRead(applied, get(key))
    }

    private fun recordKey(key: String) = byteArrayOf(2) + encodedKey(key)

    @Synchronized
    override fun rangeRecord(key: String): String? {
        check(!closed)
        return db.get(handles[1], recordKey(key))?.decodeToString()
    }

    @Synchronized
    override fun rangePage(start: String, exclusive: Boolean, end: String, limit: Int): Map<String, String> {
        check(!closed)
        val first = recordKey(start)
        val last = recordKey(end)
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

    @Synchronized
    override fun compareRangeRecords(index: Long, expected: MutationBatch, updates: MutationBatch): Boolean {
        if (!nextIndex(index)) return false
        val matches = expected.mutations.all { rangeRecord(it.key) == it.value }
        persist(index) { write ->
            if (matches) for ((key, value) in updates.mutations) {
                if (value == null) write.delete(handles[1], recordKey(key))
                else write.put(handles[1], recordKey(key), value.encodeToByteArray())
            }
        }
        return matches
    }

    private fun receiptKey(id: UUID): ByteArray = ByteBuffer.allocate(17)
        .put(1.toByte()).putLong(id.mostSignificantBits).putLong(id.leastSignificantBits).array()

    @Synchronized
    override fun receipt(requestId: UUID): RequestReceipt? {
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
            write.put(handles[1], positionKey, ByteBuffer.allocate(Long.SIZE_BYTES).putLong(index).array())
            db.write(syncWrites, write)
        }
    }

    @Synchronized
    override fun apply(index: Long, batch: MutationBatch): Boolean {
        if (!nextIndex(index)) return false
        persist(index) { it.append(batch) }
        return true
    }

    private val tableNamespace = byteArrayOf(3)

    @Synchronized
    override fun tableRecord(key: String) =
        db.get(handles[1], tableNamespace + encodedKey(key))?.decodeToString()

    @Synchronized
    override fun tableRecords(prefix: String) = db.recordsWithPrefix(handles[1], prefix, tableNamespace)

    @Synchronized
    override fun applyTableRequest(index: Long, record: Mutation?, requestId: UUID, result: String) =
        persistRequest(index, requestId, result) { write ->
            if (record != null) write.put(handles[1], tableNamespace + encodedKey(record.key),
                requireNotNull(record.value).encodeToByteArray())
        }

    @Synchronized
    override fun applyRequest(index: Long, batch: MutationBatch, requestId: UUID, result: String) =
        persistRequest(index, requestId, result) { it.append(batch) }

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

    @Synchronized
    override fun checkpoint(destination: Path) {
        check(!closed)
        org.rocksdb.Checkpoint.create(db).use { it.createCheckpoint(destination.toString()) }
    }

    @Synchronized
    override fun close() {
        if (closed) return
        closed = true
        handles.forEach { it.close() }
        db.close()
        syncWrites.close()
    }
}
