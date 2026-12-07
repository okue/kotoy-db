package kotoy.storage.rocks

import kotoy.storage.Mutation
import kotoy.storage.MutationBatch
import kotoy.storage.DatabaseStore
import kotoy.storage.StorageEngine
import org.rocksdb.Checkpoint
import org.rocksdb.ColumnFamilyDescriptor
import org.rocksdb.ColumnFamilyOptions
import org.rocksdb.ColumnFamilyHandle
import org.rocksdb.Options
import org.rocksdb.DBOptions
import kotoy.storage.WritableTableRecords
import org.rocksdb.RocksDB
import org.rocksdb.WriteBatch
import org.rocksdb.WriteOptions
import java.nio.file.Files
import java.nio.file.Path
import java.util.TreeMap
import java.util.concurrent.locks.ReentrantLock
import kotlin.concurrent.withLock

/** All access, including autocommit operations, participates in the transaction lock. */
class RocksStore(private val directory: Path, createIfMissing: Boolean = true) : DatabaseStore, WritableTableRecords {
    companion object : StorageEngine {
        private const val DATA_DIRECTORY = "kotoy-rocks-v1"
        private val sqlFamily = "kotoy-sql-v1".encodeToByteArray()
        override fun open(directory: Path, createIfMissing: Boolean) = RocksStore(directory, createIfMissing)
    }

    private val lock = ReentrantLock(true)
    private var pending: TreeMap<String, Mutation>? = null
    private var pendingBytes = 0L
    private var closed = false
    private val families = mutableListOf<ColumnFamilyHandle>()
    private val pendingTables = TreeMap<String, Mutation>()
    private val db: RocksDB
    private val syncWrites: WriteOptions

    init {
        RocksDB.loadLibrary()
        if (createIfMissing) Files.createDirectories(directory)
        val path = directory.resolve(DATA_DIRECTORY)
        Files.list(directory).use { entries ->
            require(entries.allMatch { it == path }) {
                "Expected an empty directory or a kotoy RocksDB database."
            }
        }
        val create = createIfMissing && Files.notExists(path)
        require(create || Files.isRegularFile(path.resolve("CURRENT"))) { "Expected an existing database" }
        db = DBOptions().use { options ->
            ColumnFamilyOptions().use { family ->
                val names = if (create) listOf(RocksDB.DEFAULT_COLUMN_FAMILY) else
                    Options().use { RocksDB.listColumnFamilies(it, path.toString()) }
                require(names.all { it.contentEquals(RocksDB.DEFAULT_COLUMN_FAMILY) || it.contentEquals(sqlFamily) }) {
                    "Unexpected database column family"
                }
                val descriptors = names.sortedBy { it.contentEquals(sqlFamily) }.map { ColumnFamilyDescriptor(it, family) }
                RocksDB.open(options.setCreateIfMissing(create),
                    path.toString(), descriptors, families)
            }
        }
        syncWrites = WriteOptions().setSync(true)
    }

    override fun tableRecord(key: String) = lock.withLock {
        check(!closed)
        pendingTables[key]?.value ?: families.getOrNull(1)?.let { db.get(it, encodedKey(key))?.decodeToString() }
    }

    override fun tableRecords(prefix: String) = lock.withLock {
        check(!closed)
        val result = families.getOrNull(1)?.let { db.recordsWithPrefix(it, prefix) }.orEmpty().toSortedMap()
        for ((key, mutation) in pendingTables.tailMap(prefix)) {
            if (!key.startsWith(prefix)) break
            result[key] = requireNotNull(mutation.value)
        }
        result
    }

    override fun insertTableRecord(record: Mutation) = lock.withLock {
        requireNotNull(record.value)
        require(tableRecord(record.key) == null) { "Table or primary key already exists" }
        if (pending == null) {
            persist(MutationBatch(emptyList()), listOf(record))
        } else {
            require(pendingBytes + record.size <= MutationBatch.MAX_BYTES) { "Transaction exceeds 64 MiB" }
            pendingTables[record.key] = record
            pendingBytes += record.size
        }
    }

    override fun get(key: String): String? = lock.withLock {
        check(!closed)
        val bytes = encodedKey(key)
        pending?.get(key)?.let { return it.value }
        db.get(bytes)?.decodeToString()
    }

    override fun put(key: String, value: String) = update(key, value)
    override fun delete(key: String) = update(key, null)

    private fun update(key: String, value: String?) = lock.withLock {
        check(!closed)
        val mutation = Mutation(key, value)
        val writes = pending
        if (writes != null) {
            val total = pendingBytes - (writes[key]?.size ?: 0) + mutation.size
            require(total <= MutationBatch.MAX_BYTES) { "Transaction exceeds 64 MiB" }
            writes[key] = mutation
            pendingBytes = total
        } else {
            persist(MutationBatch(listOf(mutation)))
        }
    }

    override fun putIfAbsent(key: String, value: String): Boolean = lock.withLock {
        if (get(key) != null) return false
        put(key, value)
        true
    }

    override fun updateIfPresent(key: String, value: String?): Boolean = lock.withLock {
        if (get(key) == null) return false
        update(key, value)
        true
    }

    override fun scan(low: String?, high: String?) = orderedScan(low, high, false, Int.MAX_VALUE)

    override fun orderedScan(low: String?, high: String?, descending: Boolean, limit: Int, valueEquals: String?): Map<String, String> = lock.withLock {
        check(!closed)
        require(limit >= 0)
        val lower = low?.let(::encodedKey)
        val upper = high?.let(::encodedKey)
        if (limit == 0 || (low != null && high != null && low > high)) return emptyMap()
        val edits = pending?.let { writes ->
            val tail = if (low == null) writes else writes.tailMap(low, true)
            val range = if (high == null) tail else tail.headMap(high, true)
            (if (descending) range.descendingMap() else range).entries.iterator()
        }
        fun nextEdit() = if (edits != null && edits.hasNext()) edits.next() else null
        var edit = nextEdit()
        val result = LinkedHashMap<String, String>()
        db.newIterator().use { iter ->
            if (descending) {
                if (upper == null) iter.seekToLast() else iter.seekForPrev(upper)
            } else {
                if (lower == null) iter.seekToFirst() else iter.seek(lower)
            }
            fun currentKey(): String? {
                if (!iter.isValid) return null
                val k = iter.key().toString(Charsets.UTF_16BE)
                return k.takeIf { (low == null || it >= low) && (high == null || it <= high) }
            }
            var diskKey = currentKey()
            while (result.size < limit && (diskKey != null || edit != null)) {
                val change = edit
                val key = diskKey
                val takeEdit = change != null && (key == null ||
                    (if (descending) change.key >= key else change.key <= key))
                val visibleKey: String
                val visibleValue: String?
                if (takeEdit) {
                    visibleKey = change.key
                    visibleValue = change.value.value
                    edit = nextEdit()
                } else {
                    visibleKey = checkNotNull(key)
                    visibleValue = iter.value().decodeToString()
                }
                if (visibleValue != null && (valueEquals == null || visibleValue == valueEquals)) {
                    result[visibleKey] = visibleValue
                }
                if (result.size < limit && (!takeEdit || change.key == key)) {
                    if (descending) iter.prev() else iter.next()
                    diskKey = currentKey()
                }
            }
            iter.status()
        }
        result
    }

    override fun <T> consistentRead(read: () -> T): T = lock.withLock {
        check(!closed)
        read()
    }

    override fun begin() {
        lock.lock()
        try {
            check(!closed)
            check(pending == null) { "Nested transaction" }
            pending = TreeMap()
            pendingBytes = 0
        } catch (e: Throwable) {
            lock.unlock()
            throw e
        }
    }

    private fun ownedWrites(): TreeMap<String, Mutation> {
        check(lock.isHeldByCurrentThread) { "No transaction owned by this thread" }
        return checkNotNull(pending) { "No active transaction" }
    }

    override fun commit() {
        val writes = ownedWrites()
        try {
            if (writes.isEmpty() && pendingTables.isEmpty()) return
            persist(MutationBatch(writes.values), pendingTables.values)
        } finally {
            pending = null
            pendingTables.clear()
            lock.unlock()
        }
    }

    private fun persist(updates: MutationBatch, tables: Collection<Mutation> = emptyList()) {
        WriteBatch().use { batch ->
            batch.append(updates)
            if (tables.isNotEmpty() && families.size == 1) {
                ColumnFamilyOptions().use { families.add(db.createColumnFamily(ColumnFamilyDescriptor(sqlFamily, it))) }
            }
            for ((key, value) in tables) batch.put(families[1], encodedKey(key), requireNotNull(value).encodeToByteArray())
            db.write(syncWrites, batch)
        }
    }

    override fun rollback() {
        ownedWrites()
        pendingTables.clear()
        pending = null
        lock.unlock()
    }

    /** Create an independently openable kotoy database in a new directory. */
    override fun checkpoint(destination: Path) = lock.withLock {
        check(!closed && pending == null) { "Checkpoint requires a committed database" }
        val target = destination.toAbsolutePath().normalize()
        val parent = requireNotNull(target.parent).toRealPath()
        require(!parent.startsWith(directory.toRealPath())) { "Checkpoint must be outside the source database" }
        Files.createDirectory(target)
        try {
            Checkpoint.create(db).use { it.createCheckpoint(target.resolve(DATA_DIRECTORY).toString()) }
        } catch (e: Exception) {
            // Delete only an empty reservation. Keep any native diagnostics or partial output.
            try { Files.delete(target) } catch (cleanup: Exception) { e.addSuppressed(cleanup) }
            throw e
        }
    }

    override fun close() = lock.withLock {
        if (!closed) {
            if (pending != null) rollback()
            closed = true
            families.forEach { it.close() }
            db.close()
            syncWrites.close()
        }
    }
}
