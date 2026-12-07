package kotoy.storage.rocks

import kotoy.storage.MutationBatch
import kotoy.storage.validatedKeySize
import org.rocksdb.WriteBatch

internal fun encodedKey(key: String): ByteArray {
    validatedKeySize(key)
    return key.toByteArray(Charsets.UTF_16BE)
}

internal fun WriteBatch.append(batch: MutationBatch) {
    for ((key, value) in batch.mutations) {
        val bytes = key.toByteArray(Charsets.UTF_16BE)
        if (value == null) delete(bytes) else put(bytes, value.toByteArray(Charsets.UTF_8))
    }
}

internal fun org.rocksdb.RocksDB.recordsWithPrefix(
    family: org.rocksdb.ColumnFamilyHandle, prefix: String, namespace: ByteArray = byteArrayOf()
): Map<String, String> = newIterator(family).use { cursor ->
    val start = namespace + encodedKey(prefix)
    cursor.seek(start)
    val records = linkedMapOf<String, String>()
    while (cursor.isValid) {
        val key = cursor.key()
        if (key.size < start.size || start.indices.any { key[it] != start[it] }) break
        records[String(key, namespace.size, key.size - namespace.size, Charsets.UTF_16BE)] = cursor.value().decodeToString()
        cursor.next()
    }
    cursor.status()
    records
}
