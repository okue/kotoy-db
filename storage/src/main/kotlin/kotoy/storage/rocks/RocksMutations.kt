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
