package kotoy.storage

/** The final value for a key. A null value deletes it. */
data class Mutation(val key: String, val value: String?) {
    val size: Int

    init {
        val keySize = validatedKeySize(key)
        val valueSize = value?.encodeToByteArray(throwOnInvalidSequence = true)?.size ?: 0
        require(valueSize <= 16 * 1024 * 1024) { "Value exceeds 16 MiB" }
        size = 8 + keySize + valueSize
    }
}

internal fun validatedKeySize(key: String): Int {
    val size = key.encodeToByteArray(throwOnInvalidSequence = true).size
    require(size <= 65536) { "Key exceeds 64 KiB" }
    return size
}

/** Immutable, engine-independent updates in JVM key order. Empty batches can advance a log position. */
class MutationBatch(updates: Collection<Mutation>) {
    val mutations: List<Mutation>

    init {
        require(updates.sumOf { it.size.toLong() } <= MAX_BYTES) { "Transaction exceeds 64 MiB" }
        val ordered = updates.sortedBy { it.key }
        for (i in 1 until ordered.size) require(ordered[i - 1].key != ordered[i].key) { "Duplicate mutation key" }
        mutations = java.util.List.copyOf(ordered)
    }

    companion object {
        internal const val MAX_BYTES = 64L * 1024 * 1024
    }
}
