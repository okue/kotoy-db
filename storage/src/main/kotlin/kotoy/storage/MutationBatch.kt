package kotoy.storage

/** The final value for a key. A null value deletes it. Keys and values must be valid UTF-16. */
data class Mutation(val key: String, val value: String?) {
    init {
        validatedKeySize(key)
        value?.encodeToByteArray(throwOnInvalidSequence = true)
    }
}

internal fun validatedKeySize(key: String): Int {
    val size = key.encodeToByteArray(throwOnInvalidSequence = true).size
    require(size <= 65536) { "Key exceeds 64 KiB" }
    return size
}

/** Immutable updates in JVM key order. An empty batch still advances the log position. */
class MutationBatch(updates: Collection<Mutation>) {
    val mutations: List<Mutation>

    init {
        val ordered = updates.sortedBy { it.key }
        for (i in 1 until ordered.size) require(ordered[i - 1].key != ordered[i].key) { "Duplicate mutation key" }
        mutations = java.util.List.copyOf(ordered)
    }
}
