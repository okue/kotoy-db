package kotoy.storage

/** Ordered UTF-8 string data readable by the SQL layer. */
interface KeyValueReader {
    fun get(key: String): String?

    /** Returns live entries in JVM string order, including both bounds. Null bounds are open. */
    fun scan(low: String? = null, high: String? = null): Map<String, String>

    fun firstEntries(limit: Int) = orderedScan(null, null, false, limit)

    /** Inclusive range, with the limit applied after resolving transaction-local changes. */
    fun orderedScan(low: String?, high: String?, descending: Boolean, limit: Int, valueEquals: String? = null): Map<String, String> {
        require(limit >= 0)
        val entries = scan(low, high).entries.toList()
        val ordered = if (descending) entries.asReversed() else entries
        return ordered.asSequence().filter { valueEquals == null || it.value == valueEquals }.take(limit).associate { it.toPair() }
    }

    /** All reads in the callback see a single state, including edits owned by the caller. */
    fun <T> consistentRead(read: () -> T): T

}

/** Serializable transactions are owned by the calling thread. */
interface KeyValueStore : KeyValueReader {
    fun put(key: String, value: String)
    fun delete(key: String)

    /** Atomically inserts a missing key and reports whether it was inserted. */
    fun putIfAbsent(key: String, value: String): Boolean

    /** Atomically replaces an existing value (null deletes it) and reports whether the key existed. */
    fun updateIfPresent(key: String, value: String?): Boolean

    fun begin()
    fun commit()
    fun rollback()
}
