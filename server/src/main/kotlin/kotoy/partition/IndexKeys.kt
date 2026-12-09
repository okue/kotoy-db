package kotoy.partition

import com.fasterxml.jackson.databind.JsonNode
import kotoy.sql.IndexRange

/**
 * Secondary index entries: `container \0 path \0 value \0 item key`, one per indexed path an item has.
 *
 * The value is encoded so that key order is value order within a type, and types sort as Cosmos DB orders
 * them: null (`1`), booleans (`2`), numbers (`3`, as a sortable double in hex), strings (`4`). Arrays,
 * objects and missing values are not indexed. Strings keep their first [STRING_PREFIX] characters; a
 * scan is then a superset, and the query checks WHERE on every item it finds.
 */
internal object IndexKeys {
    private const val STRING_PREFIX = 256

    /** The entry that records which paths the indexes were built for. Item keys never start with it. */
    const val DEFINITION = "\uFFFFindexes\u0000"

    private fun tag(value: JsonNode): Char? = when {
        value.isNull -> '1'
        value.isBoolean -> '2'
        value.isNumber -> '3'
        value.isTextual -> '4'
        else -> null
    }

    /** The encoded value, or null for a value the index leaves out. */
    fun encode(value: JsonNode): String? {
        val tag = tag(value) ?: return null
        return tag + when (tag) {
            '1' -> ""
            '2' -> if (value.booleanValue()) "1" else "0"
            '3' -> {
                val number = value.doubleValue().let { if (it == 0.0) 0.0 else it }
                if (!number.isFinite()) return null
                val bits = java.lang.Double.doubleToLongBits(number)
                val sortable = if (bits < 0) bits.inv() else bits xor Long.MIN_VALUE
                java.lang.Long.toHexString(sortable).padStart(16, '0')
            }
            else -> escape(prefix(value.textValue()))
        }
    }

    private fun prefix(text: String): String {
        if (text.length <= STRING_PREFIX) return text
        val cut = if (Character.isHighSurrogate(text[STRING_PREFIX - 1])) STRING_PREFIX - 1 else STRING_PREFIX
        return text.substring(0, cut)
    }

    /** Keeps order while freeing U+0000 for the separator: U+0000 becomes 01 01 and U+0001 becomes 01 02. */
    private fun escape(text: String): String = buildString(text.length) {
        for (char in text) when (char) {
            '\u0000' -> append("\u0001\u0001")
            '\u0001' -> append("\u0001\u0002")
            else -> append(char)
        }
    }

    fun entry(container: String, path: String, value: JsonNode, itemKey: String): String? =
        if (value.isMissingNode) null else encode(value)?.let { "$container\u0000$path\u0000$it\u0000$itemKey" }

    /** The item key of an index entry. */
    fun itemKey(entry: String): String {
        val afterContainer = entry.indexOf('\u0000')
        val afterPath = entry.indexOf('\u0000', afterContainer + 1)
        return entry.substring(entry.indexOf('\u0000', afterPath + 1) + 1)
    }

    /** First and last index key, both included, that can hold a value in [range]; null if none can. */
    fun bounds(container: String, path: String, range: IndexRange): Pair<String, String>? {
        val prefix = "$container\u0000$path\u0000"
        val sample = range.low ?: range.high ?: return null
        val tag = tag(sample) ?: return null
        val low = range.low?.let { encode(it) ?: return null } ?: tag.toString()
        // Item keys never hold U+FFFF, so every entry of the last value sorts before it.
        val high = range.high?.let { (encode(it) ?: return null) + "\u0000\uFFFF" } ?: (tag + 1).toString()
        return (prefix + low) to (prefix + high)
    }
}
