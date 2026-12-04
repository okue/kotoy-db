package kotoy.raft.range

import kotoy.raft.ClusterClient
import kotoy.raft.json

/** Each operation is ordered by the target group's quorum. CAS includes every record in one batch. */
internal interface RangeGroup {
    fun get(key: String): String?
    fun page(start: String, exclusive: Boolean, end: String, limit: Int): Map<String, String>
    fun compare(expected: Map<String, String?>, updates: Map<String, String?>): Boolean
}

internal class RaftRangeGroup(private val client: ClusterClient) : RangeGroup {
    private fun request(vararg fields: Pair<String, Any>) = client.execute(json.valueToTree(mapOf(*fields)))
    override fun get(key: String) = request("op" to "range_record", "key" to key)["value"].textValue()

    override fun page(start: String, exclusive: Boolean, end: String, limit: Int): Map<String, String> =
        request("op" to "range_page", "start" to start, "exclusive" to exclusive,
            "end" to end, "limit" to limit)["rows"].fields().asSequence().associate { it.key to it.value.textValue() }

    override fun compare(expected: Map<String, String?>, updates: Map<String, String?>): Boolean =
        request("op" to "range_compare", "expected" to expected, "updates" to updates)["matched"].booleanValue()
}
