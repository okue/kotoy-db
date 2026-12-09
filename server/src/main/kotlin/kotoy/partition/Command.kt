package kotoy.partition

import com.fasterxml.jackson.databind.JsonNode
import kotoy.storage.Mutation
import kotoy.storage.MutationBatch
import kotoy.topology.json
import kotoy.topology.string
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString
import java.util.UUID

internal sealed interface ReplicatedCommand {
    /** An empty log entry; its reply carries the term and position once it is committed. */
    data object Barrier : ReplicatedCommand

    /**
     * Document writes accepted only by the write region of [epoch]; the partition assigns the next LSN.
     * [regions] are the account's other regions. With a bound, the write is refused while one of them
     * lags too far behind (bounded staleness). [noLease] marks a write the leader took without a lease from the
     * control plane: every member refuses it the same way.
     */
    data class DocWrite(val id: UUID, val ts: Long, val ops: List<DocOp>, val regions: List<String>,
        val bound: Bound? = null, val epoch: Long = 0, val noLease: Boolean = false) : ReplicatedCommand
    /** Feed entries from the write region of [epoch], applied in LSN order by another region. */
    data class DocReplicate(val first: Long, val global: Long, val entries: List<FeedEntry>, val epoch: Long = 0) : ReplicatedCommand
    /** Another region reports to the write region of [epoch] that it has applied every LSN up to [lsn]. */
    data class DocAck(val region: String, val lsn: Long, val regions: List<String>, val epoch: Long = 0) : ReplicatedCommand
    /**
     * Starts [epoch] in this region: [writer] accepts the partition's writes from LSN [start] on. The new
     * write region ([role] `writer`) continues from its own LSN; another region (`replica`) first undoes
     * every LSN where its entries differ from the new write region's, whose epochs [history] gives, and then
     * replays its feed.
     */
    data class DocEpoch(val epoch: Long, val writer: String, val start: Long, val role: String,
        val history: List<EpochStart>) : ReplicatedCommand
    /** Stops (or, when [fenced] is false, resumes) writes in the write region of [epoch], before a planned failover. */
    data class DocFence(val epoch: Long, val fenced: Boolean) : ReplicatedCommand
    /**
     * A linearizable read within this region: one item by [key], or the items under [prefix] that pass
     * [filter] (a query's WHERE clause).
     */
    data class DocRead(val key: String?, val prefix: String?, val filter: ItemFilter? = null) : ReplicatedCommand
}

private fun mutations(values: JsonNode, field: String): MutationBatch {
    require(values.isObject) { "Expected object field $field" }
    return MutationBatch(values.fields().asSequence().map { (key, value) ->
        require(value.isTextual || value.isNull)
        Mutation(key, value.textValue())
    }.toList())
}

private fun JsonNode.long(field: String, minimum: Long = 0): Long {
    val node = path(field)
    require(node.isIntegralNumber && node.canConvertToLong() && node.longValue() >= minimum) { "Expected integer field $field" }
    return node.longValue()
}

private val documentKinds = setOf("create", "upsert", "replace", "delete")

/** The regions other than the write region, which acknowledge what they have applied. */
private fun regions(node: JsonNode): List<String> {
    val regions = node.path("regions")
    require(regions.isArray && regions.size() <= 16 && regions.all { it.isTextual && it.textValue().isNotEmpty() }) {
        "Expected a list of region names"
    }
    return regions.map { it.textValue() }.distinct()
}

internal fun decodeCommand(content: ByteString): ReplicatedCommand {
    require(content.size() <= 512 * 1024) { "Encoded Raft command exceeds 512 KiB" }
    return decode(json.readTree(content.newInput()))
}

private fun decode(command: JsonNode): ReplicatedCommand = when (command.string("op")) {
    "barrier" -> ReplicatedCommand.Barrier
    "doc_write" -> {
        val ops = command.path("ops")
        require(ops.isArray && ops.size() in 1..100) { "Expected 1 to 100 operations" }
        val decoded = ops.map { op ->
            val kind = op.string("kind")
            require(kind in documentKinds) { "Unknown document operation $kind" }
            val key = Mutation(op.string("key"), null).key
            val doc = if (kind == "delete") null else op.string("doc").also {
                require(json.readTree(it).isObject) { "Document must be a JSON object" }
            }
            val ifMatch = op.get("if_match")?.takeUnless { it.isNull }?.let { op.long("if_match", 1) }
            DocOp(kind, key, doc, ifMatch)
        }
        require(decoded.map { it.key }.toSet().size == decoded.size) { "An item appears twice in one batch" }
        require(decoded.sumOf { it.doc?.encodeToByteArray(throwOnInvalidSequence = true)?.size ?: 0 } <= 256 * 1024) {
            "Documents in one batch exceed 256 KiB"
        }
        val bound = command.get("bound")?.takeUnless { it.isNull }?.let {
            Bound(it.long("versions", 1), it.long("millis", 1))
        }
        ReplicatedCommand.DocWrite(UUID.fromString(command.string("id")), command.long("ts"), decoded, regions(command), bound,
            command.path("epoch").asLong(0), command.path("no_lease").asBoolean(false))
    }
    "doc_replicate" -> {
        val entries = command.path("entries")
        require(entries.isArray)
        ReplicatedCommand.DocReplicate(command.long("first", 1), command.long("global"), entries.map {
            FeedEntry(it.long("ts"), mutations(it.path("writes"), "writes"), it.path("epoch").asLong(0),
                it.get("id")?.takeUnless { id -> id.isNull }?.let { id -> UUID.fromString(id.textValue()) },
                it.get("result")?.takeUnless { result -> result.isNull }?.textValue())
        }, command.path("epoch").asLong(0))
    }
    "doc_ack" -> ReplicatedCommand.DocAck(command.string("region"), command.long("lsn"), regions(command), command.path("epoch").asLong(0))
    "doc_epoch" -> {
        val role = command.string("role")
        require(role in setOf("writer", "replica")) { "Expected role writer or replica" }
        require(role == "writer" || command.path("history").isArray) { "A replica needs the write region's history" }
        ReplicatedCommand.DocEpoch(command.long("epoch", 1), command.string("writer"), command.long("start"), role,
            epochHistory(command.path("history")))
    }
    "doc_fence" -> ReplicatedCommand.DocFence(command.long("epoch"), command.path("fenced").asBoolean(true))
    "doc_read" -> {
        val key = command.get("key")?.takeUnless { it.isNull }?.let { Mutation(command.string("key"), null).key }
        val prefix = command.get("prefix")?.takeUnless { it.isNull }?.let { Mutation(command.string("prefix"), null).key }
        require((key == null) != (prefix == null)) { "Expected key or prefix" }
        val filter = itemFilter(command)
        require(filter == null || prefix != null) { "A query reads a prefix" }
        ReplicatedCommand.DocRead(key, prefix, filter)
    }
    else -> throw IllegalArgumentException("Unknown command ${command.string("op")}")
}
