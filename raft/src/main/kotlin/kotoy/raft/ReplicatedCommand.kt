package kotoy.raft

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import kotoy.storage.Mutation
import kotoy.storage.MutationBatch
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString
import java.util.UUID

internal val json = ObjectMapper()

internal fun JsonNode.string(field: String): String {
    require(path(field).isTextual) { "Expected string field $field" }
    return get(field).textValue()
}

internal sealed interface ReplicatedCommand {
    data class Record(val key: String) : ReplicatedCommand
    data class Page(val start: String, val exclusive: Boolean, val end: String, val limit: Int) : ReplicatedCommand
    data class Compare(val expected: MutationBatch, val updates: MutationBatch) : ReplicatedCommand
    data object Barrier : ReplicatedCommand
    data class Receipt(val id: UUID) : ReplicatedCommand
    data class Commit(val id: UUID, val term: Long, val observed: MutationBatch, val writes: MutationBatch) : ReplicatedCommand
    data class TableWrite(val id: UUID, val sql: String, val params: List<Any?>) : ReplicatedCommand
    data class Update(val id: UUID, val batch: MutationBatch) : ReplicatedCommand
    data class Get(val key: String) : ReplicatedCommand
}

internal fun decodeCommand(content: ByteString): ReplicatedCommand {
    require(content.size() <= 512 * 1024) { "Encoded Raft command exceeds 512 KiB" }
    val command = json.readTree(content.newInput())
    fun batch(field: String): MutationBatch {
        val values = command.path(field)
        require(values.isObject) { "Expected object field $field" }
        return MutationBatch(values.fields().asSequence().map { (key, value) ->
            require(value.isTextual || value.isNull)
            Mutation(key, value.textValue())
        }.toList())
    }
    when (command.string("op")) {
        "table_write" -> {
            val sql = command.string("sql")
            val params = command.path("params")
            require(params.isArray && params.all { it.isValueNode })
            sql.encodeToByteArray(throwOnInvalidSequence = true)
            params.filter { it.isTextual }.forEach { it.textValue().encodeToByteArray(throwOnInvalidSequence = true) }
            return ReplicatedCommand.TableWrite(UUID.fromString(command.string("id")), sql,
                params.map { json.treeToValue(it, Any::class.java) })
        }
        "range_compare" -> return ReplicatedCommand.Compare(batch("expected"), batch("updates"))
        "range_record" -> return ReplicatedCommand.Record(Mutation(command.string("key"), null).key)
        "range_page" -> {
            val start = Mutation(command.string("start"), null).key
            val end = Mutation(command.string("end"), null).key
            val limit = command.path("limit").asInt()
            require(limit in 1..32)
            return ReplicatedCommand.Page(start, command.path("exclusive").asBoolean(), end, limit)
        }
        "barrier" -> return ReplicatedCommand.Barrier
        "receipt" -> return ReplicatedCommand.Receipt(UUID.fromString(command.string("id")))
        "commit" -> {
            val term = command.path("term")
            require(term.isIntegralNumber && term.canConvertToLong() && term.longValue() > 0)
            return ReplicatedCommand.Commit(UUID.fromString(command.string("id")), term.longValue(), batch("observed"), batch("writes"))
        }
    }
    val key = command.string("key")
    val value = when (command.string("op")) {
        "get" -> {
            // Validate all client input before it can enter the log.
            Mutation(key, null)
            return ReplicatedCommand.Get(key)
        }
        "put" -> command.string("value")
        "delete" -> null
        else -> error("Expected put, delete or get")
    }
    return ReplicatedCommand.Update(UUID.fromString(command.string("id")), MutationBatch(listOf(Mutation(key, value))))
}
