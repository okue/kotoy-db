package kotoy.raft.range

import com.fasterxml.jackson.databind.JsonNode
import kotoy.raft.ClusterClient
import kotoy.raft.json
import kotoy.raft.localGroup
import kotoy.sql.SqlSession
import kotoy.raft.string
import java.nio.file.Path
import java.util.UUID

/** The topology file maps stable Raft IDs to their three advertised loopback ports. */
internal fun rangeSession(path: Path) {
    val config = json.readTree(path.toFile())
    val home = UUID.fromString(config.string("coordinator")).toString()
    val clients = mutableListOf<ClusterClient>()
    try {
        val groups = config.path("groups").fields().asSequence().associate { (name, ports) ->
            val id = UUID.fromString(name)
            val group = localGroup(id, 1, ports.map { it.intValue() })
            val client = ClusterClient(group, 1)
            clients.add(client)
            id.toString() to RaftRangeGroup(client)
        }
        val db = RangeDatabase(home, groups)
        println("""{"ready":true}""")
        System.`in`.bufferedReader(Charsets.UTF_8).forEachLine { line ->
            val reply = try {
                mapOf("result" to db.execute(json.readTree(line)))
            } catch (e: Exception) {
                mapOf("error" to (e.message ?: e.javaClass.simpleName))
            }
            println(json.writeValueAsString(reply))
        }
    } finally {
        clients.reversed().forEach(ClusterClient::close)
    }
}

private fun JsonNode.epoch(): Long? = get("epoch")?.takeUnless { it.isNull }?.let {
    require(it.isIntegralNumber && it.canConvertToLong() && it.longValue() > 0)
    it.longValue()
}

private fun RangeDatabase.execute(cmd: JsonNode): Any? {
    fun id() = UUID.fromString(cmd.string("id"))
    val epoch = cmd.epoch()
    return when (cmd.string("op")) {
        "catalog" -> catalog()
        "query" -> {
            val params = cmd.path("params")
            require(params.isArray && params.all { it.isValueNode })
            val sql = cmd.string("sql")
            val bindings = params.map { json.treeToValue(it, Any::class.java) }
            consistentRead { reader ->
                require(sql.trimStart().startsWith("SELECT", ignoreCase = true)) { "Expected SELECT" }
                SqlSession(reader).use { it.query(sql, bindings) }
            }
        }
        "receipt" -> receipt(id())
        "get" -> get(cmd.string("key"), epoch)
        "scan" -> scan(cmd.get("low")?.textValue(), cmd.get("high")?.textValue(), cmd.path("limit").asInt(Int.MAX_VALUE), epoch)
        "split" -> split(id(), requireNotNull(epoch), cmd.string("boundary"), cmd.string("destination"))
        "commit" -> commit(id(), requireNotNull(epoch), json.treeToValue(cmd.get("transaction"), Transaction::class.java))
        else -> error("Unknown range operation")
    }
}
