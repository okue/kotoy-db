package kotoy.raft

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.ratis.client.RaftClient
import org.apache.ratis.client.RaftClientConfigKeys
import org.apache.ratis.conf.RaftProperties
import org.apache.ratis.protocol.Message
import org.apache.ratis.protocol.RaftClientReply
import org.apache.ratis.protocol.RaftGroup
import org.apache.ratis.protocol.RaftPeerId
import org.apache.ratis.retry.RetryPolicies
import org.apache.ratis.util.TimeDuration
import java.io.IOException
import java.util.concurrent.TimeUnit

internal class ClusterClient(group: RaftGroup, private val member: Int) : AutoCloseable {
    private val properties = RaftProperties().also {
        RaftClientConfigKeys.Rpc.setRequestTimeout(it, TimeDuration.valueOf(3, TimeUnit.SECONDS))
    }
    private val client = RaftClient.newBuilder().setRaftGroup(group).setProperties(properties)
        .setLeaderId(peer(member)).setRetryPolicy(RetryPolicies.retryUpToMaximumCountWithFixedSleep(
            5, TimeDuration.valueOf(100, TimeUnit.MILLISECONDS))).build()
    private var observed = 0L

    private fun peer(number: Int): RaftPeerId {
        require(number in 1..3)
        return RaftPeerId.valueOf("n$number")
    }

    private fun result(reply: RaftClientReply): JsonNode {
        if (!reply.isSuccess) throw IOException("Request failed", reply.exception)
        return json.readTree(reply.message.content.newInput())
    }

    fun execute(command: JsonNode): JsonNode {
        val op = command.string("op")
        val mode = command.path("consistency").asText("strong")
        require(mode in setOf("strong", "session", "eventual"))
        if (op == "query" && !command.string("sql").trimStart().startsWith("SELECT", true)) {
            require(mode == "strong") { "SQL writes require strong consistency" }
            val write = command.deepCopy<ObjectNode>().put("op", "table_write")
            val receipt = execute(write)
            require(receipt.string("result") == "ok") { receipt.string("result") }
            val inserted = command.string("sql").trimStart().startsWith("INSERT", true)
            val response = receipt.deepCopy<ObjectNode>()
            response.set<JsonNode>("result", json.valueToTree(kotoy.sql.QueryResult(
                listOf("ROWCOUNT"), listOf(listOf(if (inserted) 1 else 0)))))
            return response
        }
        val replicaQuery = op == "query" || op == "tables"
        require(mode == "strong" || op == "get" || replicaQuery)
        val response = if (replicaQuery || mode != "strong") {
            readFromReplica(command, mode)
        } else {
            result(client.io().send(Message.valueOf(command.toString())))
        }
        observed = maxOf(observed, response.get("index").longValue())
        return response
    }

    private fun readFromReplica(command: JsonNode, mode: String): JsonNode {
        val target = peer(command.path("member").asInt(member))
        val minimum = when (mode) {
            "strong" -> result(client.io().send(Message.valueOf("""{"op":"barrier"}"""))).get("index").longValue()
            "session" -> observed
            else -> 0L
        }
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3)
        val request = command.deepCopy<ObjectNode>().put("minimum", minimum)
        val message = Message.valueOf(request.toString())
        while (true) {
            val row = result(client.io().sendStaleRead(message, 0, target))
            if (!row.has("behind")) return row
            if (System.nanoTime() >= deadline) throw IOException("Replica has not reached position $minimum")
            Thread.sleep(30)
        }
    }

    override fun close() = client.close()
}
