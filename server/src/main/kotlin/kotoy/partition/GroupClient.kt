package kotoy.partition

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode
import kotoy.topology.json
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

/**
 * Sends JSON commands to one Raft group, starting with [member] as the presumed leader.
 * A command for the log is retried [retries] times, 100 ms apart; each attempt waits up to [timeoutMs].
 * A read from one named member is tried once and waits up to [readTimeoutMs]: a member that does not
 * answer, such as a paused process, fails fast so that the caller can ask the next member. It must exceed
 * the longest `wait_ms` a read asks a member to wait (1 s).
 */
internal class GroupClient(
    group: RaftGroup,
    member: Int,
    timeoutMs: Long = 3_000,
    retries: Int = 5,
    readTimeoutMs: Long = 2_000,
) : AutoCloseable {
    private val client = client(group, member, timeoutMs, retries)
    private val reader = client(group, member, readTimeoutMs, 0)

    private fun client(group: RaftGroup, member: Int, timeoutMs: Long, retries: Int): RaftClient {
        val properties = RaftProperties().also {
            RaftClientConfigKeys.Rpc.setRequestTimeout(it, TimeDuration.valueOf(timeoutMs, TimeUnit.MILLISECONDS))
        }
        return RaftClient.newBuilder().setRaftGroup(group).setProperties(properties).setLeaderId(peer(member))
            .setRetryPolicy(RetryPolicies.retryUpToMaximumCountWithFixedSleep(
                retries, TimeDuration.valueOf(100, TimeUnit.MILLISECONDS))).build()
    }

    private fun peer(number: Int): RaftPeerId {
        require(number in 1..3)
        return RaftPeerId.valueOf("n$number")
    }

    /** The reply as JSON. An object reply also names the member that answered, as `member`. */
    private fun result(reply: RaftClientReply): JsonNode {
        if (!reply.isSuccess) throw IOException("Request failed", reply.exception)
        val node = json.readTree(reply.message.content.newInput())
        val answered = reply.serverId?.toString()?.removePrefix("n")?.toIntOrNull()
        if (node is ObjectNode && answered != null && !node.has("member")) node.put("member", answered)
        return node
    }

    /** Orders the command through the group's log and returns the leader's reply. */
    fun submit(command: JsonNode): JsonNode = result(client.io().send(Message.valueOf(command.toString())))

    /** Asks one member to answer from its applied state without contacting the leader. */
    fun readMember(command: JsonNode, member: Int): JsonNode =
        result(reader.io().sendStaleRead(Message.valueOf(command.toString()), 0, peer(member)))

    override fun close() {
        client.close()
        reader.close()
    }
}
