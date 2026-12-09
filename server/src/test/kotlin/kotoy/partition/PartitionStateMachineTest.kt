package kotoy.partition

import com.fasterxml.jackson.databind.JsonNode
import kotoy.storage.RocksReplica
import kotoy.topology.itemKey
import kotoy.topology.json
import kotoy.topology.partitionPrefix
import org.apache.ratis.proto.RaftProtos.LogEntryProto
import org.apache.ratis.proto.RaftProtos.RaftPeerRole
import org.apache.ratis.proto.RaftProtos.StateMachineLogEntryProto
import org.apache.ratis.statemachine.TransactionContext
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.util.UUID
import java.util.concurrent.TimeUnit

class PartitionStateMachineTest {
    @get:Rule val folder = TemporaryFolder()

    private var snapshots: ReplicaSnapshots? = null
    private val machine by lazy {
        PartitionStateMachine { ReplicaSnapshots(folder.newFolder().toPath(), RocksReplica::open).also { snapshots = it } }
    }
    /** The next Ratis log index; the replica counts from one more. */
    private var index = 0L

    @After fun close() {
        snapshots?.close()
    }

    /** Applies [command] as the member of [role] would, and returns its reply once the member gives it. */
    private fun apply(command: Any, role: RaftPeerRole = RaftPeerRole.LEADER): () -> JsonNode {
        val entry = LogEntryProto.newBuilder().setTerm(1).setIndex(index++).setStateMachineLogEntry(
            StateMachineLogEntryProto.newBuilder().setLogData(ByteString.copyFromUtf8(command.toString()))).build()
        val reply = machine.applyTransaction(TransactionContext.newBuilder().setStateMachine(machine).setServerRole(role).setLogEntry(entry).build())
        return { json.readTree(reply.get(10, TimeUnit.SECONDS).content.toStringUtf8()) }
    }

    private fun upsert(vararg ids: String) = json.createObjectNode().put("op", "doc_write").put("id", UUID.randomUUID().toString())
        .put("ts", 1).also { command ->
            command.putArray("regions")
            val ops = command.putArray("ops")
            ids.forEach { ops.addObject().put("kind", "upsert").put("key", itemKey("c", "p", it)).put("doc", """{"id":"$it"}""") }
        }

    private val query = json.createObjectNode().put("op", "doc_read").put("prefix", partitionPrefix("c", "p")).put("query", "SELECT * FROM c")

    @Test fun aLogReadAnswersFromItsPlaceInTheLogAndOnlyTheMemberThatTookItReads() {
        apply(upsert("a", "b"))
        val read = apply(query)
        // Applied right after the read; whenever the read's scan runs, it sees the partition as it was at its place.
        apply(upsert("c"))
        val reply = read()
        assertEquals(1L, reply.get("lsn").longValue())
        assertEquals(listOf("a", "b"), reply.at("/result/items").map { it.get(1).get("id").textValue() })
        val point = apply(json.createObjectNode().put("op", "doc_read").put("key", itemKey("c", "p", "c")))()
        assertEquals(2L, point.get("lsn").longValue())
        assertEquals(setOf(itemKey("c", "p", "c")), point.get("items").fieldNames().asSequence().toSet())
        val follower = apply(query, RaftPeerRole.FOLLOWER)()
        assertTrue(follower.path(UNANSWERED).asBoolean())
        assertEquals(setOf("index", UNANSWERED), follower.fieldNames().asSequence().toSet())
        // The read still took its place: the next entry applies after it.
        assertEquals(3, apply(query)().at("/result/items").size())
    }
}
