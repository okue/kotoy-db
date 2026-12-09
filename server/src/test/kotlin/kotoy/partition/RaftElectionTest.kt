package kotoy.partition

import kotoy.topology.json
import kotoy.topology.itemKey
import kotoy.topology.partitionPrefix
import kotoy.topology.raftGroup
import org.apache.ratis.client.RaftClient
import org.apache.ratis.client.RaftClientConfigKeys
import org.apache.ratis.conf.RaftProperties
import org.apache.ratis.protocol.Message
import org.apache.ratis.protocol.RaftPeerId
import org.apache.ratis.retry.RetryPolicies
import org.apache.ratis.util.TimeDuration
import java.io.IOException
import org.apache.ratis.protocol.RaftGroupId
import org.apache.ratis.server.RaftServer
import org.junit.Assert.*
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.net.ServerSocket
import java.util.UUID
import java.util.concurrent.TimeUnit

class RaftElectionTest {
    @get:Rule val folder = TemporaryFolder()

    private companion object {
        /** Every item lives in one logical partition, so a prefix read returns all of them. */
        val PREFIX = partitionPrefix("c", "p")
    }

    private fun docWrite(kind: String, id: String, value: String?): String {
        val command = json.createObjectNode().put("op", "doc_write").put("id", UUID.randomUUID().toString())
            .put("ts", System.currentTimeMillis())
        command.putArray("regions")
        val op = command.putArray("ops").addObject().put("kind", kind).put("key", itemKey("c", "p", id))
        if (value != null) op.put("doc", json.writeValueAsString(mapOf("v" to value)))
        return command.toString()
    }

    private fun upsert(id: String, value: String) = docWrite("upsert", id, value)
    private fun delete(id: String) = docWrite("delete", id, null)
    private fun read(id: String) = json.createObjectNode().put("op", "doc_read").put("key", itemKey("c", "p", id))

    /** The item's "v" from a doc_read reply, or null when the item is absent. */
    private fun value(reply: String, id: String): String? =
        json.readTree(reply).path("items").get(itemKey("c", "p", id))?.let { json.readTree(it.textValue()).get("v").textValue() }

    private fun await(description: String, condition: () -> Boolean) {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30)
        while (!condition()) {
            assertTrue("Timed out waiting for $description", System.nanoTime() < deadline)
            Thread.sleep(50)
        }
    }

    @Test fun leaderIsReplacedAndCatchesUpFromItsOriginalDirectory() {
        val sockets = List(3) { ServerSocket(0) }
        val addresses = sockets.mapIndexed { index, socket -> index + 1 to "127.0.0.1:${socket.localPort}" }.toMap()
        sockets.forEach { it.close() }
        val group = UUID.randomUUID()
        val id = RaftGroupId.valueOf(group)
        val dirs = List(3) { folder.newFolder().toPath() }
        val nodes = mutableMapOf<Int, RaftServer>()
        val partition = PeerPartition()
        val config = RaftProperties().also {
            org.apache.ratis.server.RaftServerConfigKeys.Log.setSegmentSizeMax(it,
                org.apache.ratis.util.SizeInBytes.valueOf("64KB"))
        }
        fun start(member: Int) { nodes[member] = startMember(dirs[member - 1], group, member, addresses, PartitionOptions(), partition.parameters("n$member"), RaftProperties(config)) }
        fun leader() = nodes.entries.singleOrNull { it.value.getDivision(id).info.isLeaderReady }
        fun request(member: Int, command: Any, local: Boolean = false): String {
            val props = RaftProperties()
            RaftClientConfigKeys.Rpc.setRequestTimeout(props, TimeDuration.valueOf(3, TimeUnit.SECONDS))
            RaftClient.newBuilder().setRaftGroup(raftGroup(group, addresses)).setProperties(props)
                .setLeaderId(RaftPeerId.valueOf("n$member")).setRetryPolicy(RetryPolicies.noRetry())
                .build().use { client ->
                    val message = Message.valueOf(command.toString())
                    val reply = if (local) client.io().sendStaleRead(message, 0, RaftPeerId.valueOf("n$member")) else client.io().send(message)
                    if (!reply.isSuccess) throw IOException("Raft request failed", reply.exception)
                    return reply.message.content.toStringUtf8()
                }
        }
        val write = upsert("k", "確定")
        val get = read("k")
        try {
            (1..3).forEach(::start)
            await("initial election") { leader() != null }
            val first = leader()!!
            partition.loseClientReply.set(true)
            assertThrows(IOException::class.java) { request(first.key, write) }
            val barrier = json.readTree(request(first.key, """{"op":"barrier"}""")).get("index").longValue()
            // The resend returns the receipt stored when the lost request was applied, before the barrier.
            val receipt = request(first.key, write)
            assertTrue(json.readTree(receipt).get("index").longValue() < barrier)
            assertEquals(1L, json.readTree(receipt).get("result").get("lsn").longValue())
            assertEquals(1L, json.readTree(request(first.key, get)).get("lsn").longValue())
            val original = first.value.getDivision(id)
            val firstTerm = original.info.currentTerm
            val firstIndex = original.raftLog.lastCommittedIndex
            nodes.remove(first.key)!!.close()
            await("election and commit by surviving majority") {
                val new = leader()?.value?.getDivision(id)
                new != null && new.info.currentTerm > firstTerm && new.raftLog.lastCommittedIndex > firstIndex
            }
            val elected = leader()!!
            assertEquals("確定", value(request(elected.key, get), "k"))
            request(elected.key, delete("k"))
            assertEquals(receipt, request(elected.key, write))
            assertNull(value(request(elected.key, get), "k"))
            val term = elected.value.getDivision(id).info.currentTerm
            val index = elected.value.getDivision(id).raftLog.lastCommittedIndex
            assertThrows(IllegalArgumentException::class.java) {
                startMember(dirs[first.key - 1], UUID.randomUUID(), first.key, addresses)
            }
            start(first.key)
            await("old leader to replicate the new term's committed entry") {
                val recovered = nodes.getValue(first.key).getDivision(id)
                recovered.info.leaderId == elected.value.id && recovered.info.currentTerm == term &&
                    recovered.raftLog.lastCommittedIndex >= index
            }
            nodes.values.forEach { it.close() }
            nodes.clear()
            (1..3).forEach(::start)
            await("election above the persisted term and log after full restart") {
                val recovered = leader()?.value?.getDivision(id)
                recovered != null && recovered.info.currentTerm > term && recovered.raftLog.lastCommittedIndex > index
            }
            val lastLeader = leader()!!.key
            assertEquals(receipt, request(lastLeader, write))
            assertNull(value(request(lastLeader, get), "k"))
            partition.isolated = "n$lastLeader"
            val started = System.nanoTime()
            var attempts = 0
            var errors = 0
            val majority = nodes.keys.filter { it != lastLeader }
            var active = majority.first()
            val replacement = upsert("k", "majority")
            await("majority commits an update during partition") {
                active = majority[attempts % majority.size]
                attempts++
                try {
                    request(active, replacement)
                    true
                } catch (_: IOException) { errors++; false }
            }
            println("partition: first majority success after ${(System.nanoTime()-started)/1_000_000} ms; " +
                "$errors failed of $attempts update attempts")
            assertThrows(IOException::class.java) { request(lastLeader, get) }
            assertNull(value(request(lastLeader, get, local = true), "k"))
            val minimum = json.readTree(request(active, get)).get("lsn").longValue()
            val behind = request(lastLeader, read("k").put("min_lsn", minimum).toString(), local = true)
            assertTrue(json.readTree(behind).has("behind"))
            assertThrows(IOException::class.java) { request(lastLeader, write) }
            assertEquals(receipt, request(active, write))
            val slowIndex = nodes.getValue(lastLeader).getDivision(id).raftLog.lastCommittedIndex
            val large = "a".repeat(40_000)
            repeat(6) { request(active, upsert("bulk", large)) }
            val maj = nodes.getValue(active).getDivision(id)
            val snapshotIndex = RaftClient.newBuilder().setRaftGroup(raftGroup(group, addresses))
                .setProperties(RaftProperties()).build().use { client ->
                    val reply = client.getSnapshotManagementApi(RaftPeerId.valueOf("n$active")).create(15_000)
                    assertTrue(reply.isSuccess)
                    reply.logIndex
                }
            await("log truncation beyond isolated member") { maj.raftLog.startIndex > slowIndex + 1 }
            request(active, upsert("tail", "after snapshot"))
            partition.interruptInstallAt = "n$lastLeader"
            partition.isolated = null
            assertTrue("snapshot transfer attempted", partition.interrupted.await(20, TimeUnit.SECONDS))
            assertNull(value(request(lastLeader, get, local = true), "k"))
            nodes.remove(lastLeader)!!.close()
            partition.interruptInstallAt = null
            start(lastLeader)
            val everything = json.createObjectNode().put("op", "doc_read").put("prefix", PREFIX).toString()
            await("all nodes converge on the same items and LSN") {
                val reads = nodes.keys.map { json.readTree(request(it, everything, local = true)) }
                reads.distinct().size == 1 && value(reads.first().toString(), "k") == "majority"
            }
            val items = json.readTree(request(lastLeader, everything, local = true)).get("items")
            assertEquals(listOf("bulk", "k", "tail").map { PREFIX + it }, items.fieldNames().asSequence().toList())
            val slow = nodes.getValue(lastLeader).getDivision(id)
            assertTrue(slow.raftLog.snapshotIndex >= snapshotIndex)
            assertEquals("after snapshot", value(request(lastLeader, read("tail").toString(), local = true), "tail"))
            assertEquals(receipt, request(active, write))
        } finally {
            nodes.values.forEach { it.close() }
        }
    }
}
