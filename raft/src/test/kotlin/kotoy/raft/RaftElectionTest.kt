package kotoy.raft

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

    private fun await(description: String, condition: () -> Boolean) {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30)
        while (!condition()) {
            assertTrue("Timed out waiting for $description", System.nanoTime() < deadline)
            Thread.sleep(50)
        }
    }

    @Test fun leaderIsReplacedAndCatchesUpFromItsOriginalDirectory() {
        val sockets = List(3) { ServerSocket(0) }
        val ports = sockets.map { it.localPort }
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
        fun start(member: Int) { nodes[member] = startNode(dirs[member - 1], group, member, ports, partition.parameters("n$member"), RaftProperties(config)) }
        fun leader() = nodes.entries.singleOrNull { it.value.getDivision(id).info.isLeaderReady }
        fun request(member: Int, command: String, local: Boolean = false): String {
            val props = RaftProperties()
            RaftClientConfigKeys.Rpc.setRequestTimeout(props, TimeDuration.valueOf(3, TimeUnit.SECONDS))
            RaftClient.newBuilder().setRaftGroup(localGroup(group, member, ports)).setProperties(props)
                .setLeaderId(RaftPeerId.valueOf("n$member")).setRetryPolicy(RetryPolicies.noRetry())
                .build().use { client ->
                    val message = Message.valueOf(command)
                    val reply = if (local) client.io().sendStaleRead(message, 0, RaftPeerId.valueOf("n$member")) else client.io().send(message)
                    if (!reply.isSuccess) throw IOException("Raft request failed", reply.exception)
                    return reply.message.content.toStringUtf8()
                }
        }
        val write = """{"op":"put","key":"k","value":"確定","id":"${UUID.randomUUID()}"}"""
        val get = """{"op":"get","key":"k"}"""
        try {
            (1..3).forEach(::start)
            await("initial election") { leader() != null }
            val first = leader()!!
            partition.loseClientReply.set(true)
            assertThrows(IOException::class.java) { request(first.key, write) }
            val originalId = json.readTree(write).get("id").textValue()
            val lookup = """{"op":"receipt","id":"$originalId"}"""
            val receipt = json.readTree(request(first.key, lookup)).get("receipt").toString()
            assertEquals(receipt, request(first.key, write))
            val original = first.value.getDivision(id)
            val firstTerm = original.info.currentTerm
            val firstIndex = original.raftLog.lastCommittedIndex
            nodes.remove(first.key)!!.close()
            await("election and commit by surviving majority") {
                val new = leader()?.value?.getDivision(id)
                new != null && new.info.currentTerm > firstTerm && new.raftLog.lastCommittedIndex > firstIndex
            }
            val elected = leader()!!
            assertEquals("確定", json.readTree(request(elected.key, get)).get("value").asText())
            val deletion = """{"op":"delete","key":"k","id":"${UUID.randomUUID()}"}"""
            request(elected.key, deletion)
            assertEquals(receipt, request(elected.key, write))
            assertTrue(json.readTree(request(elected.key, get)).get("value").isNull)
            val term = elected.value.getDivision(id).info.currentTerm
            val index = elected.value.getDivision(id).raftLog.lastCommittedIndex
            assertThrows(IllegalArgumentException::class.java) {
                startNode(dirs[first.key - 1], UUID.randomUUID(), first.key, ports)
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
            assertTrue(json.readTree(request(lastLeader, get)).get("value").isNull)
            partition.isolated = "n$lastLeader"
            val started = System.nanoTime()
            var attempts = 0
            var errors = 0
            val majority = nodes.keys.filter { it != lastLeader }
            var active = majority.first()
            val replacement = """{"op":"put","key":"k","value":"majority","id":"${UUID.randomUUID()}"}"""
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
            val stale = json.readTree(request(lastLeader, get, local = true))
            assertTrue(stale.get("value").isNull)
            val minimum = json.readTree(request(active, get)).get("index").longValue()
            val behind = request(lastLeader, """{"op":"get","key":"k","minimum":$minimum}""", local = true)
            assertTrue(json.readTree(behind).has("behind"))
            assertThrows(IOException::class.java) { request(lastLeader, write) }
            assertEquals(receipt, request(active, write))
            val slowIndex = nodes.getValue(lastLeader).getDivision(id).raftLog.lastCommittedIndex
            val large = "a".repeat(40_000)
            repeat(6) {
                request(active, """{"op":"put","key":"bulk","value":"$large","id":"${UUID.randomUUID()}"}""")
            }
            val maj = nodes.getValue(active).getDivision(id)
            val snapshotIndex = RaftClient.newBuilder().setRaftGroup(localGroup(group, active, ports))
                .setProperties(RaftProperties()).build().use { client ->
                    val reply = client.getSnapshotManagementApi(RaftPeerId.valueOf("n$active")).create(15_000)
                    assertTrue(reply.isSuccess)
                    reply.logIndex
                }
            await("log truncation beyond isolated member") { maj.raftLog.startIndex > slowIndex + 1 }
            request(active, """{"op":"put","key":"tail","value":"after snapshot","id":"${UUID.randomUUID()}"}""")
            partition.interruptInstallAt = "n$lastLeader"
            partition.isolated = null
            assertTrue("snapshot transfer attempted", partition.interrupted.await(20, TimeUnit.SECONDS))
            assertTrue(json.readTree(request(lastLeader, get, local = true)).get("value").isNull)
            nodes.remove(lastLeader)!!.close()
            partition.interruptInstallAt = null
            start(lastLeader)
            await("all nodes converge on the same value and position") {
                val reads = nodes.keys.map { json.readTree(request(it, get, local = true)) }
                reads.distinct().size == 1 && reads.first().get("value").asText() == "majority"
            }
            val fullScan = """{"op":"query","sql":"SELECT k,v FROM kv ORDER BY k","params":[]}"""
            val results = nodes.keys.map { json.readTree(request(it, fullScan, local = true)).get("result") }
            assertEquals(1, results.distinct().size)
            assertEquals(listOf("bulk", "k", "tail"), results.first().get("rows").map { it[0].asText() })
            val slow = nodes.getValue(lastLeader).getDivision(id)
            assertTrue(slow.raftLog.snapshotIndex >= snapshotIndex)
            assertEquals("after snapshot", json.readTree(request(lastLeader,
                """{"op":"get","key":"tail"}""", local = true)).get("value").asText())
            assertEquals(receipt, request(active, write))
        } finally {
            nodes.values.forEach { it.close() }
        }
    }
}
