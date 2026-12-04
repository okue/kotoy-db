package kotoy.raft.range

import kotoy.raft.ClusterClient
import kotoy.raft.localGroup
import kotoy.raft.startNode
import org.apache.ratis.protocol.RaftGroupId
import org.apache.ratis.server.RaftServer
import org.junit.Assert.*
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.io.IOException
import java.net.ServerSocket
import java.util.UUID
import java.util.concurrent.TimeUnit

class RaftRangeRestartTest {
    @get:Rule val folder = TemporaryFolder()

    @Test fun allMembersRestartDuringSplitAndBetweenParticipantCommits() {
        val ids = List(2) { UUID.randomUUID() }
        val sockets = List(6) { ServerSocket(0) }
        val addresses = sockets.map { it.localPort }.chunked(3)
        sockets.forEach { it.close() }
        val splitId = UUID.randomUUID()
        val txId = UUID.randomUUID()
        val home = ids.first().toString()
        val right = ids.last().toString()
        var cut = 0
        fun runCluster(body: (RangeDatabase, List<RangeGroup>) -> Unit) {
            val nodes = mutableListOf<RaftServer>()
            val clients = mutableListOf<ClusterClient>()
            try {
                val groups = ids.mapIndexed { i, id ->
                    val ports = addresses[i]
                    val members = (1..3).map { member ->
                        startNode(folder.root.toPath().resolve("$id-$member"), id, member, ports).also(nodes::add)
                    }
                    val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20)
                    val gid = RaftGroupId.valueOf(id)
                    while (members.none { it.getDivision(gid).info.isLeaderReady }) {
                        check(System.nanoTime() < deadline)
                        Thread.sleep(30)
                    }
                    val leader = members.indexOfFirst { it.getDivision(gid).info.isLeaderReady } + 1
                    val client = ClusterClient(localGroup(id, leader, ports), leader).also(clients::add)
                    val group = RaftRangeGroup(client)
                    object : RangeGroup by group {
                        override fun compare(expected: Map<String, String?>, updates: Map<String, String?>): Boolean {
                            val matched = group.compare(expected, updates)
                            if (matched && cut > 0 && --cut == 0) throw IOException("gateway lost the quorum reply")
                            return matched
                        }
                    }
                }
                body(RangeDatabase(home, mapOf(home to groups[0], right to groups[1])), groups)
            } finally {
                clients.forEach { it.close() }
                nodes.forEach { it.close() }
            }
        }
        val before = mapOf("a" to "left", "m" to "right")
        val after = mapOf("a" to "new left", "m" to "new right")
        runCluster { db, _ ->
            db.commit(UUID.randomUUID(), 1, Transaction(writes = before))
            cut = 2 // Destination copied, source deletion still pending.
            assertThrows(IOException::class.java) { db.split(splitId, 1, "m", right) }
        }
        runCluster { db, groups ->
            assertEquals("right", groups[0].get("$home/data/m"))
            assertEquals("right", groups[1].get("$home/data/m"))
            assertEquals("ok", db.receipt(splitId)?.result)
            assertEquals(before, db.scan(null, null, 2).rows)
            cut = 5 // Decision durable, only the first participant has installed new values.
            assertThrows(IOException::class.java) { db.commit(txId, 2, Transaction(writes = after)) }
        }
        runCluster { db, groups ->
            assertEquals("new left", groups[0].get("$home/data/a"))
            assertEquals("right", groups[1].get("$home/data/m"))
            assertEquals(after, db.scan(null, null, 2).rows)
            assertEquals(db.receipt(txId), db.commit(txId, 2, Transaction(writes = after)))
        }
    }
}
