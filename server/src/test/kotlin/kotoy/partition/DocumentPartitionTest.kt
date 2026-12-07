package kotoy.partition

import kotoy.topology.json
import com.fasterxml.jackson.databind.JsonNode
import kotoy.storage.Mutation
import kotoy.storage.MutationBatch
import kotoy.storage.RocksReplica
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.util.UUID

class DocumentPartitionTest {
    @get:Rule val folder = TemporaryFolder()

    /** A replica plus the next log position, which Raft would normally supply. */
    private inner class Replica : AutoCloseable {
        val store = RocksReplica.open(folder.newFolder().toPath())
        val partition = DocumentPartition(store)
        var position = 0L

        fun write(vararg ops: DocOp, id: UUID = UUID.randomUUID(), ts: Long = 1_000, bound: Bound? = null,
            regions: List<String> = listOf("osaka", "virginia")) =
            partition.write(++position, ReplicatedCommand.DocWrite(id, ts, ops.toList(), regions, bound))["result"]!! as JsonNode

        fun ack(region: String, lsn: Long, regions: List<String> = listOf("osaka", "virginia")) =
            partition.ack(++position, ReplicatedCommand.DocAck(region, lsn, regions))

        fun replicate(first: Long, entries: List<FeedEntry>, global: Long = 0) =
            partition.replicate(++position, ReplicatedCommand.DocReplicate(first, global, entries))

        fun feed(after: Long = 0) = (partition.staleRead(json.createObjectNode().put("op", "doc_feed").put("after", after))
            .getValue("entries") as List<*>).map { entry ->
            val node = entry as JsonNode
            FeedEntry(node.path("ts").asLong(), MutationBatch(node.path("writes").fields().asSequence()
                .map { (key, value) -> Mutation(key, value.textValue()) }.toList()))
        }

        override fun close() = store.close()
    }

    private fun create(key: String, body: String) = DocOp("create", key, body, null)

    @Test fun writesNumberSuccessfulBatchesAndCheckConditions() = Replica().use { r ->
        val first = UUID.randomUUID()
        assertEquals(1L, r.write(create("a", """{"id":"a","n":1}"""), id = first).path("lsn").asLong())
        assertEquals(1L, json.readTree(r.store.get("a")).path("_lsn").asLong())

        assertEquals("conflict", r.write(create("a", """{"id":"a"}""")).path("status").asText())
        assertEquals("precondition_failed", r.write(DocOp("replace", "a", """{"id":"a","n":2}""", 99)).path("status").asText())
        assertEquals(2L, r.write(DocOp("replace", "a", """{"id":"a","n":2}""", 1)).path("lsn").asLong())
        assertEquals("not_found", r.write(DocOp("delete", "missing", null, null)).path("status").asText())

        // A batch is all or nothing: the failed replace keeps b from being created.
        assertEquals("not_found", r.write(create("b", """{"id":"b"}"""), DocOp("replace", "c", """{"id":"c"}""", null))
            .path("status").asText())
        assertNull(r.store.get("b"))
        assertEquals(2L, r.partition.lsn)

        // Resending the first request returns its original result and changes nothing.
        assertEquals(1L, r.write(create("a", """{"id":"a","n":1}"""), id = first).path("lsn").asLong())
        assertEquals(2L, json.readTree(r.store.get("a")).path("n").asLong())
        assertEquals(2L, r.partition.lsn)
        assertEquals(listOf(1L, 2L), r.feed().indices.map { it + 1L })
    }

    @Test fun regionsReplayTheFeedInOrderAndRejectGaps() = Replica().use { writer ->
        Replica().use { reader ->
            writer.write(create("a", """{"id":"a"}"""))
            writer.write(create("b", """{"id":"b"}"""))
            writer.write(DocOp("delete", "a", null, null))
            val feed = writer.feed()
            assertEquals(3, feed.size)

            assertEquals("gap", reader.replicate(2, feed.drop(1))["status"])
            assertEquals(0L, reader.partition.lsn)
            assertEquals(2L, reader.replicate(1, feed.take(2))["lsn"])
            assertEquals(writer.store.get("a"), null)
            // Overlapping entries are skipped, so a repeated pull is harmless.
            assertEquals(3L, reader.replicate(1, feed, global = 9)["lsn"])
            assertEquals(writer.store.scan(null, null), reader.store.scan(null, null))
            assertEquals(writer.feed().map { it.writes.mutations }, reader.feed().map { it.writes.mutations })
            // A region never claims more than it has applied.
            assertEquals(3L, reader.partition.global)

            assertEquals("not_write_region", reader.write(create("z", """{"id":"z"}""")).path("status").asText())
            assertEquals("not_replica", writer.replicate(4, emptyList())["status"])
            assertEquals("not_write_region", reader.ack("osaka", 3)["status"])
        }
    }

    @Test fun globalIsTheLowestAcknowledgement() = Replica().use { r ->
        repeat(5) { r.write(create("k$it", """{"id":"k$it"}""")) }
        assertEquals(0L, r.ack("osaka", 4)["global"])
        assertEquals(2L, r.ack("virginia", 2)["global"])
        // A late, lower acknowledgement never moves a region or global back.
        assertEquals(2L, r.ack("osaka", 1)["global"])
        assertEquals(4L, r.partition.acked("osaka"))
        // A region cannot acknowledge more than the write region has written.
        assertEquals(4L, r.ack("virginia", 99)["global"])
        assertEquals(5L, r.partition.acked("virginia"))
        assertEquals(5L, r.ack("osaka", 5)["global"])
    }

    @Test fun aSingleRegionAccountIsGloballyAppliedOnCommit() = Replica().use { r ->
        assertEquals(1L, r.write(create("a", """{"id":"a"}"""), regions = emptyList()).path("lsn").asLong())
        assertEquals(1L, r.partition.global)
        // A failed write leaves both positions alone.
        r.write(create("a", """{"id":"a"}"""), regions = emptyList())
        assertEquals(1L to 1L, r.partition.lsn to r.partition.global)
        // Bounded staleness has no region to wait for.
        repeat(3) { r.write(create("b$it", """{"id":"b$it"}"""), regions = emptyList(), bound = Bound(1, 1)) }
        assertEquals(4L to 4L, r.partition.lsn to r.partition.global)
    }

    @Test fun parkedReadsWakeOnlyOnNews() = Replica().use { r ->
        fun ready(vararg fields: Pair<String, Long>, op: String) =
            r.partition.ready(json.createObjectNode().put("op", op).apply { fields.forEach { (k, v) -> put(k, v) } })

        assertEquals(false, ready("after" to 0L, op = "doc_feed"))
        r.write(create("a", """{"id":"a"}"""))
        assertEquals(true, ready("after" to 0L, op = "doc_feed"))
        assertEquals(false, ready("after" to 1L, op = "doc_feed"))
        assertEquals(false, ready("min_global" to 1L, op = "doc_status"))
        r.ack("osaka", 1, regions = listOf("osaka"))
        // A new global alone does not wake a feed request; the region polls global separately.
        assertEquals(false, ready("after" to 1L, op = "doc_feed"))
        assertEquals(true, ready("min_global" to 1L, op = "doc_status"))
    }

    @Test fun boundedWritesWaitForTheSlowestRegion() = Replica().use { r ->
        val bound = Bound(versions = 3, millis = 10_000)
        fun put(n: Int, ts: Long) = r.write(DocOp("upsert", "k", """{"id":"k","n":$n}""", null), ts = ts, bound = bound)

        repeat(3) { assertEquals("ok", put(it, 1_000L + it).path("status").asText()) }
        // Three LSNs unacknowledged: a fourth would let a region trail by more than K.
        val retry = UUID.randomUUID()
        val refused = r.write(DocOp("upsert", "k", """{"id":"k","n":3}""", null), id = retry, ts = 1_100, bound = bound)
        assertEquals("throttled", refused.path("status").asText())
        assertEquals(3L, refused.path("lag").path("versions").asLong())
        assertEquals(3L, r.partition.lsn)

        r.ack("osaka", 3)
        assertEquals("throttled", put(3, 1_100).path("status").asText())
        r.ack("virginia", 1)
        // The refused request was not remembered, so its retry is judged again.
        assertEquals(4L, r.write(DocOp("upsert", "k", """{"id":"k","n":3}""", null), id = retry, ts = 1_100, bound = bound)
            .path("lsn").asLong())

        // Time bound: virginia still lacks LSN 2, written at ts 1001.
        assertEquals("throttled", put(4, 11_001).path("status").asText())
        assertEquals(10_000L, r.partition.lag(listOf("osaka", "virginia"), 11_001).second)
        // Without a bound (another consistency level), writes are never refused.
        assertEquals("ok", r.write(create("free", """{"id":"free"}"""), ts = 11_001).path("status").asText())
    }
}
