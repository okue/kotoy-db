package kotoy.partition

import kotoy.topology.json
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode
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
    private inner class Replica(val options: PartitionOptions = PartitionOptions()) : AutoCloseable {
        val store = RocksReplica.open(folder.newFolder().toPath())
        var partition = DocumentPartition(store, options)
        var position = 0L

        fun write(vararg ops: DocOp, id: UUID = UUID.randomUUID(), ts: Long = 1_000, bound: Bound? = null,
            regions: List<String> = listOf("osaka", "virginia"), epoch: Long = 0) =
            partition.write(++position, ReplicatedCommand.DocWrite(id, ts, ops.toList(), regions, bound, epoch))["result"]!! as JsonNode

        /** Starts [epoch]; a replica compares its entries with those of [from], the new write region. */
        fun epoch(epoch: Long, writer: String, start: Long, role: String, from: Replica? = null,
            history: List<EpochStart> = from?.partition?.history().orEmpty()) =
            partition.startEpoch(++position, ReplicatedCommand.DocEpoch(epoch, writer, start, role, history))

        fun fence(epoch: Long, fenced: Boolean) = partition.fence(++position, ReplicatedCommand.DocFence(epoch, fenced))

        /** Replays [source]'s feed after this replica's LSN, as a replicator would, ids and results included. */
        fun pull(source: Replica, epoch: Long = 0, upTo: Long = Long.MAX_VALUE): Map<String, Any?> {
            val entries = (source.partition.staleRead(json.createObjectNode().put("op", "doc_feed").put("after", partition.lsn))
                .getValue("entries") as List<*>).map { it as JsonNode }.filter { it.path("lsn").asLong() <= upTo }
            return partition.replicate(++position, ReplicatedCommand.DocReplicate(partition.lsn + 1, 0, entries.map { node ->
                FeedEntry(node.path("ts").asLong(), MutationBatch(node.path("writes").fields().asSequence()
                    .map { (key, value) -> Mutation(key, value.textValue()) }.toList()), node.path("epoch").asLong(),
                    UUID.fromString(node.path("id").textValue()), node.path("result").textValue())
            }, epoch))
        }

        fun query(prefix: String, text: String, parameters: Map<String, Any> = emptyMap(), more: ObjectNode.() -> Unit = {}) =
            partition.staleRead(json.createObjectNode().put("op", "doc_read").put("prefix", prefix).put("query", text)
                .also { it.set<JsonNode>("parameters", json.valueToTree(parameters)) }.apply(more))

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

    /** The ids a query reply returned, in order. */
    private fun ids(reply: Map<String, Any?>) = (reply["result"] as JsonNode).path("items").map { it[0].textValue().substringAfterLast('\u0000') }

    @Test fun aQueryScanStopsAtItsScanLimitAndResumesFromNext() = Replica(PartitionOptions(mapOf("orders" to listOf("/status")))).use { r ->
        for (i in 1..7) {
            val status = if (i % 2 == 0) "paid" else "open"
            r.write(create("orders\u0000c1\u0000o$i", """{"id":"o$i","status":"$status"}"""), regions = emptyList())
        }
        r.write(create("orders\u0000c2\u0000x1", """{"id":"x1","status":"open"}"""), regions = emptyList())

        /** Every id the query returns, asking two entries at a time, and how many requests that took. */
        fun all(prefix: String, text: String): Pair<List<String>, Int> {
            val found = ArrayList<String>()
            var after: JsonNode? = null
            var requests = 0
            do {
                val reply = r.query(prefix, text) { put("scan_limit", 2); after?.let { set<JsonNode>("after", it) } }
                requests++
                found += ids(reply)
                after = reply["next"]?.let { json.valueToTree<JsonNode>(it) }
            } while (after != null)
            return found to requests
        }
        assertEquals(listOf("o1", "o2", "o3", "o4", "o5", "o6", "o7", "x1") to 4, all("orders\u0000", "SELECT * FROM c"))
        // Through the index, the scan follows the index: the values in order, then the keys.
        assertEquals(listOf("o1", "o3", "o5", "o7", "x1", "o2", "o4", "o6") to 4, all("orders\u0000", "SELECT * FROM c WHERE c.status IN ('paid', 'open', 'open')"))
        // Index entries of other logical partitions count against the limit but are not read.
        assertEquals(listOf("o1", "o3", "o5", "o7") to 3, all("orders\u0000c1\u0000", "SELECT * FROM c WHERE c.status = 'open'"))

        // A limit stops the scan at the match that reaches it.
        val first = r.query("orders\u0000", "SELECT * FROM c WHERE c.status = 'paid'") { put("limit", 1) }
        assertEquals(listOf("o2"), ids(first))
        assertEquals(mapOf("index" to "/status", "key" to "orders\u0000/status\u00004paid\u0000orders\u0000c1\u0000o2"), first["next"])
        // A position through an index the member no longer has cannot resume; the reply says so instead of throwing.
        val gone = r.query("orders\u0000", "SELECT * FROM c") { putObject("after").put("index", "/total").put("key", "x") }
        assertEquals(true, (gone["error"] as String).contains("/total"))
    }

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

    @Test fun aFailoverUndoesWhatTheNewWriteRegionNeverReceived() = Replica().use { tokyo ->
        Replica().use { osaka ->
            val first = UUID.randomUUID()
            val lostWrite = UUID.randomUUID()
            tokyo.write(create("a", """{"id":"a","n":1}"""), id = first)
            osaka.pull(tokyo)
            tokyo.write(DocOp("upsert", "a", """{"id":"a","n":2}""", null), id = lostWrite)
            tokyo.write(create("b", """{"id":"b"}"""))

            // tokyo is gone: osaka takes over at the LSN it has.
            assertEquals(1L, osaka.epoch(1, "osaka", 0, "writer")["start"])
            assertEquals("not_write_region", tokyo.write(create("c", """{"id":"c"}"""), epoch = 1).path("status").asText())
            // Back again, tokyo undoes LSNs 2 and 3, newest first, and keeps them as lost.
            assertEquals(2L, tokyo.epoch(1, "osaka", 1, "replica", osaka)["undone"])
            assertEquals(1L, tokyo.partition.lsn)
            assertEquals(1L, json.readTree(tokyo.store.get("a")).path("n").asLong())
            assertNull(tokyo.store.get("b"))
            assertEquals(2, tokyo.partition.staleRead(json.createObjectNode().put("op", "doc_status"))["lost"])
            // A retry of the undone write is no longer answered from a receipt.
            assertNull(tokyo.store.receipt(lostWrite))

            // osaka answers a retry of the replicated write as tokyo first did, and writes on in epoch 1.
            assertEquals(1L, osaka.write(create("a", """{"id":"a","n":1}"""), id = first, epoch = 1).path("lsn").asLong())
            assertEquals(2L, osaka.write(create("d", """{"id":"d"}"""), epoch = 1).path("lsn").asLong())
            assertEquals("stale_epoch", tokyo.pull(osaka, epoch = 0)["status"])
            assertEquals("ok", tokyo.pull(osaka, epoch = 1)["status"])
            assertEquals(2L, tokyo.partition.lsn)
            assertEquals("""{"id":"d","_lsn":2,"_ts":1000}""", tokyo.store.get("d"))
        }
    }

    @Test fun aRegionBehindTheNewWriteRegionKeepsItsLsnAndPullsTheRestFromIt() = Replica().use { tokyo ->
        Replica().use { osaka ->
            Replica().use { virginia ->
                tokyo.write(create("a", """{"id":"a"}"""))
                tokyo.write(create("b", """{"id":"b"}"""))
                osaka.pull(tokyo)
                virginia.pull(tokyo, upTo = 1)

                // tokyo is cut off; osaka, the furthest along, takes over at LSN 2. virginia has only LSN 1.
                assertEquals(2L, osaka.epoch(1, "osaka", 0, "writer")["start"])
                assertEquals(0L, virginia.epoch(1, "osaka", 2, "replica", osaka)["undone"])
                assertEquals(1L, virginia.partition.lsn)
                osaka.write(create("c", """{"id":"c"}"""), epoch = 1)
                // virginia pulls LSN 2, written in epoch 0, and then epoch 1's LSN 3 from osaka.
                assertEquals("ok", virginia.pull(osaka, epoch = 1)["status"])
                assertEquals(3L, virginia.partition.lsn)
                assertEquals("""{"id":"b","_lsn":2,"_ts":1000}""", virginia.store.get("b"))
            }
        }
    }

    @Test fun aRegionThatMissedAnEpochUndoesWhatThatEpochReplaced() = Replica().use { tokyo ->
        Replica().use { osaka ->
            Replica().use { virginia ->
                for (key in listOf("a", "b", "c")) tokyo.write(create(key, """{"id":"$key"}"""))
                virginia.pull(tokyo)
                osaka.pull(tokyo, upTo = 1)

                // virginia does not answer through two failovers. Epoch 1 starts in osaka at LSN 1 and replaces
                // tokyo's LSNs 2 and 3; epoch 2 starts in tokyo at LSN 4.
                osaka.epoch(1, "osaka", 0, "writer")
                assertEquals(2L, tokyo.epoch(1, "osaka", 1, "replica", osaka)["undone"])
                for (key in listOf("d", "e", "f")) osaka.write(create(key, """{"id":"$key"}"""), epoch = 1)
                tokyo.pull(osaka, epoch = 1)
                assertEquals(4L, tokyo.epoch(2, "tokyo", 0, "writer")["start"])
                assertEquals(0L, osaka.epoch(2, "tokyo", 4, "replica", tokyo)["undone"])

                // virginia still holds epoch 0's LSNs 2 and 3: it undoes them and takes epoch 1's from tokyo.
                assertEquals(2L, virginia.epoch(2, "tokyo", 4, "replica", tokyo)["undone"])
                assertEquals(1L, virginia.partition.lsn)
                assertEquals("ok", virginia.pull(tokyo, epoch = 2)["status"])
                assertEquals(4L, virginia.partition.lsn)
                assertNull(virginia.store.get("b"))
                assertEquals("""{"id":"d","_lsn":2,"_ts":1000}""", virginia.store.get("d"))
                assertEquals(tokyo.partition.history(), virginia.partition.history())
                assertEquals(listOf(EpochStart(0, 1), EpochStart(1, 2)), virginia.partition.history())
            }
        }
    }

    @Test fun aWriteRegionThatMissedAnEpochHasOthersUndoThatEpoch() = Replica().use { tokyo ->
        Replica().use { osaka ->
            Replica().use { virginia ->
                for (key in listOf("a", "b", "c")) tokyo.write(create(key, """{"id":"$key"}"""))
                virginia.pull(tokyo)
                osaka.pull(tokyo, upTo = 1)
                osaka.epoch(1, "osaka", 0, "writer")
                tokyo.epoch(1, "osaka", 1, "replica", osaka)
                osaka.write(create("d", """{"id":"d"}"""), epoch = 1)
                tokyo.pull(osaka, epoch = 1)

                // Only virginia answers, and a forced failover makes it write at its LSN 3, all from epoch 0.
                assertEquals(3L, virginia.epoch(2, "virginia", 0, "writer")["start"])
                // tokyo and osaka undo epoch 1's LSN 2, which virginia never had, and take epoch 0's LSNs 2 and 3 from it.
                for (region in listOf(tokyo, osaka)) {
                    assertEquals(1L, region.epoch(2, "virginia", 3, "replica", virginia)["undone"])
                    assertEquals("ok", region.pull(virginia, epoch = 2)["status"])
                    assertEquals(listOf("""{"id":"b","_lsn":2,"_ts":1000}""", null),
                        listOf(region.store.get("b"), region.store.get("d")))
                    assertEquals(virginia.partition.history(), region.partition.history())
                }
            }
        }
    }

    @Test fun twoFailoversThatUndoTheSameLsnKeepBothUndoneWrites() = Replica().use { tokyo ->
        Replica().use { osaka ->
            tokyo.write(create("a", """{"id":"a"}"""))
            osaka.pull(tokyo)
            tokyo.write(create("b", """{"id":"b"}"""))
            // Epoch 1 starts in osaka at LSN 1: tokyo undoes its LSN 2 and takes osaka's LSN 2.
            osaka.epoch(1, "osaka", 0, "writer")
            tokyo.epoch(1, "osaka", 1, "replica", osaka)
            osaka.write(create("c", """{"id":"c"}"""), epoch = 1)
            tokyo.pull(osaka, epoch = 1)
            // Epoch 2 starts elsewhere at LSN 1 again: tokyo undoes osaka's LSN 2 as well.
            assertEquals(1L, tokyo.epoch(2, "virginia", 1, "replica", history = listOf(EpochStart(0, 1)))["undone"])

            fun lost(after: String? = null) = (tokyo.partition.staleRead(json.createObjectNode().put("op", "doc_lost")
                .put("limit", 1).put("after", after))["entries"] as List<*>).map { it as JsonNode }
            val first = lost().single()
            val second = lost(first.path("cursor").textValue()).single()
            assertEquals(listOf(2L, 0L, 1L, "b"), listOf(first.path("lsn").asLong(), first.path("epoch").asLong(),
                first.path("undoneInEpoch").asLong(), first.path("writes").fieldNames().next()))
            assertEquals(listOf(2L, 1L, 2L, "c"), listOf(second.path("lsn").asLong(), second.path("epoch").asLong(),
                second.path("undoneInEpoch").asLong(), second.path("writes").fieldNames().next()))
            assertEquals(emptyList<JsonNode>(), lost(second.path("cursor").textValue()))
        }
    }

    @Test fun aPlannedFailoverFencesWritesUntilTheNextEpoch() = Replica().use { tokyo ->
        Replica().use { osaka ->
            tokyo.write(create("a", """{"id":"a"}"""))
            assertEquals(1L, tokyo.fence(0, true)["lsn"])
            assertEquals("fenced", tokyo.write(create("b", """{"id":"b"}""")).path("status").asText())
            // The fenced region still serves its feed, so the new write region catches up before taking over.
            osaka.pull(tokyo)
            assertEquals("behind", Replica().use { it.epoch(1, "osaka", 1, "writer")["status"] })
            assertEquals(1L, osaka.epoch(1, "osaka", 1, "writer")["start"])
            assertEquals(0L, tokyo.epoch(1, "osaka", 1, "replica", osaka)["undone"])
            assertEquals("stale_epoch", tokyo.epoch(1, "osaka", 1, "replica", osaka)["status"])
            assertEquals(2L, osaka.write(create("b", """{"id":"b"}"""), epoch = 1).path("lsn").asLong())
        }
    }

    @Test fun indexesFindItemsWithoutScanningThePartition() = Replica(PartitionOptions(mapOf("orders" to listOf("/status", "/total")))).use { r ->
        fun key(id: String) = "orders\u0000c1\u0000$id"
        r.write(create(key("o1"), """{"id":"o1","status":"open","total":10}"""), regions = emptyList())
        r.write(create(key("o2"), """{"id":"o2","status":"paid","total":55.5}"""), regions = emptyList())
        r.write(create(key("o3"), """{"id":"o3","status":"open","total":80}"""), regions = emptyList())
        r.write(create(key("o4"), """{"id":"o4","total":"n/a"}"""), regions = emptyList())
        val prefix = "orders\u0000"

        val open = r.query(prefix, "SELECT * FROM c WHERE c.status = 'open'")
        assertEquals(listOf("o1", "o3"), ids(open))
        assertEquals("/status", open["index"])
        assertEquals(2, open["scanned"])
        val range = r.query(prefix, "SELECT * FROM c WHERE c.total > @min AND c.total <= 80", mapOf("@min" to 10))
        assertEquals(listOf("o2", "o3"), ids(range))
        // Bounds are scanned inclusively and WHERE decides, so o1 (total 10) is read but not returned.
        assertEquals(3, range["scanned"])
        assertEquals(listOf("o1", "o2"), ids(r.query(prefix, "SELECT * FROM c WHERE c.total BETWEEN 0 AND 60")))
        assertEquals(listOf("o2"), ids(r.query(prefix, "SELECT * FROM c WHERE c.status IN ('paid', 'void')")))
        // A string bound reaches strings only, as the comparison itself does.
        assertEquals(listOf("o4"), ids(r.query(prefix, "SELECT * FROM c WHERE c.total >= 'a'")))
        assertEquals(null, r.query(prefix, "SELECT * FROM c WHERE c.id = 'o1'")["index"])

        // Updates and deletes move and drop entries.
        r.write(DocOp("upsert", key("o1"), """{"id":"o1","status":"paid","total":10}""", null), regions = emptyList())
        r.write(DocOp("delete", key("o3"), null, null), regions = emptyList())
        assertEquals(emptyList<String>(), ids(r.query(prefix, "SELECT * FROM c WHERE c.status = 'open'")))
        assertEquals(0, r.query(prefix, "SELECT * FROM c WHERE c.status = 'open'")["scanned"])

        // New indexed paths rebuild the entries from the items.
        r.partition = DocumentPartition(r.store, PartitionOptions(mapOf("orders" to listOf("/id"))))
        r.partition.ensureIndexes()
        val byId = r.query(prefix, "SELECT * FROM c WHERE c.id = 'o2'")
        assertEquals(listOf("o2"), ids(byId))
        assertEquals("/id", byId["index"])
        assertEquals(null, r.query(prefix, "SELECT * FROM c WHERE c.status = 'paid'")["index"])
    }

    @Test fun theFeedKeepsOnlyWhatSomeRegionStillNeeds() = Replica(PartitionOptions(feedRetention = 2)).use { r ->
        repeat(5) { r.write(DocOp("upsert", "k$it", """{"id":"k$it"}""", null), regions = emptyList()) }
        // Every region (there is one) has all five; the last two stay.
        assertEquals(listOf(4L, 5L), (r.partition.staleRead(json.createObjectNode().put("op", "doc_feed").put("after", 0))
            .getValue("entries") as List<*>).map { (it as JsonNode).path("lsn").asLong() })
        Replica(PartitionOptions(feedRetention = 0)).use { w ->
            repeat(3) { w.write(DocOp("upsert", "k$it", """{"id":"k$it"}""", null), regions = listOf("osaka")) }
            // osaka has not acknowledged anything, so nothing goes.
            assertEquals(3, w.feed().size)
            w.ack("osaka", 2, regions = listOf("osaka"))
            assertEquals(1, w.feed().size)
        }
    }
}
