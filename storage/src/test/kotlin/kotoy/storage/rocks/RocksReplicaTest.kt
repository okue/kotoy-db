package kotoy.storage.rocks

import kotoy.storage.Mutation
import kotoy.storage.MutationBatch
import org.junit.Assert.*
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import kotoy.storage.RequestReceipt
import kotoy.storage.ReplicaRead
import java.util.UUID
import java.nio.file.Path
import java.util.concurrent.TimeUnit

class RocksReplicaTest {
    @get:Rule val folder = TemporaryFolder()

    @Test fun replayIgnoresDuplicatesAndRejectsGaps() {
        val path = folder.root.toPath()
        val initial = MutationBatch(listOf(Mutation("b", ""), Mutation("", "old")))
        assertEquals(listOf("", "b"), initial.mutations.map { it.key })
        assertThrows(IllegalArgumentException::class.java) {
            MutationBatch(listOf(Mutation("k", "one"), Mutation("k", "two")))
        }
        RocksReplica.open(path).use { replica ->
            assertEquals(0L, replica.lastApplied)
            assertTrue(replica.apply(1, initial))
        }
        RocksReplica.open(path).use { replica ->
            val changes = MutationBatch(listOf(Mutation("", null), Mutation("last-applied", "user")))
            assertFalse(replica.apply(1, changes))
            assertThrows(IllegalArgumentException::class.java) { replica.apply(3, changes) }
            assertEquals(1L, replica.lastApplied)
            assertEquals("old", replica.get(""))
            assertNull(replica.get("last-applied"))
            assertTrue(replica.apply(2, changes))
            assertTrue(replica.apply(3, MutationBatch(emptyList())))
        }
        RocksReplica.open(path).use { replica ->
            assertEquals(3L, replica.lastApplied)
            assertNull(replica.get(""))
            assertEquals("", replica.get("b"))
            assertEquals("user", replica.get("last-applied"))
            assertFalse(replica.apply(1, initial))
        }
    }

    @Test fun lostResponseAcrossRestartReturnsFirstResultAndPreservesNewerData() {
        val path = folder.root.toPath()
        val id = UUID.randomUUID()
        val initial = MutationBatch(listOf(Mutation("k", "old")))
        val expected = RequestReceipt(1, "更新済み")
        RocksReplica.open(path).use {
            assertNull(it.receipt(id))
            assertEquals(expected, it.applyRequest(1, initial, id, expected.result))
            it.apply(2, MutationBatch(listOf(Mutation("k", "new"))))
        }
        RocksReplica.open(path).use {
            assertThrows(IllegalArgumentException::class.java) { it.applyRequest(4, initial, id, "") }
            assertEquals(expected, it.applyRequest(1, initial, id, ""))
            assertEquals(expected, it.applyRequest(3, initial, id, ""))
            assertEquals(3L, it.lastApplied)
            assertEquals("new", it.get("k"))
        }
        RocksReplica.open(path).use {
            assertEquals(expected, it.receipt(id))
            assertEquals(3L, it.lastApplied)
        }
    }

    @Test fun readsReportLagUntilReplicaReachesSessionPosition() {
        RocksReplica.open(folder.newFolder("first").toPath()).use { first ->
            RocksReplica.open(folder.newFolder("follower").toPath()).use { follower ->
                val batch = MutationBatch(listOf(Mutation("k", "v")))
                val token = first.applyRequest(1, batch, UUID.randomUUID(), "ok").index
                assertEquals(ReplicaRead(0, null), follower.readAtLeast("k", 0))
                assertNull(follower.readAtLeast("k", token))
                follower.apply(1, batch)
                assertEquals(ReplicaRead(token, "v"), follower.readAtLeast("k", token))
                assertEquals(ReplicaRead(token, null), follower.readAtLeast("missing", token))
            }
        }
    }

    @Test fun abruptExitOnEitherSideOfApplyRecoversDataAndPositionTogether() {
        val path = folder.root.toPath()
        RocksReplica.open(path).use {
            it.apply(1, MutationBatch(listOf(Mutation("a", "old"), Mutation("b", "old"))))
        }
        val classpath = listOf(ReplicaCrashWriter::class.java, RocksReplica::class.java,
            MutationBatch::class.java, org.rocksdb.RocksDB::class.java, Unit::class.java)
            .map { Path.of(it.protectionDomain.codeSource.location.toURI()) }
            .joinToString(java.io.File.pathSeparator)
        for (boundary in listOf("before", "after")) {
            val proc = ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp", classpath, ReplicaCrashWriter::class.java.name, path.toString(), boundary)
                .inheritIO().start()
            try {
                assertTrue(proc.waitFor(20, TimeUnit.SECONDS))
                assertEquals(23, proc.exitValue())
            } finally {
                proc.destroyForcibly()
            }
            RocksReplica.open(path).use {
                val applied = boundary == "after"
                assertEquals(if (applied) 2L else 1L, it.lastApplied)
                assertEquals(if (applied) null else "old", it.get("a"))
                assertEquals(if (applied) "new" else "old", it.get("b"))
            }
        }
    }
}

object ReplicaCrashWriter {
    @JvmStatic fun main(args: Array<String>) {
        val replica = RocksReplica.open(Path.of(args[0]))
        if (args[1] == "after") {
            replica.apply(2, MutationBatch(listOf(Mutation("a", null), Mutation("b", "new"))))
        }
        Runtime.getRuntime().halt(23)
    }
}
