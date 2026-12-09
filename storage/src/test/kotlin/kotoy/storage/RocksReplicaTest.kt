package kotoy.storage

import org.junit.Assert.*
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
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
        val records = MutationBatch(listOf(Mutation("lsn", "1")))
        val expected = RequestReceipt(1, "更新済み")
        RocksReplica.open(path).use {
            assertNull(it.receipt(id))
            assertEquals(expected, it.applyWrite(1, initial, records, id, expected.result))
            it.apply(2, MutationBatch(listOf(Mutation("k", "new"))))
        }
        RocksReplica.open(path).use {
            assertThrows(IllegalArgumentException::class.java) { it.applyWrite(4, initial, records, id, "") }
            assertEquals(expected, it.applyWrite(1, initial, records, id, ""))
            assertEquals(expected, it.applyWrite(3, initial, MutationBatch(listOf(Mutation("lsn", "2"))), id, ""))
            assertEquals(3L, it.lastApplied)
            assertEquals("new", it.get("k"))
            assertEquals("1", it.record("lsn"))
        }
        RocksReplica.open(path).use {
            assertEquals(expected, it.receipt(id))
            assertEquals(3L, it.lastApplied)
        }
    }

    @Test fun documentsWithoutRequestIdLeaveNoReceiptAndPageInKeyOrder() {
        RocksReplica.open(folder.root.toPath()).use {
            val records = MutationBatch(listOf(Mutation("feed/1", "a"), Mutation("feed/2", "b"), Mutation("lsn", "2")))
            assertEquals(RequestReceipt(1, "throttled"), it.applyWrite(1, MutationBatch(emptyList()), records, null, "throttled"))
            assertNull(it.get("feed/1"))
            assertEquals(mapOf("feed/2" to "b"), it.records("feed/1", true, "feed/\uFFFF", 10))
            assertEquals(mapOf("feed/1" to "a"), it.records("feed/", false, "feed/\uFFFF", 1))
            it.applyWrite(2, MutationBatch(emptyList()), MutationBatch(listOf(Mutation("feed/1", null))), null, "ok")
            assertNull(it.record("feed/1"))
            assertEquals(2L, it.lastApplied)
        }
    }

    @Test fun aViewKeepsItsStateWhileAppliesGoOnAndTheReplicaClosesOnlyAfterIt() {
        val replica = RocksReplica.open(folder.root.toPath())
        replica.apply(1, MutationBatch(listOf(Mutation("a", "1"), Mutation("b", "1"))))
        val view = replica.view()
        replica.applyWrite(2, MutationBatch(listOf(Mutation("a", "2"), Mutation("b", null), Mutation("c", "2"))),
            MutationBatch(listOf(Mutation("lsn", "2"))), null, "")
        assertEquals("2", replica.get("a"))
        assertEquals("1", view.get("a"))
        assertNull(view.record("lsn"))
        val seen = ArrayList<String>()
        view.visitItems("a", false, "z") { key, value, last -> seen += "$key=$value$last"; true }
        assertEquals(listOf("a=1false", "b=1true"), seen)
        val closing = Thread(replica::close).apply { start() }
        closing.join(300)
        assertTrue("the replica waits for its open view", closing.isAlive)
        view.close()
        closing.join(10_000)
        assertFalse(closing.isAlive)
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
