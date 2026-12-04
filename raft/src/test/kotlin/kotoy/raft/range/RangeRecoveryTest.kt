package kotoy.raft.range

import kotoy.storage.Mutation
import kotoy.storage.MutationBatch
import kotoy.storage.rocks.RocksReplica
import org.junit.Assert.*
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.io.IOException
import java.nio.file.Path
import java.util.UUID

class RangeRecoveryTest {
    @get:Rule val folder = TemporaryFolder()

    private class Interrupted : IOException("stopped after a durable transition")

    private class DiskGroup(path: Path, private val afterChange: () -> Unit) : RangeGroup, AutoCloseable {
        val storage = RocksReplica.open(path)
        override fun get(key: String) = storage.rangeRecord(key)
        override fun page(start: String, exclusive: Boolean, end: String, limit: Int) =
            storage.rangePage(start, exclusive, end, limit)
        private fun batch(records: Map<String, String?>) = MutationBatch(records.map { Mutation(it.key, it.value) })
        override fun compare(expected: Map<String, String?>, updates: Map<String, String?>): Boolean {
            val changed = storage.compareRangeRecords(storage.lastApplied + 1, batch(expected), batch(updates))
            if (changed) afterChange()
            return changed
        }
        override fun close() = storage.close()
    }

    private fun open(directory: Path, hook: () -> Unit, body: (RangeDatabase, DiskGroup, DiskGroup) -> Unit) {
        DiskGroup(directory.resolve("first"), hook).use { first ->
            DiskGroup(directory.resolve("second"), hook).use { second ->
                body(RangeDatabase("left", mapOf("left" to first, "right" to second)), first, second)
            }
        }
    }

    @Test fun splitRestartsAtEveryDurableTransition() {
        val values = sortedMapOf("a" to "A", "m" to "", "z" to "Z")
        // Admission, two copies and two removals, publication.
        for (cut in 1..6) {
            val path = folder.newFolder().toPath()
            val request = UUID.randomUUID()
            open(path, {}) { db, _, _ ->
                db.commit(UUID.randomUUID(), 1, Transaction(writes = values))
            }
            var steps = 0
            assertThrows(Interrupted::class.java) {
                open(path, { if (++steps == cut) throw Interrupted() }) { db, _, _ ->
                    db.split(request, 1, "m", "right")
                }
            }
            open(path, {}) { db, first, second ->
                assertEquals(values, db.scan(null, null, 10).rows)
                assertEquals(2L, db.catalog().epoch)
                assertEquals("ok", db.split(request, 1, "m", "right").result)
                assertEquals(mapOf("left/data/a" to "A"), first.page("left/data/", false, "left/data0", 32))
                assertEquals(mapOf("left/data/m" to "", "left/data/z" to "Z"),
                    second.page("left/data/", false, "left/data0", 32))
            }
        }
    }

    @Test fun completeOrAbortSurvivesEveryTwoPhaseCommitBoundary() {
        for (abort in listOf(false, true)) for (cut in 1..7) {
            val path = folder.newFolder().toPath()
            val request = UUID.randomUUID()
            val before = mapOf("a" to "old", "z" to "old")
            val after = mapOf("a" to "new", "z" to "new")
            val tx = Transaction(writes = after, observed = mapOf("z" to if (abort) "changed" else "old"))
            open(path, {}) { db, _, _ ->
                db.commit(UUID.randomUUID(), 1, Transaction(writes = before))
                db.split(UUID.randomUUID(), 1, "m", "right")
            }
            // Admission, prepare x2, decision, resolve x2, publication.
            var steps = 0
            assertThrows(Interrupted::class.java) {
                open(path, { if (++steps == cut) throw Interrupted() }) { db, _, _ -> db.commit(request, 2, tx) }
            }
            open(path, {}) { db, _, _ ->
                assertEquals(if (abort) before else after, db.scan(null, null, 10).rows)
                val outcome = db.commit(request, 2, tx)
                assertEquals(if (abort) "conflict" else "ok", outcome.result)
                assertEquals(outcome, db.receipt(request))
                assertEquals(outcome.sequence, db.catalog().sequence)
            }
        }
    }
}
