package kotoy.sql.calcite

import kotoy.storage.Mutation
import kotoy.storage.MutationBatch
import kotoy.storage.rocks.RocksReplica
import kotoy.sql.SqlSession
import kotoy.storage.KeyValueStore
import kotoy.storage.rocks.RocksStore
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import org.junit.Assert.*
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder

class KeyRangeTest {
    @get:Rule val folder = TemporaryFolder()

    @Test fun unionReadsOneCommittedState() {
        RocksStore(folder.root.toPath()).use { db ->
            db.put("a", "old")
            db.put("b", "old")
            val pool = Executors.newSingleThreadExecutor()
            val firstRead = CountDownLatch(1)
            val writerStarted = CountDownLatch(1)
            try {
                val writer = pool.submit {
                    check(firstRead.await(10, TimeUnit.SECONDS))
                    writerStarted.countDown()
                    db.begin()
                    db.put("a", "new")
                    db.put("b", "new")
                    db.commit()
                }
                val keys = mutableListOf<String>()
                val store = object : KeyValueStore by db {
                    override fun get(key: String): String? {
                        val value = db.get(key)
                        keys.add(key)
                        if (keys.size == 1) {
                            firstRead.countDown()
                            assertTrue(writerStarted.await(5, TimeUnit.SECONDS))
                            assertThrows(TimeoutException::class.java) { writer.get(200, TimeUnit.MILLISECONDS) }
                        }
                        return value
                    }
                }
                SqlSession(store).use { sql ->
                    val select = "SELECT v FROM kv WHERE k = ? UNION ALL SELECT v FROM kv WHERE k = ?"
                    assertEquals(listOf(listOf("old"), listOf("old")), sql.query(select, listOf("a", "b")).rows)
                    assertEquals(setOf("a", "b"), keys.toSet())
                    writer.get(5, TimeUnit.SECONDS)
                    assertEquals(listOf(listOf("new"), listOf("new")), sql.query(select, listOf("a", "b")).rows)
                }
            } finally {
                pool.shutdownNow()
            }
        }
    }

    @Test fun replicationBatchMatchesMixedSqlAndKvCommit() {
        RocksStore(folder.newFolder("local").toPath()).use { db ->
            RocksReplica.open(folder.newFolder("replica").toPath()).use { replica ->
                db.put("obsolete", "")
                replica.apply(1, MutationBatch(listOf(Mutation("obsolete", ""))))
                SqlSession(db).use { sql ->
                    db.begin()
                    sql.query("INSERT INTO kv VALUES ('discard', 'temp')", emptyList())
                    db.rollback()
                    db.begin()
                    db.put("k", "first")
                    sql.query("UPDATE kv SET v = 'final' WHERE k = 'k'", emptyList())
                    sql.query("DELETE FROM kv WHERE k = 'obsolete'", emptyList())
                    db.put("empty", "")
                    db.commit()
                }
                replica.apply(2, MutationBatch(listOf(
                    Mutation("obsolete", null), Mutation("k", "final"), Mutation("empty", "")
                )))
                for (key in listOf("obsolete", "k", "empty", "discard")) {
                    assertEquals(db.get(key), replica.get(key))
                }
                assertEquals(mapOf("empty" to "", "k" to "final"), db.scan())
            }
        }
    }

    @Test fun boundEqualityUsesPointLookup() {
        RocksStore(folder.root.toPath()).use { db ->
            val reads = mutableListOf<String>()
            val store = object : KeyValueStore by db {
                override fun get(key: String): String? {
                    reads.add(key)
                    return db.get(key)
                }
            }
            db.put("a", "")
            SqlSession(store).use { sql ->
                val query = "SELECT v FROM kv WHERE k = ?"
                assertEquals(listOf(listOf("")), sql.query(query, listOf("a")).rows)
                assertTrue(sql.query(query, listOf("missing")).rows.isEmpty())
                assertEquals(listOf("a", "missing"), reads)
            }
        }
    }

    @Test fun rangeIsPushedDownAndStrictUpperBoundIsRechecked() {
        RocksStore(folder.root.toPath()).use { db ->
            val scans = mutableListOf<Pair<String?, String?>>()
            val store = object : KeyValueStore by db {
                override fun scan(low: String?, high: String?): Map<String, String> {
                    scans.add(low to high)
                    return db.scan(low, high)
                }
            }
            for (key in listOf("a", "b", "c", "d")) db.put(key, key)
            SqlSession(store).use { sql ->
                val rows = sql.query("SELECT k FROM kv WHERE k >= 'b' AND k < 'd' ORDER BY k", emptyList()).rows
                assertEquals(listOf(listOf("b"), listOf("c")), rows)
                assertEquals(listOf("b" to "d"), scans)
            }
        }
    }
}
