package kotoy.sql.calcite

import kotoy.sql.SqlSession
import kotoy.storage.KeyValueStore
import kotoy.storage.rocks.RocksStore
import org.junit.Assert.*
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder

class KeyRangeTest {
    @get:Rule val folder = TemporaryFolder()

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
