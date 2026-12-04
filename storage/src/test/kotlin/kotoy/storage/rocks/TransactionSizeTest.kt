package kotoy.storage.rocks

import org.junit.Assert.*
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder

class TransactionSizeTest {
    @get:Rule val folder = TemporaryFolder()

    @Test fun rejectedWritePreservesPendingEditsAndCapacity() {
        RocksStore(folder.root.toPath()).use { db ->
            val full = "x".repeat(16 * 1024 * 1024)
            db.begin()
            for (key in listOf("a", "b", "c")) db.put(key, full)
            // Four single-byte keys and four 8-byte entry headers exactly fill 64 MiB.
            db.put("d", full.dropLast(36))
            db.put("a", full)
            assertThrows(IllegalArgumentException::class.java) { db.put("d", full) }
            assertThrows(IllegalArgumentException::class.java) { db.delete("e") }
            assertEquals(full.length - 36, db.get("d")?.length)
            db.delete("a")
            db.put("d", full)
            db.rollback()
            db.begin()
            db.put("d", "ok")
            db.commit()
            assertEquals(mapOf("d" to "ok"), db.scan())
        }
    }
}
