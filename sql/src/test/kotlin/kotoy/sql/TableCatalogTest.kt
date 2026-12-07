package kotoy.sql

import kotoy.storage.rocks.RocksStore
import org.junit.Assert.*
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder

class TableCatalogTest {
    @get:Rule val folder = TemporaryFolder()

    @Test fun catalogFollowsTransactionAndSurvivesReopen() {
        val path = folder.root.toPath()
        val ddl = "CREATE TABLE tasks (id BIGINT PRIMARY KEY, title VARCHAR, priority INTEGER)"
        RocksStore(path).use { store ->
            SqlSession(store).use { sql ->
                store.begin()
                sql.query(ddl, emptyList())
                assertTrue(sql.tables().any { it.name == "TASKS" })
                store.rollback()
                assertFalse(sql.tables().any { it.name == "TASKS" })
                SqlSession(store).use { other -> other.query(ddl, emptyList()) }
                val insert = "INSERT INTO tasks (title, id) VALUES (?, ?)"
                store.begin()
                sql.query(insert, listOf("discard", 1))
                store.rollback()
                sql.query(insert, listOf("saved", 1))
                assertThrows(IllegalArgumentException::class.java) { sql.query(insert, listOf("duplicate", 1)) }
                assertTrue(store.scan().isEmpty())
            }
        }
        RocksStore(path, false).use { store ->
            SqlSession(store).use { sql ->
                assertEquals(listOf(listOf(1L, "saved", null)), sql.query("SELECT * FROM tasks", emptyList()).rows)
            }
        }
    }
}
