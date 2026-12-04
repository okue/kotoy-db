package kotoy.cli

import kotoy.sql.SqlSession
import kotoy.storage.KeyValueStore

/** One owner thread executes all operations and closes the session. */
internal class DatabaseSession(private val store: KeyValueStore) : AutoCloseable {
    private var inTransaction = false
    private val sqlSession = SqlSession(store)

    fun begin() {
        store.begin()
        inTransaction = true
    }

    fun commit() {
        try { store.commit() } finally { inTransaction = false }
    }

    fun rollback() {
        store.rollback()
        inTransaction = false
    }

    fun get(key: String) = store.get(key)
    fun put(key: String, value: String) = store.put(key, value)
    fun delete(key: String) = store.delete(key)
    fun scan(from: String, to: String) = store.scan(from, to)

    fun query(sql: String, bindings: List<Any?>) = sqlSession.query(sql, bindings)

    override fun close() {
        try {
            if (inTransaction) store.rollback()
        } finally {
            sqlSession.close()
        }
    }
}
