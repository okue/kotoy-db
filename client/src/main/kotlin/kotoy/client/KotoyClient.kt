package kotoy.client

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import java.io.EOFException
import java.io.IOException
import java.net.Socket

data class QueryResult(val columns: List<String>, val rows: List<List<Any?>>)

class KotoyException(message: String) : RuntimeException(message)

/** Synchronous client for a local kotoy server. A transaction owns its connection for the whole block. */
class KotoyClient private constructor(private val socket: Socket) : AutoCloseable {
    private val input = socket.getInputStream().bufferedReader(Charsets.UTF_8)
    private val output = socket.getOutputStream().bufferedWriter(Charsets.UTF_8)

    companion object {
        private val json = ObjectMapper()

        fun connect(port: Int): KotoyClient {
            val socket = Socket("127.0.0.1", port)
            try {
                socket.tcpNoDelay = true
                return KotoyClient(socket).also {
                    if (it.receive().path("ready").booleanValue() != true) throw IOException("Expected ready response")
                }
            } catch (failure: Throwable) {
                socket.close()
                throw failure
            }
        }
    }

    private fun receive(): JsonNode =
        json.readTree(input.readLine() ?: throw EOFException("Kotoy server closed the connection"))

    @Synchronized
    private fun call(op: String, vararg fields: Pair<String, Any?>): JsonNode {
        check(!socket.isClosed) { "Kotoy connection closed" }
        val line = json.writeValueAsString(mapOf("op" to op, *fields))
        val reply = try {
            output.write(line)
            output.newLine()
            output.flush()
            receive()
        } catch (failure: IOException) {
            socket.close()
            throw failure
        }
        reply.get("error")?.let { throw KotoyException(it.asText()) }
        return reply.get("result") ?: run {
            socket.close()
            throw IOException("Missing result in Kotoy response")
        }
    }

    fun get(key: String): String? = call("get", "key" to key).textValue()

    fun put(key: String, value: String) {
        call("put", "key" to key, "value" to value)
    }

    fun delete(key: String) {
        call("delete", "key" to key)
    }

    fun scan(from: String, to: String): List<Pair<String, String>> =
        call("scan", "from" to from, "to" to to).map { it[0].textValue() to it[1].textValue() }

    fun query(sql: String, params: List<Any?> = emptyList()): QueryResult {
        val result = call("sql", "query" to sql, "params" to params)
        return QueryResult(result["columns"].map { it.textValue() }, result["rows"].map { row ->
            row.map { json.treeToValue(it, Any::class.java) }
        })
    }

    @Synchronized
    fun <T> transaction(block: KotoyClient.() -> T): T {
        call("begin")
        val result = try {
            block()
        } catch (failure: Throwable) {
            if (!socket.isClosed) {
                try {
                    call("rollback")
                } catch (rollbackFailure: Throwable) {
                    failure.addSuppressed(rollbackFailure)
                    close()
                }
            }
            throw failure
        }
        call("commit")
        return result
    }

    @Synchronized
    override fun close() = socket.close()
}
