package kotoy.cli

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import java.io.InputStream
import java.io.OutputStream

internal val json = ObjectMapper()

private fun JsonNode.text(field: String): String {
    require(path(field).isTextual) { "$field must be a string" }
    return get(field).textValue()
}

internal class JsonLinesSession(private val session: DatabaseSession) {
    fun execute(request: JsonNode): Any? = when (val op = request.path("op").asText()) {
        "begin" -> { session.begin(); null }
        "commit" -> { session.commit(); null }
        "rollback" -> { session.rollback(); null }
        "get" -> session.get(request.text("key"))
        "put" -> { session.put(request.text("key"), request.text("value")); null }
        "delete" -> { session.delete(request.text("key")); null }
        "scan" -> session.scan(request.text("from"), request.text("to")).map { (k, v) -> listOf(k, v) }
        "sql" -> {
            require(request.path("query").isTextual) { "query must be a string" }
            val params = request.path("params")
            require(params.isMissingNode || params.isArray) { "params must be an array" }
            val sql = request.text("query")
            val bindings = params.map { param ->
                require(param.isValueNode) { "SQL parameters must be scalar" }
                json.treeToValue(param, Any::class.java)
            }
            session.query(sql, bindings)
        }
        else -> throw IllegalArgumentException("unknown operation: $op")
    }

    fun serve(input: InputStream, output: OutputStream) {
        val writer = output.bufferedWriter(Charsets.UTF_8)
        fun send(line: String) {
            writer.write(line)
            writer.newLine()
            writer.flush()
        }
        send("""{"ready":true}""")
        input.bufferedReader(Charsets.UTF_8).forEachLine { line ->
            val reply = try {
                json.writeValueAsString(mapOf("result" to execute(json.readTree(line))))
            } catch (e: Exception) {
                json.writeValueAsString(mapOf("error" to (e.message ?: e.javaClass.simpleName)))
            }
            send(reply)
        }
    }

}
