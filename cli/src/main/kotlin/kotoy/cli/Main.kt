package kotoy.cli

import kotoy.storage.StorageEngine
import kotoy.storage.KeyValueStore
import kotoy.storage.rocks.RocksStore
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.io.IOException
import java.nio.file.Path
import kotlin.system.exitProcess

private const val usage = "kotoy DB_DIR put KEY VALUE | get KEY | delete KEY | scan FROM TO | sql QUERY | session | serve PORT | checkpoint NEW_DB_DIR"

private fun listen(store: KeyValueStore, port: Int) {
    ServerSocket().use { server ->
        server.bind(InetSocketAddress("127.0.0.1", port))
        println(json.writeValueAsString(mapOf("port" to server.localPort)))
        System.out.flush()
        while (true) {
            val socket = server.accept()
            Thread.startVirtualThread {
                socket.use {
                    try {
                        it.tcpNoDelay = true
                        DatabaseSession(store).use { session ->
                            JsonLinesSession(session).serve(it.getInputStream(), it.getOutputStream())
                        }
                    } catch (_: IOException) {
                        // The peer can disconnect before reading its reply.
                    }
                }
            }
        }
    }
}

fun main(args: Array<String>) = runCli(args, RocksStore)

internal fun runCli(args: Array<String>, engine: StorageEngine) {
    if (args.contentEquals(arrayOf("--help"))) { println(usage); return }
    try {
        require(args.size >= 2) { usage }
        val op = args[1]
        if (op == "checkpoint") {
            require(args.size == 3) { usage }
            val source = Path.of(args[0])
            engine.open(source, createIfMissing = false).use { it.checkpoint(Path.of(args[2])) }
            return
        }
        if (op == "serve") {
            require(args.size == 3) { usage }
            val port = args[2].toInt()
            require(port in 0..65535) { "Invalid port" }
            engine.open(Path.of(args[0]), createIfMissing = true).use { listen(it, port) }
            return
        }
        val fields = when (op) {
            "get", "delete" -> listOf("key")
            "put" -> listOf("key", "value")
            "scan" -> listOf("from", "to")
            "sql" -> listOf("query")
            "session" -> emptyList()
            else -> throw IllegalArgumentException(usage)
        }
        require(args.size == 2 + fields.size) { usage }
        val req = json.createObjectNode().put("op", op)
        fields.forEachIndexed { index, name ->
            val arg = args[2 + index]
            req.put(name, arg)
        }
        engine.open(Path.of(args[0]), createIfMissing = true).use { store ->
            DatabaseSession(store).use { database ->
                val session = JsonLinesSession(database)
                if (op == "session") session.serve(System.`in`, System.out)
                else println(json.writeValueAsString(session.execute(req)))
            }
        }
    } catch (e: Exception) {
        System.err.println("kotoy: " + (e.message ?: e.javaClass.simpleName))
        exitProcess(1)
    }
}
