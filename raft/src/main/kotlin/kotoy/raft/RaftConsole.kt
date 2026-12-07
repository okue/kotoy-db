package kotoy.raft

import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import org.apache.ratis.protocol.RaftGroup
import org.apache.ratis.server.RaftServer
import java.net.InetSocketAddress
import java.nio.file.Path
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors

private class RaftConsole(val group: RaftGroup, val nodes: List<RaftServer>, val ports: List<Int>) {
    fun status(): Map<String, Any> {
        val members = nodes.mapIndexed { i, server ->
            val division = server.getDivision(group.groupId)
            val info = division.info
            val log = division.raftLog
            mapOf("id" to server.id.toString(), "port" to ports[i], "role" to info.currentRole.name,
                "term" to info.currentTerm, "last" to (log.nextIndex - 1),
                "commit" to log.lastCommittedIndex, "applied" to info.lastAppliedIndex)
        }
        val leader = nodes.map { it.getDivision(group.groupId) }.firstOrNull { it.info.isLeader }
        val entries = buildList {
            if (leader != null) {
                val log = leader.raftLog
                val last = log.nextIndex - 1
                for (index in last downTo maxOf(0L, log.startIndex, last - 11)) {
                    val entry = log.get(index) ?: continue
                    val op = if (entry.hasStateMachineLogEntry()) {
                        json.readTree(entry.stateMachineLogEntry.logData.newInput()).path("op").asText()
                    } else entry.logEntryBodyCase.name
                    add(mapOf("index" to index, "term" to entry.term, "op" to op))
                }
            }
        }
        return mapOf("group" to group.groupId.uuid.toString(), "members" to members, "entries" to entries)
    }

    fun tables(strong: Boolean) = ClusterClient(group, 1).use {
        it.execute(json.createObjectNode().put("op", "tables").put("consistency", if (strong) "strong" else "eventual"))
    }

    fun execute(exchange: HttpExchange): Any {
        require(exchange.requestHeaders.getFirst("Content-Type")?.substringBefore(';') == "application/json")
        val bytes = exchange.requestBody.readNBytes(512 * 1024 + 1)
        require(bytes.size <= 512 * 1024) { "Request exceeds 512 KiB" }
        val input = json.readTree(bytes)
        val op = input.string("op")
        val cmd = json.createObjectNode().put("op", op)
        val member = input.path("member").asInt(1)
        when (op) {
            "query" -> {
                val sql = input.string("sql")
                if (input.has("id")) cmd.put("id", input.string("id"))
                cmd.put("sql", sql).putArray("params")
            }
            "get", "put", "delete" -> cmd.put("key", input.string("key"))
            else -> error("Unknown operation")
        }
        if (op == "put") cmd.put("value", input.string("value"))
        if (op == "put" || op == "delete") cmd.put("id", UUID.fromString(input.string("id")).toString())
        else {
            val mode = input.path("consistency").asText("strong")
            require(mode in setOf("strong", "eventual"))
            cmd.put("consistency", mode).put("member", member)
        }
        return ClusterClient(group, member).use { it.execute(cmd) }
    }
}

private fun HttpExchange.reply(status: Int, type: String, bytes: ByteArray) {
    responseHeaders.set("Content-Type", type)
    responseHeaders.set("Cache-Control", "no-store")
    sendResponseHeaders(status, bytes.size.toLong())
    responseBody.write(bytes)
}

internal fun runConsole(directory: Path, id: UUID, port: Int, ports: List<Int>) {
    val group = localGroup(id, 1, ports)
    val server = HttpServer.create(InetSocketAddress("127.0.0.1", port), 16)
    val executor = Executors.newVirtualThreadPerTaskExecutor()
    val nodes = mutableListOf<RaftServer>()
    val stopped = CountDownLatch(1)
    val closed = CountDownLatch(1)
    val hook = Thread { stopped.countDown(); closed.await() }
    try {
        for (member in 1..3) nodes.add(startNode(directory.resolve("n$member"), id, member, ports))
        val console = RaftConsole(group, nodes, ports)
        val page = checkNotNull(RaftConsole::class.java.getResourceAsStream("/raft-console.html")).use { it.readAllBytes() }
        server.executor = executor
        server.createContext("/") { exchange ->
            exchange.use {
                try {
                    val host = "127.0.0.1:${server.address.port}"
                    require(exchange.requestHeaders.getFirst("Host") == host)
                    val origin = exchange.requestHeaders.getFirst("Origin")
                    require(origin == null || origin == "http://$host")
                    when (exchange.requestMethod to exchange.requestURI.path) {
                        "GET" to "/" -> exchange.reply(200, "text/html; charset=utf-8", page)
                        "GET" to "/api/tables" -> exchange.reply(200, "application/json", json.writeValueAsBytes(console.tables(exchange.requestURI.rawQuery == "consistency=strong")))
                        "GET" to "/api/status" -> exchange.reply(200, "application/json", json.writeValueAsBytes(console.status()))
                        "POST" to "/api/execute" -> exchange.reply(200, "application/json", json.writeValueAsBytes(console.execute(exchange)))
                        else -> exchange.reply(404, "text/plain", "Not found".toByteArray())
                    }
                } catch (e: Exception) {
                    exchange.reply(400, "application/json", json.writeValueAsBytes(mapOf("error" to (e.message ?: "Request failed"))))
                }
            }
        }
        server.start()
        Runtime.getRuntime().addShutdownHook(hook)
        println("Console http://127.0.0.1:${server.address.port}")
        stopped.await()
    } finally {
        try {
            server.stop(0)
            executor.close()
            nodes.asReversed().forEach(RaftServer::close)
        } finally {
            closed.countDown()
        }
    }
}
