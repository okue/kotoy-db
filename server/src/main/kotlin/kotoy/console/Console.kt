package kotoy.console

import com.fasterxml.jackson.databind.JsonNode
import kotoy.gateway.Gateway
import kotoy.partition.GroupClient
import kotoy.topology.*
import com.fasterxml.jackson.databind.node.ObjectNode
import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import java.io.IOException
import java.net.InetSocketAddress
import java.net.URLDecoder
import java.nio.file.Path
import java.util.concurrent.Callable
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutionException
import java.util.concurrent.Executors

/** Item operations the console passes to a region's gateway. Account-level ones such as `ready` stay out. */
private val OPERATIONS = setOf("create", "upsert", "replace", "delete", "batch", "read", "read_partition", "query",
    "session", "clear_session")

private const val MAX_BODY = 512 * 1024

private val ACTIONS = setOf("stop", "start", "pause", "resume")

/** Stops, starts, pauses and resumes member processes: `kotoy start` offers it to the console it serves. */
internal interface ProcessControl {
    /** `region/member` to running, paused or stopped. */
    fun processes(): Map<String, String>

    fun act(region: String, member: Int, action: String)
}

/**
 * Looks at an account from outside: every member of every group, the change feed, and item operations
 * through the gateway of any region. It runs no Raft member itself.
 */
internal class Console(private val topology: Topology, private val control: ProcessControl? = null) : AutoCloseable {
    private val gateways = HashMap<String, Gateway>()
    private val probes = HashMap<Pair<Int, String>, GroupClient>()
    private val executor = Executors.newVirtualThreadPerTaskExecutor()

    /** One gateway per region, shared by every browser tab, so each region keeps one session token. */
    @Synchronized
    private fun gateway(region: String) = gateways.getOrPut(region) { Gateway(topology, region) }

    /** No retries and a short timeout: a member that does not answer at once is shown as unreachable. */
    @Synchronized
    private fun probe(partition: Int, region: String) = probes.getOrPut(partition to region) {
        GroupClient(topology.group(partition, region).group(), 1, timeoutMs = 1_000, retries = 0, readTimeoutMs = 1_000)
    }

    fun account(): Map<String, Any?> = mapOf(
        "writeRegions" to topology.writeRegions,
        "regions" to topology.regions,
        "consistency" to topology.consistency,
        "levels" to LEVELS.take(strength(topology.consistency) + 1),
        "partitions" to topology.partitions.size,
        "members" to topology.members,
        "containers" to topology.containers,
        "rttMs" to topology.regions.flatMapIndexed { index, from ->
            topology.regions.drop(index + 1).map { to -> "$from/$to" to topology.rttMs(from, to) }
        }.filter { it.second > 0 }.toMap(),
        "boundedStaleness" to mapOf("versions" to topology.boundedVersions, "seconds" to topology.boundedSeconds),
        "control" to (control != null),
    )

    /** Whether each member process runs, when the console runs in `kotoy start`; otherwise unavailable. */
    fun processes(): Map<String, Any?> =
        if (control == null) mapOf("available" to false) else mapOf("available" to true, "processes" to control.processes())

    /** Stops, starts, pauses or resumes one member process. */
    fun act(body: JsonNode): Map<String, Any?> {
        val control = control ?: throw Rejected(404, "This console does not run the members; start the account with kotoy start")
        val region = body.string("region")
        val member = body.path("member").asInt(0)
        val action = body.string("action")
        require(region in topology.regions) { "Unknown region $region" }
        require(member in 1..topology.members) { "Member must be between 1 and ${topology.members}" }
        require(action in ACTIONS) { "Unknown action $action. Expected one of $ACTIONS" }
        control.act(region, member, action)
        return mapOf("available" to true, "processes" to control.processes())
    }

    /** Asks every member of every group, all at once, for its LSN, global LSN, acks and Raft role. */
    fun status(): List<Map<String, Any?>> {
        val request = json.createObjectNode().put("op", "doc_status").put("raft", true)
        val cells = topology.partitions.indices.flatMap { partition ->
            topology.regions.flatMap { region -> (1..topology.members).map { member -> Triple(partition, region, member) } }
        }
        val replies = cells.map { (partition, region, member) ->
            executor.submit(Callable<JsonNode> {
                try {
                    (probe(partition, region).readMember(request, member) as ObjectNode).put("member", member)
                } catch (_: Exception) {
                    json.createObjectNode().put("member", member).put("error", "unreachable")
                }
            })
        }.map { it.get() }
        return topology.partitions.indices.map { partition ->
            mapOf("partition" to partition, "regions" to topology.regions.associateWith { region ->
                cells.indices.filter { cells[it].first == partition && cells[it].second == region }.map { replies[it] }
            })
        }
    }

    /** The last [limit] change feed entries of one partition, as one member of [region] holds them. */
    fun feed(partition: Int, region: String, limit: Int): Map<String, Any?> {
        require(partition in topology.partitions.indices) { "Unknown partition $partition" }
        require(region in topology.regions) { "Unknown region $region" }
        val count = limit.coerceIn(1, 50)
        val client = probe(partition, region)
        for (member in 1..topology.members) {
            try {
                val lsn = client.readMember(json.createObjectNode().put("op", "doc_status"), member).path("lsn").asLong()
                val feed = client.readMember(json.createObjectNode().put("op", "doc_feed")
                    .put("after", maxOf(0, lsn - count)).put("limit", count), member)
                return mapOf("member" to member, "lsn" to feed.path("lsn").asLong(), "global" to feed.path("global").asLong(),
                    "entries" to feed.path("entries").map(::entry).asReversed())
            } catch (_: IOException) {
                // Try the next member.
            }
        }
        throw IOException("No member of $region answered for partition $partition")
    }

    private fun entry(node: JsonNode): Map<String, Any?> = mapOf(
        "lsn" to node.path("lsn").asLong(),
        "ts" to node.path("ts").asLong(),
        "writes" to node.path("writes").fields().asSequence().map { (key, value) ->
            val (container, partitionKey, id) = key.split('\u0000', limit = 3)
            mapOf("container" to container, "partitionKey" to partitionKey, "id" to id,
                "doc" to value.textValue()?.let(json::readTree))
        }.toList(),
    )

    /** Runs one item operation through the gateway of `region`, and times it as that region's client sees it. */
    fun execute(body: JsonNode): Map<String, Any?> {
        val region = body.string("region")
        require(region in topology.regions) { "Unknown region $region" }
        val command = (body.deepCopy() as ObjectNode).apply { remove(listOf("region", "trace")) }
        val op = command.string("op")
        require(op in OPERATIONS) { "Unknown operation $op" }
        val started = System.nanoTime()
        val (result, trace) = if (body.path("trace").asBoolean()) gateway(region).traced(command)
            else gateway(region).execute(command) to null
        val elapsed = (System.nanoTime() - started) / 1_000_000.0
        return mapOf("region" to region, "partition" to partitionOf(command), "result" to result, "elapsedMs" to elapsed) +
            (trace?.let { mapOf("trace" to mapOf("start" to it.start, "end" to it.start + elapsed, "steps" to it.steps())) } ?: emptyMap())
    }

    /**
     * When each member of every region first held [lsn] of [partition], and when its global LSN reached it,
     * in wall-clock milliseconds: how one write spread through the account.
     */
    fun trace(partition: Int, lsn: Long): Map<String, Any?> {
        require(partition in topology.partitions.indices) { "Unknown partition $partition" }
        require(lsn >= 1) { "Expected an LSN of at least 1" }
        val request = json.createObjectNode().put("op", "doc_trace").put("lsn", lsn)
        val cells = topology.regions.flatMap { region -> (1..topology.members).map { region to it } }
        val replies = cells.map { (region, member) ->
            executor.submit(Callable<JsonNode> {
                try {
                    (probe(partition, region).readMember(request, member) as ObjectNode).put("member", member)
                } catch (_: Exception) {
                    json.createObjectNode().put("member", member).put("error", "unreachable")
                }
            })
        }.map { it.get() }
        return mapOf("partition" to partition, "lsn" to lsn, "now" to kotoy.partition.nowMs(),
            "regions" to topology.regions.associateWith { region -> cells.indices.filter { cells[it].first == region }.map { replies[it] } })
    }

    /** The physical partition an operation went to, or null when it names none (such as `session`). */
    private fun partitionOf(command: JsonNode): Int? {
        val container = command.get("container")?.textValue() ?: return null
        val partitionKey = command.get("partition_key")?.textValue()
            ?: command.path("doc").at(topology.partitionKeyPath(container)).textValue() ?: return null
        return topology.partitionOf(container, partitionKey)
    }

    @Synchronized
    override fun close() {
        executor.shutdownNow()
        gateways.values.forEach(Gateway::close)
        probes.values.forEach(GroupClient::close)
    }
}

private class Rejected(val status: Int, message: String) : Exception(message)

private fun HttpExchange.reply(status: Int, type: String, bytes: ByteArray) {
    responseHeaders.set("Content-Type", type)
    responseHeaders.set("Cache-Control", "no-store")
    responseHeaders.set("X-Content-Type-Options", "nosniff")
    responseHeaders.set("Content-Security-Policy",
        "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'; img-src data:")
    sendResponseHeaders(status, bytes.size.toLong())
    responseBody.write(bytes)
}

private fun HttpExchange.replyJson(status: Int, value: Any?) = reply(status, "application/json", json.writeValueAsBytes(value))

private fun HttpExchange.query(): Map<String, String> = (requestURI.rawQuery ?: "").split('&').filter { '=' in it }
    .associate { pair -> pair.split('=', limit = 2).map { URLDecoder.decode(it, Charsets.UTF_8) }.let { it[0] to it[1] } }

/** Only pages served by this console may call it: a page on another site cannot reach it through the browser. */
private fun HttpExchange.checkOrigin(port: Int) {
    val hosts = setOf("127.0.0.1:$port", "localhost:$port")
    if (requestHeaders.getFirst("Host") !in hosts) throw Rejected(403, "Unexpected Host header")
    val origin = requestHeaders.getFirst("Origin")
    if (origin != null && origin.removePrefix("http://") !in hosts) throw Rejected(403, "Unexpected Origin header")
}

private fun HttpExchange.jsonBody(): JsonNode {
    if (requestHeaders.getFirst("Content-Type")?.substringBefore(';')?.trim() != "application/json") {
        throw Rejected(415, "Expected Content-Type application/json")
    }
    val bytes = requestBody.readNBytes(MAX_BODY + 1)
    if (bytes.size > MAX_BODY) throw Rejected(413, "Request exceeds 512 KiB")
    return json.readTree(bytes)
}

/** The console's web server on 127.0.0.1:[port] (0 picks a free port), serving until it is closed. */
internal class ConsoleServer(topology: Topology, port: Int, control: ProcessControl? = null) : AutoCloseable {
    private val console = Console(topology, control)
    private val executor = Executors.newVirtualThreadPerTaskExecutor()
    private val server = HttpServer.create(InetSocketAddress("127.0.0.1", port), 64)
    val url = "http://127.0.0.1:${server.address.port}/"

    init {
        val page = checkNotNull(Console::class.java.getResourceAsStream("/console.html")).use { it.readAllBytes() }
        val bound = server.address.port
        server.executor = executor
        server.createContext("/") { exchange ->
            exchange.use {
                try {
                    exchange.checkOrigin(bound)
                    when (exchange.requestMethod to exchange.requestURI.path) {
                        "GET" to "/" -> exchange.reply(200, "text/html; charset=utf-8", page)
                        "GET" to "/api/account" -> exchange.replyJson(200, console.account())
                        "GET" to "/api/status" -> exchange.replyJson(200, console.status())
                        "GET" to "/api/feed" -> exchange.query().let { query ->
                            exchange.replyJson(200, console.feed(query["partition"]?.toIntOrNull() ?: 0,
                                query["region"] ?: topology.regions.first(), query["limit"]?.toIntOrNull() ?: 20))
                        }
                        "POST" to "/api/execute" -> exchange.replyJson(200, console.execute(exchange.jsonBody()))
                        "GET" to "/api/trace" -> exchange.query().let { query ->
                            exchange.replyJson(200, console.trace(query["partition"]?.toIntOrNull() ?: -1, query["lsn"]?.toLongOrNull() ?: 0))
                        }
                        "GET" to "/api/processes" -> exchange.replyJson(200, console.processes())
                        "POST" to "/api/processes" -> exchange.replyJson(200, console.act(exchange.jsonBody()))
                        else -> throw Rejected(404, "Not found")
                    }
                } catch (e: Exception) {
                    val failure = (e as? ExecutionException)?.cause ?: e
                    val status = when (failure) {
                        is Rejected -> failure.status
                        is IllegalArgumentException, is com.fasterxml.jackson.core.JsonProcessingException -> 400
                        // A group without a leader, or a region that did not acknowledge in time.
                        is IOException, is IllegalStateException -> 503
                        else -> 500
                    }
                    exchange.replyJson(status, mapOf("error" to (failure.message ?: failure.javaClass.simpleName)))
                }
            }
        }
        server.start()
    }

    override fun close() {
        try {
            server.stop(0)
            executor.close()
        } finally {
            console.close()
        }
    }
}

/** `kotoy console`: serves the console for an account that runs elsewhere, until the process is stopped. */
fun runConsole(topologyPath: Path, port: Int) {
    require(port in 0..65535) { "Invalid port" }
    val stopped = CountDownLatch(1)
    val closed = CountDownLatch(1)
    Runtime.getRuntime().addShutdownHook(Thread { stopped.countDown(); closed.await() })
    try {
        ConsoleServer(Topology.load(topologyPath), port).use { server ->
            println(json.writeValueAsString(mapOf("ready" to true, "url" to server.url)))
            System.out.flush()
            stopped.await()
        }
    } finally {
        closed.countDown()
    }
}
