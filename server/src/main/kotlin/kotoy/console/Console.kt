package kotoy.console

import com.fasterxml.jackson.databind.JsonNode
import kotoy.driver.Driver
import kotoy.launch.NotLeader
import kotoy.partition.GroupClient
import kotoy.topology.*
import com.fasterxml.jackson.databind.node.ObjectNode
import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import java.io.IOException
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.URLDecoder
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.PosixFilePermissions
import java.security.MessageDigest
import java.security.SecureRandom
import java.util.Base64
import java.util.concurrent.Callable
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutionException
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/** Item operations the console passes to a region's driver. Account-level ones such as `ready` stay out. */
private val OPERATIONS = setOf("create", "upsert", "replace", "delete", "batch", "read", "read_partition", "query",
    "session", "clear_session")

private const val MAX_BODY = 512 * 1024
/** The most undone writes one /api/lost reply lists. */
private const val MAX_LOST = 10_000

private val ACTIONS = setOf("stop", "start", "pause", "resume")

/**
 * What the control plane (`kotoy start`, `kotoy control`) lets the console change: the members of a region,
 * each partition's write region, and under `kotoy start` the member processes (stop, start, pause, resume).
 * Only the replica that leads the control plane's Raft group changes anything; the others fail with [NotLeader].
 */
internal interface AccountControl {
    /** `region/member` to running, paused or stopped; null when the members run on other hosts. */
    fun processes(): Map<String, String>?

    fun act(region: String, member: Int, action: String)

    /** Adds a member: `added` (its number), `host`, and `pending` while it has yet to start and join. */
    fun addMember(region: String, host: String?): Map<String, Any?>

    fun removeMember(region: String, member: Int)

    fun replaceMember(region: String, member: Int): Int

    fun failover(partition: Int, target: String, force: Boolean): Map<String, Any?>

    /** Recent failovers and membership changes, oldest first. */
    fun events(): List<Map<String, Any?>>

    /** The control plane's replicas: number, site, URL, whether it leads, and whether it is this one. */
    fun replicas(): List<Map<String, Any?>>

    /** A write lease for [region] on [partition] in [epoch]: `granted` and its length `ms`. */
    fun lease(partition: Int, region: String, epoch: Long): Map<String, Any?>
}

/**
 * Looks at an account from outside: every member of every group, the change feed, and item operations
 * through the driver of any region. It runs no Raft member itself. [site] is where it runs, for injected
 * network partitions.
 */
internal class Console(private val topologies: TopologySource, private val control: AccountControl? = null,
    private val site: String = "console") : AutoCloseable {
    private val topology get() = topologies.current()
    private val drivers = HashMap<String, Driver>()
    private val probes = HashMap<Pair<Int, String>, Pair<GroupSpec, GroupClient>>()
    private val executor = Executors.newVirtualThreadPerTaskExecutor()

    /** One driver per region, shared by every browser tab, so each region keeps one session token. */
    @Synchronized
    private fun driver(region: String) = drivers.getOrPut(region) { Driver(topologies, region) }

    /** No retries and a short timeout: a member that does not answer at once is shown as unreachable. */
    @Synchronized
    private fun probe(partition: Int, region: String): GroupClient {
        val spec = topology.group(partition, region)
        probes[partition to region]?.let { (known, client) -> if (known == spec) return client else client.close() }
        return GroupClient(spec.group(), spec.members.first(), timeoutMs = 1_000, retries = 0, readTimeoutMs = 1_000,
            route = site to region).also { probes[partition to region] = spec to it }
    }

    private fun requireControl() =
        control ?: throw Rejected(404, "This console does not run the members; start the account with kotoy start")

    fun account(): Map<String, Any?> = mapOf(
        "writeRegions" to topology.writeRegions,
        "epochs" to topology.epochs,
        "regions" to topology.regions,
        "consistency" to topology.consistency,
        "levels" to LEVELS.take(strength(topology.consistency) + 1),
        "partitions" to topology.partitions.size,
        "members" to topology.regions.associateWith { topology.members(it) },
        "hosts" to topology.regions.associateWith { region -> topology.members(region).associate { it.toString() to topology.host(region, it) } },
        "containers" to topology.containers.mapValues { (_, spec) -> mapOf("partitionKey" to spec.partitionKey, "indexes" to spec.indexes) },
        "automaticFailoverMs" to topology.automaticFailoverMs,
        "feedRetention" to topology.feedRetention,
        "snapshotEntries" to topology.snapshotEntries,
        "rttMs" to topology.regions.flatMapIndexed { index, from ->
            topology.regions.drop(index + 1).map { to -> "$from/$to" to topology.rttMs(from, to) }
        }.filter { it.second > 0 }.toMap(),
        "boundedStaleness" to mapOf("versions" to topology.boundedVersions, "seconds" to topology.boundedSeconds),
        "control" to (control != null),
        "launcher" to (control?.processes() != null),
        "replicas" to control?.replicas(),
    )

    /** Whether each member process runs, when the console runs in `kotoy start`; otherwise unavailable. */
    fun processes(): Map<String, Any?> =
        control?.processes()?.let { mapOf("available" to true, "processes" to it) } ?: mapOf("available" to false)

    /** Stops, starts, pauses or resumes one member process. */
    fun act(body: JsonNode): Map<String, Any?> {
        val control = requireControl()
        val region = body.string("region")
        val member = body.path("member").asInt(0)
        val action = body.string("action")
        require(region in topology.regions) { "Unknown region $region" }
        require(member in topology.members(region)) { "Region $region has no member $member" }
        require(action in ACTIONS) { "Unknown action $action. Expected one of $ACTIONS" }
        control.act(region, member, action)
        return processes()
    }

    /** Adds a member to a region, removes one, or replaces one with a new member. */
    fun members(body: JsonNode): Map<String, Any?> {
        val control = requireControl()
        val region = body.string("region")
        require(region in topology.regions) { "Unknown region $region" }
        val result = when (val action = body.string("action")) {
            "add" -> control.addMember(region, body.get("host")?.textValue())
            "remove" -> control.removeMember(region, body.path("member").asInt(0)).let { mapOf("removed" to body.path("member").asInt()) }
            "replace" -> mapOf("added" to control.replaceMember(region, body.path("member").asInt(0)), "removed" to body.path("member").asInt())
            else -> throw IllegalArgumentException("Unknown action $action. Expected add, remove or replace")
        }
        return result + ("members" to topology.members(region))
    }

    /** Moves a partition's writes to another region: planned unless `force`. */
    fun failover(body: JsonNode): Map<String, Any?> =
        requireControl().failover(body.path("partition").asInt(-1), body.string("region"), body.path("force").asBoolean(false))

    fun events(): List<Map<String, Any?>> = control?.events() ?: emptyList()

    /** A write region's member asks to keep writing a partition: granted while the topology still names it. */
    fun lease(body: JsonNode): Map<String, Any?> =
        requireControl().lease(body.path("partition").asInt(-1), body.string("region"), body.path("epoch").asLong(-1))

    /** Asks every member of every group to snapshot now; Raft then drops the log before the snapshot. */
    fun snapshot(): List<Map<String, Any?>> = topology.partitions.indices.flatMap { partition ->
        topology.regions.flatMap { region ->
            topology.members(region).map { member ->
                executor.submit(Callable {
                    val index = try {
                        probe(partition, region).snapshot(member)
                    } catch (e: IOException) {
                        null
                    }
                    mapOf("partition" to partition, "region" to region, "member" to member, "snapshot" to index?.let { it + 1 })
                })
            }
        }
    }.map { it.get() }

    /** Writes forced failovers undid in one region, by the failover that undid them and then by LSN. */
    fun lost(partition: Int, region: String): Map<String, Any?> {
        require(partition in topology.partitions.indices) { "Unknown partition $partition" }
        require(region in topology.regions) { "Unknown region $region" }
        for (member in topology.members(region)) {
            try {
                // Every undone write, oldest failover first, a page at a time.
                val entries = ArrayList<Map<String, Any?>>()
                var after: String? = null
                while (entries.size < MAX_LOST) {
                    val request = json.createObjectNode().put("op", "doc_lost").put("limit", 500).put("after", after)
                    val page = probe(partition, region).readMember(request, member).path("entries")
                    page.forEach { node ->
                        entries += entry(node) + mapOf("epoch" to node.path("epoch").asLong(), "undoneInEpoch" to node.path("undoneInEpoch").asLong())
                    }
                    if (page.size() < 500) break
                    after = page.last().path("cursor").textValue()
                }
                return mapOf("member" to member, "entries" to entries)
            } catch (_: IOException) {
                // Try the next member.
            }
        }
        throw IOException("No member of $region answered for partition $partition")
    }

    /** Asks every member of every group, all at once, for its LSN, global LSN, acks and Raft role. */
    fun status(): List<Map<String, Any?>> {
        val request = json.createObjectNode().put("op", "doc_status").put("raft", true)
        val cells = topology.partitions.indices.flatMap { partition ->
            topology.regions.flatMap { region -> topology.members(region).map { member -> Triple(partition, region, member) } }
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
        for (member in topology.members(region)) {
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

    /** Runs one item operation through the driver of `region`, and times it as that region's client sees it. */
    fun execute(body: JsonNode): Map<String, Any?> {
        val region = body.string("region")
        require(region in topology.regions) { "Unknown region $region" }
        val command = (body.deepCopy() as ObjectNode).apply { remove(listOf("region", "trace")) }
        val op = command.string("op")
        require(op in OPERATIONS) { "Unknown operation $op" }
        val started = System.nanoTime()
        val (result, trace) = if (body.path("trace").asBoolean()) driver(region).traced(command)
            else driver(region).execute(command) to null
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
        val cells = topology.regions.flatMap { region -> topology.members(region).map { region to it } }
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
        drivers.values.forEach(Driver::close)
        probes.values.forEach { it.second.close() }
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

/**
 * Only pages served by this console may call it: a page on another site cannot reach it through the browser.
 * Without a token, the console listens on loopback and accepts only its own Host, so a site that points a
 * name at 127.0.0.1 (DNS rebinding) is refused. With one, every API call must carry it as a bearer token.
 */
private fun HttpExchange.checkAccess(port: Int, token: String?) {
    val origin = requestHeaders.getFirst("Origin")
    if (token == null) {
        val hosts = setOf("127.0.0.1:$port", "localhost:$port")
        if (requestHeaders.getFirst("Host") !in hosts) throw Rejected(403, "Unexpected Host header")
        if (origin != null && origin.removePrefix("http://") !in hosts) throw Rejected(403, "Unexpected Origin header")
        return
    }
    if (origin != null && origin.substringAfter("://") != requestHeaders.getFirst("Host")) throw Rejected(403, "Unexpected Origin header")
    if (requestURI.path == "/") return // The page itself holds nothing secret; it asks for the token.
    val given = requestHeaders.getFirst("Authorization")?.removePrefix("Bearer ")?.trim().orEmpty()
    if (!MessageDigest.isEqual(given.toByteArray(), token.toByteArray())) {
        responseHeaders.set("WWW-Authenticate", "Bearer")
        throw Rejected(401, "Missing or wrong token; it is in $TOKEN_ENV or the account's token file")
    }
}

/** Parses `[HOST:]PORT`; the host defaults to 127.0.0.1, and port 0 picks a free one. */
internal fun listenAddress(text: String): InetSocketAddress {
    val port = text.substringAfterLast(':').toIntOrNull()
    require(port != null && port in 0..65535) { "--listen looks like 8080, 127.0.0.1:8080 or 0.0.0.0:8080" }
    val host = if (':' in text) text.substringBeforeLast(':').removePrefix("[").removeSuffix("]") else "127.0.0.1"
    return InetSocketAddress(host, port)
}

/**
 * The token the console's API requires: $TOKEN_ENV if set, else, when it listens beyond loopback, the one in
 * DIRECTORY/token (created on first use, readable only by its owner). Null: no token, on loopback only.
 */
internal fun consoleToken(listen: InetSocketAddress, directory: Path?): String? {
    System.getenv(TOKEN_ENV)?.trim()?.takeIf(String::isNotEmpty)?.let { return it }
    if (listen.address?.isLoopbackAddress == true) return null
    val file = requireNotNull(directory) { "A console that listens beyond loopback needs a token: set $TOKEN_ENV" }.resolve("token")
    if (!Files.exists(file)) {
        val bytes = ByteArray(32).also(SecureRandom()::nextBytes)
        Files.createFile(file, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")))
        Files.writeString(file, Base64.getUrlEncoder().withoutPadding().encodeToString(bytes) + "\n")
    }
    return Files.readString(file).trim().also { require(it.isNotEmpty()) { "$file is empty" } }
}

private fun HttpExchange.jsonBody(): JsonNode {
    if (requestHeaders.getFirst("Content-Type")?.substringBefore(';')?.trim() != "application/json") {
        throw Rejected(415, "Expected Content-Type application/json")
    }
    val bytes = requestBody.readNBytes(MAX_BODY + 1)
    if (bytes.size > MAX_BODY) throw Rejected(413, "Request exceeds 512 KiB")
    return json.readTree(bytes)
}

/**
 * The console's web server and the control plane's HTTP API on [listen] (port 0 picks a free port), serving
 * until it is closed. With a [token], every API call must carry it; without one, it must listen on loopback.
 */
internal class ConsoleServer(private val topologies: TopologySource, listen: InetSocketAddress, control: AccountControl? = null,
    private val token: String? = null, site: String = "console") : AutoCloseable {
    private val console = Console(topologies, control, site)
    private val executor = Executors.newVirtualThreadPerTaskExecutor()
    private val server = HttpServer.create(listen.also {
        require(token != null || it.address?.isLoopbackAddress == true) { "A console that listens beyond loopback needs a token" }
    }, 64)
    @Volatile private var closed = false
    val url = "http://${urlHost(listen)}:${server.address.port}/"

    /** The host to print in the URL: this machine's name when the console listens on every interface. */
    private fun urlHost(listen: InetSocketAddress): String {
        val address = listen.address
        val host = if (address == null || address.isAnyLocalAddress) InetAddress.getLocalHost().hostName else listen.hostString
        return if (':' in host) "[$host]" else host
    }

    /**
     * The topology once its version exceeds [after], or after [waitMs] as it is then (long poll). A replica that
     * lags answers with what it has; the caller keeps the newer version it already holds.
     */
    private fun topology(after: Long?, waitMs: Long): ByteArray {
        val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(waitMs.coerceIn(0, 30_000))
        var topology = topologies.current()
        while (after != null && topology.version <= after && !closed) {
            val left = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime())
            if (left <= 0) break
            topology = topologies.await(after, minOf(left, 500))
        }
        return json.writeValueAsBytes(topology.toJson())
    }

    init {
        val page = checkNotNull(Console::class.java.getResourceAsStream("/console.html")).use { it.readAllBytes() }
        val bound = server.address.port
        server.executor = executor
        server.createContext("/") { exchange ->
            exchange.use {
                try {
                    exchange.checkAccess(bound, token)
                    when (exchange.requestMethod to exchange.requestURI.path) {
                        "GET" to "/" -> exchange.reply(200, "text/html; charset=utf-8", page)
                        "GET" to "/api/topology" -> exchange.query().let { query ->
                            exchange.reply(200, "application/json", topology(query["after"]?.toLongOrNull(), query["wait_ms"]?.toLongOrNull() ?: 0))
                        }
                        "GET" to "/api/account" -> exchange.replyJson(200, console.account())
                        "GET" to "/api/status" -> exchange.replyJson(200, console.status())
                        "GET" to "/api/feed" -> exchange.query().let { query ->
                            exchange.replyJson(200, console.feed(query["partition"]?.toIntOrNull() ?: 0,
                                query["region"] ?: topologies.current().regions.first(), query["limit"]?.toIntOrNull() ?: 20))
                        }
                        "POST" to "/api/execute" -> exchange.replyJson(200, console.execute(exchange.jsonBody()))
                        "GET" to "/api/trace" -> exchange.query().let { query ->
                            exchange.replyJson(200, console.trace(query["partition"]?.toIntOrNull() ?: -1, query["lsn"]?.toLongOrNull() ?: 0))
                        }
                        "GET" to "/api/processes" -> exchange.replyJson(200, console.processes())
                        "POST" to "/api/processes" -> exchange.replyJson(200, console.act(exchange.jsonBody()))
                        "POST" to "/api/members" -> exchange.replyJson(200, console.members(exchange.jsonBody()))
                        "POST" to "/api/failover" -> exchange.replyJson(200, console.failover(exchange.jsonBody()))
                        "POST" to "/api/snapshot" -> exchange.jsonBody().let { exchange.replyJson(200, console.snapshot()) }
                        "GET" to "/api/events" -> exchange.replyJson(200, console.events())
                        "POST" to "/api/lease" -> exchange.replyJson(200, console.lease(exchange.jsonBody()))
                        "GET" to "/api/lost" -> exchange.query().let { query ->
                            exchange.replyJson(200, console.lost(query["partition"]?.toIntOrNull() ?: -1, query["region"] ?: ""))
                        }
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
                    exchange.replyJson(status, mapOf("error" to (failure.message ?: failure.javaClass.simpleName)) +
                        ((failure as? NotLeader)?.let { mapOf("leader" to it.leader) } ?: emptyMap()))
                }
            }
        }
        server.start()
    }

    override fun close() {
        closed = true
        try {
            server.stop(0)
            executor.shutdown()
            executor.awaitTermination(5, TimeUnit.SECONDS)
        } finally {
            console.close()
        }
    }
}

/**
 * `kotoy console`: serves the console for an account whose control plane runs elsewhere, until the process is
 * stopped. [location] is a `topology.json` or the control plane's URL.
 */
fun runConsole(location: String, listen: String) {
    val address = listenAddress(listen)
    val token = consoleToken(address, directory = null)
    val stopped = CountDownLatch(1)
    val closed = CountDownLatch(1)
    Runtime.getRuntime().addShutdownHook(Thread { stopped.countDown(); closed.await() })
    try {
        ConsoleServer(TopologySource.open(location), address, token = token).use { server ->
            println(json.writeValueAsString(mapOf("ready" to true, "url" to server.url)))
            System.out.flush()
            stopped.await()
        }
    } finally {
        closed.countDown()
    }
}
