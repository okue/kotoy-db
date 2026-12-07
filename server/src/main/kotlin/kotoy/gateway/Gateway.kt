package kotoy.gateway

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode
import kotoy.partition.GroupClient
import kotoy.partition.stamp
import kotoy.sql.Query
import kotoy.topology.*
import java.io.IOException
import java.nio.file.Path
import java.util.UUID
import java.util.concurrent.Callable
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ExecutionException
import java.util.concurrent.Executors
import java.util.concurrent.Future
import java.util.concurrent.TimeUnit
import kotlin.random.Random

/**
 * A client-side gateway in one region, like a Cosmos SDK instance with a preferred region.
 *
 * Writes always go to the write region. How long a write waits, and where and how a read is served,
 * depend on the consistency level:
 *
 * | level    | write completes when                    | read                                                  |
 * |----------|-----------------------------------------|-------------------------------------------------------|
 * | strong   | the write region's global LSN reaches it | local log read; waits until every region has that LSN |
 * | bounded  | committed in the write region, which refuses it while a region lags by K writes or T seconds | local log read |
 * | session  | committed in the write region            | one local replica that reached the session token      |
 * | prefix   | committed in the write region            | one local replica (always the same member)            |
 * | eventual | committed in the write region            | a random local replica                                |
 *
 * The write region learns what every other region has applied from their acknowledgements, so the gateway
 * only ever waits on the write region.
 */
internal class Gateway(
    private val topology: Topology,
    private val region: String,
    private val member: Int = 1,
) : AutoCloseable {
    private val wan = Wan(topology, region)
    private val replicaRegions = topology.regions.filter { it != topology.writeRegion }
    private val clients = HashMap<Pair<Int, String>, GroupClient>()
    private val executor = Executors.newVirtualThreadPerTaskExecutor()

    /** Session token: the highest LSN this session wrote or read, per physical partition. */
    private val token = HashMap<Int, Long>()

    init {
        require(region in topology.regions) { "Unknown region $region" }
        require(member in 1..topology.members) { "Member must be between 1 and ${topology.members}" }
    }

    @Synchronized
    private fun client(partition: Int, target: String) = clients.getOrPut(partition to target) {
        GroupClient(topology.group(partition, target).group(member), member)
    }

    private fun command(op: String): ObjectNode = json.createObjectNode().put("op", op)

    private fun submit(partition: Int, target: String, command: JsonNode): JsonNode =
        wan.call(target) { client(partition, target).submit(command) }

    /** Members whose last read failed, by partition, region and member, with the time to stop avoiding them. */
    private val suspects = ConcurrentHashMap<Triple<Int, String, Int>, Long>()

    /**
     * The members of [target] in the order to try: from [first] onward, except that members which failed a
     * read in the last few seconds go last. A paused member would otherwise cost every read a timeout.
     */
    private fun readOrder(partition: Int, target: String, first: Int): List<Int> {
        val now = System.nanoTime()
        return (0 until topology.members).map { (first - 1 + it) % topology.members + 1 }
            .sortedBy { (suspects[Triple(partition, target, it)] ?: now) > now }
    }

    /** Reads from one member of [target]; a failure marks it to be tried last for a while. */
    private fun readFrom(partition: Int, target: String, member: Int, command: JsonNode): JsonNode = try {
        wan.call(target) { client(partition, target).readMember(command, member) }.also {
            suspects.remove(Triple(partition, target, member))
        }
    } catch (e: IOException) {
        suspects[Triple(partition, target, member)] = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
        throw e
    }

    /** Tries each member of the region in turn, starting from [first]. */
    private fun readMember(partition: Int, target: String, first: Int, command: JsonNode): JsonNode {
        var failure: IOException? = null
        for (member in readOrder(partition, target, first)) {
            try {
                return readFrom(partition, target, member, command)
            } catch (e: IOException) {
                failure = e
            }
        }
        throw checkNotNull(failure)
    }

    private fun <T> together(tasks: List<() -> T>): List<T> = tasks.map { task -> executor.submit(Callable { task() }) }.map(::await)

    private fun <T> await(future: Future<T>): T = try {
        future.get()
    } catch (e: ExecutionException) {
        throw e.cause ?: e
    }

    /**
     * Waits until the write region's global LSN reaches [lsn], which means every region committed it.
     * The status request waits in the write region until then (up to a second per request).
     */
    private fun awaitGlobal(partition: Int, lsn: Long) {
        if (replicaRegions.isEmpty()) return
        val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(topology.strongTimeoutMs)
        val request = command("doc_status").put("min_global", lsn).put("wait_ms", 1000)
        while (true) {
            val global = try {
                readMember(partition, topology.writeRegion, member, request).get("global").longValue()
            } catch (_: IOException) {
                Thread.sleep(50)
                -1L
            }
            if (global >= lsn) return
            check(System.nanoTime() < deadline) { "timeout: not every region has acknowledged LSN $lsn" }
        }
    }

    @Synchronized
    private fun observe(partition: Int, lsn: Long) {
        token.merge(partition, lsn, ::maxOf)
    }

    @Synchronized
    private fun sessionToken(): Map<String, Long> = token.toSortedMap().mapKeys { it.key.toString() }

    @Synchronized
    private fun mergeToken(values: JsonNode) {
        for ((partition, lsn) in values.fields()) {
            val index = partition.toInt()
            require(index in topology.partitions.indices && lsn.canConvertToLong()) { "Invalid session token" }
            token.merge(index, lsn.longValue(), ::maxOf)
        }
    }

    // ---- writes ----

    private data class Planned(val kind: String, val key: String, val doc: ObjectNode?, val ifMatch: Long?)

    private fun write(partition: Int, ops: List<Planned>, requestId: UUID): Map<String, Any?> {
        val request = command("doc_write").put("id", requestId.toString())
        val array = request.putArray("ops")
        for (op in ops) {
            val node = array.addObject().put("kind", op.kind).put("key", op.key)
            op.doc?.let { node.put("doc", json.writeValueAsString(it)) }
            op.ifMatch?.let { node.put("if_match", it) }
        }
        request.putArray("regions").apply { replicaRegions.forEach(::add) }
        if (topology.consistency == "bounded") {
            request.putObject("bound").put("versions", topology.boundedVersions)
                .put("millis", (topology.boundedSeconds * 1000).toLong())
        }
        // The write region refuses a bounded write while some region lags too far; retry until it catches up.
        val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(topology.throttleTimeoutMs)
        var result: JsonNode
        while (true) {
            request.put("ts", System.currentTimeMillis())
            result = submit(partition, topology.writeRegion, request).get("result")
            if (result.string("status") != "throttled" || System.nanoTime() >= deadline) break
            Thread.sleep(20)
        }
        val status = result.string("status")
        if (status != "ok") return mapOf("status" to status, "results" to result.get("results"), "lag" to result.get("lag"))
        val lsn = result.get("lsn").longValue()
        val ts = result.get("ts").longValue()
        if (topology.consistency == "strong") awaitGlobal(partition, lsn)
        observe(partition, lsn)
        val items = ops.map { op -> op.doc?.let { json.readTree(stamp(json.writeValueAsString(it), lsn, ts)) } }
        return mapOf("status" to "ok", "lsn" to lsn, "items" to items, "session" to sessionToken())
    }

    // ---- reads ----

    /** [preferred] picks the member that serves Consistent Prefix and Eventual reads, for inspection. */
    private fun read(partition: Int, request: ObjectNode, level: String, preferred: Int? = null): JsonNode {
        require(strength(level) <= strength(topology.consistency)) {
            "Consistency $level is stronger than the account default ${topology.consistency}"
        }
        val reply = when (level) {
            "strong" -> {
                val local = submit(partition, region, request)
                val lsn = local.get("lsn").longValue()
                // Returning a version that some region lacks would let a later read elsewhere go back in time.
                if (lsn > local.get("global").longValue()) awaitGlobal(partition, lsn)
                local
            }
            "bounded" -> submit(partition, region, request)
            "session" -> sessionRead(partition, request)
            "prefix" -> readMember(partition, region, preferred ?: member, request)
            else -> readMember(partition, region, preferred ?: Random.nextInt(1, topology.members + 1), request)
        }
        observe(partition, reply.get("lsn").longValue())
        return reply
    }

    private fun sessionRead(partition: Int, request: ObjectNode): JsonNode {
        val minimum = synchronized(this) { token[partition] ?: 0L }
        val bounded = request.deepCopy().put("min_lsn", minimum)
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2)
        while (System.nanoTime() < deadline) {
            for (target in readOrder(partition, region, member)) {
                val reply = try {
                    readFrom(partition, region, target, bounded)
                } catch (_: IOException) {
                    continue
                }
                if (!reply.has("behind")) return reply
            }
            Thread.sleep(10)
        }
        // The write region has every write the session observed.
        return submit(partition, topology.writeRegion, request)
    }

    // ---- request decoding ----

    private fun container(cmd: JsonNode) = cmd.string("container").also { topology.partitionKeyPath(it) }

    private fun partitionKeyOf(container: String, doc: JsonNode): String {
        val path = topology.partitionKeyPath(container)
        val value = doc.at(path)
        require(value.isTextual) { "The document needs a string partition key at $path" }
        return value.textValue()
    }

    private fun planned(container: String, op: JsonNode, kind: String = op.string("op")): Pair<String, Planned> {
        val ifMatch = op.get("if_match")?.takeUnless { it.isNull }?.longValue()
        return if (kind == "delete") {
            val pk = op.string("partition_key")
            pk to Planned(kind, itemKey(container, pk, op.string("id")), null, ifMatch)
        } else {
            require(kind in setOf("create", "upsert", "replace")) { "Unknown operation $kind" }
            val doc = op.get("doc")
            require(doc is ObjectNode) { "Expected a JSON object document" }
            require(doc.path("id").isTextual) { "The document needs a string id" }
            val clean = doc.deepCopy().apply { remove(listOf("_lsn", "_ts")) }
            val pk = partitionKeyOf(container, clean)
            pk to Planned(kind, itemKey(container, pk, doc.string("id")), clean, ifMatch)
        }
    }

    private fun requestId(cmd: JsonNode): UUID =
        cmd.get("request_id")?.takeUnless { it.isNull }?.let { UUID.fromString(it.textValue()) } ?: UUID.randomUUID()

    private fun preferred(cmd: JsonNode): Int? = cmd.get("member")?.takeUnless { it.isNull }?.intValue()?.also {
        require(it in 1..topology.members) { "Member must be between 1 and ${topology.members}" }
    }

    private fun level(cmd: JsonNode) = cmd.get("consistency")?.takeUnless { it.isNull }?.textValue() ?: topology.consistency

    fun execute(cmd: JsonNode): Any? = when (val op = cmd.string("op")) {
        "create", "upsert", "replace", "delete" -> {
            val container = container(cmd)
            val (pk, plan) = planned(container, cmd, op)
            write(topology.partitionOf(container, pk), listOf(plan), requestId(cmd))
        }
        "batch" -> {
            val container = container(cmd)
            val pk = cmd.string("partition_key")
            val ops = cmd.path("ops")
            require(ops.isArray && !ops.isEmpty) { "Expected a non-empty list of operations" }
            val plans = ops.map { item ->
                val (itemPk, plan) = planned(container, item)
                require(itemPk == pk) { "Every operation in a batch must use partition key $pk" }
                plan
            }
            write(topology.partitionOf(container, pk), plans, requestId(cmd))
        }
        "read" -> {
            val container = container(cmd)
            val pk = cmd.string("partition_key")
            val partition = topology.partitionOf(container, pk)
            val reply = read(partition, command("doc_read").put("key", itemKey(container, pk, cmd.string("id"))), level(cmd),
                preferred(cmd))
            mapOf("item" to reply.path("items").elements().asSequence().firstOrNull()?.let { json.readTree(it.textValue()) },
                "lsn" to reply.get("lsn").longValue(), "member" to reply.path("member").asInt(), "session" to sessionToken())
        }
        "read_partition" -> {
            val container = container(cmd)
            val pk = cmd.string("partition_key")
            val partition = topology.partitionOf(container, pk)
            val reply = read(partition, command("doc_read").put("prefix", partitionPrefix(container, pk)), level(cmd),
                preferred(cmd))
            mapOf("items" to reply.path("items").elements().asSequence().map { json.readTree(it.textValue()) }.toList(),
                "lsn" to reply.get("lsn").longValue(), "member" to reply.path("member").asInt(), "session" to sessionToken())
        }
        "query" -> query(cmd)
        "session" -> sessionToken()
        "set_session" -> {
            mergeToken(cmd.path("token"))
            sessionToken()
        }
        "clear_session" -> {
            synchronized(this) { token.clear() }
            sessionToken()
        }
        "status" -> status()
        "ready" -> ready(cmd.path("timeout_ms").asLong(60_000))
        else -> error("Unknown operation $op")
    }

    /** Query parameters as Cosmos DB SDKs send them, `[{"name": "@x", "value": 1}]`, or as `{"@x": 1}`. */
    private fun parameters(node: JsonNode): Map<String, JsonNode> {
        val pairs = when {
            node.isMissingNode || node.isNull -> emptyList()
            node.isArray -> node.map { it.string("name") to requireNotNull(it.get("value")) { "Parameter ${it.string("name")} has no value" } }
            node.isObject -> node.fields().asSequence().map { it.key to it.value }.toList()
            else -> throw IllegalArgumentException("Expected parameters as a list of {name, value}")
        }
        pairs.forEach { (name, _) -> require(name.startsWith("@")) { "Parameter names start with @: $name" } }
        return pairs.toMap()
    }

    /**
     * Runs a query like Cosmos DB: with a partition key, given or found as an equality in WHERE, only that
     * logical partition is read; otherwise every physical partition is asked in parallel. Each partition
     * returns the items that pass WHERE, read at the requested consistency; sorting, grouping, projection
     * and paging happen here over the union.
     */
    private fun query(cmd: JsonNode): Map<String, Any?> {
        val container = container(cmd)
        val text = cmd.string("query")
        val query = Query.parse(text)
        val parameters = parameters(cmd.path("parameters"))
        val missing = query.parameterNames - parameters.keys
        require(missing.isEmpty()) { "No value for query parameter ${missing.first()}" }
        val keyPath = topology.partitionKeyPath(container).removePrefix("/").split("/")
        val partitionKey = cmd.get("partition_key")?.takeUnless { it.isNull }?.textValue()
            ?: query.equality(keyPath, parameters)?.takeIf { it.isTextual }?.textValue()
        val targets = partitionKey?.let { listOf(topology.partitionOf(container, it)) } ?: topology.partitions.indices.toList()
        val request = command("doc_read").put("query", text)
            .put("prefix", partitionKey?.let { partitionPrefix(container, it) } ?: containerPrefix(container))
        request.set<JsonNode>("parameters", json.valueToTree(parameters))
        query.partitionLimit?.let { request.put("limit", it) }
        val level = level(cmd)
        val preferred = preferred(cmd)
        val replies = together(targets.map { partition -> { partition to read(partition, request, level, preferred) } })
        val matched = replies.flatMap { (_, reply) -> reply.path("items").map { json.readTree(it.textValue()) } }
        return mapOf("items" to query.finish(matched, parameters), "partitionKey" to partitionKey,
            "partitions" to replies.associate { (partition, reply) -> partition.toString() to reply.path("lsn").asLong() },
            "members" to replies.associate { (partition, reply) -> partition.toString() to reply.path("member").asInt() },
            "session" to sessionToken())
    }

    /** The LSN each region has applied, per partition. Useful to watch replication lag. */
    private fun status(): List<Map<String, Any?>> = together(topology.partitions.indices.flatMap { partition ->
        topology.regions.map { target ->
            {
                val state: Any = try {
                    readMember(partition, target, member, command("doc_status"))
                } catch (e: IOException) {
                    mapOf("error" to (e.message ?: "unreachable"))
                }
                Triple(partition, target, state)
            }
        }
    }).groupBy { it.first }.toSortedMap().map { (_, rows) -> rows.associate { it.second to it.third } }

    /** Waits until every Raft group has a leader that accepts log entries. */
    private fun ready(timeoutMs: Long): Map<String, Any?> {
        val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs)
        together(topology.partitions.indices.flatMap { partition ->
            topology.regions.map { target ->
                {
                    while (true) {
                        try {
                            client(partition, target).submit(command("barrier"))
                            break
                        } catch (e: IOException) {
                            check(System.nanoTime() < deadline) { "timeout: no leader for partition $partition in $target" }
                            Thread.sleep(100)
                        }
                    }
                }
            }
        })
        return mapOf("ready" to true)
    }

    @Synchronized
    override fun close() {
        executor.shutdownNow()
        clients.values.forEach(GroupClient::close)
        clients.clear()
    }
}

/** One client session in JSON Lines, used by the Python client: one request per line in, one reply per line out. */
fun runGateway(topologyPath: Path, region: String, member: Int) {
    Gateway(Topology.load(topologyPath), region, member).use { gateway ->
        println("""{"ready":true}""")
        System.`in`.bufferedReader(Charsets.UTF_8).forEachLine { line ->
            val reply = try {
                mapOf("result" to gateway.execute(json.readTree(line)))
            } catch (e: Exception) {
                mapOf("error" to (e.message ?: e.javaClass.simpleName))
            }
            println(json.writeValueAsString(reply))
        }
    }
}
