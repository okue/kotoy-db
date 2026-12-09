package kotoy.driver

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode
import kotoy.partition.GroupClient
import kotoy.partition.SCAN_LIMIT
import kotoy.partition.nowMs
import kotoy.partition.stamp
import kotoy.sql.PartitionReader
import kotoy.sql.Query
import kotoy.sql.QueryPager
import kotoy.topology.*
import java.io.IOException
import java.util.UUID
import java.util.concurrent.Callable
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ExecutionException
import java.util.concurrent.Executors
import java.util.concurrent.Future
import java.util.concurrent.TimeUnit
import kotlin.random.Random

/**
 * What one request did on its way through a driver, for the console: where it went, which member answered,
 * and how long each step took. Times are wall-clock milliseconds, comparable with the members' `doc_trace`.
 */
internal class Trace {
    val start = nowMs()
    private val steps = ArrayList<Map<String, Any?>>()

    @Synchronized
    fun add(kind: String, vararg fields: Pair<String, Any?>) {
        steps += mapOf("kind" to kind, *fields)
    }

    @Synchronized
    fun steps(): List<Map<String, Any?>> = steps.sortedBy { (it["start"] ?: it["at"]) as Double }
}

/** The trace of the request this thread works on, if the caller asked for one. */
private val tracing = ThreadLocal<Trace?>()

/** The fields of a member's reply that show what happened, such as the status and the LSN it read at. */
private fun summary(reply: JsonNode): Map<String, Any?> {
    val body = reply.get("result")?.takeIf { it.isObject } ?: reply
    return listOf("status", "lsn", "global", "behind", "mode").mapNotNull { key ->
        body.get(key)?.takeUnless { it.isNull }?.let { key to (if (it.isNumber) it.longValue() else it.asText()) }
    }.toMap() + ("items" to body.get("items")?.size())
}

/**
 * A client-side driver in one region, like a Cosmos SDK instance with a preferred region.
 *
 * Writes always go to the write region of their partition; partitions may have different write regions.
 * How long a write waits, and where and how a read is served,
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
 * The write region learns what every other region has applied from their acknowledgements, so the driver
 * only ever waits on the write region.
 *
 * The driver follows the account's topology as it is now ([topologies]): after a failover it
 * sends writes to the new write region, and after a membership change it asks the new members. A write
 * that reaches a region which is no longer (or not yet) the write region is refused there and sent again.
 */
internal class Driver(
    private val topologies: TopologySource,
    private val region: String,
    /** The member reads start from; null for the region's first member. */
    private val member: Int? = null,
) : AutoCloseable {
    private val topology: Topology get() = topologies.current()
    private val wan = Wan(topology, region)
    private val clients = HashMap<Pair<Int, String>, Pair<GroupSpec, GroupClient>>()
    private val executor = Executors.newVirtualThreadPerTaskExecutor()

    /**
     * Where a session stands in one partition: the highest epoch and the highest LSN it wrote or read there.
     * After a forced failover an LSN may name another write in another epoch, so a member serves a Session read
     * only once it has reached both: a member still in an older epoch may hold writes the failover cut off.
     */
    private data class Seen(val epoch: Long, val lsn: Long) {
        fun merge(other: Seen) = Seen(maxOf(epoch, other.epoch), maxOf(lsn, other.lsn))
    }

    /** Session token: per physical partition, where this session stands. */
    private val token = HashMap<Int, Seen>()

    init {
        require(region in topology.regions) { "Unknown region $region" }
        require(member == null || member in topology.members(region)) { "Region $region has no member $member" }
    }

    /** The member to start from in [target]: the chosen one while it belongs, else the first. */
    private fun home(target: String): Int = topology.members(target).let { members -> member?.takeIf { it in members } ?: members.first() }

    /** A client of one group, rebuilt when the group's members change. */
    @Synchronized
    private fun client(partition: Int, target: String): GroupClient {
        val spec = topology.group(partition, target)
        clients[partition to target]?.let { (known, client) -> if (known == spec) return client else client.close() }
        return GroupClient(spec.group(), home(target), route = region to target).also { clients[partition to target] = spec to it }
    }

    private fun command(op: String): ObjectNode = json.createObjectNode().put("op", op)

    private fun submit(partition: Int, target: String, command: JsonNode): JsonNode =
        traced(partition, target, command, null) { wan.call(target) { client(partition, target).submit(command) } }

    /** Records one call to [target] in the current trace: through the log when [asked] is null, else to that member. */
    private fun traced(partition: Int, target: String, command: JsonNode, asked: Int?, call: () -> JsonNode): JsonNode {
        val trace = tracing.get() ?: return call()
        val start = nowMs()
        val fields = arrayOf("op" to command.string("op"), "partition" to partition, "region" to target, "asked" to asked,
            "rttMs" to topology.rttMs(region, target), "start" to start)
        try {
            val reply = call()
            trace.add(if (asked == null) "log" else "read", *fields, "end" to nowMs(), "member" to reply.path("member").asInt(),
                "reply" to summary(reply), "minLsn" to command.get("min_lsn")?.longValue())
            return reply
        } catch (e: Exception) {
            trace.add(if (asked == null) "log" else "read", *fields, "end" to nowMs(), "error" to (e.message ?: e.javaClass.simpleName))
            throw e
        }
    }

    /** Runs [cmd] and returns its result with a trace of every step, as the console shows it. */
    fun traced(cmd: JsonNode): Pair<Any?, Trace> {
        val trace = Trace()
        tracing.set(trace)
        try {
            return execute(cmd) to trace
        } finally {
            tracing.remove()
        }
    }

    private fun note(kind: String, vararg fields: Pair<String, Any?>) {
        tracing.get()?.add(kind, "at" to nowMs(), *fields)
    }

    /** Members whose last read failed, by partition, region and member, with the time to stop avoiding them. */
    private val suspects = ConcurrentHashMap<Triple<Int, String, Int>, Long>()

    /**
     * The members of [target] in the order to try: from [first] onward, except that members which failed a
     * read in the last few seconds go last. A paused member would otherwise cost every read a timeout.
     */
    private fun readOrder(partition: Int, target: String, first: Int): List<Int> {
        val now = System.nanoTime()
        val members = topology.members(target)
        val avoided = members.filter { (suspects[Triple(partition, target, it)] ?: now) > now }
        if (avoided.isNotEmpty()) note("avoid", "partition" to partition, "region" to target, "members" to avoided)
        val offset = members.indexOf(first).coerceAtLeast(0)
        return members.indices.map { members[(offset + it) % members.size] }.sortedBy { it in avoided }
    }

    /** Reads from one member of [target]; a failure marks it to be tried last for a while. */
    private fun readFrom(partition: Int, target: String, member: Int, command: JsonNode): JsonNode = try {
        traced(partition, target, command, member) { wan.call(target) { client(partition, target).readMember(command, member) } }.also {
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

    private fun <T> together(tasks: List<() -> T>): List<T> {
        val trace = tracing.get()
        return tasks.map { task ->
            executor.submit(Callable {
                tracing.set(trace)
                try { task() } finally { tracing.remove() }
            })
        }.map(::await)
    }

    private fun <T> await(future: Future<T>): T = try {
        future.get()
    } catch (e: ExecutionException) {
        throw e.cause ?: e
    }

    /**
     * Waits until the write region's global LSN reaches [lsn] of [epoch]'s history, which means every region
     * committed it. The status request waits in the write region until then (up to a second per request).
     */
    private fun awaitGlobal(partition: Int, lsn: Long, epoch: Long) {
        if (topology.replicaRegions(partition).isEmpty()) return
        val start = nowMs()
        try {
            pollGlobal(partition, lsn, epoch)
        } finally {
            tracing.get()?.add("wait", "what" to "global", "partition" to partition, "lsn" to lsn, "start" to start, "end" to nowMs())
        }
    }

    /**
     * After a forced failover the write region counts LSNs in a later epoch, where the same LSN may be another
     * write. Its global then confirms [lsn] only if the next epoch started at or after it; if it started before,
     * the failover cut [lsn] off, and no region will ever confirm it.
     */
    private fun pollGlobal(partition: Int, lsn: Long, epoch: Long) {
        val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(topology.strongTimeoutMs)
        val request = command("doc_status").put("min_global", lsn).put("wait_ms", 1000)
        while (true) {
            val writer = topology.writeRegion(partition)
            val status = try {
                readMember(partition, writer, home(writer), request)
            } catch (_: IOException) {
                Thread.sleep(50)
                null
            }
            if (status != null) {
                val current = status.path("epoch").path("epoch").asLong()
                val counts = current == epoch || (current == epoch + 1 && lsn <= status.path("epoch").path("start").asLong())
                when {
                    counts -> if (status.get("global").longValue() >= lsn) return
                    current > epoch -> throw IllegalStateException(
                        "LSN $lsn of epoch $epoch is not in the history of the write region (epoch $current): a failover cut it off")
                    // The write region has yet to start this epoch: the topology will name the one that has.
                    else -> Thread.sleep(50)
                }
            }
            check(System.nanoTime() < deadline) { "timeout: not every region has acknowledged LSN $lsn" }
        }
    }

    @Synchronized
    private fun observe(partition: Int, lsn: Long, epoch: Long) {
        token.merge(partition, Seen(epoch, lsn), Seen::merge)
    }

    @Synchronized
    private fun sessionToken(): Map<String, Map<String, Long>> =
        token.toSortedMap().entries.associate { (partition, seen) -> partition.toString() to mapOf("epoch" to seen.epoch, "lsn" to seen.lsn) }

    @Synchronized
    private fun mergeToken(values: JsonNode) {
        for ((partition, seen) in values.fields()) {
            val index = partition.toIntOrNull()
            val epoch = seen.path("epoch")
            require(index != null && index in topology.partitions.indices && seen.path("lsn").canConvertToLong() &&
                (epoch.isMissingNode || epoch.canConvertToLong())) { "Invalid session token" }
            token.merge(index, Seen(epoch.asLong(0), seen.path("lsn").longValue()), Seen::merge)
        }
    }

    // ---- writes ----

    private data class Planned(val kind: String, val key: String, val doc: ObjectNode?, val ifMatch: Long?)

    private fun write(partition: Int, ops: List<Planned>, requestId: UUID): Map<String, Any?> {
        note("level", "level" to topology.consistency, "partition" to partition, "write" to true)
        val request = command("doc_write").put("id", requestId.toString())
        val array = request.putArray("ops")
        for (op in ops) {
            val node = array.addObject().put("kind", op.kind).put("key", op.key)
            op.doc?.let { node.put("doc", json.writeValueAsString(it)) }
            op.ifMatch?.let { node.put("if_match", it) }
        }
        if (topology.consistency == "bounded") {
            request.putObject("bound").put("versions", topology.boundedVersions)
                .put("millis", (topology.boundedSeconds * 1000).toLong())
        }
        // The write region refuses a bounded write while some region lags too far; retry until it catches up.
        val throttleDeadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(topology.throttleTimeoutMs)
        // A failover takes a few seconds: meanwhile the old write region refuses or does not answer.
        val moveDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30)
        /** A later epoch and its write region, as a member reported it before topology.json shows it. */
        var learned: Pair<Long, String>? = null
        var result: JsonNode
        while (true) {
            val current = topology
            var (epoch, writer) = current.epoch(partition) to current.writeRegion(partition)
            learned?.let { (later, where) -> if (later > epoch) { epoch = later; writer = where } }
            request.put("epoch", epoch).put("ts", System.currentTimeMillis())
            request.putArray("regions").apply { current.regions.filter { it != writer }.forEach(::add) }
            result = try {
                submit(partition, writer, request).get("result")
            } catch (e: IOException) {
                if (System.nanoTime() >= moveDeadline) throw e
                // The write region may be down; a failover names another one. The same request ID keeps it once.
                note("retry", "reason" to "unreachable", "region" to writer, "partition" to partition)
                Thread.sleep(200)
                topologies.refresh()
                continue
            }
            val status = result.string("status")
            if (status == "throttled" && System.nanoTime() < throttleDeadline) {
                note("retry", "reason" to "throttled", "lag" to result.get("lag")?.let { json.treeToValue(it, Any::class.java) })
                Thread.sleep(20)
                continue
            }
            // no_lease: the write region waits for the control plane to confirm it, or a failover is under way.
            if (status in setOf("not_write_region", "fenced", "no_lease") && System.nanoTime() < moveDeadline) {
                val later = result.path("epoch").asLong()
                val where = result.path("writer").textValue()
                if (status == "not_write_region" && later > epoch && where != null) learned = later to where
                else Thread.sleep(50)
                note("retry", "reason" to status, "region" to writer, "epoch" to epoch, "partition" to partition)
                topologies.refresh()
                continue
            }
            break
        }
        val status = result.string("status")
        if (status != "ok") return mapOf("status" to status, "results" to result.get("results"), "lag" to result.get("lag"))
        val lsn = result.get("lsn").longValue()
        val ts = result.get("ts").longValue()
        if (topology.consistency == "strong") awaitGlobal(partition, lsn, result.path("epoch").asLong())
        observe(partition, lsn, result.path("epoch").asLong())
        val items = ops.map { op -> op.doc?.let { json.readTree(stamp(json.writeValueAsString(it), lsn, ts)) } }
        return mapOf("status" to "ok", "lsn" to lsn, "epoch" to result.path("epoch").asLong(), "items" to items, "session" to sessionToken())
    }

    // ---- reads ----

    /** [preferred] picks the member that serves Consistent Prefix and Eventual reads, for inspection. */
    private fun read(partition: Int, request: ObjectNode, level: String, preferred: Int? = null): JsonNode {
        require(strength(level) <= strength(topology.consistency)) {
            "Consistency $level is stronger than the account default ${topology.consistency}"
        }
        note("level", "level" to level, "partition" to partition)
        val reply = when (level) {
            "strong" -> {
                val local = submit(partition, region, request)
                val lsn = local.get("lsn").longValue()
                // Returning a version that some region lacks would let a later read elsewhere go back in time.
                if (lsn > local.get("global").longValue()) awaitGlobal(partition, lsn, local.path("epoch").asLong())
                local
            }
            "bounded" -> submit(partition, region, request)
            "session" -> sessionRead(partition, request)
            "prefix" -> readMember(partition, region, preferred ?: home(region), request)
            else -> readMember(partition, region, preferred ?: topology.members(region).random(), request)
        }
        observe(partition, reply.get("lsn").longValue(), reply.path("epoch").asLong())
        return reply
    }

    private fun sessionRead(partition: Int, request: ObjectNode): JsonNode {
        val seen = synchronized(this) { token[partition] ?: Seen(0, 0) }
        val minimum = seen.lsn
        val bounded = request.deepCopy().put("min_lsn", minimum).put("min_epoch", seen.epoch)
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2)
        while (System.nanoTime() < deadline) {
            for (target in readOrder(partition, region, home(region))) {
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
        note("fallback", "reason" to "session", "partition" to partition, "minLsn" to minimum)
        return submit(partition, topology.writeRegion(partition), request)
    }

    /** The physical partition of a logical partition, noted in the trace. */
    private fun route(container: String, partitionKey: String): Int = topology.partitionOf(container, partitionKey).also {
        note("route", "container" to container, "partitionKey" to partitionKey, "partition" to it)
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
        require(it in topology.members(region)) { "Region $region has no member $it" }
    }

    private fun level(cmd: JsonNode) = cmd.get("consistency")?.takeUnless { it.isNull }?.textValue() ?: topology.consistency

    fun execute(cmd: JsonNode): Any? = when (val op = cmd.string("op")) {
        "create", "upsert", "replace", "delete" -> {
            val container = container(cmd)
            val (pk, plan) = planned(container, cmd, op)
            write(route(container, pk), listOf(plan), requestId(cmd))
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
            write(route(container, pk), plans, requestId(cmd))
        }
        "read" -> {
            val container = container(cmd)
            val pk = cmd.string("partition_key")
            val partition = route(container, pk)
            val reply = read(partition, command("doc_read").put("key", itemKey(container, pk, cmd.string("id"))), level(cmd),
                preferred(cmd))
            mapOf("item" to reply.path("items").elements().asSequence().firstOrNull()?.let { json.readTree(it.textValue()) },
                "lsn" to reply.get("lsn").longValue(), "epoch" to reply.path("epoch").asLong(), "member" to reply.path("member").asInt(),
                "session" to sessionToken())
        }
        "read_partition" -> {
            val container = container(cmd)
            val pk = cmd.string("partition_key")
            val partition = route(container, pk)
            val reply = read(partition, command("doc_read").put("prefix", partitionPrefix(container, pk)), level(cmd),
                preferred(cmd))
            mapOf("items" to reply.path("items").elements().asSequence().map { json.readTree(it.textValue()) }.toList(),
                "lsn" to reply.get("lsn").longValue(), "epoch" to reply.path("epoch").asLong(), "member" to reply.path("member").asInt(),
                "session" to sessionToken())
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

    /** What one query page read from one partition, over all its requests. */
    private class PartitionReads(var lsn: Long = 0, var member: Int = 0, var index: String? = null, var scanned: Long = 0, var requests: Int = 0)

    /**
     * Runs one page of a query like Cosmos DB: with a partition key, given or found as an equality in WHERE,
     * only that logical partition is read; otherwise every physical partition is. Each partition runs WHERE
     * at the requested consistency and returns its first matches, its distinct rows or its partial
     * aggregates ([kotoy.sql.PartitionScan]); [QueryPager] merges them and cuts the page. A partition reads at
     * most [SCAN_LIMIT] items per request, so a large one answers over several requests, each at its own LSN.
     * `max_item_count` bounds the rows of the page, and `continuation` from the previous page resumes after it.
     */
    private fun query(cmd: JsonNode): Map<String, Any?> {
        val container = container(cmd)
        val text = cmd.string("query")
        val query = Query.parse(text)
        val parameters = parameters(cmd.path("parameters"))
        val missing = query.parameterNames - parameters.keys
        require(missing.isEmpty()) { "No value for query parameter ${missing.first()}" }
        val pageSize = cmd.get("max_item_count")?.takeUnless { it.isNull }?.let {
            require(it.canConvertToInt() && it.intValue() > 0) { "Expected a positive max_item_count" }
            it.intValue()
        }
        val continuation = cmd.get("continuation")?.takeUnless { it.isNull }?.textValue()
        val keyPath = topology.partitionKeyPath(container).removePrefix("/").split("/")
        val partitionKey = cmd.get("partition_key")?.takeUnless { it.isNull }?.textValue()
            ?: query.equality(keyPath, parameters)?.takeIf { it.isTextual }?.textValue()
        val targets = partitionKey?.let { listOf(route(container, it)) } ?: topology.partitions.indices.toList()
        if (partitionKey == null) note("route", "container" to container, "partitions" to targets)
        val base = command("doc_read").put("query", text).put("scan_limit", SCAN_LIMIT)
            .put("prefix", partitionKey?.let { partitionPrefix(container, it) } ?: containerPrefix(container))
        base.set<JsonNode>("parameters", json.valueToTree(parameters))
        val level = level(cmd)
        val preferred = preferred(cmd)
        val reads = ConcurrentHashMap<Int, PartitionReads>()
        val reader = object : PartitionReader {
            override fun read(partition: Int, request: ObjectNode): JsonNode {
                val reply = this@Driver.read(partition, base.deepCopy().setAll<ObjectNode>(request), level, preferred)
                reply.get("error")?.let { throw IllegalArgumentException(it.textValue()) }
                reads.getOrPut(partition) { PartitionReads() }.apply {
                    lsn = maxOf(lsn, reply.path("lsn").asLong())
                    member = reply.path("member").asInt()
                    index = reply.path("index").textValue()
                    scanned += reply.path("scanned").asLong()
                    requests++
                }
                return reply
            }

            override fun <T> all(tasks: List<() -> T>): List<T> = together(tasks)
        }
        val scope = "$container\u0000${partitionKey ?: ""}\u0000${partitionKey != null}"
        val page = QueryPager(query, parameters, pageSize, continuation, scope).page(targets, reader)
        val asked = targets.filter(reads::containsKey).associate { it.toString() to reads.getValue(it) }
        return mapOf("items" to page.rows, "continuation" to page.continuation, "partitionKey" to partitionKey,
            "partitions" to asked.mapValues { it.value.lsn },
            "members" to asked.mapValues { it.value.member },
            // Per partition: the indexed path that found the candidates (null: a scan), the items it read, and in how many requests.
            "indexes" to asked.mapValues { it.value.index },
            "scanned" to asked.mapValues { it.value.scanned },
            "requests" to asked.mapValues { it.value.requests },
            "session" to sessionToken())
    }

    /** The LSN each region has applied, per partition. Useful to watch replication lag. */
    private fun status(): List<Map<String, Any?>> = together(topology.partitions.indices.flatMap { partition ->
        topology.regions.map { target ->
            {
                val state: Any = try {
                    readMember(partition, target, home(target), command("doc_status"))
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
        clients.values.forEach { it.second.close() }
        clients.clear()
    }
}

/**
 * One client session in JSON Lines, used by the Python client: one request per line in, one reply per line out.
 * [location] is a `topology.json` or a control plane's URL.
 */
fun runDriver(location: String, region: String, member: Int?) {
    Driver(TopologySource.open(location, home = region), region, member).use { driver ->
        println("""{"ready":true}""")
        System.`in`.bufferedReader(Charsets.UTF_8).forEachLine { line ->
            val reply = try {
                mapOf("result" to driver.execute(json.readTree(line)))
            } catch (e: Exception) {
                mapOf("error" to (e.message ?: e.javaClass.simpleName))
            }
            println(json.writeValueAsString(reply))
        }
    }
}
