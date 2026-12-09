package kotoy.topology

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.FileTime
import java.security.MessageDigest
import org.apache.ratis.protocol.RaftGroup
import org.apache.ratis.protocol.RaftGroupId
import org.apache.ratis.protocol.RaftPeer
import org.apache.ratis.protocol.RaftPeerId
import java.util.UUID

/** Consistency levels from weakest to strongest. A request may only weaken the account default. */
internal val LEVELS = listOf("eventual", "prefix", "session", "bounded", "strong")

internal fun strength(level: String): Int = LEVELS.indexOf(level).also {
    require(it >= 0) { "Unknown consistency level $level. Expected one of $LEVELS" }
}

internal fun peerId(member: Int): RaftPeerId {
    require(member >= 1) { "Member numbers start at 1" }
    return RaftPeerId.valueOf("n$member")
}

internal fun peer(member: Int, address: String): RaftPeer =
    RaftPeer.newBuilder().setId(peerId(member)).setAddress(address).build()

/** Splits `host:port` (or `[v6]:port`) into the host and the port. */
internal fun splitAddress(address: String): Pair<String, Int> {
    val bracketed = address.startsWith("[")
    val host = if (bracketed) address.substringAfter('[').substringBefore(']') else address.substringBeforeLast(':', "")
    val port = (if (bracketed) address.substringAfter("]:", "") else address.substringAfterLast(':', "")).toIntOrNull()
    require(host.isNotEmpty() && (bracketed || ':' !in host) && port != null && port in 1..65535) {
        "Addresses look like host:port, such as 10.0.0.1:7100 or [::1]:7100, not $address"
    }
    return host to port
}

/** Whether [entry] (`HOST`, `HOST:PORT`, `[v6]` or `[v6]:PORT`) names a port. */
internal fun hasPort(entry: String): Boolean = if (entry.startsWith("[")) "]:" in entry else ':' in entry

internal fun joinAddress(host: String, port: Int): String = if (':' in host) "[$host]:$port" else "$host:$port"

/** Whether [host] names this machine's loopback interface; host names other than localhost are not looked up. */
internal fun isLoopback(host: String): Boolean = host == "localhost" || host.startsWith("127.") || host == "::1"

/** A Raft group: member number to `host:port`. Member n1 alone is the standalone shape. */
internal fun raftGroup(groupId: UUID, addresses: Map<Int, String>): RaftGroup {
    require(addresses.isNotEmpty() && addresses.values.distinct().size == addresses.size) { "Expected distinct member addresses" }
    addresses.values.forEach(::splitAddress)
    return RaftGroup.valueOf(RaftGroupId.valueOf(groupId), addresses.toSortedMap().map { (member, address) -> peer(member, address) })
}

/** The members of one Raft group: member number to `host:port`. Numbers need not be contiguous. */
internal data class GroupSpec(val id: UUID, val addresses: Map<Int, String>) {
    val members: List<Int> get() = addresses.keys.sorted()
    fun group(): RaftGroup = raftGroup(id, addresses)
}

/** A container: the JSON Pointer of its partition key, and the paths kept in a secondary index. */
internal data class ContainerSpec(val partitionKey: String, val indexes: List<String> = emptyList())

/** One replica of the control plane: the site it runs in and the URL of its HTTP API. */
internal data class ControlEndpoint(val site: String, val url: String)

/**
 * An account as `topology.json` describes it: every physical partition has one Raft group per region.
 * Each partition has one write region, which assigns its LSNs; the other regions replay its change feed.
 * Partitions may have different write regions, so that each region commits the writes of its own partitions.
 *
 * A failover moves a partition's write region and raises its epoch. The control plane changes the topology when
 * that happens or when a region gains or loses a member, and raises [version]. Its replicas keep the topology in
 * their own Raft group and write each version to their `topology.json`; drivers and members follow it by
 * watching that file ([TopologyFile]) or through a replica's HTTP API ([RemoteTopology]). [controls] lists the
 * replicas, so that a process that knows one of them finds the others.
 */
internal class Topology(
    /** The write region of each physical partition. */
    val writeRegions: List<String>,
    /** Raised by every failover of the partition; a write region only accepts writes of its own epoch. */
    val epochs: List<Long>,
    val regions: List<String>,
    val partitions: List<Map<String, GroupSpec>>,
    val containers: Map<String, ContainerSpec>,
    val consistency: String,
    val boundedVersions: Long,
    val boundedSeconds: Double,
    /** How long a bounded-staleness write keeps retrying while the write region refuses it. */
    val throttleTimeoutMs: Long,
    /** How long a strong write or read waits for every region to acknowledge an LSN. */
    val strongTimeoutMs: Long,
    val replicationPollMs: Long,
    /** Change feed entries a member keeps besides those some region has yet to apply. */
    val feedRetention: Long,
    /** Log entries after which a member snapshots its state and drops the log before it. */
    val snapshotEntries: Long,
    /** How long a write region may have no working leader before another region takes over; null: never. */
    val automaticFailoverMs: Long?,
    private val rtt: Map<Set<String>, Long>,
    /** Raised by every change the control plane writes, so that a reader can wait for the next one. */
    val version: Long = 0,
    /** The lowest member number each region may give a new member; numbers of removed members are not reused. */
    private val nextMembers: Map<String, Int> = emptyMap(),
    /** The control plane's replicas by number, as each registered itself. */
    val controls: Map<Int, ControlEndpoint> = emptyMap(),
) {
    init {
        require(regions.isNotEmpty() && regions.distinct().size == regions.size) { "Expected distinct regions" }
        require(partitions.isNotEmpty()) { "Expected at least one partition" }
        require(writeRegions.size == partitions.size && writeRegions.all { it in regions }) {
            "Every partition's write region must be one of the regions"
        }
        require(epochs.size == partitions.size && epochs.all { it >= 0 }) { "Epochs must not be negative" }
        require(partitions.all { it.keys == regions.toSet() }) { "Every partition needs a group in every region" }
        val groups = partitions.flatMap { it.values }
        require(groups.map { it.id }.distinct().size == groups.size) { "Raft group IDs must be distinct" }
        for (region in regions) {
            val members = partitions.first().getValue(region).members
            require(members.isNotEmpty() && members.all { it >= 1 }) { "Region $region needs members numbered from 1" }
            // One process per region member hosts that member of every partition.
            require(partitions.all { it.getValue(region).members == members }) {
                "Every partition needs the same members in region $region"
            }
            for (member in members) {
                val hosts = partitions.map { splitAddress(it.getValue(region).addresses.getValue(member)).first }.distinct()
                require(hosts.size == 1) { "Member $member of $region runs every partition in one process, on one host: $hosts" }
            }
        }
        val addresses = groups.flatMap { it.addresses.values }
        require(addresses.distinct().size == addresses.size) { "Member addresses must be distinct" }
        require(version >= 0 && nextMembers.keys.all { it in regions }) { "Invalid version or nextMember" }
        require(controls.keys.all { it >= 1 }) { "Control plane replicas are numbered from 1" }
        require(containers.isNotEmpty()) { "Expected at least one container" }
        strength(consistency)
        require(boundedVersions >= 1 && boundedSeconds > 0) { "Bounded staleness needs positive bounds" }
        require(feedRetention >= 0 && snapshotEntries >= 1) { "Retention and snapshot interval must be positive" }
        require(automaticFailoverMs == null || automaticFailoverMs >= 1000) { "Automatic failover waits at least 1000 ms" }
    }

    fun group(partition: Int, region: String): GroupSpec = partitions[partition].getValue(region)

    /** The member numbers of [region], the same in every partition. */
    fun members(region: String): List<Int> = partitions.first().getValue(region).members

    /** The host that runs [member] of [region], for every partition. */
    fun host(region: String, member: Int): String = splitAddress(group(0, region).addresses.getValue(member)).first

    /** The number a new member of [region] gets: above every member it has had. */
    fun nextMember(region: String): Int = maxOf(nextMembers[region] ?: 0, members(region).max() + 1)

    fun writeRegion(partition: Int): String = writeRegions[partition]

    fun epoch(partition: Int): Long = epochs[partition]

    /** The regions that replay [partition]'s change feed: every region but its write region. */
    fun replicaRegions(partition: Int): List<String> = regions.filter { it != writeRegions[partition] }

    fun rttMs(from: String, to: String): Long = if (from == to) 0 else rtt[setOf(from, to)] ?: 0

    /**
     * How long a write region may accept writes after the control plane last confirmed it, when the account fails
     * over by itself: half of the automatic failover delay. Null without automatic failover or other regions.
     */
    val leaseMs: Long? get() = automaticFailoverMs?.takeIf { regions.size > 1 }?.let { it / 2 }

    fun partitionKeyPath(container: String): String =
        requireNotNull(containers[container]) { "Unknown container $container" }.partitionKey

    /** Container name to its indexed paths, for the members that maintain the indexes. */
    val indexes: Map<String, List<String>> get() = containers.mapValues { it.value.indexes }

    /** Hashes the logical partition onto equal ranges of a 32-bit space, one range per physical partition. */
    fun partitionOf(container: String, partitionKey: String): Int {
        val digest = MessageDigest.getInstance("SHA-256").digest("$container\u0000$partitionKey".encodeToByteArray())
        val hash = digest.take(4).fold(0L) { acc, byte -> (acc shl 8) or (byte.toLong() and 0xff) }
        return ((hash * partitions.size) ushr 32).toInt()
    }

    fun copy(
        writeRegions: List<String> = this.writeRegions,
        epochs: List<Long> = this.epochs,
        partitions: List<Map<String, GroupSpec>> = this.partitions,
        nextMembers: Map<String, Int> = this.nextMembers,
        version: Long = this.version,
        controls: Map<Int, ControlEndpoint> = this.controls,
    ) = Topology(writeRegions, epochs, regions, partitions, containers, consistency, boundedVersions, boundedSeconds,
        throttleTimeoutMs, strongTimeoutMs, replicationPollMs, feedRetention, snapshotEntries, automaticFailoverMs, rtt,
        version, nextMembers, controls)

    /** A copy in which [region] writes [partition] from [epoch] on. */
    fun withWriter(partition: Int, region: String, epoch: Long): Topology = copy(
        writeRegions = writeRegions.toMutableList().also { it[partition] = region },
        epochs = epochs.toMutableList().also { it[partition] = epoch })

    /** A copy in which every group of [region] has [addresses] for its members: one map per partition. */
    fun withMembers(region: String, addresses: List<Map<Int, String>>): Topology {
        require(addresses.size == partitions.size) { "Expected the members of every partition" }
        return copy(partitions = partitions.mapIndexed { partition, groups ->
            groups.mapValues { (name, spec) -> if (name == region) spec.copy(addresses = addresses[partition]) else spec }
        }, nextMembers = nextMembers + (region to maxOf(nextMember(region), (addresses.first().keys.maxOrNull() ?: 0) + 1)))
    }

    /**
     * A copy with the settings of [edited], an operator's edit of this topology's `topology.json`: the consistency
     * level and its bounds, the timeouts, the change feed's retention, snapshots, automatic failover, simulated
     * round trips and the containers' indexes. Anything else that differs is refused, since only the control
     * plane changes regions, partitions, write regions, epochs and members.
     */
    fun withSettingsOf(edited: Topology): Topology {
        val settings = listOf("consistency", "boundedStaleness", "throttleTimeoutMs", "strongTimeoutMs", "replicationPollMs",
            "feedRetention", "snapshotEntries", "automaticFailover", "simulatedRttMs")
        val wanted = edited.toJson()
        val next = toJson()
        for (key in settings) {
            if (wanted.has(key)) next.set<JsonNode>(key, wanted.get(key)) else next.remove(key)
        }
        for ((name, container) in next.path("containers").fields()) {
            val indexes = wanted.path("containers").path(name).path("indexes")
            if (indexes.isMissingNode) (container as ObjectNode).remove("indexes") else (container as ObjectNode).set<JsonNode>("indexes", indexes)
        }
        val result = parse(next)
        val unchanged = listOf("version", "control")
        require(result.toJson().without<ObjectNode>(unchanged) == wanted.without<ObjectNode>(unchanged)) {
            "Only settings may change in topology.json (${settings.joinToString()} and the containers' indexes); " +
                "regions, partitions, write regions, epochs and members change through the control plane"
        }
        return result
    }

    /** The `topology.json` form; [parse] reads it back unchanged. */
    fun toJson(): ObjectNode = json.createObjectNode().apply {
        put("version", version)
        putArray("regions").apply { regions.forEach(::add) }
        put("consistency", consistency)
        putObject("boundedStaleness").put("versions", boundedVersions).put("seconds", boundedSeconds)
        put("throttleTimeoutMs", throttleTimeoutMs)
        put("strongTimeoutMs", strongTimeoutMs)
        put("replicationPollMs", replicationPollMs)
        put("feedRetention", feedRetention)
        put("snapshotEntries", snapshotEntries)
        automaticFailoverMs?.let { putObject("automaticFailover").put("afterMs", it) }
        if (nextMembers.isNotEmpty()) putObject("nextMember").apply { nextMembers.forEach { (region, next) -> put(region, next) } }
        if (controls.isNotEmpty()) putObject("control").apply {
            controls.toSortedMap().forEach { (id, endpoint) -> putObject(id.toString()).put("site", endpoint.site).put("url", endpoint.url) }
        }
        putObject("simulatedRttMs").apply {
            rtt.forEach { (pair, ms) -> put(regions.filter { it in pair }.joinToString("/"), ms) }
        }
        putObject("containers").apply {
            containers.forEach { (name, spec) ->
                putObject(name).put("partitionKey", spec.partitionKey).apply {
                    if (spec.indexes.isNotEmpty()) putArray("indexes").apply { spec.indexes.forEach(::add) }
                }
            }
        }
        putArray("partitions").apply {
            partitions.forEachIndexed { partition, groups ->
                addObject().apply {
                    put("writeRegion", writeRegions[partition])
                    put("epoch", epochs[partition])
                    for (region in regions) {
                        val spec = groups.getValue(region)
                        putObject(region).put("group", spec.id.toString()).putObject("members").apply {
                            spec.addresses.toSortedMap().forEach { (member, address) -> put(member.toString(), address) }
                        }
                    }
                }
            }
        }
    }

    companion object {
        fun load(path: Path): Topology = parse(json.readTree(path.toFile()))

        fun parse(root: JsonNode): Topology {
            val regions = root.path("regions").map { it.textValue() ?: error("Region names must be strings") }
            // The account's write region is the default; a partition may name its own.
            val writeRegion = root.path("writeRegion").asText(regions.firstOrNull() ?: "")
            val writeRegions = root.path("partitions").map { it.path("writeRegion").asText(writeRegion) }
            val epochs = root.path("partitions").map { it.path("epoch").asLong(0) }
            val partitions = root.path("partitions").map { partition ->
                regions.associateWith { region ->
                    val spec = partition.path(region)
                    val members = spec.path("members")
                    require(members.isObject) { "Members look like {\"1\": \"10.0.0.1:7100\", \"2\": \"10.0.0.2:7100\"}" }
                    GroupSpec(UUID.fromString(spec.string("group")), members.fields().asSequence().associate { (member, address) ->
                        requireNotNull(member.toIntOrNull()) { "Member numbers are integers" } to
                            (address.textValue() ?: error("Member addresses are strings such as \"10.0.0.1:7100\""))
                    })
                }
            }
            val containers = root.path("containers").fields().asSequence().associate { (name, spec) ->
                val path = spec.string("partitionKey")
                require(path.startsWith("/") && path.length > 1) { "Partition key path must look like /field" }
                checkName(name, "container")
                val indexes = spec.path("indexes").map { index ->
                    index.textValue()?.takeIf { it.startsWith("/") && it.length > 1 && '\u0000' !in it }
                        ?: error("Index paths look like /field")
                }
                require(indexes.distinct().size == indexes.size) { "Index paths must be distinct" }
                name to ContainerSpec(path, indexes)
            }
            val rtt = root.path("simulatedRttMs").fields().asSequence().associate { (pair, value) ->
                val ends = pair.split("/")
                require(ends.size == 2 && ends.all { it in regions }) { "RTT keys look like tokyo/osaka" }
                require(value.canConvertToLong() && value.longValue() >= 0) { "RTT must be a non-negative integer" }
                ends.toSet() to value.longValue()
            }
            val bounded = root.path("boundedStaleness")
            return Topology(
                writeRegions = writeRegions,
                epochs = epochs,
                regions = regions,
                partitions = partitions,
                containers = containers,
                consistency = root.path("consistency").asText("session"),
                boundedVersions = bounded.path("versions").asLong(100),
                boundedSeconds = bounded.path("seconds").asDouble(5.0),
                throttleTimeoutMs = root.path("throttleTimeoutMs").asLong(10_000),
                strongTimeoutMs = root.path("strongTimeoutMs").asLong(10_000),
                replicationPollMs = root.path("replicationPollMs").asLong(10),
                feedRetention = root.path("feedRetention").asLong(1_000),
                snapshotEntries = root.path("snapshotEntries").asLong(10_000),
                automaticFailoverMs = root.path("automaticFailover").get("afterMs")?.longValue(),
                rtt = rtt,
                version = root.path("version").asLong(0),
                nextMembers = root.path("nextMember").fields().asSequence().associate { (region, next) ->
                    require(next.canConvertToInt()) { "nextMember maps a region to a member number" }
                    region to next.intValue()
                },
                controls = root.path("control").fields().asSequence().associate { (id, endpoint) ->
                    requireNotNull(id.toIntOrNull()) { "Control plane replicas are numbered" } to
                        ControlEndpoint(endpoint.string("site"), endpoint.string("url"))
                },
            )
        }
    }
}

/** Where a process finds the account's topology as it is now. */
internal interface TopologySource {
    fun current(): Topology

    /** The topology now, without waiting for the next periodic check. */
    fun refresh(): Topology = current()

    /** The topology once its version exceeds [after], or after [waitMs] as it is then. */
    fun await(after: Long, waitMs: Long): Topology {
        val deadline = System.nanoTime() + java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(waitMs)
        var topology = current()
        while (topology.version <= after && System.nanoTime() < deadline) {
            Thread.sleep(50)
            topology = current()
        }
        return topology
    }

    companion object {
        /** A topology that never changes, for tests and tools. */
        fun of(topology: Topology) = object : TopologySource {
            override fun current() = topology
        }

        /**
         * The topology at [location]: control plane URLs (`http://host:port/`, several separated by commas),
         * followed through their API, or a `topology.json` on this machine. [cache] keeps the last topology from a
         * URL, for a start without the control plane. [home] is the caller's site, for injected partitions.
         */
        fun open(location: String, cache: Path? = null, home: String? = null): TopologySource =
            if (isUrl(location)) {
                RemoteTopology(location.split(',').map(String::trim).filter(String::isNotEmpty),
                    System.getenv(TOKEN_ENV)?.trim()?.takeIf(String::isNotEmpty), cache, home)
            } else {
                TopologyFile(Path.of(location))
            }

        fun isUrl(location: String) = location.startsWith("http://") || location.startsWith("https://")
    }
}

/** The environment variable that holds the token of a control plane's HTTP API. */
internal const val TOKEN_ENV = "KOTOY_TOKEN"

/**
 * The account's current topology, read again whenever `topology.json` changes (checked at most every
 * 100 ms). It stands in for the account metadata a Cosmos DB SDK refreshes: drivers learn a new write
 * region or member from it. Only the control plane writes it, as its Raft group applies each version.
 */
internal class TopologyFile(private val path: Path) : TopologySource {
    @Volatile private var cached: Topology = Topology.load(path)
    private var stamp: Pair<FileTime, Long> = stamp()
    private var checkedAt = System.nanoTime()

    private fun stamp() = Files.getLastModifiedTime(path) to Files.size(path)

    @Synchronized
    override fun current(): Topology {
        val now = System.nanoTime()
        if (now - checkedAt < 100_000_000) return cached
        return refresh()
    }

    /** Reads the file now if it changed, without waiting for the next check. */
    @Synchronized
    override fun refresh(): Topology {
        checkedAt = System.nanoTime()
        try {
            val latest = stamp()
            if (latest != stamp) {
                cached = Topology.load(path)
                stamp = latest
            }
        } catch (_: Exception) {
            // A reader keeps the last good topology while the file is replaced.
        }
        return cached
    }
}
