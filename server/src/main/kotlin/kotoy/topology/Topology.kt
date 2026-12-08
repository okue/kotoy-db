package kotoy.topology

import com.fasterxml.jackson.databind.JsonNode
import java.nio.file.Path
import java.security.MessageDigest
import org.apache.ratis.protocol.RaftGroup
import org.apache.ratis.protocol.RaftGroupId
import org.apache.ratis.protocol.RaftPeer
import java.util.UUID

/** Consistency levels from weakest to strongest. A request may only weaken the account default. */
internal val LEVELS = listOf("eventual", "prefix", "session", "bounded", "strong")

internal fun strength(level: String): Int = LEVELS.indexOf(level).also {
    require(it >= 0) { "Unknown consistency level $level. Expected one of $LEVELS" }
}

/**
 * A group on loopback ports, one port per member: three members (n1, n2, n3) tolerate one failure;
 * a single member (n1) is the standalone shape, where the group commits on its own.
 */
internal fun localGroup(groupId: UUID, member: Int, ports: List<Int>): RaftGroup {
    require(ports.size in setOf(1, 3) && ports.distinct().size == ports.size && ports.all { it in 1..65535 }) {
        "Expected one or three distinct loopback ports"
    }
    require(member in 1..ports.size) { "Member must be between 1 and ${ports.size}" }
    val peers = ports.mapIndexed { index, port ->
        RaftPeer.newBuilder().setId("n${index + 1}").setAddress("127.0.0.1:$port").build()
    }
    return RaftGroup.valueOf(RaftGroupId.valueOf(groupId), peers)
}

/** The loopback members of one Raft group: three, or one in a standalone account. */
internal data class GroupSpec(val id: UUID, val ports: List<Int>) {
    fun group(member: Int = 1) = localGroup(id, member, ports)
}

/**
 * An account as `topology.json` describes it: every physical partition has one Raft group per region.
 * Each partition has one write region, which assigns its LSNs; the other regions replay its change feed.
 * Partitions may have different write regions, so that each region commits the writes of its own partitions.
 */
internal class Topology(
    /** The write region of each physical partition. */
    val writeRegions: List<String>,
    val regions: List<String>,
    val partitions: List<Map<String, GroupSpec>>,
    /** Container name to the JSON Pointer of its partition key, such as /customerId. */
    val containers: Map<String, String>,
    val consistency: String,
    val boundedVersions: Long,
    val boundedSeconds: Double,
    /** How long a bounded-staleness write keeps retrying while the write region refuses it. */
    val throttleTimeoutMs: Long,
    /** How long a strong write or read waits for every region to acknowledge an LSN. */
    val strongTimeoutMs: Long,
    val replicationPollMs: Long,
    private val rtt: Map<Set<String>, Long>,
) {
    /** Members per Raft group, the same for every group: 3, or 1 in a standalone account. */
    val members: Int = partitions.firstOrNull()?.values?.firstOrNull()?.ports?.size ?: 0

    init {
        require(regions.isNotEmpty() && regions.distinct().size == regions.size) { "Expected distinct regions" }
        require(partitions.isNotEmpty()) { "Expected at least one partition" }
        require(writeRegions.size == partitions.size && writeRegions.all { it in regions }) {
            "Every partition's write region must be one of the regions"
        }
        require(partitions.all { it.keys == regions.toSet() }) { "Every partition needs a group in every region" }
        val groups = partitions.flatMap { it.values }
        require(groups.map { it.id }.distinct().size == groups.size) { "Raft group IDs must be distinct" }
        require(members in setOf(1, 3) && groups.all { it.ports.size == members }) {
            "Every Raft group needs the same number of members: 1 or 3"
        }
        require(groups.flatMap { it.ports }.distinct().size == groups.size * members) { "Ports must be distinct" }
        require(containers.isNotEmpty()) { "Expected at least one container" }
        strength(consistency)
        require(boundedVersions >= 1 && boundedSeconds > 0) { "Bounded staleness needs positive bounds" }
    }

    fun group(partition: Int, region: String): GroupSpec = partitions[partition].getValue(region)

    fun writeRegion(partition: Int): String = writeRegions[partition]

    /** The regions that replay [partition]'s change feed: every region but its write region. */
    fun replicaRegions(partition: Int): List<String> = regions.filter { it != writeRegions[partition] }

    fun rttMs(from: String, to: String): Long = if (from == to) 0 else rtt[setOf(from, to)] ?: 0

    fun partitionKeyPath(container: String): String =
        requireNotNull(containers[container]) { "Unknown container $container" }

    /** Hashes the logical partition onto equal ranges of a 32-bit space, one range per physical partition. */
    fun partitionOf(container: String, partitionKey: String): Int {
        val digest = MessageDigest.getInstance("SHA-256").digest("$container\u0000$partitionKey".encodeToByteArray())
        val hash = digest.take(4).fold(0L) { acc, byte -> (acc shl 8) or (byte.toLong() and 0xff) }
        return ((hash * partitions.size) ushr 32).toInt()
    }

    companion object {
        fun load(path: Path): Topology = parse(json.readTree(path.toFile()))

        fun parse(root: JsonNode): Topology {
            val regions = root.path("regions").map { it.textValue() ?: error("Region names must be strings") }
            // The account's write region is the default; a partition may name its own.
            val writeRegion = root.path("writeRegion").asText(regions.firstOrNull() ?: "")
            val writeRegions = root.path("partitions").map { it.path("writeRegion").asText(writeRegion) }
            val partitions = root.path("partitions").map { partition ->
                regions.associateWith { region ->
                    val spec = partition.path(region)
                    GroupSpec(UUID.fromString(spec.string("group")), spec.path("ports").map { it.intValue() })
                }
            }
            val containers = root.path("containers").fields().asSequence().associate { (name, spec) ->
                val path = spec.string("partitionKey")
                require(path.startsWith("/") && path.length > 1) { "Partition key path must look like /field" }
                checkName(name, "container")
                name to path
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
                regions = regions,
                partitions = partitions,
                containers = containers,
                consistency = root.path("consistency").asText("session"),
                boundedVersions = bounded.path("versions").asLong(100),
                boundedSeconds = bounded.path("seconds").asDouble(5.0),
                throttleTimeoutMs = root.path("throttleTimeoutMs").asLong(10_000),
                strongTimeoutMs = root.path("strongTimeoutMs").asLong(10_000),
                replicationPollMs = root.path("replicationPollMs").asLong(10),
                rtt = rtt,
            )
        }
    }
}
