package kotoy.node

import com.fasterxml.jackson.databind.JsonNode
import kotoy.partition.GroupClient
import kotoy.partition.PartitionOptions
import kotoy.partition.PartitionState
import kotoy.partition.PartitionStateMachine
import kotoy.partition.startMember
import kotoy.topology.Faults
import kotoy.topology.GroupSpec
import kotoy.topology.TOKEN_ENV
import kotoy.topology.TopologySource
import kotoy.topology.Wan
import kotoy.topology.controlUrl
import kotoy.topology.json
import org.apache.ratis.protocol.RaftGroupId
import org.apache.ratis.server.RaftServer
import java.io.IOException
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.file.Path
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong

/**
 * Asks the control plane for write leases over its HTTP API (`POST /api/lease`), trying its replicas as the
 * topology lists them, the one that answered last first. Only the leader grants; another replica names it.
 * [home] is the member's region, for injected network partitions.
 */
internal class LeaseClient(private val topologies: TopologySource, private val home: String) {
    private val http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(1)).build()
    private val token = System.getenv(TOKEN_ENV)?.trim()?.takeIf(String::isNotEmpty)
    @Volatile private var preferred: String? = null

    /** The lease length in milliseconds when granted; null when refused or when no replica answered. */
    fun request(partition: Int, region: String, epoch: Long, timeoutMs: Long): Long? {
        val replicas = topologies.current().controls.values.sortedBy { if (controlUrl(it.url) == preferred) 0 else 1 }
        val body = json.writeValueAsBytes(mapOf("partition" to partition, "region" to region, "epoch" to epoch))
        for (replica in replicas) {
            if (Faults.cut(home, replica.site)) continue
            val url = controlUrl(replica.url)
            try {
                val request = HttpRequest.newBuilder(URI.create(url + "api/lease")).timeout(Duration.ofMillis(timeoutMs))
                    .header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofByteArray(body))
                    .apply { token?.let { header("Authorization", "Bearer $it") } }.build()
                val response = http.send(request, HttpResponse.BodyHandlers.ofByteArray())
                val reply = json.readTree(response.body())
                if (response.statusCode() == 200) {
                    preferred = url
                    return if (reply.path("granted").asBoolean()) reply.path("ms").asLong() else null
                }
                reply.path("leader").textValue()?.let { preferred = controlUrl(it) }
            } catch (e: InterruptedException) {
                throw e
            } catch (_: Exception) {
                // Try the next replica.
            }
        }
        return null
    }
}

/**
 * Pulls the write region's change feed into one partition of this region, and acknowledges to the
 * write region how far this region got.
 *
 * Every member runs one for every partition, but only the leader of the local group pulls, and only while
 * the group is not the write region itself, so a new leader takes over after a failure and a demoted write
 * region starts replaying after a failover. It follows the write region of the group's own epoch (in epoch 0,
 * the one the topology names), and pulls only while that region is still in the same epoch, so it never
 * mixes two histories. The partition applies an LSN once and rejects gaps, so overlapping pulls are harmless.
 * Acknowledgements are sent in the background, one at a time, and the write region keeps the highest.
 *
 * Both requests to the write region wait there for news (long poll): the feed request for new entries,
 * and a second, independent one for a higher global LSN. Keeping them apart means a feed request is
 * almost always parked in the write region when the next write commits.
 *
 * In the write region it keeps the write lease instead, when the account fails over by itself: while the
 * member leads, it asks the control plane again once half of the lease is left.
 */
internal class Replicator(
    private val topologies: TopologySource,
    private val partition: Int,
    private val region: String,
    private val member: Int,
    private val server: RaftServer,
    private val leases: LeaseClient,
) : AutoCloseable {
    private val topology get() = topologies.current()
    private val groupId = RaftGroupId.valueOf(topology.group(partition, region).id)
    private val wan = Wan(topology, region)
    @Volatile private var sourceMember = 0
    @Volatile private var acked = 0L
    /** The epoch the last acknowledgement belonged to; a new epoch reports again from scratch. */
    @Volatile private var ackedEpoch = -1L
    private val wanted = AtomicLong(0)
    private val acking = AtomicBoolean(false)

    /** Clients by purpose and region, rebuilt when the region's members change. */
    private val clients = HashMap<Pair<String, String>, Pair<GroupSpec, GroupClient>>()

    @Synchronized
    private fun client(purpose: String, target: String, leader: Int? = null): GroupClient {
        val spec = topology.group(partition, target)
        clients[purpose to target]?.let { (known, client) -> if (known == spec) return client else client.close() }
        val first = leader?.takeIf { it in spec.addresses } ?: spec.members.first()
        return GroupClient(spec.group(), first, route = region to target).also { clients[purpose to target] = spec to it }
    }

    @Volatile private var running = true
    private val threads = listOf(
        Thread.ofPlatform().daemon().name("replicator-p$partition-$region-n$member").start { loop(::step) },
        Thread.ofPlatform().daemon().name("global-p$partition-$region-n$member").start { loop(::learnGlobal) },
        Thread.ofPlatform().daemon().name("lease-p$partition-$region-n$member").start {
            while (running) {
                try {
                    renewLease()
                } catch (e: Exception) {
                    if (e is InterruptedException) return@start
                }
                pause(100)
            }
        },
    )

    /** Keeps the write lease while this member leads the partition's write region. */
    private fun renewLease() {
        val lease = topology.leaseMs ?: return
        val division = server.getDivision(groupId)
        if (!division.info.isLeader) return
        val machine = division.stateMachine as PartitionStateMachine
        val state = machine.partitionState()
        if (state.mode == "replica") return
        val current = topology
        // In epoch 0 the write region is the one topology.json started with; later epochs name it themselves.
        val writer = state.writer ?: current.writeRegion(partition).takeIf { current.epoch(partition) == 0L } ?: return
        if (writer != region || machine.leaseLeft(state.epoch) > TimeUnit.MILLISECONDS.toNanos(lease / 2)) return
        val asked = System.nanoTime()
        val granted = leases.request(partition, region, state.epoch, timeoutMs = lease) ?: return
        machine.extendLease(state.epoch, asked + TimeUnit.MILLISECONDS.toNanos(granted))
    }

    private fun loop(step: () -> Boolean) {
        while (running) {
            val busy = try {
                step()
            } catch (e: Exception) {
                if (e is InterruptedException) return
                pause(200)
                false
            }
            if (!busy) pause(topology.replicationPollMs)
        }
    }

    /** Where this region replays from: its epoch, and that epoch's write region. Null while it has nothing to pull. */
    private class Source(val state: PartitionState, val writer: String)

    private fun source(): Source? {
        val division = server.getDivision(groupId)
        if (!division.info.isLeader) return null
        val state = (division.stateMachine as PartitionStateMachine).partitionState()
        if (state.mode == "writer") return null
        val current = topology
        // In epoch 0 the write region is the one topology.json started with; later epochs name it themselves.
        val writer = state.writer ?: current.writeRegion(partition).takeIf { current.epoch(partition) == 0L } ?: return null
        return if (writer == region) null else Source(state, writer)
    }

    /** Waits in the write region for a global LSN above ours, then records it in this region. */
    private fun learnGlobal(): Boolean {
        val source = source() ?: return false
        val (lsn, global) = source.state
        // The write region's global never exceeds what this region acknowledged, which is at most lsn.
        if (global >= lsn) return false
        val request = json.createObjectNode().put("op", "doc_status").put("min_global", global + 1).put("wait_ms", 1000)
        val reply = readSource(source.writer, "global", request)
        if (reply.path("epoch").path("epoch").asLong() != source.state.epoch) return false
        val latest = reply.path("global").asLong()
        if (latest <= global) return false
        client("local", region, member).submit(json.createObjectNode().put("op", "doc_replicate").put("first", lsn + 1)
            .put("global", latest).put("epoch", source.state.epoch).also { it.putArray("entries") })
        return true
    }
    private fun pause(ms: Long) {
        try { Thread.sleep(ms) } catch (_: InterruptedException) { running = false }
    }

    /** Returns true when it applied entries, so the next pull starts immediately. */
    private fun step(): Boolean {
        val source = source() ?: return false
        val state = source.state
        acknowledge(source, state.lsn)
        val feed = readSource(source.writer, "feed", json.createObjectNode().put("op", "doc_feed").put("after", state.lsn)
            .put("limit", 64).put("wait_ms", 1000))
        // Entries from a region that has moved to another epoch may belong to a history this one never had.
        if (feed.path("epoch").asLong() != state.epoch || feed.path("mode").asText() == "replica") return false
        val entries = feed.path("entries").toList()
        val sourceGlobal = feed.path("global").asLong()
        if (entries.isEmpty() && sourceGlobal <= state.global) return false
        val command = json.createObjectNode().put("op", "doc_replicate").put("epoch", state.epoch)
            .put("first", entries.firstOrNull()?.path("lsn")?.asLong() ?: (state.lsn + 1)).put("global", sourceGlobal)
        val array = command.putArray("entries")
        var bytes = 0
        for (entry in entries) {
            val size = json.writeValueAsBytes(entry).size
            if (array.size() > 0 && bytes + size > 256 * 1024) break
            array.addObject().put("ts", entry.path("ts").asLong()).put("epoch", entry.path("epoch").asLong())
                .put("id", entry.path("id").textValue()).put("result", entry.path("result").textValue())
                .set<JsonNode>("writes", entry.path("writes"))
            bytes += size
        }
        acknowledge(source, client("local", region, member).submit(command).path("lsn").asLong())
        return array.size() > 0
    }

    /**
     * Tells the write region the LSN this region has committed. One sender runs at a time; it keeps sending
     * until it has reported the highest LSN asked for, so a report requested meanwhile is not left waiting.
     */
    private fun acknowledge(source: Source, lsn: Long) {
        if (ackedEpoch != source.state.epoch) {
            ackedEpoch = source.state.epoch
            acked = 0
            wanted.set(0)
        }
        if (wanted.accumulateAndGet(lsn, ::maxOf) <= acked || !acking.compareAndSet(false, true)) return
        Thread.ofVirtual().start {
            var failed = false
            try {
                while (running && wanted.get() > acked && ackedEpoch == source.state.epoch) {
                    val target = wanted.get()
                    val command = json.createObjectNode().put("op", "doc_ack").put("region", region).put("lsn", target)
                        .put("epoch", source.state.epoch)
                    command.putArray("regions").apply { topology.regions.filter { it != source.writer }.forEach(::add) }
                    if (wan.call(source.writer) { client("ack", source.writer).submit(command) }.path("status").asText() != "ok") {
                        failed = true
                        break
                    }
                    acked = maxOf(acked, target)
                }
            } catch (_: Exception) {
                failed = true // The next step reports again.
            } finally {
                acking.set(false)
            }
            // A report asked for just before the flag was cleared would otherwise wait for the next step.
            if (!failed && wanted.get() > acked) acknowledge(source, wanted.get())
        }
    }

    /**
     * Reads from any member of the write region; each holds a committed prefix of the feed. A feed request
     * waits there up to a second for new entries, so new writes travel as soon as they commit.
     */
    private fun readSource(writer: String, purpose: String, request: JsonNode): JsonNode {
        val members = topology.members(writer)
        var failure: IOException? = null
        repeat(members.size) {
            val candidate = members[Math.floorMod(sourceMember, members.size)]
            try {
                return wan.call(writer) { client(purpose, writer).readMember(request, candidate) }
            } catch (e: IOException) {
                failure = e
                sourceMember++
            }
        }
        throw checkNotNull(failure)
    }

    override fun close() {
        running = false
        threads.forEach(Thread::interrupt)
        threads.forEach { it.join(5_000) }
        synchronized(this) {
            clients.values.forEach { it.second.close() }
            clients.clear()
        }
    }
}

/**
 * Starts this region member of every partition, plus a replicator for each, which pulls whenever another region
 * writes it. [location] is a `topology.json` or a control plane's URL; from a URL, the last topology is kept in
 * `DIRECTORY/topology.json`, so the member can start again while the control plane is down. It stops once the
 * control plane has removed it from the topology, and leaves its data in place.
 */
fun runNode(location: String, directory: Path, region: String, member: Int, bind: String? = null) {
    val remote = location.startsWith("http://") || location.startsWith("https://")
    val topologies = TopologySource.open(location, cache = if (remote) directory.resolve("topology.json") else null, home = region)
    val topology = topologies.current()
    require(region in topology.regions) { "Unknown region $region" }
    require(member in topology.members(region)) { "Region $region has no member $member: ${topology.members(region)}" }
    val options = PartitionOptions(topology.indexes, topology.feedRetention, topology.snapshotEntries, leases = topology.leaseMs != null)
    val leases = LeaseClient(topologies, region)
    val servers = mutableListOf<RaftServer>()
    val replicators = mutableListOf<Replicator>()
    val stopped = CountDownLatch(1)
    val closed = CountDownLatch(1)
    Runtime.getRuntime().addShutdownHook(Thread { stopped.countDown(); closed.await() })
    // Under `kotoy start`, a member ends with its launcher, even when the launcher is killed.
    System.getenv("KOTOY_LAUNCHER_PID")?.toLongOrNull()?.let { pid ->
        ProcessHandle.of(pid).ifPresentOrElse({ it.onExit().thenRun(stopped::countDown) }, stopped::countDown)
    }
    try {
        for (partition in topology.partitions.indices) {
            val spec = topology.group(partition, region)
            servers += startMember(directory.resolve("p$partition"), spec.id, member, spec.addresses, options, bind = bind)
        }
        for (partition in topology.partitions.indices) {
            replicators += Replicator(topologies, partition, region, member, servers[partition], leases)
        }
        println(json.writeValueAsString(mapOf("ready" to true, "region" to region, "member" to member,
            "host" to topology.host(region, member))))
        System.out.flush()
        // The control plane removes a member from the topology once Raft has taken it out of every group.
        while (!stopped.await(1, TimeUnit.SECONDS)) {
            if (member !in topologies.current().members(region)) {
                println(json.writeValueAsString(mapOf("removed" to true, "region" to region, "member" to member)))
                break
            }
        }
    } finally {
        try {
            replicators.forEach(Replicator::close)
            servers.asReversed().forEach(RaftServer::close)
        } finally {
            closed.countDown()
        }
    }
}
