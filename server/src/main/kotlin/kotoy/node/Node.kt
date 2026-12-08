package kotoy.node

import com.fasterxml.jackson.databind.JsonNode
import kotoy.partition.GroupClient
import kotoy.partition.PartitionStateMachine
import kotoy.partition.startMember
import kotoy.topology.Topology
import kotoy.topology.Wan
import kotoy.topology.json
import org.apache.ratis.protocol.RaftGroupId
import org.apache.ratis.server.RaftServer
import java.io.IOException
import java.nio.file.Path
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong

/**
 * Pulls the write region's change feed into one partition of another region, and acknowledges to the
 * write region how far this region got.
 *
 * Every member runs one, but only the current leader of the local group pulls, so a new leader takes over
 * after a failure. The partition applies an LSN once and rejects gaps, so overlapping pulls are harmless.
 * Acknowledgements are sent in the background, one at a time, and the write region keeps the highest.
 *
 * Both requests to the write region wait there for news (long poll): the feed request for new entries,
 * and a second, independent one for a higher global LSN. Keeping them apart means a feed request is
 * almost always parked in the write region when the next write commits.
 */
internal class Replicator(
    private val topology: Topology,
    private val partition: Int,
    private val region: String,
    member: Int,
    private val server: RaftServer,
) : AutoCloseable {
    private val groupId = RaftGroupId.valueOf(topology.group(partition, region).id)
    /** The region that commits this partition's writes, whose change feed this replicator replays. */
    private val writeRegion = topology.writeRegion(partition)
    private val source = GroupClient(topology.group(partition, writeRegion).group(), 1)
    private val writer = GroupClient(topology.group(partition, writeRegion).group(), 1)
    private val globalSource = GroupClient(topology.group(partition, writeRegion).group(), 1)
    private val local = GroupClient(topology.group(partition, region).group(member), member)
    private val wan = Wan(topology, region)
    @Volatile private var sourceMember = 1
    @Volatile private var acked = 0L
    private val wanted = AtomicLong(0)
    private val acking = AtomicBoolean(false)

    @Volatile private var running = true
    private val threads = listOf(
        Thread.ofPlatform().daemon().name("replicator-p$partition-$region-n$member").start { loop(::step) },
        Thread.ofPlatform().daemon().name("global-p$partition-$region-n$member").start { loop(::learnGlobal) },
    )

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

    private fun localStatus(): Pair<Long, Long>? {
        val division = server.getDivision(groupId)
        if (!division.info.isLeader) return null
        return (division.stateMachine as PartitionStateMachine).documentStatus()
    }

    /** Waits in the write region for a global LSN above ours, then records it in this region. */
    private fun learnGlobal(): Boolean {
        val (lsn, global) = localStatus() ?: return false
        // The write region's global never exceeds what this region acknowledged, which is at most lsn.
        if (global >= lsn) return false
        val request = json.createObjectNode().put("op", "doc_status").put("min_global", global + 1).put("wait_ms", 1000)
        val reply = wan.call(writeRegion) { globalSource.readMember(request, sourceMember) }
        val latest = reply.path("global").asLong()
        if (latest <= global) return false
        local.submit(json.createObjectNode().put("op", "doc_replicate").put("first", lsn + 1).put("global", latest)
            .also { it.putArray("entries") })
        return true
    }

    private fun pause(ms: Long) {
        try { Thread.sleep(ms) } catch (_: InterruptedException) { running = false }
    }

    /** Returns true when it applied entries, so the next pull starts immediately. */
    private fun step(): Boolean {
        val (lsn, global) = localStatus() ?: return false
        acknowledge(lsn)
        val feed = fetch(lsn)
        val entries = feed.path("entries").toList()
        val sourceGlobal = feed.path("global").asLong()
        if (entries.isEmpty() && sourceGlobal <= global) return false
        val command = json.createObjectNode().put("op", "doc_replicate")
            .put("first", entries.firstOrNull()?.path("lsn")?.asLong() ?: (lsn + 1)).put("global", sourceGlobal)
        val array = command.putArray("entries")
        var bytes = 0
        for (entry in entries) {
            val size = json.writeValueAsBytes(entry).size
            if (array.size() > 0 && bytes + size > 256 * 1024) break
            array.addObject().put("ts", entry.path("ts").asLong()).set<JsonNode>("writes", entry.path("writes"))
            bytes += size
        }
        acknowledge(local.submit(command).path("lsn").asLong())
        return array.size() > 0
    }

    /**
     * Tells the write region the LSN this region has committed. One sender runs at a time; it keeps sending
     * until it has reported the highest LSN asked for, so a report requested meanwhile is not left waiting.
     */
    private fun acknowledge(lsn: Long) {
        if (wanted.accumulateAndGet(lsn, ::maxOf) <= acked || !acking.compareAndSet(false, true)) return
        Thread.ofVirtual().start {
            var failed = false
            try {
                while (running && wanted.get() > acked) {
                    val target = wanted.get()
                    val command = json.createObjectNode().put("op", "doc_ack").put("region", region).put("lsn", target)
                    command.putArray("regions").apply { topology.replicaRegions(partition).forEach(::add) }
                    if (wan.call(writeRegion) { writer.submit(command) }.path("status").asText() != "ok") {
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
            if (!failed && wanted.get() > acked) acknowledge(wanted.get())
        }
    }

    /**
     * Reads the feed from any write-region replica; each replica holds a committed prefix of it.
     * The request waits there up to a second for new entries, so new writes travel as soon as they commit.
     */
    private fun fetch(after: Long): JsonNode {
        val request = json.createObjectNode().put("op", "doc_feed").put("after", after).put("limit", 64)
            .put("wait_ms", 1000)
        var failure: IOException? = null
        repeat(topology.members) {
            try {
                return wan.call(writeRegion) { source.readMember(request, sourceMember) }
            } catch (e: IOException) {
                failure = e
                sourceMember = sourceMember % topology.members + 1
            }
        }
        throw checkNotNull(failure)
    }

    override fun close() {
        running = false
        threads.forEach(Thread::interrupt)
        threads.forEach { it.join(5_000) }
        source.close()
        writer.close()
        globalSource.close()
        local.close()
    }
}

/** Starts this region member of every partition, plus a replicator for each partition written in another region. */
fun runNode(topologyPath: Path, directory: Path, region: String, member: Int) {
    val topology = Topology.load(topologyPath)
    require(region in topology.regions) { "Unknown region $region" }
    require(member in 1..topology.members) { "Member must be between 1 and ${topology.members}" }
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
            servers += startMember(directory.resolve("p$partition"), spec.id, member, spec.ports)
        }
        // This region replays the partitions that another region writes.
        for (partition in topology.partitions.indices) {
            if (region != topology.writeRegion(partition)) {
                replicators += Replicator(topology, partition, region, member, servers[partition])
            }
        }
        println(json.writeValueAsString(mapOf("ready" to true, "region" to region, "member" to member)))
        stopped.await()
    } finally {
        try {
            replicators.forEach(Replicator::close)
            servers.asReversed().forEach(RaftServer::close)
        } finally {
            closed.countDown()
        }
    }
}
