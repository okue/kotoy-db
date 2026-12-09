package kotoy.launch

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode
import kotoy.topology.ControlEndpoint
import kotoy.topology.FAULTS_ENV
import kotoy.topology.Faults
import kotoy.topology.Topology
import kotoy.topology.TopologySource
import kotoy.topology.json
import kotoy.topology.splitAddress
import kotoy.topology.string
import org.apache.ratis.client.RaftClient
import org.apache.ratis.conf.Parameters
import org.apache.ratis.conf.RaftProperties
import org.apache.ratis.grpc.GrpcConfigKeys
import org.apache.ratis.grpc.server.GrpcServices
import org.apache.ratis.proto.RaftProtos
import org.apache.ratis.protocol.ClientId
import org.apache.ratis.protocol.Message
import org.apache.ratis.protocol.RaftClientRequest
import org.apache.ratis.protocol.RaftGroup
import org.apache.ratis.protocol.RaftGroupId
import org.apache.ratis.protocol.RaftPeer
import org.apache.ratis.protocol.RaftPeerId
import org.apache.ratis.retry.RetryPolicies
import org.apache.ratis.server.RaftServer
import org.apache.ratis.server.RaftServerConfigKeys
import org.apache.ratis.server.storage.RaftStorage
import org.apache.ratis.statemachine.TransactionContext
import org.apache.ratis.statemachine.impl.BaseStateMachine
import org.apache.ratis.thirdparty.io.grpc.ForwardingServerCallListener
import org.apache.ratis.thirdparty.io.grpc.Metadata
import org.apache.ratis.thirdparty.io.grpc.ServerCall
import org.apache.ratis.thirdparty.io.grpc.ServerCallHandler
import org.apache.ratis.thirdparty.io.grpc.ServerInterceptor
import org.apache.ratis.thirdparty.io.grpc.Status
import org.apache.ratis.thirdparty.io.grpc.netty.NettyServerBuilder
import org.apache.ratis.util.TimeDuration
import java.io.IOException
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption.ATOMIC_MOVE
import java.nio.file.StandardCopyOption.REPLACE_EXISTING
import java.util.EnumSet
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicLong

internal fun controlPeerId(id: Int): RaftPeerId = RaftPeerId.valueOf("c$id")

/** The shortest election timeout of the control plane's Raft group; the longest is twice as long. */
internal const val ELECTION_MIN_MS = 1000L

/**
 * The leader grants a lease only if a majority answered it this recently. Followers answer heartbeats every
 * half [ELECTION_MIN_MS], so a leader in touch with them stays under it.
 */
internal const val LEASE_CONTACT_MS = ELECTION_MIN_MS * 3 / 4

/**
 * One replica of the control plane: its number ([id]), the [site] it runs in, and the Raft addresses of every
 * replica ([peers]). Every replica is given the same peers, so they all derive the same Raft [group] ID from them.
 * It is kept in `DIRECTORY/control.json`.
 */
internal data class ControlConfig(val group: UUID, val id: Int, val site: String, val peers: Map<Int, String>) {
    init {
        require(id in peers) { "Replica $id is not one of the control plane peers ${peers.keys.sorted()}" }
        require(peers.keys.all { it >= 1 } && peers.values.distinct().size == peers.size) { "Expected distinct peer addresses" }
        peers.values.forEach(::splitAddress)
        require(site.isNotBlank() && site.none(Char::isWhitespace)) { "A site is a name such as tokyo" }
    }

    fun raftGroup(): RaftGroup = RaftGroup.valueOf(RaftGroupId.valueOf(group),
        peers.toSortedMap().map { (id, address) -> RaftPeer.newBuilder().setId(controlPeerId(id)).setAddress(address).build() })

    fun toJson(): ObjectNode = json.createObjectNode().put("group", group.toString()).put("id", id).put("site", site).apply {
        putObject("peers").apply { peers.toSortedMap().forEach { (id, address) -> put(id.toString(), address) } }
    }

    companion object {
        /** The group ID every replica derives from the same peers. */
        fun of(id: Int, site: String, peers: Map<Int, String>) = ControlConfig(
            UUID.nameUUIDFromBytes(("kotoy-control\n" + peers.toSortedMap().entries.joinToString("\n")).toByteArray()), id, site, peers)

        fun load(path: Path): ControlConfig {
            val root = json.readTree(path.toFile())
            return ControlConfig(UUID.fromString(root.string("group")), root.path("id").asInt(), root.string("site"),
                root.path("peers").fields().asSequence().associate { (id, address) -> id.toInt() to address.asText() })
        }
    }
}

/** A request that only the control plane's leader may serve; [leader] is the leader's URL when known. */
internal class NotLeader(val leader: String?) :
    IllegalStateException("This control plane replica is not the leader" + (leader?.let { "; the leader is $it" } ?: ""))

/**
 * What the control plane's Raft group replicates: the account's topology, the replicas' URLs and sites, and
 * the recent events. Every change is a command in the log:
 *
 * - `init`: the first topology; ignored once there is one.
 * - `update`: a new topology, applied only if the current version is still `expect` (compare and set), so a
 *   decision made from an outdated view, such as by a leader that has just lost its majority, changes nothing.
 * - `register`: a replica's site and URL.
 * - `event`: one entry of the event list the console shows.
 *
 * A linearizable read (`lease`) answers whether a region still writes a partition in a given epoch. Each
 * replica writes every new topology to [file], where `kotoy start`'s members and the tools read it.
 */
internal class ControlStateMachine(private val file: Path) : BaseStateMachine() {
    private val lock = Object()
    @Volatile var topology: Topology? = null
        private set
    private val controls = sortedMapOf<Int, ControlEndpoint>()
    private val events = ArrayDeque<Map<String, Any?>>()

    fun events(): List<Map<String, Any?>> = synchronized(lock) { events.toList() }

    fun controls(): Map<Int, ControlEndpoint> = synchronized(lock) { controls.toMap() }

    /** The topology once its version exceeds [after], or after [waitMs] as it is then; null while there is none. */
    fun await(after: Long, waitMs: Long): Topology? = synchronized(lock) {
        val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(waitMs)
        while ((topology?.version ?: -1) <= after) {
            val left = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime())
            if (left <= 0) break
            lock.wait(left)
        }
        topology
    }

    override fun applyTransaction(trx: TransactionContext): CompletableFuture<Message> {
        val entry = trx.logEntry
        val command = json.readTree(entry.stateMachineLogEntry.logData.newInput())
        val reply = synchronized(lock) {
            val result = try {
                apply(command)
            } catch (e: Exception) {
                mapOf("status" to "invalid", "error" to (e.message ?: e.javaClass.simpleName))
            }
            updateLastAppliedTermIndex(entry.term, entry.index)
            lock.notifyAll()
            result
        }
        return CompletableFuture.completedFuture(Message.valueOf(json.writeValueAsString(reply)))
    }

    private fun apply(command: JsonNode): Map<String, Any?> = when (command.string("op")) {
        "init" -> if (topology != null) mapOf("status" to "exists") else {
            val given = Topology.parse(command.path("topology"))
            publish(given.copy(version = given.version + 1))
        }
        "update" -> {
            val current = topology
            if (current == null || current.version != command.path("expect").asLong(-1)) {
                mapOf("status" to "conflict", "version" to current?.version)
            } else {
                publish(Topology.parse(command.path("topology")).copy(version = current.version + 1))
            }
        }
        "register" -> {
            val endpoint = ControlEndpoint(command.string("site"), command.string("url"))
            val id = command.path("id").asInt()
            if (controls.put(id, endpoint) != endpoint) topology?.let { publish(it.copy(version = it.version + 1)) }
            mapOf("status" to "ok")
        }
        "event" -> {
            events.addLast(json.convertValue(command.path("event"), Map::class.java).mapKeys { it.key.toString() })
            if (events.size > 200) events.removeFirst()
            mapOf("status" to "ok")
        }
        else -> throw IllegalArgumentException("Unknown control command ${command.string("op")}")
    }

    /** Makes [next] the topology, with the registered replicas, and writes it to the file. */
    private fun publish(next: Topology): Map<String, Any?> {
        val published = next.copy(controls = controls.toMap())
        topology = published
        try {
            Files.createDirectories(file.toAbsolutePath().parent)
            val temp = Files.createTempFile(file.toAbsolutePath().parent, ".topology-", ".tmp")
            try {
                json.writerWithDefaultPrettyPrinter().writeValue(temp.toFile(), published.toJson())
                Files.move(temp, file, ATOMIC_MOVE, REPLACE_EXISTING)
            } finally {
                Files.deleteIfExists(temp)
            }
        } catch (_: IOException) {
            // The file serves readers on this machine; the replicated topology is what counts.
        }
        return mapOf("status" to "ok", "version" to published.version)
    }

    /** `lease`: whether [region] still writes the partition in the epoch it names, read after every committed change. */
    override fun query(request: Message): CompletableFuture<Message> {
        val command = json.readTree(request.content.newInput())
        val reply = synchronized(lock) {
            val current = topology
            val partition = command.path("partition").asInt(-1)
            if (command.string("op") != "lease" || current == null || partition !in current.partitions.indices) {
                mapOf("granted" to false)
            } else {
                val writes = current.writeRegion(partition) == command.string("region") &&
                    current.epoch(partition) == command.path("epoch").asLong(-1)
                mapOf("granted" to (writes && current.leaseMs != null), "ms" to current.leaseMs,
                    "writer" to current.writeRegion(partition), "epoch" to current.epoch(partition))
            }
        }
        return CompletableFuture.completedFuture(Message.valueOf(json.writeValueAsString(reply)))
    }
}

/**
 * Makes each control plane replica drop the Raft messages of replicas in sites that [Faults] cuts off from its
 * own, so a test can split the control plane's group as a real network partition would.
 */
private class PartitionedPeers(private val site: String, private val siteOf: (String) -> String?) : GrpcServices.Customizer {
    override fun customize(builder: NettyServerBuilder, types: EnumSet<GrpcServices.Type>): NettyServerBuilder =
        builder.intercept(object : ServerInterceptor {
            override fun <Q : Any?, R : Any?> interceptCall(call: ServerCall<Q, R>, headers: Metadata,
                next: ServerCallHandler<Q, R>): ServerCall.Listener<Q> {
                var dropped = false
                return object : ForwardingServerCallListener.SimpleForwardingServerCallListener<Q>(next.startCall(call, headers)) {
                    override fun onMessage(message: Q) {
                        if (dropped) return
                        val from = requestor(message)?.let(siteOf)
                        if (from != null && Faults.cut(site, from)) {
                            dropped = true
                            call.close(Status.UNAVAILABLE.withDescription("injected network partition"), Metadata())
                            return
                        }
                        super.onMessage(message)
                    }
                }
            }
        })

    private fun requestor(message: Any?): String? = when (message) {
        is RaftProtos.AppendEntriesRequestProto -> message.serverRequest
        is RaftProtos.RequestVoteRequestProto -> message.serverRequest
        is RaftProtos.InstallSnapshotRequestProto -> message.serverRequest
        is RaftProtos.StartLeaderElectionRequestProto -> message.serverRequest
        is RaftProtos.ReadIndexRequestProto -> message.serverRequest
        else -> null
    }?.requestorId?.toStringUtf8()
}

/**
 * The control plane's state, replicated by a Raft group of its replicas (one, or three in three sites), as the
 * account's topology source. Every replica serves the topology and the events from its own copy. Only the leader
 * changes them ([update], [event]) and grants leases ([lease]): it submits to its own Raft server, so a replica
 * that is not the leader fails with [NotLeader] instead of forwarding. [initial] is the account's first topology,
 * submitted until the group has one; the other replicas start without it and receive it.
 */
internal class ControlStore(directory: Path, val config: ControlConfig, initial: Topology?) : TopologySource, AutoCloseable {
    val site: String get() = config.site
    private val machine = ControlStateMachine(directory.resolve("topology.json"))
    private val peerId = controlPeerId(config.id)
    private val groupId = RaftGroupId.valueOf(config.group)
    private val clientId = ClientId.randomId()
    private val calls = AtomicLong()
    private val server: RaftServer
    /** For the commands any replica may send (`init`, `register`): Ratis finds the leader. */
    private val client: RaftClient
    @Volatile private var running = true
    @Volatile private var leaderTerm = -1L
    @Volatile private var leaderSince: Long? = null

    init {
        val raft = directory.resolve("control")
        val fresh = !Files.exists(raft)
        Files.createDirectories(raft)
        val properties = RaftProperties()
        RaftServerConfigKeys.setStorageDir(properties, listOf(raft.toFile()))
        // A lease is granted after a read at the commit index the majority confirmed (ReadIndex).
        RaftServerConfigKeys.Read.setOption(properties, RaftServerConfigKeys.Read.Option.LINEARIZABLE)
        // Replicas may be regions apart: elections wait longer than a cross-region round trip.
        RaftServerConfigKeys.Rpc.setTimeoutMin(properties, TimeDuration.valueOf(ELECTION_MIN_MS, TimeUnit.MILLISECONDS))
        RaftServerConfigKeys.Rpc.setTimeoutMax(properties, TimeDuration.valueOf(2 * ELECTION_MIN_MS, TimeUnit.MILLISECONDS))
        val (host, port) = splitAddress(config.peers.getValue(config.id))
        GrpcConfigKeys.Server.setHost(properties, host)
        GrpcConfigKeys.Server.setPort(properties, port)
        val parameters = Parameters()
        if (System.getenv(FAULTS_ENV) != null) {
            GrpcConfigKeys.Server.setServicesCustomizer(parameters, PartitionedPeers(config.site) { peer ->
                peer.removePrefix("c").toIntOrNull()?.let { machine.controls()[it]?.site }
            })
        }
        server = RaftServer.newBuilder().setServerId(peerId).setGroup(config.raftGroup()).setStateMachine(machine)
            .setProperties(properties).setParameters(parameters)
            .setOption(if (fresh) RaftStorage.StartupOption.FORMAT else RaftStorage.StartupOption.RECOVER).build()
        server.start()
        client = RaftClient.newBuilder().setRaftGroup(config.raftGroup()).setProperties(RaftProperties())
            .setRetryPolicy(RetryPolicies.retryForeverWithSleep(TimeDuration.valueOf(200, TimeUnit.MILLISECONDS))).build()
        if (initial != null) {
            Thread.ofPlatform().daemon().name("control-init").start {
                send(json.createObjectNode().put("op", "init").set<ObjectNode>("topology", initial.toJson()))
            }
        }
        Thread.ofPlatform().daemon().name("control-leadership").start {
            while (running) {
                watchLeadership()
                try { Thread.sleep(50) } catch (_: InterruptedException) { return@start }
            }
        }
    }

    private val division get() = server.getDivision(groupId)

    /** Notes when this replica became leader: a new leader must not assume that leases an earlier one granted have ended. */
    private fun watchLeadership() {
        val info = try { division.info } catch (_: IOException) { return }
        if (info.isLeader && info.isLeaderReady) {
            if (info.currentTerm != leaderTerm) {
                leaderTerm = info.currentTerm
                leaderSince = System.nanoTime()
            }
        } else {
            leaderTerm = -1
            leaderSince = null
        }
    }

    /** Sends [command] through any replica until it is committed, as long as the store runs. */
    private fun send(command: JsonNode) {
        while (running) {
            try {
                if (client.io().send(Message.valueOf(command.toString())).isSuccess) return
            } catch (_: Exception) {
                // Retried below.
            }
            try { Thread.sleep(500) } catch (_: InterruptedException) { return }
        }
    }

    /** Records this replica's URL, so that members and drivers that know one replica find the others. */
    fun register(url: String) {
        val command = json.createObjectNode().put("op", "register").put("id", config.id).put("site", config.site).put("url", url)
        Thread.ofPlatform().daemon().name("control-register").start { send(command) }
    }

    fun hasTopology(): Boolean = machine.topology != null

    override fun current(): Topology = machine.topology ?: throw IllegalStateException("The control plane has no topology yet")

    /**
     * Waits until the group holds the account's topology, such as one another replica submitted, and this replica
     * has applied every committed change: a restarted replica replays its log first.
     */
    fun awaitTopology(timeoutMs: Long): Topology {
        val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs)
        while (true) {
            val topology = machine.topology
            val caughtUp = try {
                val info = division.info
                info.leaderId != null && (!info.isLeader || info.isLeaderReady) &&
                    machine.lastAppliedTermIndex.index >= division.raftLog.lastCommittedIndex
            } catch (_: IOException) {
                false
            }
            if (topology != null && caughtUp) return topology
            check(System.nanoTime() < deadline) { "No topology arrived from the other control plane replicas" }
            Thread.sleep(50)
        }
    }

    override fun await(after: Long, waitMs: Long): Topology = machine.await(after, waitMs) ?: current()

    /** Whether this replica leads the group and may change the topology. */
    val isLeader: Boolean get() = try { division.info.let { it.isLeader && it.isLeaderReady } } catch (_: IOException) { false }

    /** When (System.nanoTime) this replica became leader; null when it does not lead. */
    fun leaderSince(): Long? = leaderSince

    /** The Raft term in which this replica leads; null when it does not lead. Each election raises it. */
    fun leaderTerm(): Long? = try {
        division.info.takeIf { it.isLeader && it.isLeaderReady }?.currentTerm
    } catch (_: IOException) {
        null
    }

    /** The leader's URL, when it registered one. */
    fun leaderUrl(): String? = try {
        division.info.leaderId?.toString()?.removePrefix("c")?.toIntOrNull()?.let { machine.controls()[it]?.url }
    } catch (_: IOException) {
        null
    }

    fun requireLeader() {
        if (!isLeader) throw NotLeader(leaderUrl())
    }

    /** Every replica with its site, URL and whether it leads, for the console. */
    fun replicas(): List<Map<String, Any?>> {
        val leader = try { division.info.leaderId?.toString() } catch (_: IOException) { null }
        val registered = machine.controls()
        return config.peers.keys.sorted().map { id ->
            mapOf("id" to id, "site" to registered[id]?.site, "url" to registered[id]?.url, "leader" to (leader == "c$id"),
                "self" to (id == config.id))
        }
    }

    /** Submits [command] to this replica's own Raft server: committed by the group only while this replica leads. */
    private fun submit(command: JsonNode, read: Boolean = false): JsonNode {
        val request = RaftClientRequest.newBuilder().setClientId(clientId).setServerId(peerId).setGroupId(groupId)
            .setCallId(calls.incrementAndGet()).setMessage(Message.valueOf(command.toString()))
            .setType(if (read) RaftClientRequest.readRequestType() else RaftClientRequest.writeRequestType()).build()
        val reply = try {
            server.submitClientRequestAsync(request).get(10, TimeUnit.SECONDS)
        } catch (e: TimeoutException) {
            throw IOException("The control plane's majority did not answer", e)
        } catch (e: ExecutionException) {
            throw IOException(e.cause?.message ?: "The control plane's Raft group failed", e.cause)
        }
        if (reply.notLeaderException != null) throw NotLeader(leaderUrl())
        if (!reply.isSuccess) throw IOException("The control plane's Raft group failed", reply.exception)
        return json.readTree(reply.message.content.newInput())
    }

    /**
     * Applies [change] to the current topology and commits the result, if nothing else changed it meanwhile;
     * otherwise applies it again to the newer topology. [change] may throw to give up.
     */
    fun update(change: (Topology) -> Topology): Topology {
        requireLeader()
        repeat(5) {
            val current = current()
            val next = change(current)
            val command = json.createObjectNode().put("op", "update").put("expect", current.version)
            command.set<ObjectNode>("topology", next.toJson())
            val reply = submit(command)
            when (reply.path("status").asText()) {
                "ok" -> return current()
                "invalid" -> throw IllegalArgumentException(reply.path("error").asText())
            }
        }
        throw IllegalStateException("The topology kept changing; try again")
    }

    /**
     * Commits [next] if the topology is still at version [expect], through whichever replica leads; false when it
     * changed meanwhile. Unlike [update], any replica may call it.
     */
    fun propose(expect: Long, next: Topology): Boolean {
        val command = json.createObjectNode().put("op", "update").put("expect", expect)
        command.set<ObjectNode>("topology", next.toJson())
        val reply = client.io().send(Message.valueOf(command.toString()))
        if (!reply.isSuccess) throw IOException("The control plane did not commit the change", reply.exception)
        val result = json.readTree(reply.message.content.newInput())
        require(result.path("status").asText() != "invalid") { result.path("error").asText() }
        return result.path("status").asText() == "ok"
    }

    /** Adds an event to the replicated list, if this replica leads. */
    fun event(fields: Map<String, Any?>) {
        if (!isLeader) return
        try {
            submit(json.createObjectNode().put("op", "event").set<ObjectNode>("event", json.valueToTree(fields)))
        } catch (_: Exception) {
            // Events are for people; a lost one changes nothing.
        }
    }

    fun events(): List<Map<String, Any?>> = machine.events()

    /**
     * How long ago (milliseconds) this replica last heard from enough followers to make a majority with itself;
     * null when it does not lead. Ratis reports when each follower last answered the leader.
     */
    private fun majorityAnsweredMsAgo(): Long? {
        val info = try { division.info } catch (_: IOException) { return null }
        if (!info.isLeader) return null
        val needed = config.peers.size / 2
        if (needed == 0) return 0
        return info.roleInfoProto.leaderInfo.followerInfoList.map { it.lastRpcElapsedTimeMs }.sorted().getOrNull(needed - 1)
    }

    /**
     * Whether [region] still writes [partition] in [epoch]. The reply carries `granted` and the lease length `ms`.
     *
     * The read alone does not prove that this replica still leads: Ratis answers it at once when the majority has
     * confirmed the commit index before, so a leader cut off from the others would grant leases until it steps
     * down, seconds later. So this replica grants a lease only while a majority answered it in the last
     * [LEASE_CONTACT_MS]. A follower that answered refuses to elect another leader for [ELECTION_MIN_MS]
     * afterwards, and the new leader then waits a lease and more before a new epoch starts (see
     * [ControlPlane]), so every lease granted here runs out first.
     */
    fun lease(partition: Int, region: String, epoch: Long): JsonNode {
        requireLeader()
        val reply = submit(json.createObjectNode().put("op", "lease").put("partition", partition).put("region", region)
            .put("epoch", epoch), read = true)
        val answered = majorityAnsweredMsAgo() ?: throw NotLeader(leaderUrl())
        if (answered > LEASE_CONTACT_MS) {
            throw IOException("This control plane replica has not heard from a majority for $answered ms")
        }
        return reply
    }

    override fun close() {
        running = false
        try { client.close() } finally { server.close() }
    }
}

/** Reads `DIRECTORY/control.json`, or creates it for a new replica. */
internal fun controlConfig(directory: Path, id: Int?, site: String?, peers: Map<Int, String>?): ControlConfig {
    val file = directory.resolve("control.json")
    if (Files.exists(file)) {
        val config = ControlConfig.load(file)
        require(peers == null || peers == config.peers) { "$file has other peers: ${config.peers}" }
        require(id == null || id == config.id) { "$file is replica ${config.id}, not $id" }
        require(site == null || site == config.site) { "$file is in site ${config.site}, not $site" }
        return config
    }
    val chosen = peers ?: mapOf(1 to "127.0.0.1:${freePorts(1).single()}")
    val self = id ?: chosen.keys.singleOrNull() ?: throw IllegalArgumentException("--id names which of the --peers this replica is")
    val config = ControlConfig.of(self, site ?: "control", chosen)
    Files.createDirectories(directory)
    json.writerWithDefaultPrettyPrinter().writeValue(file.toFile(), config.toJson())
    return config
}
