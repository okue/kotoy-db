package kotoy.launch

import com.fasterxml.jackson.databind.JsonNode
import kotoy.console.AccountControl
import kotoy.partition.EpochStart
import kotoy.partition.GroupClient
import kotoy.partition.epochHistory
import kotoy.topology.GroupSpec
import kotoy.topology.Topology
import kotoy.topology.hasPort
import kotoy.topology.isLoopback
import kotoy.topology.joinAddress
import kotoy.topology.json
import kotoy.topology.peer
import kotoy.topology.splitAddress
import java.io.IOException
import java.util.concurrent.Callable
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.locks.ReentrantLock
import kotlin.concurrent.withLock

/**
 * One region's group of one partition, as its members answer: the leader's view when one answered.
 * [peers] is the leader's configuration (`n1`, `n2`, ...), null without a leader.
 */
internal data class GroupState(val lsn: Long, val global: Long, val epoch: Long, val writer: String?, val start: Long,
    val mode: String?, val fenced: Boolean, val leader: Boolean, val peers: Set<String>?, val history: List<EpochStart>)

/** Where a member listens first when its host is named without a port. */
internal const val BASE_PORT = 7100

/**
 * The account's control plane, run by `kotoy start` and `kotoy control`: it moves write regions and changes
 * members, and keeps the topology in step, which is where drivers and members learn of both. The topology lives
 * in the control plane's own Raft group ([store]); every replica runs a ControlPlane, but only the leader acts.
 *
 * - **Decisions first:** a failover or membership change is committed to the topology (compare and set on its
 *   version) before any group is told. A replica that lost its majority cannot commit, so two replicas never
 *   decide differently, and a decision a stopped leader left halfway is finished by the next one.
 * - **Planned failover:** fences the write region (it refuses writes from then on), waits until the new
 *   region has every LSN, records the new write region, then starts the next epoch there and in the other
 *   regions. Nothing is lost.
 * - **Forced failover:** records the new write region, then starts the next epoch there at the LSN it has.
 *   Writes the old write region committed but never sent are undone in every region that has them, as each
 *   rejoins.
 * - **Automatic failover and leases:** when a write region has had no working leader for
 *   `automaticFailover.afterMs`, forces a failover to the region that has the highest LSN. Meanwhile a write
 *   region accepts writes only under a lease ([lease]) that the leader renews while the topology still names it,
 *   and the forced failover starts the new epoch only once every lease granted before the decision has run out.
 *   So a write region cut off from the control plane's majority stops writing before another region starts.
 * - **Reconciliation:** once a second, starts a recorded epoch in a write region that has not started it yet,
 *   tells every group that missed an epoch (a region that was down) to start it, and lifts a fence that a
 *   planned failover left without a decision.
 * - **Members:** adds a member to every group of a region, or removes one, with Raft's joint consensus.
 *   The topology holds the members each group should have. With a [launcher] (`kotoy start`), it starts a
 *   new member's process and returns once the member has joined. Without one (`kotoy control`), the new member
 *   runs on another host: it is recorded in the topology at once, and joins as soon as it answers.
 */
internal class ControlPlane(private val store: ControlStore, private val launcher: Launcher?) : AccountControl, AutoCloseable {
    private val executor = Executors.newVirtualThreadPerTaskExecutor()
    private val clients = HashMap<Pair<Int, String>, Pair<GroupSpec, GroupClient>>()
    /** When each partition's write region was first seen without a working leader. */
    private val unhealthySince = ConcurrentHashMap<Int, Long>()
    /** Membership changes take turns; failovers have their own lock (the object's), so neither waits on the other. */
    private val membership = ReentrantLock()
    /** Members recorded in the topology that have yet to join every group of their region. */
    private val joining = ConcurrentHashMap.newKeySet<Pair<String, Int>>()
    @Volatile private var running = true
    private val loops = listOf(
        background("control-plane") { if (store.isLeader) tick() else unhealthySince.clear() },
        background("membership") {
            if (store.isLeader && membership.tryLock()) try { reconcileMembers() } finally { membership.unlock() }
        },
    )

    /** Runs [step] once a second until the control plane closes; a failed step is tried again the next second. */
    private fun background(name: String, step: () -> Unit) = Thread.ofPlatform().daemon().name(name).start {
        while (running) {
            try {
                step()
            } catch (e: Exception) {
                System.err.println("$name: ${e.message}")
            }
            try { Thread.sleep(1_000) } catch (_: InterruptedException) { return@start }
        }
    }

    private val topology get() = store.current()

    /**
     * Clients have their own lock: operations hold the control plane's lock while other threads ask the
     * members for their state, and those threads need clients.
     */
    private fun client(partition: Int, region: String): GroupClient = synchronized(clients) {
        val spec = topology.group(partition, region)
        clients[partition to region]?.let { (known, client) -> if (known == spec) return client else client.close() }
        GroupClient(spec.group(), spec.members.first(), timeoutMs = 3_000, retries = 2, readTimeoutMs = 1_000,
            route = store.site to region).also { clients[partition to region] = spec to it }
    }

    /** Sets a group's members. A new member must catch up (perhaps by a snapshot) before Raft commits the change. */
    private fun setMembers(spec: GroupSpec, region: String, members: Map<Int, String>, timeoutMs: Long = 120_000) =
        GroupClient(spec.group(), spec.members.first(), timeoutMs = timeoutMs, retries = 3, route = store.site to region).use { client ->
            client.setMembers(members.map { (id, address) -> peer(id, address) })
        }

    private fun event(kind: String, vararg fields: Pair<String, Any?>) =
        store.event(mapOf("at" to System.currentTimeMillis(), "kind" to kind, *fields))

    override fun events(): List<Map<String, Any?>> = store.events()

    override fun replicas(): List<Map<String, Any?>> = store.replicas()

    override fun processes(): Map<String, String>? = launcher?.processes()

    override fun act(region: String, member: Int, action: String) =
        requireNotNull(launcher) { "The members run on other hosts; start and stop them there" }.act(region, member, action)

    /** Asks every member of [region] at once; null when none answered. */
    fun groupState(partition: Int, region: String): GroupState? {
        val request = json.createObjectNode().put("op", "doc_status").put("raft", true)
        val replies = topology.members(region).map { member ->
            executor.submit(Callable<JsonNode?> {
                try { client(partition, region).readMember(request, member) } catch (_: IOException) { null }
            })
        }.mapNotNull { it.get() }
        val leader = replies.firstOrNull { it.path("raft").path("role").asText() == "leader" }
        val reply = leader ?: replies.maxByOrNull { it.path("lsn").asLong() } ?: return null
        val epoch = reply.path("epoch")
        return GroupState(reply.path("lsn").asLong(), reply.path("global").asLong(), epoch.path("epoch").asLong(),
            epoch.path("writer").textValue(), epoch.path("start").asLong(), reply.path("mode").textValue(),
            reply.path("fenced").asBoolean(), leader != null,
            leader?.path("raft")?.path("peers")?.map { it.asText() }?.toSet(), epochHistory(reply.path("history")))
    }

    private fun submit(partition: Int, region: String, command: JsonNode): JsonNode = client(partition, region).submit(command)

    /** Starts [epoch] in [region]. A replica gets the [history] of [writer], to find where their entries part. */
    private fun startEpoch(partition: Int, region: String, epoch: Long, writer: String, start: Long, role: String,
        history: List<EpochStart>? = null): JsonNode =
        submit(partition, region, json.createObjectNode().put("op", "doc_epoch").put("epoch", epoch).put("writer", writer)
            .put("start", start).put("role", role).also { if (history != null) it.set<JsonNode>("history", json.valueToTree(history)) })

    // ---- failover ----

    /**
     * Moves [partition]'s writes to [target]. Without [force], a planned failover that loses nothing and
     * needs the current write region to answer; with it, the target takes over at the LSN it has.
     */
    override fun failover(partition: Int, target: String, force: Boolean) = failover(partition, target, force, "manual")

    @Synchronized
    fun failover(partition: Int, target: String, force: Boolean, reason: String): Map<String, Any?> {
        val term = store.leaderTerm() ?: throw NotLeader(store.leaderUrl())
        val current = topology
        require(partition in current.partitions.indices) { "Unknown partition $partition" }
        require(target in current.regions) { "Unknown region $target" }
        val from = current.writeRegion(partition)
        require(target != from) { "$target already writes partition $partition" }
        val epoch = current.epoch(partition)
        val next = epoch + 1
        var start = 0L
        val fence = json.createObjectNode().put("op", "doc_fence").put("epoch", epoch).put("fenced", true)
        if (!force) {
            val fenced = try {
                submit(partition, from, fence)
            } catch (e: IOException) {
                throw IllegalStateException("$from does not answer; a forced failover can move the writes without it", e)
            }
            check(fenced.path("status").asText() == "ok") { "$from refused the fence: ${fenced.path("status").asText()}" }
            start = fenced.path("lsn").asLong()
            val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30)
            while ((groupState(partition, target)?.lsn ?: -1) < start) {
                if (System.nanoTime() > deadline) {
                    submit(partition, from, fence.put("fenced", false))
                    throw IllegalStateException("$target did not catch up with LSN $start in time; writes resume in $from")
                }
                Thread.sleep(20)
            }
        }
        // The decision goes into the topology first: from now on the old write region gets no lease, and a leader
        // that takes over meanwhile finishes the failover instead of making another one.
        try {
            store.update { latest ->
                check(latest.writeRegion(partition) == from && latest.epoch(partition) == epoch) { "Partition $partition changed meanwhile" }
                // Another leader may have led meanwhile and lifted the fence: this replica's view of the LSNs is stale.
                if (store.leaderTerm() != term) throw NotLeader(store.leaderUrl())
                latest.withWriter(partition, target, next)
            }
        } catch (e: Exception) {
            if (!force) runCatching { submit(partition, from, fence.put("fenced", false)) }
            throw e
        }
        val decided = System.nanoTime()
        // A planned failover fenced the old write region; a forced one waits until its lease has surely run out.
        if (force) awaitLeases(decided)
        val startedAt = System.currentTimeMillis()
        val promoted = try {
            startEpoch(partition, target, next, target, start, "writer")
        } catch (e: IOException) {
            null
        }
        if (promoted?.path("status")?.asText() != "ok") {
            // Recorded, so reconciliation starts the epoch in the target as soon as it answers.
            val pending = mapOf("partition" to partition, "from" to from, "to" to target, "epoch" to next, "force" to force,
                "reason" to reason, "pending" to true)
            event("failover", *pending.entries.map { it.key to it.value }.toTypedArray())
            return pending
        }
        val begin = promoted.path("start").asLong()
        val history = epochHistory(promoted.path("history"))
        val undone = LinkedHashMap<String, Any?>()
        for (region in current.regions.filter { it != target }) {
            undone[region] = try {
                startEpoch(partition, region, next, target, begin, "replica", history).path("undone").asLong()
            } catch (_: IOException) {
                null // Reconciliation tells it once it answers.
            }
        }
        val result = mapOf("partition" to partition, "from" to from, "to" to target, "epoch" to next, "start" to begin,
            "startedAt" to startedAt, "force" to force, "reason" to reason, "undone" to undone, "pending" to false)
        event("failover", *result.entries.map { it.key to it.value }.toTypedArray())
        return result
    }

    /**
     * Waits until every lease this or an earlier leader granted has run out. This replica granted its last one
     * before [decided] (System.nanoTime). An earlier leader granted its last one before this replica became leader:
     * it stops granting [LEASE_CONTACT_MS] after it last heard from a majority, while a follower that heard from
     * it votes for no other leader for [ELECTION_MIN_MS]. A write region times its lease from when it asked, which
     * was before the grant. 10% and 200 ms spare cover clocks that run at slightly different speeds.
     */
    private fun awaitLeases(decided: Long) {
        val lease = topology.leaseMs ?: return
        val spare = TimeUnit.MILLISECONDS.toNanos(lease + lease / 10 + 200)
        val since = store.leaderSince() ?: throw NotLeader(store.leaderUrl())
        val until = maxOf(decided, since) + spare
        while (System.nanoTime() < until) Thread.sleep(20)
    }

    /** Whether leases granted before this replica led have run out, so a recorded failover may start its epoch. */
    private fun leasesOver(): Boolean {
        val lease = topology.leaseMs ?: return true
        val since = store.leaderSince() ?: return false
        return System.nanoTime() - since > TimeUnit.MILLISECONDS.toNanos(lease + lease / 10 + 200)
    }

    /**
     * Grants [region] a lease to write [partition] in [epoch], if the topology still names it and a majority
     * answered the leader recently ([ControlStore.lease]), so a replica cut off from the majority soon grants
     * nothing. The member counts the lease from when it asked.
     */
    override fun lease(partition: Int, region: String, epoch: Long): Map<String, Any?> {
        val reply = store.lease(partition, region, epoch)
        return reply.fields().asSequence().associate { (key, value) -> key to json.treeToValue(value, Any::class.java) }
    }

    /** One round of reconciliation and failure detection, on the leader. Holds the lock, so it never interleaves with a failover. */
    @Synchronized
    private fun tick() {
        val current = topology
        for (partition in current.partitions.indices) {
            val states = current.regions.associateWith { region -> executor.submit(Callable { groupState(partition, region) }) }
                .mapValues { it.value.get() }
            val writer = current.writeRegion(partition)
            val epoch = current.epoch(partition)
            val writerState = states[writer]
            if (epoch > 0 && writerState?.leader == true && writerState.epoch < epoch) {
                // A recorded failover whose epoch the write region has yet to start: its leader stopped, or the
                // region did not answer. Like a forced failover, it waits for older leases to run out.
                if (!leasesOver()) continue
                try {
                    val reply = startEpoch(partition, writer, epoch, writer, 0, "writer")
                    if (reply.path("status").asText() == "ok") {
                        event("resumed", "partition" to partition, "to" to writer, "epoch" to epoch, "start" to reply.path("start").asLong())
                    }
                } catch (_: IOException) {
                    // Next tick.
                }
                continue
            }
            if (writerState?.leader == true && writerState.fenced && writerState.epoch == epoch) {
                // A planned failover that stopped before its decision, such as when an earlier leader stopped: nothing
                // moved, so the write region takes writes again. This replica's own failovers never overlap a tick.
                try {
                    submit(partition, writer, json.createObjectNode().put("op", "doc_fence").put("epoch", epoch).put("fenced", false))
                    event("unfenced", "partition" to partition, "region" to writer, "epoch" to epoch)
                } catch (_: IOException) {
                    // Next tick.
                }
            }
            if (epoch > 0 && writerState != null && writerState.epoch == epoch) {
                for ((region, state) in states) {
                    if (region == writer || state == null || !state.leader || state.epoch >= epoch) continue
                    try {
                        val reply = startEpoch(partition, region, epoch, writer, writerState.start, "replica", writerState.history)
                        event("rejoined", "partition" to partition, "region" to region, "epoch" to epoch,
                            "undone" to reply.path("undone").asLong())
                    } catch (_: IOException) {
                        // Next tick.
                    }
                }
            }
            automaticFailover(partition, writer, states)
        }
    }

    private fun automaticFailover(partition: Int, writer: String, states: Map<String, GroupState?>) {
        val after = topology.automaticFailoverMs ?: return
        if (states[writer]?.leader == true) {
            unhealthySince.remove(partition)
            return
        }
        val since = unhealthySince.getOrPut(partition) { System.currentTimeMillis() }
        if (System.currentTimeMillis() - since < after) return
        val regions = topology.regions
        // Like a Raft vote: the latest epoch written in first, then the highest LSN, so the new write region holds
        // what the last epoch wrote rather than writes an earlier failover undid.
        val best = states.filter { (region, state) -> region != writer && state?.leader == true }
            .maxWithOrNull(compareBy<Map.Entry<String, GroupState?>> { it.value!!.history.lastOrNull()?.epoch ?: 0L }
                .thenBy { it.value!!.lsn }.thenByDescending { regions.indexOf(it.key) })
            ?: return
        try {
            failover(partition, best.key, force = true, reason = "automatic")
            unhealthySince.remove(partition)
        } catch (e: Exception) {
            event("failover_failed", "partition" to partition, "to" to best.key, "error" to e.message)
        }
    }

    // ---- members ----

    /**
     * Addresses for a new member of [region] on [host] (`HOST` or `HOST:PORT`), one per partition: consecutive
     * ports from PORT, or from 7100 past those other members on the host use; free ports on loopback.
     */
    private fun addresses(topology: Topology, host: String): List<String> {
        val count = topology.partitions.size
        val used = topology.partitions.flatMap { groups -> groups.values.flatMap { it.addresses.values } }.toSet()
        if (hasPort(host)) {
            val (name, base) = splitAddress(host)
            return List(count) { joinAddress(name, base + it) }.also { wanted ->
                require(wanted.none(used::contains) && base + count - 1 <= 65535) { "Ports $base..${base + count - 1} of $name are taken" }
            }
        }
        val name = host.removePrefix("[").removeSuffix("]")
        if (isLoopback(name)) return freePorts(count).map { joinAddress(name, it) }
        var base = BASE_PORT
        while (List(count) { joinAddress(name, base + it) }.any(used::contains)) base += count
        return List(count) { joinAddress(name, base + it) }
    }

    /**
     * Adds a member to every group of [region]. With a launcher, it starts the member here and returns once it
     * has joined. Otherwise it records the member, which runs on [host]; the member joins when it answers.
     */
    override fun addMember(region: String, host: String?): Map<String, Any?> = membership.withLock {
        store.requireLeader()
        val before = topology
        require(region in before.regions) { "Unknown region $region" }
        if (launcher != null) require(host == null) { "kotoy start runs every member on this host; it takes no host" }
        else require(!host.isNullOrBlank()) { "Name the host the new member runs on" }
        var member = 0
        val after = store.update { topology ->
            member = topology.nextMember(region)
            val addresses = addresses(topology, host?.trim() ?: "127.0.0.1")
            topology.withMembers(region, topology.partitions.indices.map { topology.group(it, region).addresses + (member to addresses[it]) })
        }
        if (launcher == null) {
            joining += region to member
            event("member_pending", "region" to region, "member" to member, "host" to after.host(region, member))
            return mapOf("added" to member, "pending" to true, "host" to after.host(region, member))
        }
        val changed = ArrayList<Int>()
        try {
            launcher.startAndWait(region, member, 60_000)
            for (partition in after.partitions.indices) {
                setMembers(before.group(partition, region), region, after.group(partition, region).addresses)
                changed += partition
            }
        } catch (e: Exception) {
            for (partition in changed) runCatching { setMembers(after.group(partition, region), region, before.group(partition, region).addresses) }
            store.update { it.withMembers(region, before.partitions.indices.map { p -> before.group(p, region).addresses }) }
            launcher.remove(region, member)
            throw IllegalStateException("Adding n$member to $region failed: ${e.message}", e)
        }
        event("member_added", "region" to region, "member" to member)
        mapOf("added" to member, "pending" to false, "host" to after.host(region, member))
    }

    /**
     * Removes [member] from every group of [region], then from the topology. A member this control plane started
     * is stopped and its data deleted; one on another host stops by itself once it sees it was removed.
     */
    override fun removeMember(region: String, member: Int): Unit = membership.withLock {
        store.requireLeader()
        val before = topology
        require(region in before.regions) { "Unknown region $region" }
        require(member in before.members(region)) { "Region $region has no member $member" }
        require(before.members(region).size > 1) { "A region keeps at least one member" }
        for (partition in before.partitions.indices) {
            setMembers(before.group(partition, region), region, before.group(partition, region).addresses.filterKeys { it != member })
        }
        store.update { topology ->
            topology.withMembers(region, topology.partitions.indices.map { topology.group(it, region).addresses - member })
        }
        joining -= region to member
        launcher?.remove(region, member)
        event("member_removed", "region" to region, "member" to member)
    }

    /** Adds a new member to [region], then removes [member]: how a broken machine is replaced. */
    override fun replaceMember(region: String, member: Int): Int {
        requireNotNull(launcher) {
            "A member on another host joins once it runs: add the new member, start it, then remove n$member"
        }
        val added = addMember(region, null)["added"] as Int
        removeMember(region, member)
        return added
    }

    /**
     * Brings every group's Raft configuration in line with the topology: adds a recorded member once it answers,
     * and drops a member the topology no longer has. This finishes a remote member's join, and a change that a
     * stopped control plane left halfway.
     */
    private fun reconcileMembers() {
        val current = topology
        val joined = HashMap<Pair<String, Int>, Int>()
        for (region in current.regions) {
            for (partition in current.partitions.indices) {
                val spec = current.group(partition, region)
                val peers = groupState(partition, region)?.peers ?: continue
                val missing = spec.members.filter { "n$it" !in peers }
                // A member recorded under an earlier leader is still waiting to join: watch it here too.
                for (member in missing) joining += region to member
                for (member in spec.members - missing.toSet()) joined.merge(region to member, 1, Int::plus)
                if (peers == spec.members.map { "n$it" }.toSet()) continue
                // Raft waits for a new member to catch up, so it joins only once it runs.
                if (missing.any { !answers(partition, region, it) }) continue
                setMembers(spec, region, spec.addresses, timeoutMs = 60_000)
                for (member in missing) joined.merge(region to member, 1, Int::plus)
            }
        }
        for (key in joining.toList()) {
            if (joined[key] == current.partitions.size) {
                joining -= key
                event("member_added", "region" to key.first, "member" to key.second)
            }
        }
    }

    private fun answers(partition: Int, region: String, member: Int): Boolean = client(partition, region).answers(member)

    override fun close() {
        running = false
        loops.forEach(Thread::interrupt)
        loops.forEach { it.join(5_000) }
        executor.shutdownNow()
        synchronized(clients) {
            clients.values.forEach { it.second.close() }
            clients.clear()
        }
    }
}
