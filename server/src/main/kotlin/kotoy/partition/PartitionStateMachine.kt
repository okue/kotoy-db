package kotoy.partition

import kotoy.storage.MutationBatch
import kotoy.topology.json
import kotoy.topology.string
import org.apache.ratis.proto.RaftProtos.RaftPeerRole
import org.apache.ratis.protocol.Message
import org.apache.ratis.protocol.RaftClientRequest
import org.apache.ratis.statemachine.TransactionContext
import org.apache.ratis.statemachine.impl.BaseStateMachine
import org.apache.ratis.util.LifeCycle.State
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode
import java.io.IOException
import java.util.concurrent.CompletableFuture
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/** Wall-clock milliseconds with microsecond precision: every process on the host reads the same clock. */
internal fun nowMs(): Double = java.time.Instant.now().let { it.epochSecond * 1000.0 + it.nano / 1_000_000.0 }

/** Answers waiting document reads when they expire. One daemon thread serves every group in the process. */
private val waitTimer = Executors.newSingleThreadScheduledExecutor(Thread.ofPlatform().daemon().name("document-waits").factory())

/** Scans for the reads in the log, after their apply, for every group in the process. */
private val scans = Executors.newFixedThreadPool(maxOf(2, Runtime.getRuntime().availableProcessors()),
    Thread.ofPlatform().daemon().name("document-scans-", 0).factory())

/**
 * The reply of a member that did not take a read from the client, so did not read. Ratis drops it, unless a
 * client resends the request after the leader changed and that member's retry cache answers it; the client
 * then puts the read into the log again ([GroupClient.submit]).
 */
internal const val UNANSWERED = "unanswered"

internal class PartitionStateMachine(private val options: PartitionOptions = PartitionOptions(),
    open: () -> ReplicaSnapshots) : BaseStateMachine() {
    private val snapshots = lazy { open().also { DocumentPartition(it.replica, options).ensureIndexes() } }
    private val empty = MutationBatch(emptyList())
    private val replica get() = snapshots.value.replica
    private val documents get() = DocumentPartition(replica, options)

    /** A document read parked until the partition changes (long poll), so remote callers need not poll. */
    private class Waiter(val command: JsonNode, val minIndex: Long, val future: CompletableFuture<Message>)
    private val waiters = ArrayList<Waiter>()

    /**
     * When this member's LSN and global LSN last advanced, oldest first, for tracing one write across the
     * account: `doc_trace` answers when this member reached a given LSN. Only recent advances are kept;
     * [floor] is the last LSN and global forgotten (or held before this process started), whose times are unknown.
     */
    private class Advance(val lsn: Long, val global: Long, val at: Double)
    private val advances = ArrayDeque<Advance>()
    private var floor: Pair<Long, Long>? = null

    private fun recordAdvance(before: Pair<Long, Long>) {
        val after = documentStatus()
        if (after == before) return
        if (floor == null) floor = before
        advances.addLast(Advance(after.first, after.second, nowMs()))
        if (advances.size > 4096) advances.removeFirst().let { floor = it.lsn to it.global }
    }

    /** When this member first held [lsn], and when its global LSN first reached it; null when unknown or not yet. */
    private fun trace(lsn: Long): Map<String, Any?> {
        val (current, global) = documentStatus()
        val (floorLsn, floorGlobal) = floor ?: (current to global)
        return mapOf("lsn" to current, "global" to global,
            "appliedAt" to if (lsn <= floorLsn) null else advances.firstOrNull { it.lsn >= lsn }?.at,
            "globalAt" to if (lsn <= floorGlobal) null else advances.firstOrNull { it.global >= lsn }?.at,
            "raft" to raftStatus())
    }

    /**
     * The write lease, held by the leader of a write region while the control plane confirms it still writes
     * ([PartitionOptions.leases]): the epoch it was granted for, and until when (System.nanoTime). Kept in memory
     * only; a new leader asks for its own.
     */
    @Volatile private var lease: Pair<Long, Long>? = null

    /** Extends the lease for [epoch] to [until] (System.nanoTime), counted from when the member asked for it. */
    fun extendLease(epoch: Long, until: Long) {
        synchronized(this) {
            val held = lease
            lease = if (held != null && held.first == epoch && held.second > until) held else epoch to until
        }
    }

    /** How many nanoseconds of the lease for [epoch] are left; zero without one. */
    fun leaseLeft(epoch: Long): Long = lease?.takeIf { it.first == epoch }?.let { maxOf(0, it.second - System.nanoTime()) } ?: 0

    /** This replica's LSN, global LSN and epoch, read under the same lock as log application. */
    @Synchronized
    fun partitionState(): PartitionState = documents.state()

    /** The document LSN and the globally applied LSN, read under the same lock as log application. */
    @Synchronized
    fun documentStatus(): Pair<Long, Long> = documents.let { it.lsn to it.global }

    override fun getStateMachineStorage() = snapshots.value.storage

    override fun initialize(server: org.apache.ratis.server.RaftServer, id: org.apache.ratis.protocol.RaftGroupId,
        storage: org.apache.ratis.server.storage.RaftStorage) {
        super.initialize(server, id, storage)
        stateMachineStorage.init(storage)
        resumeFromSnapshot()
    }

    @Synchronized
    override fun reinitialize() {
        resumeFromSnapshot()
        wake()
    }

    private fun resumeFromSnapshot() {
        lifeCycle.transition(State.STARTING)
        snapshots.value.restore(groupId.uuid)?.let(::setLastAppliedTermIndex)
        // An installed snapshot may come from a member built for other indexed paths.
        documents.ensureIndexes()
        lifeCycle.transition(State.RUNNING)
    }

    @Synchronized
    override fun pause() {
        lifeCycle.transition(State.PAUSING)
        lifeCycle.transition(State.PAUSED)
    }

    @Synchronized
    override fun takeSnapshot(): Long {
        val point = lastAppliedTermIndex
        if (point.index < 0 || replica.lastApplied != point.index + 1) return -1
        return snapshots.value.save(groupId.uuid, point)
    }

    /**
     * Runs on the leader before a command enters the log. Without a valid lease, a write is marked `no_lease`
     * in the log entry itself, so that every member refuses it alike; the lease is the leader's, not the log's.
     */
    override fun startTransaction(request: RaftClientRequest): TransactionContext {
        val command = try {
            decodeCommand(request.message.content)
        } catch (failure: Exception) {
            throw IOException("Invalid command: ${failure.message}", failure)
        }
        if (options.leases && command is ReplicatedCommand.DocWrite && leaseLeft(command.epoch) == 0L) {
            val marked = (json.readTree(request.message.content.newInput()) as ObjectNode).put("no_lease", true)
            return TransactionContext.newBuilder().setStateMachine(this).setClientRequest(request)
                .setLogData(ByteString.copyFrom(json.writeValueAsBytes(marked))).build()
        }
        return super.startTransaction(request)
    }

    /**
     * Applies one log entry. A read only takes its place in the log here: the member that took it from the
     * client reads a view of the state at that place, and a scan does so on another thread, so the entries
     * after it apply meanwhile. The other members do not read at all.
     */
    @Synchronized
    override fun applyTransaction(trx: TransactionContext): CompletableFuture<Message> {
        val entry = trx.logEntry
        val position = entry.index + 1
        val before = documentStatus()
        var scan: ReplicatedCommand.DocRead? = null
        val result = when (val command = decodeCommand(entry.stateMachineLogEntry.logData)) {
            ReplicatedCommand.Barrier -> {
                replica.apply(position, empty)
                mapOf("term" to entry.term, "index" to position)
            }
            is ReplicatedCommand.DocWrite -> documents.write(position, command)
            is ReplicatedCommand.DocReplicate -> documents.replicate(position, command)
            is ReplicatedCommand.DocAck -> documents.ack(position, command)
            is ReplicatedCommand.DocRead -> {
                documents.pass(position)
                when {
                    trx.serverRole != RaftPeerRole.LEADER -> mapOf("index" to position, UNANSWERED to true)
                    command.key != null -> documents.reads().use { it.items(command.key, null, null) }
                    else -> {
                        scan = command
                        emptyMap()
                    }
                }
            }
            is ReplicatedCommand.DocEpoch -> documents.startEpoch(position, command)
            is ReplicatedCommand.DocFence -> documents.fence(position, command)
        }
        updateLastAppliedTermIndex(entry.term, entry.index)
        recordAdvance(before)
        wake()
        val read = scan ?: return CompletableFuture.completedFuture(message(result))
        // Still under the lock, so the view shows the state at the read's place. Ratis applies the next entries
        // without waiting for the future; the reply goes out when it completes.
        val reads = documents.reads()
        return CompletableFuture.supplyAsync({ reads.use { message(it.items(null, read.prefix, read.filter)) } }, scans)
    }

    private fun message(reply: Map<String, Any?>): Message = Message.valueOf(json.writeValueAsString(reply))

    /** Answers the parked reads that now have something new to return. */
    private fun wake() {
        if (waiters.isEmpty()) return
        val ready = waiters.filter { documents.ready(it.command) }
        waiters.removeAll(ready)
        ready.forEach(::answer)
    }

    private fun answer(waiter: Waiter) {
        try {
            waiter.future.complete(message(staleRead(waiter.command, waiter.minIndex)))
        } catch (failure: Exception) {
            waiter.future.completeExceptionally(IOException(failure.message, failure))
        }
    }

    @Synchronized
    private fun expire(waiter: Waiter) {
        if (waiters.remove(waiter)) answer(waiter)
    }

    @Synchronized
    override fun notifyTermIndexUpdated(term: Long, index: Long) {
        // Ratis counts configuration and metadata entries from zero. The replica starts at one.
        replica.apply(index + 1, empty)
        super.notifyTermIndexUpdated(term, index)
    }

    override fun query(request: Message): CompletableFuture<Message> =
        CompletableFuture.failedFuture(IOException("Linearizable reads go through the log as doc_read"))

    /**
     * `doc_feed` and `doc_status` may carry `wait_ms` (at most 1000, below the member read timeout of GroupClient): if the partition has nothing new for
     * the caller yet, the answer waits until a later apply has, or until the time is up. A `doc_read` takes a
     * view under the lock and reads it after, so that this member applies the log meanwhile.
     */
    override fun queryStale(request: Message, minIndex: Long): CompletableFuture<Message> {
        return try {
            val command = json.readTree(request.content.newInput())
            if (command.string("op") == "doc_read") {
                val reads = synchronized(this) {
                    require(replica.lastApplied >= minIndex + 1) { "Replica behind requested position" }
                    documents.reads()
                }
                return CompletableFuture.completedFuture(message(reads.use { it.read(command) }))
            }
            synchronized(this) { staleQuery(command, minIndex) }
        } catch (failure: Exception) {
            CompletableFuture.failedFuture(IOException(failure.message, failure))
        }
    }

    private fun staleQuery(command: JsonNode, minIndex: Long): CompletableFuture<Message> {
        if (command.string("op") == "doc_trace") return CompletableFuture.completedFuture(message(trace(command.path("lsn").asLong())))
        val wait = command.path("wait_ms").asLong(0).coerceIn(0, 1_000)
        if (wait > 0 && command.string("op") in setOf("doc_feed", "doc_status") && !documents.ready(command)) {
            val waiter = Waiter(command, minIndex, CompletableFuture())
            waiters += waiter
            waitTimer.schedule({ expire(waiter) }, wait, TimeUnit.MILLISECONDS)
            return waiter.future
        }
        return CompletableFuture.completedFuture(message(staleRead(command, minIndex)))
    }

    private fun staleRead(command: JsonNode, minIndex: Long): Map<String, Any?> = replica.consistentRead {
        require(replica.lastApplied >= minIndex + 1) { "Replica behind requested position" }
        val reply = documents.staleRead(command)
        if (command.path("raft").asBoolean()) reply + ("raft" to raftStatus()) else reply
    }

    /**
     * This member's view of its group, for the console. Log positions are counted like the replica's
     * applied position (Ratis index + 1), so `commit` and `applied` can be compared directly.
     */
    private fun raftStatus(): Map<String, Any?> {
        val division = server.get().getDivision(groupId)
        val info = division.info
        return mapOf("role" to info.currentRole.name.lowercase(), "term" to info.currentTerm,
            "leader" to info.leaderId?.toString(), "last" to division.raftLog.nextIndex,
            "commit" to division.raftLog.lastCommittedIndex + 1,
            // The oldest log entry kept, and the last snapshot: the log before it has been dropped.
            "logStart" to division.raftLog.startIndex + 1,
            "snapshot" to stateMachineStorage.latestSnapshot?.termIndex?.index?.let { it + 1 },
            "peers" to division.group.peers.map { it.id.toString() }.sorted())
    }

    @Synchronized
    override fun close() {
        waiters.forEach { it.future.completeExceptionally(IOException("State machine closed")) }
        waiters.clear()
        lifeCycle.checkStateAndClose<IOException> { if (snapshots.isInitialized()) snapshots.value.close() }
        super.close()
    }
}
