package kotoy.raft

import kotoy.sql.TableWrites
import kotoy.sql.SqlSession
import kotoy.storage.MutationBatch
import org.apache.ratis.protocol.Message
import org.apache.ratis.protocol.RaftClientRequest
import org.apache.ratis.statemachine.TransactionContext
import org.apache.ratis.statemachine.impl.BaseStateMachine
import org.apache.ratis.util.LifeCycle.State
import java.io.IOException
import java.util.concurrent.CompletableFuture

internal class DatabaseStateMachine(open: () -> ReplicaSnapshots) : BaseStateMachine() {
    private val snapshots = lazy(open)
    private val empty = MutationBatch(emptyList())
    private val replica get() = snapshots.value.replica

    override fun getStateMachineStorage() = snapshots.value.storage

    override fun initialize(server: org.apache.ratis.server.RaftServer, id: org.apache.ratis.protocol.RaftGroupId,
        storage: org.apache.ratis.server.storage.RaftStorage) {
        super.initialize(server, id, storage)
        stateMachineStorage.init(storage)
        resumeFromSnapshot()
    }

    @Synchronized
    override fun reinitialize() = resumeFromSnapshot()

    private fun resumeFromSnapshot() {
        lifeCycle.transition(State.STARTING)
        snapshots.value.restore(groupId.uuid)?.let(::setLastAppliedTermIndex)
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

    override fun startTransaction(request: RaftClientRequest): TransactionContext {
        try {
            decodeCommand(request.message.content)
        } catch (failure: Exception) {
            throw IOException("Invalid command: ${failure.message}", failure)
        }
        return super.startTransaction(request)
    }

    @Synchronized
    override fun applyTransaction(trx: TransactionContext): CompletableFuture<Message> {
        val entry = trx.logEntry
        val position = entry.index + 1
        val result = when (val command = decodeCommand(entry.stateMachineLogEntry.logData)) {
            is ReplicatedCommand.Record -> {
                replica.apply(position, empty)
                mapOf("index" to position, "value" to replica.rangeRecord(command.key))
            }
            is ReplicatedCommand.Page -> {
                replica.apply(position, empty)
                mapOf("index" to position, "rows" to replica.rangePage(command.start, command.exclusive, command.end, command.limit))
            }
            is ReplicatedCommand.Compare -> mapOf("index" to position, "matched" to
                replica.compareRangeRecords(position, command.expected, command.updates))
            ReplicatedCommand.Barrier -> {
                replica.apply(position, empty)
                mapOf("term" to entry.term, "index" to position)
            }
            is ReplicatedCommand.Receipt -> {
                replica.apply(position, empty)
                mapOf("index" to position, "receipt" to replica.receipt(command.id))
            }
            is ReplicatedCommand.Commit -> {
                val outcome = when {
                    entry.term != command.term -> "term_changed"
                    command.observed.mutations.any { replica.get(it.key) != it.value } -> "conflict"
                    else -> "ok"
                }
                replica.applyRequest(position, if (outcome == "ok") command.writes else empty, command.id, outcome)
            }
            is ReplicatedCommand.TableWrite -> {
                var record: kotoy.storage.Mutation? = null
                val outcome = replica.receipt(command.id)?.result ?: try {
                    record = requireNotNull(TableWrites.plan(replica, command.sql, command.params)) {
                        "Expected CREATE TABLE or INSERT into a user table"
                    }
                    "ok"
                } catch (e: IllegalArgumentException) {
                    e.message ?: "Invalid table write"
                } catch (e: ArithmeticException) {
                    "Numeric value out of range"
                } catch (e: org.apache.calcite.sql.parser.SqlParseException) {
                    "Invalid INSERT syntax"
                }
                replica.applyTableRequest(position, record, command.id, outcome)
            }
            is ReplicatedCommand.Update -> replica.applyRequest(position, command.batch, command.id, "ok")
            is ReplicatedCommand.Get -> {
                replica.apply(position, empty)
                checkNotNull(replica.readAtLeast(command.key, position))
            }
        }
        updateLastAppliedTermIndex(entry.term, entry.index)
        return CompletableFuture.completedFuture(Message.valueOf(json.writeValueAsString(result)))
    }

    @Synchronized
    override fun notifyTermIndexUpdated(term: Long, index: Long) {
        // Ratis counts configuration and metadata entries from zero. The replica starts at one.
        replica.apply(index + 1, empty)
        super.notifyTermIndexUpdated(term, index)
    }

    override fun query(request: Message): CompletableFuture<Message> =
        CompletableFuture.failedFuture(IOException("Strong reads require a committed get command"))

    @Synchronized
    override fun queryStale(request: Message, minIndex: Long): CompletableFuture<Message> {
        return try {
            val command = json.readTree(request.content.newInput())
            val result = replica.consistentRead {
                val index = replica.lastApplied
                require(index >= minIndex + 1) { "Replica behind requested position" }
                if (index < command.path("minimum").asLong(0)) return@consistentRead mapOf("behind" to index)
                when (command.string("op")) {
                    "tables" -> mapOf("index" to index, "tables" to SqlSession(replica).use { it.tables() })
                    "get" -> mapOf("index" to index, "value" to replica.get(command.string("key")))
                    "query" -> {
                        val bindings = command.path("params")
                        require(bindings.isArray)
                        val sql = command.string("sql")
                        require(sql.trimStart().startsWith("SELECT", ignoreCase = true)) { "Expected SELECT" }
                        val rows = SqlSession(replica).use { it.query(sql, bindings.map { p -> json.treeToValue(p, Any::class.java) }) }
                        mapOf("index" to index, "result" to rows)
                    }
                    else -> error("Unknown replica read operation")
                }
            }
            CompletableFuture.completedFuture(Message.valueOf(json.writeValueAsString(result)))
        } catch (failure: Exception) {
            CompletableFuture.failedFuture(IOException(failure.message, failure))
        }
    }

    @Synchronized
    override fun close() {
        lifeCycle.checkStateAndClose<IOException> { if (snapshots.isInitialized()) snapshots.value.close() }
        super.close()
    }
}
