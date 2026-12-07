package kotoy.storage

import java.util.UUID

data class RequestReceipt(val index: Long, val result: String)

data class ReplicaRead(val index: Long, val value: String?)

/** Applies committed log entries for a single replication group. Indexes start at one. */
interface ReplicatedStateMachine : KeyValueReader, TableRecords, AutoCloseable {
    /** Replicated records used by range routing and commit recovery; separate from user KV. */
    fun rangeRecord(key: String): String?
    fun rangePage(start: String, exclusive: Boolean, end: String, limit: Int): Map<String, String>
    fun compareRangeRecords(index: Long, expected: MutationBatch, updates: MutationBatch): Boolean

    fun checkpoint(destination: java.nio.file.Path)
    val lastApplied: Long
    /** Null means the replica is behind. A missing key yields a ReplicaRead with a null value. */
    fun readAtLeast(key: String, minimumIndex: Long): ReplicaRead?
    fun receipt(requestId: UUID): RequestReceipt?
    /** A request ID identifies one logical operation throughout the lifetime of this group. */
    fun applyRequest(index: Long, batch: MutationBatch, requestId: UUID, result: String): RequestReceipt

    fun applyTableRequest(index: Long, record: Mutation?, requestId: UUID, result: String): RequestReceipt

    /** Returns false for an already applied index. Gaps fail without modifying state. */
    fun apply(index: Long, batch: MutationBatch): Boolean
}
