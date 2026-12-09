package kotoy.partition

import org.apache.ratis.conf.RaftProperties
import org.apache.ratis.grpc.GrpcConfigKeys
import kotoy.storage.RocksReplica
import kotoy.topology.raftGroup
import kotoy.topology.splitAddress
import org.apache.ratis.protocol.RaftPeerId
import org.apache.ratis.server.RaftServer
import org.apache.ratis.server.RaftServerConfigKeys
import org.apache.ratis.server.storage.RaftStorage
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardOpenOption.CREATE_NEW
import java.util.UUID

/** What every member of an account applies the same way: indexed paths and how much history to keep. */
internal data class PartitionOptions(
    /** Container name to the paths it indexes. */
    val indexes: Map<String, List<String>> = emptyMap(),
    /** Change feed entries kept besides those some region has yet to apply. */
    val feedRetention: Long = 1_000,
    /** Log entries after which the member snapshots its state and drops the log before it. */
    val snapshotEntries: Long = 10_000,
    /** Whether a write region accepts writes only under a lease from the control plane (automatic failover). */
    val leases: Boolean = false,
)

/** The log is dropped a segment at a time once a snapshot covers it; small segments let it go sooner. */
internal fun memberProperties() = RaftProperties().also {
    RaftServerConfigKeys.Log.setSegmentSizeMax(it, org.apache.ratis.util.SizeInBytes.valueOf("1MB"))
}

/**
 * Starts one member. [addresses] lists the group's members (`host:port`) as this member first knows them;
 * once it has joined, the group's own configuration in the log decides who belongs. The directory must be
 * empty or hold the same group and member at the same address. The member listens on the port of its
 * address, on [bind] if given (such as 0.0.0.0 behind NAT), else on the host of its address.
 */
internal fun startMember(directory: Path, groupId: UUID, member: Int, addresses: Map<Int, String>,
    options: PartitionOptions = PartitionOptions(), parameters: org.apache.ratis.conf.Parameters? = null,
    properties: RaftProperties = memberProperties(), bind: String? = null): RaftServer {
    val address = requireNotNull(addresses[member]) { "Member $member has no address" }
    val (host, port) = splitAddress(address)
    val group = raftGroup(groupId, addresses)
    Files.createDirectories(directory)
    val identity = directory.resolve("kotoy-raft-v3")
    val configuration = "$groupId\n$member\n$address\n"
    val newMember = Files.list(directory).use { it.findAny().isEmpty }
    if (newMember) {
        Files.writeString(identity, configuration, CREATE_NEW)
    }
    require(Files.isRegularFile(identity) && Files.readString(identity) == configuration) {
        "Expected an empty directory or the same Raft group and member at the same address ($address)"
    }
    RaftServerConfigKeys.setStorageDir(properties, listOf(directory.resolve("log").toFile()))
    RaftServerConfigKeys.Log.Appender.setInstallSnapshotEnabled(properties, true)
    RaftServerConfigKeys.Log.setPurgeUptoSnapshotIndex(properties, true)
    RaftServerConfigKeys.Log.setPurgePreservationLogNum(properties, 0)
    RaftServerConfigKeys.Log.setPurgeGap(properties, 1)
    RaftServerConfigKeys.Snapshot.setCreationGap(properties, 1)
    RaftServerConfigKeys.Snapshot.setAutoTriggerEnabled(properties, true)
    RaftServerConfigKeys.Snapshot.setAutoTriggerThreshold(properties, options.snapshotEntries)
    GrpcConfigKeys.Server.setHost(properties, bind ?: host)
    GrpcConfigKeys.Server.setPort(properties, port)
    val server = RaftServer.newBuilder().setServerId(RaftPeerId.valueOf("n$member"))
        .setGroup(group).setParameters(parameters)
        .setOption(if (newMember) RaftStorage.StartupOption.FORMAT else RaftStorage.StartupOption.RECOVER)
        .setProperties(properties).setStateMachine(PartitionStateMachine(options) { ReplicaSnapshots(directory, RocksReplica::open) }).build()
    try {
        server.start()
        return server
    } catch (failure: Throwable) {
        try { server.close() } catch (cleanup: Throwable) { failure.addSuppressed(cleanup) }
        throw failure
    }
}
