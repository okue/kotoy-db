package kotoy.partition

import org.apache.ratis.conf.RaftProperties
import org.apache.ratis.grpc.GrpcConfigKeys
import kotoy.storage.RocksReplica
import kotoy.topology.localGroup
import org.apache.ratis.protocol.RaftGroup
import org.apache.ratis.protocol.RaftGroupId
import org.apache.ratis.protocol.RaftPeer
import org.apache.ratis.protocol.RaftPeerId
import org.apache.ratis.server.RaftServer
import org.apache.ratis.server.RaftServerConfigKeys
import org.apache.ratis.server.storage.RaftStorage
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardOpenOption.CREATE_NEW
import java.util.UUID

/** Starts one member. The directory must be empty or hold the same group, member and ports. */
internal fun startMember(directory: Path, groupId: UUID, member: Int, ports: List<Int>, parameters: org.apache.ratis.conf.Parameters? = null,
    properties: RaftProperties = RaftProperties()): RaftServer {
    val group = localGroup(groupId, member, ports)
    Files.createDirectories(directory)
    val identity = directory.resolve("kotoy-raft-v1")
    val configuration = "$groupId\n$member\n${ports.joinToString(",")}\n"
    val newMember = Files.list(directory).use { it.findAny().isEmpty }
    if (newMember) {
        Files.writeString(identity, configuration, CREATE_NEW)
    }
    require(Files.isRegularFile(identity) && Files.readString(identity) == configuration) {
        "Expected an empty directory or the same Raft group, member and ports"
    }
    RaftServerConfigKeys.setStorageDir(properties, listOf(directory.resolve("log").toFile()))
    RaftServerConfigKeys.Log.Appender.setInstallSnapshotEnabled(properties, true)
    RaftServerConfigKeys.Log.setPurgeUptoSnapshotIndex(properties, true)
    RaftServerConfigKeys.Log.setPurgePreservationLogNum(properties, 0)
    RaftServerConfigKeys.Log.setPurgeGap(properties, 1)
    RaftServerConfigKeys.Snapshot.setCreationGap(properties, 1)
    GrpcConfigKeys.Server.setHost(properties, "127.0.0.1")
    GrpcConfigKeys.Server.setPort(properties, ports[member - 1])
    val server = RaftServer.newBuilder().setServerId(RaftPeerId.valueOf("n$member"))
        .setGroup(group).setParameters(parameters)
        .setOption(if (newMember) RaftStorage.StartupOption.FORMAT else RaftStorage.StartupOption.RECOVER)
        .setProperties(properties).setStateMachine(PartitionStateMachine { ReplicaSnapshots(directory, RocksReplica::open) }).build()
    try {
        server.start()
        return server
    } catch (failure: Throwable) {
        try { server.close() } catch (cleanup: Throwable) { failure.addSuppressed(cleanup) }
        throw failure
    }
}
