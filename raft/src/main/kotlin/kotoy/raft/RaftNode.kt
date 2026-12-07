package kotoy.raft

import org.apache.ratis.client.RaftClient
import org.apache.ratis.retry.RetryPolicies
import org.apache.ratis.conf.RaftProperties
import org.apache.ratis.grpc.GrpcConfigKeys
import com.fasterxml.jackson.databind.node.ObjectNode
import kotoy.storage.rocks.RocksReplica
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
import java.util.concurrent.CountDownLatch

internal fun localGroup(groupId: UUID, member: Int, ports: List<Int>): RaftGroup {
    require(ports.size == 3 && ports.distinct().size == 3 && ports.all { it in 1..65535 }) {
        "Expected three distinct loopback ports"
    }
    require(member in 1..3) { "Member must be 1, 2 or 3" }
    val peers = ports.mapIndexed { index, port ->
        RaftPeer.newBuilder().setId("n${index + 1}").setAddress("127.0.0.1:$port").build()
    }
    return RaftGroup.valueOf(RaftGroupId.valueOf(groupId), peers)
}

internal fun startNode(directory: Path, groupId: UUID, member: Int, ports: List<Int>, parameters: org.apache.ratis.conf.Parameters? = null,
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
        .setProperties(properties).setStateMachine(DatabaseStateMachine { ReplicaSnapshots(directory, RocksReplica::open) }).build()
    try {
        server.start()
        return server
    } catch (failure: Throwable) {
        try { server.close() } catch (cleanup: Throwable) { failure.addSuppressed(cleanup) }
        throw failure
    }
}

private fun runSession(client: ClusterClient) {
    println("""{"ready":true}""")
    System.`in`.bufferedReader(Charsets.UTF_8).forEachLine { line ->
        val reply = try {
            mapOf("result" to client.execute(json.readTree(line)))
        } catch (e: Exception) {
            mapOf("error" to (e.message ?: e.javaClass.simpleName))
        }
        println(json.writeValueAsString(reply))
    }
}

private fun kvCommand(args: Array<String>): ObjectNode {
    val op = args[0].removePrefix("--")
    val expected = when (op) {
        "get" -> 7
        "put" -> 9
        else -> 8
    }
    require(args.size == expected) { "Expected KEY for get, REQUEST_UUID KEY [VALUE] for updates" }
    val command = json.createObjectNode().put("op", op)
    if (op == "get") return command.put("key", args[6])
    command.put("id", UUID.fromString(args[6]).toString()).put("key", args[7])
    if (op == "put") command.put("value", args[8])
    return command
}

private fun runAdmin(operation: String, group: RaftGroup, member: Int) {
    val peer = RaftPeerId.valueOf("n$member")
    RaftClient.newBuilder().setRaftGroup(group).setProperties(RaftProperties())
        .setRetryPolicy(RetryPolicies.noRetry()).build().use { client ->
            if (operation == "--snapshot") {
                val reply = client.getSnapshotManagementApi(peer).create(30_000)
                check(reply.isSuccess) { "Snapshot failed: ${reply.exception}" }
                println(reply.logIndex)
            } else {
                val reply = client.getGroupManagementApi(peer).info(group.groupId)
                check(reply.isSuccess) { "Status request failed: ${reply.exception}" }
                val committed = reply.logInfoProto.committed
                println("n$member ${reply.roleInfoProto.role} committed=${committed.index} term=${committed.term}")
            }
        }
}

fun main(args: Array<String>) {
    if (args.firstOrNull() == "--console") {
        require(args.size == 7) { "kotoy-raft --console DIRECTORY GROUP_UUID HTTP_PORT PORT1 PORT2 PORT3" }
        runConsole(Path.of(args[1]), UUID.fromString(args[2]), args[3].toInt(), args.drop(4).map(String::toInt))
        return
    }
    if (args.firstOrNull() == "--ranges") {
        require(args.size == 2) { "kotoy-raft --ranges TOPOLOGY.json" }
        kotoy.raft.range.rangeSession(Path.of(args[1]))
        return
    }
    require(args.size >= 6) { "kotoy-raft DIRECTORY|--status|--get|--put|--delete GROUP_UUID MEMBER PORT1 PORT2 PORT3 [arguments]" }
    val groupId = UUID.fromString(args[1])
    val member = args[2].toInt()
    val ports = args.slice(3..5).map(String::toInt)
    when (val operation = args[0]) {
        "--session" -> {
            require(args.size == 6)
            ClusterClient(localGroup(groupId, member, ports), member).use(::runSession)
        }
        "--get", "--put", "--delete" -> {
            val command = kvCommand(args)
            ClusterClient(localGroup(groupId, member, ports), member).use { println(it.execute(command)) }
        }
        "--status", "--snapshot" -> {
            require(args.size == 6)
            runAdmin(operation, localGroup(groupId, member, ports), member)
        }
        else -> {
            require(args.size == 6)
            val node = startNode(Path.of(operation), groupId, member, ports)
            Runtime.getRuntime().addShutdownHook(Thread { node.close() })
            println("Raft member n${args[2]} started in group ${args[1]}")
            CountDownLatch(1).await()
        }
    }
}
