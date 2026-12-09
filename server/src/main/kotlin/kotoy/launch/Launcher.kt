package kotoy.launch

import com.fasterxml.jackson.databind.node.ObjectNode
import kotoy.console.ConsoleServer
import kotoy.console.consoleToken
import kotoy.console.listenAddress
import kotoy.driver.Driver
import kotoy.topology.TOKEN_ENV
import kotoy.topology.Topology
import kotoy.topology.TopologySource
import kotoy.topology.hasPort
import kotoy.topology.isLoopback
import kotoy.topology.joinAddress
import kotoy.topology.json
import kotoy.topology.splitAddress
import kotoy.topology.strength
import java.lang.management.ManagementFactory
import java.net.InetAddress
import java.net.NetworkInterface
import java.net.ServerSocket
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

/**
 * The shape of a new account: every partition gets one Raft group per region with [members] members, on
 * loopback; or, with [hosts], one member per host listed for the region.
 */
internal data class Shape(
    val regions: List<String> = listOf("local"),
    val members: Int = 1,
    val partitions: Int = 1,
    val consistency: String = "session",
    /** `tokyo/osaka` to a simulated round trip in milliseconds. */
    val rttMs: Map<String, Long> = emptyMap(),
    /** Write regions given to the partitions in turn: p0 gets the first, p1 the second, and so on. */
    val writeRegions: List<String> = listOf(regions.first()),
    /** Seconds a write region may lack a working leader before another region takes over; null: never. */
    val automaticFailoverSeconds: Long? = null,
    /** Paths of `orders` kept in a secondary index, such as /status. */
    val indexes: List<String> = emptyList(),
    /** Region to the hosts of its members in member order, each `HOST` or `HOST:PORT`; null: [members] on loopback. */
    val hosts: Map<String, List<String>>? = null,
) {
    init {
        require(regions.isNotEmpty() && regions.distinct().size == regions.size) { "Expected distinct regions" }
        require(hosts != null || members in setOf(1, 3)) { "--members must be 1 or 3" }
        require(hosts == null || hosts.keys.toList() == regions && hosts.values.all { it.isNotEmpty() }) {
            "--hosts names every region and at least one host for each"
        }
        require(partitions in 1..64) { "--partitions must be between 1 and 64" }
        strength(consistency)
        require(writeRegions.isNotEmpty() && writeRegions.all(regions::contains)) { "--write-regions must name regions" }
        require(partitions >= writeRegions.size) { "--write-regions names more regions than there are partitions" }
        require(rttMs.all { (pair, ms) -> pair.split('/').let { it.size == 2 && it.all(regions::contains) } && ms >= 0 }) {
            "--rtt pairs must name two of the regions, such as tokyo/osaka=10"
        }
        require(automaticFailoverSeconds == null || automaticFailoverSeconds >= 1) { "--auto-failover needs at least 1 second" }
        require(indexes.all { it.startsWith("/") && it.length > 1 }) { "--indexes paths look like /status" }
    }

    /**
     * Each region's members, each with one address per partition. A member listens on consecutive ports: from
     * its own PORT, from 7100 past the other members on its host, or on free ports on loopback.
     */
    private fun addresses(): Map<String, List<List<String>>> {
        val wanted = hosts ?: regions.associateWith { List(members) { "127.0.0.1" } }
        val loopback = wanted.values.flatten().count { !hasPort(it) && isLoopback(it.removeSurrounding("[", "]")) }
        val free = freePorts(loopback * partitions).iterator()
        val next = HashMap<String, Int>()
        return wanted.mapValues { (_, entries) ->
            entries.map { entry ->
                if (hasPort(entry)) {
                    val (host, base) = splitAddress(entry)
                    List(partitions) { joinAddress(host, base + it) }
                } else {
                    val host = entry.removeSurrounding("[", "]")
                    if (isLoopback(host)) List(partitions) { joinAddress(host, free.next()) } else {
                        val base = next.getOrDefault(host, BASE_PORT).also { next[host] = it + partitions }
                        List(partitions) { joinAddress(host, base + it) }
                    }
                }
            }
        }
    }

    /** A topology.json with new group IDs and member addresses, and one container, orders on /customerId. */
    fun topology(): ObjectNode {
        val addresses = addresses()
        return json.createObjectNode().apply {
            putArray("regions").apply { regions.forEach(::add) }
            put("consistency", consistency)
            putObject("boundedStaleness").put("versions", 100).put("seconds", 5.0)
            putObject("simulatedRttMs").apply { rttMs.forEach { (pair, ms) -> put(pair, ms) } }
            automaticFailoverSeconds?.let { putObject("automaticFailover").put("afterMs", it * 1000) }
            putObject("containers").putObject("orders").put("partitionKey", "/customerId").apply {
                if (indexes.isNotEmpty()) putArray("indexes").apply { indexes.forEach(::add) }
            }
            putArray("partitions").apply {
                repeat(partitions) { partition ->
                    addObject().apply {
                        put("writeRegion", writeRegions[partition % writeRegions.size])
                        put("epoch", 0)
                        for (region in regions) {
                            putObject(region).put("group", UUID.randomUUID().toString()).putObject("members").apply {
                                addresses.getValue(region).forEachIndexed { index, member -> put((index + 1).toString(), member[partition]) }
                            }
                        }
                    }
                }
            }
        }
    }
}

/** Ports the system has just handed out on loopback; they are all held open together so none repeats. */
internal fun freePorts(count: Int): List<Int> {
    val sockets = List(count) { ServerSocket(0, 1, InetAddress.getLoopbackAddress()) }
    return try { sockets.map { it.localPort } } finally { sockets.forEach(ServerSocket::close) }
}

/**
 * Runs every member of an account as a child `kotoy node` process, one per region member, each hosting every
 * partition. It stops, starts, pauses (SIGSTOP) and resumes (SIGCONT) them on request, like crashes and long
 * pauses. A member's data stays in `DIRECTORY/REGION/nMEMBER` and its output in `DIRECTORY/logs`.
 */
internal class Launcher(private val directory: Path, private val topologies: TopologySource) : AutoCloseable {
    private val topology get() = topologies.current()
    private val topologyPath = directory.resolve("topology.json")
    private val processes = HashMap<Pair<String, Int>, Process>()
    private val paused = HashSet<Pair<String, Int>>()

    /** The same JVM, options and classpath as this process, so members run exactly this build. */
    private val java: List<String> = buildList {
        add(ProcessHandle.current().info().command().orElse(Path.of(System.getProperty("java.home"), "bin", "java").toString()))
        addAll(ManagementFactory.getRuntimeMXBean().inputArguments)
        add("-cp")
        add(System.getProperty("java.class.path"))
        add("kotoy.cli.MainKt")
    }

    fun log(region: String, member: Int): Path = directory.resolve("logs").resolve("$region-n$member.log")

    private fun requireMember(region: String, member: Int) {
        require(region in topology.regions) { "Unknown region $region" }
        require(member in topology.members(region)) { "Region $region has no member $member" }
    }

    /** Starts the member unless it runs. Returns where its new output begins in the log, or null if it ran. */
    @Synchronized
    fun start(region: String, member: Int): Long? {
        requireMember(region, member)
        if (processes[region to member]?.isAlive == true) return null
        val log = log(region, member)
        Files.createDirectories(log.parent)
        val offset = if (Files.exists(log)) Files.size(log) else 0L
        processes[region to member] = ProcessBuilder(java + listOf("node", topologyPath.toString(),
            directory.resolve(region).resolve("n$member").toString(), region, member.toString()))
            .redirectErrorStream(true)
            .redirectOutput(ProcessBuilder.Redirect.appendTo(log.toFile()))
            .also { it.environment()["KOTOY_LAUNCHER_PID"] = ProcessHandle.current().pid().toString() }
            .start()
        paused -= region to member
        return offset
    }

    /** Kills the member at once, like a crash. Its data stays, so [start] brings it back. */
    @Synchronized
    fun stop(region: String, member: Int) {
        requireMember(region, member)
        val process = processes.remove(region to member) ?: return
        paused -= region to member
        process.destroyForcibly()
        process.waitFor(10, TimeUnit.SECONDS)
    }

    /** Freezes the member with SIGSTOP, like a long GC pause: it holds its sockets but answers nothing. */
    @Synchronized
    fun pause(region: String, member: Int) {
        signal(region, member, "STOP")
        paused += region to member
    }

    @Synchronized
    fun resume(region: String, member: Int) {
        signal(region, member, "CONT")
        paused -= region to member
    }

    private fun signal(region: String, member: Int, name: String) {
        requireMember(region, member)
        val process = processes[region to member]?.takeIf { it.isAlive }
            ?: throw IllegalArgumentException("$region n$member is not running")
        val kill = ProcessBuilder("kill", "-$name", process.pid().toString()).inheritIO().start()
        check(kill.waitFor() == 0) { "kill -$name failed for $region n$member" }
    }

    @Synchronized
    fun processes(): Map<String, String> = topology.regions.flatMap { region ->
        topology.members(region).map { member ->
            "$region/$member" to when {
                processes[region to member]?.isAlive != true -> "stopped"
                region to member in paused -> "paused"
                else -> "running"
            }
        }
    }.toMap()

    fun act(region: String, member: Int, action: String) {
        when (action) {
            "start" -> start(region, member)
            "stop" -> stop(region, member)
            "pause" -> pause(region, member)
            "resume" -> resume(region, member)
            else -> throw IllegalArgumentException("Unknown action $action")
        }
    }

    /** Starts every member and waits until each says it is ready and every Raft group has a leader. */
    fun startAll(timeoutMs: Long) {
        val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs)
        val started = topology.regions.flatMap { region ->
            topology.members(region).map { member -> Triple(region, member, start(region, member) ?: 0L) }
        }
        for ((region, member, offset) in started) awaitReady(region, member, offset, deadline)
        val left = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime()).coerceAtLeast(1_000)
        Driver(topologies, topology.regions.first()).use {
            it.execute(json.createObjectNode().put("op", "ready").put("timeout_ms", left))
        }
    }

    private fun awaitReady(region: String, member: Int, offset: Long, deadline: Long) {
        while (!readyLine(log(region, member), offset)) {
            val process = synchronized(this) { processes[region to member] }
            check(process?.isAlive == true) { "$region n$member exited; see ${log(region, member)}" }
            check(System.nanoTime() < deadline) { "$region n$member did not start; see ${log(region, member)}" }
            Thread.sleep(100)
        }
    }

    /** Starts one member and waits until it says it is ready. */
    fun startAndWait(region: String, member: Int, timeoutMs: Long) {
        val offset = start(region, member) ?: return
        awaitReady(region, member, offset, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs))
    }

    /** Stops a member that left the account and deletes its data. Its log file stays. */
    fun remove(region: String, member: Int) {
        synchronized(this) {
            processes.remove(region to member)?.let { process ->
                process.destroyForcibly()
                process.waitFor(10, TimeUnit.SECONDS)
            }
            paused -= region to member
        }
        val data = directory.resolve(region).resolve("n$member")
        if (Files.exists(data)) Files.walk(data).use { paths -> paths.sorted(Comparator.reverseOrder()).forEach(Files::delete) }
    }

    private fun readyLine(log: Path, offset: Long): Boolean {
        if (!Files.exists(log)) return false
        Files.newInputStream(log).use { input ->
            input.skipNBytes(minOf(offset, Files.size(log)))
            return input.readAllBytes().toString(Charsets.UTF_8).contains("\"ready\":true")
        }
    }

    /** Asks every member to stop (SIGTERM, after SIGCONT for a paused one), and kills those that do not. */
    @Synchronized
    override fun close() {
        for ((key, process) in processes) {
            if (key in paused) ProcessBuilder("kill", "-CONT", process.pid().toString()).start().waitFor()
            process.destroy()
        }
        for (process in processes.values) {
            if (!process.waitFor(15, TimeUnit.SECONDS)) process.destroyForcibly().waitFor(5, TimeUnit.SECONDS)
        }
        processes.clear()
        paused.clear()
    }
}

/** Whether [host] is one of this machine's addresses, so that a member there can run here. */
private fun isLocal(host: String): Boolean = isLoopback(host) || try {
    InetAddress.getAllByName(host).any { it.isAnyLocalAddress || it.isLoopbackAddress || NetworkInterface.getByInetAddress(it) != null }
} catch (_: Exception) {
    false
}

/** Which control plane replica this process is: [id] of [peers] (`ID` to `HOST:PORT`), in [site]. */
internal data class ReplicaOptions(val id: Int? = null, val site: String? = null, val peers: Map<Int, String>? = null)

/**
 * Commits the settings an operator changed in [edited], the `topology.json` this replica had written, while it was
 * stopped. A file of another version was written before changes this replica had yet to apply: not an edit.
 */
private fun applyEdit(store: ControlStore, current: Topology, edited: Topology): Topology {
    if (edited.version != current.version) return current
    val next = current.withSettingsOf(edited)
    if (next.toJson() == current.toJson()) return current
    if (!store.propose(current.version, next)) {
        println("topology.json was not applied: the topology changed meanwhile; edit it again")
        return store.current()
    }
    println("applied the settings changed in topology.json")
    return store.await(current.version, 30_000)
}

/**
 * `kotoy start` ([launch]) and `kotoy control`: runs one replica of the account's control plane in [directory],
 * with its console on [listen], until it is stopped. `kotoy start` also runs every member here; under
 * `kotoy control` they run on their hosts.
 *
 * The control plane keeps the topology in its own Raft group, of one replica or of [replica]'s peers. A new
 * account starts from [shape], or from a `topology.json` already in [directory]; a replica that joins an
 * account other replicas created starts without either and receives the topology from them.
 */
internal fun runAccount(directory: Path, shape: Shape?, listen: String, launch: Boolean, replica: ReplicaOptions = ReplicaOptions()) {
    val address = listenAddress(listen)
    val home = directory.toAbsolutePath().normalize()
    val topologyPath = home.resolve("topology.json")
    val existing = Files.exists(home.resolve("control.json"))
    // The control plane rewrites topology.json as it replays its log: read an operator's edit first.
    val edited = if (existing && Files.exists(topologyPath)) Topology.load(topologyPath) else null
    val initial = when {
        existing -> null.also { require(shape == null) { "$home is an existing control plane replica; only --listen applies" } }
        Files.exists(topologyPath) -> Topology.load(topologyPath).also { require(shape == null) { "$topologyPath exists; only --listen applies" } }
        shape != null -> Topology.parse(shape.topology())
        replica.peers != null && replica.peers.size > 1 -> null // The replica that has --hosts creates it.
        else -> Topology.parse(Shape().topology())
    }
    val config = controlConfig(home, replica.id, replica.site, replica.peers)
    require(config.peers.size == 1 || address.address?.isLoopbackAddress == true || System.getenv(TOKEN_ENV)?.isNotBlank() == true) {
        "Control plane replicas share one token: set $TOKEN_ENV to the same value on every replica"
    }
    val token = consoleToken(address, home)
    val stopped = CountDownLatch(1)
    val closed = CountDownLatch(1)
    Runtime.getRuntime().addShutdownHook(Thread { stopped.countDown(); closed.await() })
    var store: ControlStore? = null
    var launcher: Launcher? = null
    var control: ControlPlane? = null
    var console: ConsoleServer? = null
    try {
        store = ControlStore(home, config, initial)
        if (!store.hasTopology() && config.peers.size > 1) {
            println("waiting for the topology from the other control plane replicas ${config.peers}")
            System.out.flush()
        }
        var topology = store.awaitTopology(if (config.peers.size > 1) 600_000 else 60_000)
        if (edited != null) topology = applyEdit(store, topology, edited)
        val members = topology.regions.flatMap { region -> topology.members(region).map { region to it } }
        if (launch) {
            val remote = members.map { (region, member) -> topology.host(region, member) }.distinct().filterNot(::isLocal)
            require(remote.isEmpty()) { "kotoy start runs every member on this machine, but $remote are not its addresses; run the account with kotoy control" }
            launcher = Launcher(home, store)
        }
        val shapeText = topology.regions.joinToString(", ") { "$it x${topology.members(it).size}" }
        println("starting $shapeText with ${topology.partitions.size} partition(s) in $home")
        launcher?.startAll(timeoutMs = 90_000)
        control = ControlPlane(store, launcher)
        console = ConsoleServer(store, address, control, token, config.site)
        store.register(console.url)
        if (launcher == null) {
            println("start each member on its host" + (if (token != null) ", with $TOKEN_ENV set to the token:" else ":"))
            for ((region, member) in members) {
                println("  ${topology.host(region, member)}: kotoy node ${console.url} DIRECTORY $region $member")
            }
        }
        val tokenSource = when {
            token == null -> null
            System.getenv(TOKEN_ENV)?.isNotBlank() == true -> TOKEN_ENV
            else -> home.resolve("token").toString()
        }
        println(json.writeValueAsString(mapOf("ready" to true, "console" to console.url, "directory" to home.toString(),
            "token" to tokenSource, "replica" to config.id, "site" to config.site)))
        System.out.flush()
        stopped.await()
    } finally {
        try {
            console?.close()
            control?.close()
            launcher?.close()
            store?.close()
        } finally {
            closed.countDown()
        }
    }
}
