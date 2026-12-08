package kotoy.launch

import com.fasterxml.jackson.databind.node.ObjectNode
import kotoy.console.ConsoleServer
import kotoy.console.ProcessControl
import kotoy.gateway.Gateway
import kotoy.topology.Topology
import kotoy.topology.json
import kotoy.topology.strength
import java.lang.management.ManagementFactory
import java.net.InetAddress
import java.net.ServerSocket
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

/** The shape of a new account: every partition gets one Raft group per region with [members] members. */
internal data class Shape(
    val regions: List<String> = listOf("local"),
    val members: Int = 1,
    val partitions: Int = 1,
    val consistency: String = "session",
    /** `tokyo/osaka` to a simulated round trip in milliseconds. */
    val rttMs: Map<String, Long> = emptyMap(),
    /** Write regions given to the partitions in turn: p0 gets the first, p1 the second, and so on. */
    val writeRegions: List<String> = listOf(regions.first()),
) {
    init {
        require(regions.isNotEmpty() && regions.distinct().size == regions.size) { "Expected distinct regions" }
        require(members in setOf(1, 3)) { "--members must be 1 or 3" }
        require(partitions in 1..64) { "--partitions must be between 1 and 64" }
        strength(consistency)
        require(writeRegions.isNotEmpty() && writeRegions.all(regions::contains)) { "--write-regions must name regions" }
        require(partitions >= writeRegions.size) { "--write-regions names more regions than there are partitions" }
        require(rttMs.all { (pair, ms) -> pair.split('/').let { it.size == 2 && it.all(regions::contains) } && ms >= 0 }) {
            "--rtt pairs must name two of the regions, such as tokyo/osaka=10"
        }
    }

    /** A topology.json with free loopback ports and new group IDs, and one container, orders on /customerId. */
    fun topology(): ObjectNode {
        val ports = freePorts(regions.size * members * partitions).iterator()
        return json.createObjectNode().apply {
            put("writeRegion", writeRegions.first())
            putArray("regions").apply { regions.forEach(::add) }
            put("consistency", consistency)
            putObject("boundedStaleness").put("versions", 100).put("seconds", 5.0)
            putObject("simulatedRttMs").apply { rttMs.forEach { (pair, ms) -> put(pair, ms) } }
            putObject("containers").putObject("orders").put("partitionKey", "/customerId")
            putArray("partitions").apply {
                repeat(partitions) { partition ->
                    addObject().apply {
                        put("writeRegion", writeRegions[partition % writeRegions.size])
                        for (region in regions) {
                            putObject(region).put("group", UUID.randomUUID().toString())
                                .putArray("ports").apply { repeat(members) { add(ports.next()) } }
                        }
                    }
                }
            }
        }
    }
}

/** Ports the system has just handed out on loopback; they are all held open together so none repeats. */
private fun freePorts(count: Int): List<Int> {
    val sockets = List(count) { ServerSocket(0, 1, InetAddress.getLoopbackAddress()) }
    return try { sockets.map { it.localPort } } finally { sockets.forEach(ServerSocket::close) }
}

/**
 * Runs every member of an account as a child `kotoy node` process, one per region member, each hosting every
 * partition. It stops, starts, pauses (SIGSTOP) and resumes (SIGCONT) them on request, like crashes and long
 * pauses. A member's data stays in `DIRECTORY/REGION/nMEMBER` and its output in `DIRECTORY/logs`.
 */
internal class Launcher(private val directory: Path, private val topology: Topology) : ProcessControl, AutoCloseable {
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
        require(member in 1..topology.members) { "Member must be between 1 and ${topology.members}" }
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
    override fun processes(): Map<String, String> = topology.regions.flatMap { region ->
        (1..topology.members).map { member ->
            "$region/$member" to when {
                processes[region to member]?.isAlive != true -> "stopped"
                region to member in paused -> "paused"
                else -> "running"
            }
        }
    }.toMap()

    override fun act(region: String, member: Int, action: String) {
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
            (1..topology.members).map { member -> Triple(region, member, start(region, member) ?: 0L) }
        }
        for ((region, member, offset) in started) {
            while (!readyLine(log(region, member), offset)) {
                val process = synchronized(this) { processes[region to member] }
                check(process?.isAlive == true) { "$region n$member exited; see ${log(region, member)}" }
                check(System.nanoTime() < deadline) { "$region n$member did not start; see ${log(region, member)}" }
                Thread.sleep(100)
            }
        }
        val left = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime()).coerceAtLeast(1_000)
        Gateway(topology, topology.regions.first()).use {
            it.execute(json.createObjectNode().put("op", "ready").put("timeout_ms", left))
        }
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

/**
 * `kotoy start`: opens the account in [directory], or creates one there with [shape] when it holds no
 * topology.json yet, starts every member and the console, and runs until it is stopped.
 */
internal fun runStart(directory: Path, shape: Shape?, consolePort: Int) {
    require(consolePort in 0..65535) { "Invalid console port" }
    val home = directory.toAbsolutePath().normalize()
    val topologyPath = home.resolve("topology.json")
    if (Files.exists(topologyPath)) {
        require(shape == null) { "$topologyPath exists; only --console-port applies to an existing account" }
    } else {
        Files.createDirectories(home)
        json.writerWithDefaultPrettyPrinter().writeValue(topologyPath.toFile(), (shape ?: Shape()).topology())
    }
    val topology = Topology.load(topologyPath)
    val stopped = CountDownLatch(1)
    val closed = CountDownLatch(1)
    Runtime.getRuntime().addShutdownHook(Thread { stopped.countDown(); closed.await() })
    val launcher = Launcher(home, topology)
    var console: ConsoleServer? = null
    try {
        val shapeText = topology.regions.joinToString(", ") { "$it x${topology.members}" }
        println("starting $shapeText with ${topology.partitions.size} partition(s) in $home")
        launcher.startAll(timeoutMs = 90_000)
        console = ConsoleServer(topology, consolePort, launcher)
        println(json.writeValueAsString(mapOf("ready" to true, "console" to console.url, "directory" to home.toString())))
        System.out.flush()
        stopped.await()
    } finally {
        try {
            console?.close()
            launcher.close()
        } finally {
            closed.countDown()
        }
    }
}
