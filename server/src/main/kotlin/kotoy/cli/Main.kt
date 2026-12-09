package kotoy.cli

import kotoy.console.runConsole
import kotoy.driver.runDriver
import kotoy.launch.ReplicaOptions
import kotoy.launch.Shape
import kotoy.launch.runAccount
import kotoy.node.runNode
import java.nio.file.Files
import java.nio.file.Path
import java.util.logging.Level
import java.util.logging.Logger
import kotlin.system.exitProcess

private val usage = """
    usage:
      kotoy start DIRECTORY [options]              run the account in DIRECTORY, every member on this machine
      kotoy control DIRECTORY --hosts ... [options]
                                                   run the account's control plane and console; members run on their hosts
      kotoy node ACCOUNT DIRECTORY REGION MEMBER [--bind HOST]
                                                   run member MEMBER of every partition in REGION
      kotoy driver ACCOUNT REGION [MEMBER]         serve one client session (JSON Lines on stdin/stdout)
      kotoy console ACCOUNT [--listen ADDRESS]     serve a web console without the control plane (no failover or member changes)

    ACCOUNT is the control plane's URL (http://HOST:PORT/), several separated by commas when it has replicas, or the
    account's topology.json on this machine. A control plane that listens beyond loopback wants a token: set
    KOTOY_TOKEN, or read it from DIRECTORY/token.

    start and control options (all but --listen shape a new account; reopen an existing one without them):
      --listen [HOST:]PORT     where the console and the HTTP API listen (default: 127.0.0.1:0, a free port)
      --regions A,B,...        regions (default: local)
      --write-regions A,B,...  the region that commits each partition's writes, given to p0, p1, ... in turn
                               (default: the first region for every partition)
      --members 1|3            members per Raft group (default: 1)
      --partitions N           physical partitions (default: 1, or one per write region)
      --consistency LEVEL      strong, bounded, session, prefix or eventual (default: session)
      --rtt A/B=MS,...         simulated round trip between two regions, in milliseconds
      --auto-failover SECONDS  move a partition's writes to another region once the control plane has seen
                               no leader in its write region this long (default: off; the console can still move them)
      --indexes /PATH,...      paths of the orders container to keep in a secondary index
      --hosts R=HOST,...       control only, instead of --regions and --members: one entry per member, in member
                               order, such as tokyo=10.0.0.1,tokyo=10.0.0.2,osaka=10.0.1.1. A member listens on one
                               port per partition, from HOST:PORT if given, else from 7100

    control plane replicas (control only; each replica is a kotoy control with its own DIRECTORY):
      --peers ID=HOST:PORT,... the Raft address of every replica, the same on each, such as
                               1=10.0.0.9:7090,2=10.0.1.9:7090,3=10.0.2.9:7090 (default: one replica on loopback)
      --id ID                  which of the peers this replica is
      --site NAME              where this replica runs, such as tokyo (default: control)
                               One replica creates the account (with --hosts); the others start without it.

    node options:
      --bind HOST              the interface to listen on, such as 0.0.0.0 (default: the host of its address)
""".trimIndent()

private val shapeOptions = setOf("regions", "write-regions", "members", "partitions", "consistency", "rtt", "auto-failover",
    "indexes", "hosts")

private val replicaOptions = setOf("peers", "id", "site")

/** `1=10.0.0.9:7090,2=10.0.1.9:7090` as replica number to Raft address. */
private fun peers(text: String): Map<Int, String> = text.split(',').map(String::trim).filter(String::isNotEmpty).associate { entry ->
    val (id, address) = entry.split('=', limit = 2).also { require(it.size == 2) { "--peers looks like 1=10.0.0.9:7090,2=10.0.1.9:7090" } }
    requireNotNull(id.trim().toIntOrNull()) { "--peers numbers the replicas: 1=HOST:PORT" } to address.trim()
}

/** Splits `DIRECTORY --name value --other=value` into positional arguments and options. */
private fun options(args: List<String>, known: Set<String>): Pair<List<String>, Map<String, String>> {
    val positional = mutableListOf<String>()
    val options = linkedMapOf<String, String>()
    val rest = args.iterator()
    for (arg in rest) {
        if (!arg.startsWith("--")) {
            positional += arg
            continue
        }
        val name = arg.removePrefix("--").substringBefore('=')
        require(name in known) { "Unknown option --$name\n\n$usage" }
        options[name] = if ('=' in arg) arg.substringAfter('=') else {
            require(rest.hasNext()) { "--$name needs a value" }
            rest.next()
        }
    }
    return positional to options
}

/** `tokyo=10.0.0.1,tokyo=10.0.0.2,osaka=10.0.1.1` as region to hosts, regions in the order they first appear. */
private fun hosts(text: String): Map<String, List<String>> {
    val hosts = LinkedHashMap<String, MutableList<String>>()
    for (entry in text.split(',').map(String::trim).filter(String::isNotEmpty)) {
        val (region, host) = entry.split('=', limit = 2).also { require(it.size == 2 && it.all(String::isNotBlank)) { "--hosts looks like tokyo=10.0.0.1,osaka=10.0.1.1" } }
        hosts.getOrPut(region.trim()) { mutableListOf() } += host.trim()
    }
    return hosts
}

private fun shape(options: Map<String, String>): Shape? {
    if (options.keys.none { it in shapeOptions }) return null
    val defaults = Shape()
    val hosts = options["hosts"]?.let(::hosts)
    require(hosts == null || "regions" !in options && "members" !in options) { "--hosts names the regions and members itself" }
    val regions = hosts?.keys?.toList() ?: options["regions"]?.split(',')?.map(String::trim) ?: defaults.regions
    val writeRegions = options["write-regions"]?.split(',')?.map(String::trim) ?: listOf(regions.first())
    return Shape(
        regions = regions,
        writeRegions = writeRegions,
        members = options["members"]?.let { requireNotNull(it.toIntOrNull()) { "--members must be 1 or 3" } } ?: defaults.members,
        partitions = options["partitions"]?.let { requireNotNull(it.toIntOrNull()) { "--partitions must be a number" } }
            ?: maxOf(defaults.partitions, writeRegions.size),
        consistency = options["consistency"] ?: defaults.consistency,
        rttMs = options["rtt"]?.split(',')?.associate { pair ->
            val (regions, ms) = pair.split('=', limit = 2).also { require(it.size == 2) { "--rtt looks like tokyo/osaka=10" } }
            regions.trim() to requireNotNull(ms.trim().toLongOrNull()) { "--rtt looks like tokyo/osaka=10" }
        } ?: defaults.rttMs,
        automaticFailoverSeconds = options["auto-failover"]?.let { requireNotNull(it.toLongOrNull()) { "--auto-failover takes seconds" } },
        indexes = options["indexes"]?.split(',')?.map(String::trim)?.filter(String::isNotEmpty) ?: emptyList(),
        hosts = hosts,
    )
}

fun main(args: Array<String>) {
    // Keep gRPC's start-up notices out of the output; warnings still show.
    Logger.getLogger("").level = Level.WARNING
    if (args.isEmpty() || args[0] in setOf("-h", "--help", "help")) {
        println(usage)
        return
    }
    try {
        val rest = args.drop(1)
        when (args[0]) {
            "start", "control" -> {
                val (positional, options) = options(rest, shapeOptions + replicaOptions + "listen")
                require(positional.size == 1) { usage }
                val launch = args[0] == "start"
                require(!launch || "hosts" !in options) { "kotoy start runs every member on this machine; --hosts is for kotoy control" }
                require(!launch || options.keys.none(replicaOptions::contains)) { "kotoy start runs one control plane replica; --peers is for kotoy control" }
                val directory = Path.of(positional[0])
                require(launch || Files.exists(directory.resolve("control.json")) || "hosts" in options || "peers" in options) {
                    "kotoy control needs --hosts for a new account"
                }
                val replica = ReplicaOptions(options["id"]?.let { requireNotNull(it.toIntOrNull()) { "--id is a number" } },
                    options["site"], options["peers"]?.let(::peers))
                runAccount(directory, shape(options), options["listen"] ?: "127.0.0.1:0", launch, replica)
            }
            "node" -> {
                val (positional, options) = options(rest, setOf("bind"))
                require(positional.size == 4) { usage }
                val member = requireNotNull(positional[3].toIntOrNull()) { "MEMBER is a number" }
                runNode(positional[0], Path.of(positional[1]), positional[2], member, options["bind"])
                exitProcess(0)
            }
            "driver" -> {
                require(rest.size in 2..3) { usage }
                runDriver(rest[0], rest[1], rest.getOrNull(2)?.toInt())
            }
            "console" -> {
                val (positional, options) = options(rest, setOf("listen"))
                require(positional.size == 1) { usage }
                runConsole(positional[0], options["listen"] ?: "127.0.0.1:0")
            }
            else -> throw IllegalArgumentException(usage)
        }
    } catch (e: Exception) {
        System.err.println("kotoy: " + (e.message ?: e.javaClass.simpleName))
        exitProcess(1)
    }
}
