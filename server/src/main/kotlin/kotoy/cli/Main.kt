package kotoy.cli

import kotoy.console.runConsole
import kotoy.gateway.runGateway
import kotoy.launch.Shape
import kotoy.launch.runStart
import kotoy.node.runNode
import java.nio.file.Path
import java.util.logging.Level
import java.util.logging.Logger
import kotlin.system.exitProcess

private val usage = """
    usage:
      kotoy start DIRECTORY [options]                    run the account in DIRECTORY and its web console
      kotoy node TOPOLOGY.json DIRECTORY REGION MEMBER   run member MEMBER of every partition in REGION
      kotoy gateway TOPOLOGY.json REGION [MEMBER]        serve one client session (JSON Lines on stdin/stdout)
      kotoy console TOPOLOGY.json PORT                   serve the web console on 127.0.0.1:PORT (0 picks a port)

    start options (all but --console-port only shape a new account; an existing one keeps its topology.json):
      --regions A,B,...        regions (default: local)
      --write-regions A,B,...  the region that commits each partition's writes, given to p0, p1, ... in turn
                               (default: the first region for every partition)
      --members 1|3            members per Raft group (default: 1)
      --partitions N           physical partitions (default: 1, or one per write region)
      --consistency LEVEL      strong, bounded, session, prefix or eventual (default: session)
      --rtt A/B=MS,...         simulated round trip between two regions, in milliseconds
      --console-port PORT      web console port on 127.0.0.1 (default: 0, a free port)
""".trimIndent()

private val shapeOptions = setOf("regions", "write-regions", "members", "partitions", "consistency", "rtt")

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

private fun shape(options: Map<String, String>): Shape? {
    if (options.keys.none { it in shapeOptions }) return null
    val defaults = Shape()
    val regions = options["regions"]?.split(',')?.map(String::trim) ?: defaults.regions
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
            "start" -> {
                val (positional, options) = options(rest, shapeOptions + "console-port")
                require(positional.size == 1) { usage }
                val port = options["console-port"]?.let { requireNotNull(it.toIntOrNull()) { "Invalid console port" } } ?: 0
                runStart(Path.of(positional[0]), shape(options), port)
            }
            "node" -> {
                require(rest.size == 4) { usage }
                runNode(Path.of(rest[0]), Path.of(rest[1]), rest[2], rest[3].toInt())
                exitProcess(0)
            }
            "gateway" -> {
                require(rest.size in 2..3) { usage }
                runGateway(Path.of(rest[0]), rest[1], rest.getOrNull(2)?.toInt() ?: 1)
            }
            "console" -> {
                require(rest.size == 2) { usage }
                runConsole(Path.of(rest[0]), rest[1].toInt())
            }
            else -> throw IllegalArgumentException(usage)
        }
    } catch (e: Exception) {
        System.err.println("kotoy: " + (e.message ?: e.javaClass.simpleName))
        exitProcess(1)
    }
}
