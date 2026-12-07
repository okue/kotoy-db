package kotoy.cli

import kotoy.console.runConsole
import kotoy.gateway.runGateway
import kotoy.node.runNode
import java.nio.file.Path
import kotlin.system.exitProcess

private val usage = """
    usage:
      kotoy node TOPOLOGY.json DIRECTORY REGION MEMBER   run member MEMBER of every partition in REGION
      kotoy gateway TOPOLOGY.json REGION [MEMBER]        serve one client session (JSON Lines on stdin/stdout)
      kotoy console TOPOLOGY.json PORT                   serve the web console on 127.0.0.1:PORT (0 picks a port)

    A topology with one region and one member per group is a standalone account.
""".trimIndent()

fun main(args: Array<String>) {
    if (args.isEmpty() || args[0] in setOf("-h", "--help", "help")) {
        println(usage)
        return
    }
    try {
        val rest = args.drop(1)
        when (args[0]) {
            "node" -> {
                require(rest.size == 4) { usage }
                runNode(Path.of(rest[0]), Path.of(rest[1]), rest[2], rest[3].toInt())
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
