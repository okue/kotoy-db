package kotoy.topology

import java.util.concurrent.TimeUnit

/**
 * Adds half of the configured round trip before and after each cross-region call, so loopback
 * processes behave as if they were in distant regions. Calls within a region are not delayed.
 */
internal class Wan(private val topology: Topology, private val home: String) {
    fun <T> call(target: String, block: () -> T): T {
        val half = TimeUnit.MILLISECONDS.toNanos(topology.rttMs(home, target)) / 2
        if (half > 0) TimeUnit.NANOSECONDS.sleep(half)
        try {
            return block()
        } finally {
            if (half > 0) TimeUnit.NANOSECONDS.sleep(half)
        }
    }
}
