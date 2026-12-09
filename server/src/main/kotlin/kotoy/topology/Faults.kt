package kotoy.topology

import java.io.IOException
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.FileTime

/** The environment variable that names the file of injected network partitions. */
internal const val FAULTS_ENV = "KOTOY_FAULTS"

/**
 * Network partitions injected for tests. `KOTOY_FAULTS` names a JSON file such as
 * `{"cut": [["tokyo", "osaka"], ["tokyo", "witness"]]}`: calls between the two sites of a pair fail as if the
 * network dropped them, in both directions. A site is a region (its members and the drivers of its clients),
 * or the site a control plane replica runs in (`--site`). Every process checks the file at most every 50 ms,
 * so a test cuts and heals the network by rewriting it. Without the variable, nothing is ever cut.
 *
 * Calls check their own link: drivers and members before calling another region, control plane replicas before
 * calling a region's members, members and drivers before calling a control plane replica over HTTP, and each
 * control plane replica on the Raft messages it receives from the others.
 */
internal object Faults {
    private val path: Path? = System.getenv(FAULTS_ENV)?.trim()?.takeIf(String::isNotEmpty)?.let(Path::of)
    @Volatile private var cuts: Set<Set<String>> = emptySet()
    private var stamp: Pair<FileTime, Long>? = null
    private var checkedAt: Long? = null

    /** Whether the network between sites [a] and [b] is cut. */
    fun cut(a: String, b: String): Boolean {
        if (path == null || a == b) return false
        reload()
        return setOf(a, b) in cuts
    }

    /** Fails like a dropped connection when [a] and [b] are cut apart. */
    fun check(a: String, b: String) {
        if (cut(a, b)) throw IOException("No route from $a to $b (injected network partition)")
    }

    @Synchronized
    private fun reload() {
        val now = System.nanoTime()
        if (checkedAt?.let { now - it < 50_000_000 } == true) return
        checkedAt = now
        val file = path ?: return
        try {
            val latest = if (Files.exists(file)) Files.getLastModifiedTime(file) to Files.size(file) else null
            if (latest == stamp) return
            cuts = if (latest == null) emptySet() else json.readTree(file.toFile()).path("cut").map { pair ->
                pair.map { it.asText() }.toSet()
            }.filter { it.size == 2 }.toSet()
            stamp = latest
        } catch (_: Exception) {
            // A file being rewritten: keep the last cuts and read it again on the next check.
        }
    }
}
