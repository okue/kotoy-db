package kotoy.topology

import java.io.IOException
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption.ATOMIC_MOVE
import java.nio.file.StandardCopyOption.REPLACE_EXISTING
import java.time.Duration

/** A control plane URL with one trailing slash, so that the same replica is always spelled the same way. */
internal fun controlUrl(url: String): String = url.trim().trimEnd('/') + "/"

/**
 * The account's topology as the control plane serves it at `GET /api/topology`, for a process on another host.
 *
 * It reads the topology once at start, then keeps a request waiting in a control plane replica (long poll) that
 * returns as soon as a newer version exists, so a failover or a new member reaches it within one round trip.
 * Any replica answers: [bases] are the URLs given, and the topology lists the others ([Topology.controls]), so
 * the process moves to another replica when the one it asks does not answer. It only ever takes a newer
 * version, since a replica cut off from the others may still serve an old one. While no replica answers, it
 * keeps the last topology it had: reads and writes go on, only changes stop arriving. With a [cache] file it can
 * also start without the control plane, from the last topology it saw. [token] goes in every request as a bearer
 * token. [home] is the caller's site, for injected network partitions ([Faults]).
 */
internal class RemoteTopology(bases: List<String>, private val token: String?, private val cache: Path? = null,
    private val home: String? = null) : TopologySource, AutoCloseable {
    private val given = bases.map(::controlUrl).distinct().also { require(it.isNotEmpty()) { "Expected a control plane URL" } }
    private val http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build()
    @Volatile private var preferred = given.first()
    @Volatile private var cached: Topology? = null
    init {
        cached = try {
            fetchAny(after = null, waitMs = 0)
        } catch (e: IOException) {
            cache?.takeIf(Files::exists)?.let(Topology::load)
                ?: throw IOException("Cannot read the topology from ${given.joinToString()}: ${e.message ?: e.javaClass.simpleName}", e)
        }
        save(checkNotNull(cached))
    }
    @Volatile private var fetchedAt = System.nanoTime()
    @Volatile private var running = true
    private val watcher = Thread.ofPlatform().daemon().name("topology-watch").start {
        while (running) {
            try {
                accept(fetch(preferred, after = current().version, waitMs = 25_000))
            } catch (_: Exception) {
                if (!running) return@start
                next()
                try { Thread.sleep(500) } catch (_: InterruptedException) { return@start }
            }
        }
    }

    /** The URLs to ask: those given, then the replicas the topology lists. */
    private fun candidates(): List<String> = (given + cached?.controls?.values?.map { controlUrl(it.url) }.orEmpty()).distinct()

    /** Moves on to the next replica after [preferred]. */
    private fun next() {
        val urls = candidates()
        preferred = urls[(urls.indexOf(preferred) + 1).mod(urls.size)]
    }

    /** Asks each replica in turn, from the preferred one, until one answers. */
    private fun fetchAny(after: Long?, waitMs: Long): Topology {
        var failure: IOException? = null
        repeat(candidates().size) {
            try {
                return fetch(preferred, after, waitMs)
            } catch (e: IOException) {
                failure = e
                next()
            }
        }
        throw checkNotNull(failure)
    }

    private fun fetch(base: String, after: Long?, waitMs: Long): Topology {
        val site = cached?.controls?.values?.firstOrNull { controlUrl(it.url) == base }?.site
        if (home != null && site != null) Faults.check(home, site)
        val endpoint = base + "api/topology"
        val uri = URI.create(if (after == null) endpoint else "$endpoint?after=$after&wait_ms=$waitMs")
        val request = HttpRequest.newBuilder(uri).timeout(Duration.ofMillis(waitMs + 5_000)).GET()
            .apply { token?.let { header("Authorization", "Bearer $it") } }.build()
        val response = try {
            http.send(request, HttpResponse.BodyHandlers.ofByteArray())
        } catch (e: InterruptedException) {
            Thread.currentThread().interrupt()
            throw IOException("Interrupted", e)
        }
        when (response.statusCode()) {
            200 -> return Topology.parse(json.readTree(response.body()))
            401 -> throw IOException("The control plane wants a token: set $TOKEN_ENV")
            else -> throw IOException("The control plane answered HTTP ${response.statusCode()}")
        }
    }

    /** Takes [next] if it is newer: a replica that lags or is cut off from the others may serve an older one. */
    private fun accept(next: Topology) {
        fetchedAt = System.nanoTime()
        synchronized(this) {
            if (next.version <= current().version) return
            cached = next
        }
        save(next)
    }

    /** Keeps [topology] in the cache file, replacing it atomically. */
    private fun save(topology: Topology) {
        val file = cache ?: return
        try {
            Files.createDirectories(file.toAbsolutePath().parent)
            val temp = Files.createTempFile(file.toAbsolutePath().parent, ".topology-", ".tmp")
            try {
                json.writerWithDefaultPrettyPrinter().writeValue(temp.toFile(), topology.toJson())
                Files.move(temp, file, ATOMIC_MOVE, REPLACE_EXISTING)
            } finally {
                Files.deleteIfExists(temp)
            }
        } catch (_: IOException) {
            // The cache only helps a later start; the topology in memory is what counts.
        }
    }

    override fun current(): Topology = checkNotNull(cached)

    /** Asks a replica now, at most every 200 ms; keeps the last topology when none answers. */
    override fun refresh(): Topology {
        if (System.nanoTime() - fetchedAt < 200_000_000) return current()
        try {
            accept(fetchAny(after = null, waitMs = 0))
        } catch (_: IOException) {
            fetchedAt = System.nanoTime()
        }
        return current()
    }

    override fun close() {
        running = false
        watcher.interrupt()
    }
}
