package kotoy.launch

import kotoy.topology.Topology
import kotoy.topology.json
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder

class ControlStoreTest {
    @get:Rule val folder = TemporaryFolder()

    /** tokyo writes the one partition; osaka replays it. A write region keeps a 1 s lease with automatic failover. */
    private fun topology(automaticFailover: Boolean = true) = Topology.parse(json.readTree("""
        {"regions": ["tokyo", "osaka"], "containers": {"orders": {"partitionKey": "/customerId"}},
         ${if (automaticFailover) "\"automaticFailover\": {\"afterMs\": 2000}," else ""}
         "partitions": [{"tokyo": {"group": "00000000-0000-0000-0000-000000000001", "members": {"1": "127.0.0.1:7100"}},
                         "osaka": {"group": "00000000-0000-0000-0000-000000000002", "members": {"1": "127.0.0.1:7101"}}}]}
    """))

    private fun waitUntil(what: String, condition: () -> Boolean) {
        val deadline = System.nanoTime() + 30_000_000_000
        while (!condition()) {
            check(System.nanoTime() < deadline) { "timed out waiting for $what" }
            Thread.sleep(50)
        }
    }

    @Test fun oneReplicaCommitsEveryChangeAndKeepsItAcrossARestart() {
        val directory = folder.newFolder().toPath()
        ControlStore(directory, controlConfig(directory, null, null, null), topology()).use { store ->
            assertEquals(1, store.awaitTopology(30_000).version)
            waitUntil("leadership") { store.isLeader }
            store.update { it.withWriter(0, "osaka", 1) }
            store.register("http://127.0.0.1:8080/")
            waitUntil("registration") { store.current().controls.isNotEmpty() }
            store.event(mapOf("kind" to "failover"))
            // Every version lands in topology.json, where kotoy start's members read it.
            assertEquals(listOf("osaka"), Topology.load(directory.resolve("topology.json")).writeRegions)
        }
        ControlStore(directory, controlConfig(directory, null, null, null), null).use { store ->
            val topology = store.awaitTopology(30_000)
            assertEquals(listOf("osaka") to listOf(1L), topology.writeRegions to topology.epochs)
            assertEquals("http://127.0.0.1:8080/", topology.controls.getValue(1).url)
            assertEquals(3, topology.version)
            assertEquals(listOf("failover"), store.events().map { it["kind"] })
        }
    }

    @Test fun aChangeMadeFromAnOutdatedTopologyIsMadeAgainFromTheNewOne() {
        val directory = folder.newFolder().toPath()
        ControlStore(directory, controlConfig(directory, null, null, null), topology()).use { store ->
            store.awaitTopology(30_000)
            waitUntil("leadership") { store.isLeader }
            var calls = 0
            store.update { seen ->
                calls++
                // Another change commits after this one read the topology: this one must not overwrite it.
                if (calls == 1) store.update { it.withWriter(0, "osaka", 1) }
                seen.withWriter(0, seen.writeRegion(0), seen.epoch(0) + 1)
            }
            assertEquals(2, calls)
            assertEquals(listOf("osaka") to listOf(2L), store.current().let { it.writeRegions to it.epochs })
        }
    }

    @Test fun onlyTheRegionTheTopologyNamesGetsALease() {
        val directory = folder.newFolder().toPath()
        ControlStore(directory, controlConfig(directory, null, null, null), topology()).use { store ->
            store.awaitTopology(30_000)
            waitUntil("leadership") { store.isLeader }
            assertTrue(store.lease(0, "tokyo", 0).path("granted").asBoolean())
            assertEquals(1000L, store.lease(0, "tokyo", 0).path("ms").asLong())
            assertFalse(store.lease(0, "osaka", 0).path("granted").asBoolean())
            store.update { it.withWriter(0, "osaka", 1) }
            assertFalse(store.lease(0, "tokyo", 0).path("granted").asBoolean())
            assertTrue(store.lease(0, "osaka", 1).path("granted").asBoolean())
        }
        val manual = folder.newFolder().toPath()
        ControlStore(manual, controlConfig(manual, null, null, null), topology(automaticFailover = false)).use { store ->
            store.awaitTopology(30_000)
            waitUntil("leadership") { store.isLeader }
            assertFalse(store.lease(0, "tokyo", 0).path("granted").asBoolean())
        }
    }

    @Test fun aLeaderCutOffFromTheOthersStopsGrantingLeasesBeforeTheyCanElectAnother() {
        val ports = freePorts(3)
        val peers = mapOf(1 to "127.0.0.1:${ports[0]}", 2 to "127.0.0.1:${ports[1]}", 3 to "127.0.0.1:${ports[2]}")
        val stores = (1..3).map { id ->
            val directory = folder.newFolder().toPath()
            ControlStore(directory, controlConfig(directory, id, "site$id", peers), if (id == 1) topology() else null)
        }
        try {
            stores.forEach { it.awaitTopology(60_000) }
            waitUntil("a leader") { stores.count { it.isLeader } == 1 }
            val leader = stores.single { it.isLeader }
            assertTrue(leader.lease(0, "tokyo", 0).path("granted").asBoolean())
            stores.filter { it !== leader }.forEach { it.close() }
            val cut = System.nanoTime()
            // Its read alone would still succeed: Ratis answers from the commit index the majority confirmed earlier.
            waitUntil("the lease to be refused") { runCatching { leader.lease(0, "tokyo", 0) }.isFailure }
            val refusedAfterMs = (System.nanoTime() - cut) / 1_000_000
            assertTrue("refused after $refusedAfterMs ms", refusedAfterMs < ELECTION_MIN_MS)
        } finally {
            stores.forEach { runCatching { it.close() } }
        }
    }

    @Test fun threeReplicasAgreeAndAnotherLeadsWhenTheLeaderStops() {
        val ports = freePorts(3)
        val peers = mapOf(1 to "127.0.0.1:${ports[0]}", 2 to "127.0.0.1:${ports[1]}", 3 to "127.0.0.1:${ports[2]}")
        val directories = List(3) { folder.newFolder().toPath() }
        val stores = (1..3).map { id ->
            val directory = directories[id - 1]
            ControlStore(directory, controlConfig(directory, id, "site$id", peers), if (id == 1) topology() else null)
        }.toMutableList()
        try {
            stores.forEach { it.awaitTopology(60_000) }
            waitUntil("a leader") { stores.count { it.isLeader } == 1 }
            val leader = stores.single { it.isLeader }
            val follower = stores.first { !it.isLeader }
            assertThrows(NotLeader::class.java) { follower.update { it.withWriter(0, "osaka", 1) } }
            assertThrows(NotLeader::class.java) { follower.lease(0, "tokyo", 0) }
            leader.update { it.withWriter(0, "osaka", 1) }
            waitUntil("every replica to apply the change") { stores.all { it.current().writeRegion(0) == "osaka" } }
            leader.close()
            stores.remove(leader)
            waitUntil("a new leader") { stores.count { it.isLeader } == 1 }
            stores.single { it.isLeader }.update { it.withWriter(0, "tokyo", 2) }
            waitUntil("both remaining replicas to apply it") { stores.all { it.current().epoch(0) == 2L } }
        } finally {
            stores.forEach { runCatching { it.close() } }
        }
    }
}
