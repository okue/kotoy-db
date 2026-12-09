package kotoy.topology

import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Assert.assertThrows
import org.junit.Test

class TopologyTest {
    /** Two partitions in tokyo, each member on its own host with one port per partition. */
    private fun topology(member2: List<String> = listOf("10.0.0.2:7100", "10.0.0.2:7101")) = Topology.parse(json.readTree("""
        {"regions": ["tokyo"], "containers": {"orders": {"partitionKey": "/customerId"}},
         "partitions": [
           {"tokyo": {"group": "00000000-0000-0000-0000-000000000001", "members": {"1": "10.0.0.1:7100", "2": "${member2[0]}"}}},
           {"tokyo": {"group": "00000000-0000-0000-0000-000000000002", "members": {"1": "10.0.0.1:7101", "2": "${member2[1]}"}}}]}
    """))

    @Test fun membersHaveAnAddressPerPartitionOnOneHost() {
        val topology = topology()
        assertEquals(listOf(1, 2), topology.members("tokyo"))
        assertEquals("10.0.0.2", topology.host("tokyo", 2))
        assertEquals("10.0.0.1:7101", topology.group(1, "tokyo").group().getPeer(peerId(1)).address)
        assertEquals(topology.toJson(), Topology.parse(topology.toJson()).toJson())
    }

    @Test fun rejectsAMemberSplitAcrossHostsAndSharedAddresses() {
        assertThrows(IllegalArgumentException::class.java) { topology(listOf("10.0.0.2:7100", "10.0.0.3:7101")) }
        assertThrows(IllegalArgumentException::class.java) { topology(listOf("10.0.0.1:7100", "10.0.0.1:7102")) }
        assertThrows(IllegalArgumentException::class.java) { topology(listOf("10.0.0.2", "10.0.0.2:7101")) }
    }

    @Test fun addressesSplitIntoHostAndPort() {
        assertEquals("db1.internal" to 7100, splitAddress("db1.internal:7100"))
        assertEquals("::1" to 7100, splitAddress("[::1]:7100"))
        assertEquals("[::1]:7100", joinAddress("::1", 7100))
        assertThrows(IllegalArgumentException::class.java) { splitAddress("::1:7100") }
        assertThrows(IllegalArgumentException::class.java) { splitAddress("host:70000") }
    }

    @Test fun removedMemberNumbersAreNotReused() {
        val topology = topology()
        assertEquals(3, topology.nextMember("tokyo"))
        val removed = topology.withMembers("tokyo", listOf(mapOf(1 to "10.0.0.1:7100"), mapOf(1 to "10.0.0.1:7101")))
        assertEquals(3, removed.nextMember("tokyo"))
        assertEquals(3, Topology.parse(removed.toJson()).nextMember("tokyo"))
    }

    @Test fun controlPlaneReplicasRoundTripAndTheLeaseFollowsAutomaticFailover() {
        val replicas = mapOf(1 to ControlEndpoint("tokyo", "http://10.0.0.9:8080/"), 2 to ControlEndpoint("osaka", "http://10.0.1.9:8080/"))
        val topology = topology().copy(controls = replicas)
        assertEquals(replicas, Topology.parse(topology.toJson()).controls)
        assertNull(topology.leaseMs)
        val automatic = Topology.parse((topology.toJson()).apply { putObject("automaticFailover").put("afterMs", 4000) })
        // A single region has nowhere to fail over to, so it needs no lease.
        assertNull(automatic.leaseMs)
        val twoRegions = json.readTree("""
            {"regions": ["tokyo", "osaka"], "containers": {"orders": {"partitionKey": "/customerId"}},
             "automaticFailover": {"afterMs": 4000},
             "partitions": [{"tokyo": {"group": "00000000-0000-0000-0000-000000000001", "members": {"1": "10.0.0.1:7100"}},
                             "osaka": {"group": "00000000-0000-0000-0000-000000000002", "members": {"1": "10.0.1.1:7100"}}}]}
        """)
        assertEquals(2000L, Topology.parse(twoRegions).leaseMs)
        assertEquals(listOf("osaka") to listOf(3L), Topology.parse(twoRegions).withWriter(0, "osaka", 3).let { it.writeRegions to it.epochs })
    }

    @Test fun anEditOfTopologyJsonChangesOnlySettings() {
        val current = topology().copy(controls = mapOf(1 to ControlEndpoint("tokyo", "http://10.0.0.9:8080/")))
        val edited = Topology.parse(current.toJson().put("consistency", "bounded").apply {
            remove("control")
            (path("containers").path("orders") as com.fasterxml.jackson.databind.node.ObjectNode).putArray("indexes").add("/status")
        })
        val next = current.withSettingsOf(edited)
        assertEquals("bounded", next.consistency)
        assertEquals(listOf("/status"), next.containers.getValue("orders").indexes)
        // The replicas the control plane registered stay, even when the edit dropped them.
        assertEquals(current.controls, next.controls)
        assertThrows(IllegalArgumentException::class.java) {
            current.withSettingsOf(current.withMembers("tokyo", listOf(mapOf(1 to "10.0.0.1:7100"), mapOf(1 to "10.0.0.1:7101"))))
        }
        assertThrows(IllegalArgumentException::class.java) { current.withSettingsOf(current.withWriter(0, "tokyo", 1)) }
    }
}
