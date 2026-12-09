"""Operations on a running account: failover, membership changes, snapshots and secondary indexes."""
import tempfile
import time
import unittest
from pathlib import Path

from kotoydb import LocalAccount
from test_client import get, post, wait_until


def caught_up(client, partition=0):
    """Whether every region has applied the write region's last LSN of the partition."""
    row = client.status()[partition]
    lsns = {state.get("lsn") for state in row.values()}
    return len(lsns) == 1 and None not in lsns


class FailoverTest(unittest.TestCase):
    """tokyo writes the partition until it moves to osaka: planned, then forced by a tokyo outage."""

    def test_planned_failover_moves_writes_without_losing_any(self):
        with tempfile.TemporaryDirectory() as tmp, \
                LocalAccount(tmp, regions=("tokyo", "osaka"), partitions=1, members=1, rtt_ms={"tokyo/osaka": 20}) as account:
            with account.client("tokyo") as tokyo:
                orders = tokyo.container("orders")
                for i in range(5):
                    orders.upsert_item({"id": f"o{i}", "customerId": "c1", "n": i})
                moved = account.failover(0, "osaka")
                self.assertEqual((moved["from"], moved["to"], moved["epoch"], moved["undone"]), ("tokyo", "osaka", 1, {"tokyo": 0}))
                self.assertEqual((account.write_region(0), account.epoch(0)), ("osaka", 1))
                # The same session writes on: its driver now sends writes to osaka.
                written = orders.upsert_item({"id": "after", "customerId": "c1", "n": 5})
                self.assertEqual(written["_lsn"], 6)
                wait_until(lambda: caught_up(tokyo), message="tokyo to replay osaka's feed")
                status = tokyo.status()[0]
                self.assertEqual((status["tokyo"]["mode"], status["osaka"]["mode"]), ("replica", "writer"))
                self.assertEqual(len(orders.read_partition("c1", consistency="eventual")), 6)
            with account.client("osaka") as osaka:
                # osaka commits its own writes now, without a round trip to tokyo.
                trace = post(account.console() + "api/execute", {"region": "osaka", "op": "upsert", "container": "orders",
                                                                 "trace": True, "doc": {"id": "x", "customerId": "c1"}})
                self.assertEqual([(s["op"], s["region"]) for s in trace["trace"]["steps"] if s["kind"] == "log"],
                                 [("doc_write", "osaka")])
                self.assertEqual(osaka.container("orders").read_item("o3", "c1")["n"], 3)
            account.failover(0, "tokyo")
            self.assertEqual((account.write_region(0), account.epoch(0)), ("tokyo", 2))
            self.assertEqual([e["kind"] for e in account.events()], ["failover", "failover"])

    def test_automatic_failover_takes_over_and_undoes_what_tokyo_never_sent(self):
        with tempfile.TemporaryDirectory() as tmp, \
                LocalAccount(tmp, regions=("tokyo", "osaka"), partitions=1, members=1, auto_failover=2,
                             rtt_ms={"tokyo/osaka": 20}) as account:
            with account.client("tokyo") as tokyo, account.client("osaka") as osaka:
                tokyo.container("orders").upsert_item({"id": "kept", "customerId": "c1"})
                wait_until(lambda: caught_up(tokyo), message="osaka to have the first write")
                # osaka is down, so the next write stays in tokyo alone; then tokyo goes down and osaka comes back.
                account.stop_node("osaka", 1)
                tokyo.container("orders").upsert_item({"id": "unsent", "customerId": "c1"})
                account.stop_node("tokyo", 1)
                account.start_node("osaka", 1)
                # A write from osaka waits out the failover and lands in osaka.
                started = time.monotonic()
                written = osaka.container("orders").upsert_item({"id": "during", "customerId": "c1"})
                self.assertLess(time.monotonic() - started, 30)
                self.assertEqual(written["_lsn"], 2)
                self.assertEqual((account.write_region(0), account.epoch(0)), ("osaka", 1))
                # The control plane records the failover once it has also tried to tell tokyo, which is down.
                wait_until(lambda: account.events(), message="the failover event")
                self.assertEqual(account.events()[0]["reason"], "automatic")
                # tokyo comes back as a replica: it undoes "unsent" and replays osaka's history.
                account.start_node("tokyo", 1)
                wait_until(lambda: [e["kind"] for e in account.events()][-1:] == ["rejoined"], timeout=60,
                           message="tokyo to rejoin")
                wait_until(lambda: caught_up(osaka), timeout=30, message="tokyo to catch up")
                ids = {item["id"] for item in tokyo.container("orders").read_partition("c1", consistency="eventual")}
                self.assertEqual(ids, {"kept", "during"})
                lost = account.lost_writes(0, "tokyo")
                self.assertEqual([w["id"] for entry in lost for w in entry["writes"]], ["unsent"])


class MembershipTest(unittest.TestCase):
    """A region gains a member, loses one and replaces one, while it keeps serving."""

    def test_members_join_leave_and_get_replaced(self):
        with tempfile.TemporaryDirectory() as tmp, \
                LocalAccount(tmp, regions=("local",), partitions=2, members=3, snapshot_entries=40) as account:
            with account.client("local") as client:
                orders = client.container("orders")
                # Large items fill several log segments, which snapshots then let Raft drop.
                for i in range(60):
                    orders.upsert_item({"id": f"o{i}", "customerId": f"c{i % 6}", "n": i, "pad": "x" * 60_000})
                # Snapshots drop the early log, so a new member gets a snapshot, not the whole log.
                taken = account.snapshot()
                self.assertTrue(all(row["snapshot"] for row in taken))
                self.assertEqual(account.add_member("local"), 4)
                self.assertEqual(account.members_of("local"), [1, 2, 3, 4])
                rows = get(account.console() + "api/status")
                for row in rows:
                    self.assertEqual({m["member"] for m in row["regions"]["local"]}, {1, 2, 3, 4})
                    self.assertTrue(all(m["raft"]["peers"] == ["n1", "n2", "n3", "n4"] for m in row["regions"]["local"]))
                    self.assertTrue(all(m["raft"]["logStart"] > 1 for m in row["regions"]["local"] if m["member"] != 4))
                wait_until(lambda: all(len(client._call("read_partition", container="orders", partition_key=f"c{k}",
                                                        member=4, consistency="eventual")["items"]) == 10 for k in range(6)),
                           message="n4 to hold every item")
                account.remove_member("local", 2)
                self.assertEqual(account.members_of("local"), [1, 3, 4])
                self.assertFalse((Path(tmp) / "local" / "n2").exists())
                self.assertNotIn("local/2", account.node_states())
                orders.upsert_item({"id": "after-remove", "customerId": "c0"})
                self.assertEqual(account.replace_member("local", 1), 5)
                self.assertEqual(account.members_of("local"), [3, 4, 5])
                # Two of three members keep the groups going.
                account.stop_node("local", 3)
                orders.upsert_item({"id": "after-replace", "customerId": "c0"})
                self.assertEqual(len(orders.read_partition("c0")), 12)
                self.assertEqual([e["kind"] for e in account.events()],
                                 ["member_added", "member_removed", "member_added", "member_removed"])


class IndexTest(unittest.TestCase):
    """A query on an indexed path reads only the items the index points to."""

    def test_queries_use_the_index(self):
        containers = {"orders": {"partitionKey": "/customerId", "indexes": ["/status", "/total"]}}
        with tempfile.TemporaryDirectory() as tmp, \
                LocalAccount(tmp, regions=("local",), partitions=2, members=1, containers=containers) as account:
            with account.client("local") as client:
                orders = client.container("orders")
                for i in range(40):
                    orders.upsert_item({"id": f"o{i}", "customerId": f"c{i % 5}", "total": i,
                                        "status": "open" if i % 10 == 0 else "paid"})
            url = account.console()

            def query(text):
                return post(url + "api/execute", {"region": "local", "op": "query", "container": "orders", "query": text})["result"]

            open_orders = query("SELECT VALUE c.id FROM c WHERE c.status = 'open'")
            self.assertEqual(sorted(open_orders["items"]), ["o0", "o10", "o20", "o30"])
            self.assertEqual(set(open_orders["indexes"].values()), {"/status"})
            self.assertEqual(sum(open_orders["scanned"].values()), 4)
            big = query("SELECT VALUE c.id FROM c WHERE c.total >= 35 ORDER BY c.total")
            self.assertEqual(big["items"], ["o35", "o36", "o37", "o38", "o39"])
            self.assertEqual(sum(big["scanned"].values()), 5)
            everything = query("SELECT VALUE COUNT(1) FROM c WHERE c.id != 'x'")
            self.assertEqual(everything["items"], [40])
            self.assertEqual(set(everything["indexes"].values()), {None})
            self.assertEqual(sum(everything["scanned"].values()), 40)


class SettingsTest(unittest.TestCase):
    def test_settings_edited_in_topology_json_apply_when_the_account_opens_again(self):
        with tempfile.TemporaryDirectory() as tmp:
            account = LocalAccount(tmp, regions=("local",), partitions=1, members=1)
            with account:
                pass
            # The control plane keeps the topology in its own log; reopening commits the settings the file changed.
            account.topology(consistency="bounded")
            with account:
                self.assertEqual(get(account.console() + "api/topology")["consistency"], "bounded")
                with account.client("local") as client:
                    self.assertEqual(client.container("orders").upsert_item({"id": "o1", "customerId": "c1"})["id"], "o1")


if __name__ == "__main__":
    unittest.main()
