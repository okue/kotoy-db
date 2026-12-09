import json
import tempfile
import time
import unittest
import urllib.error
import urllib.request
from uuid import uuid4

from kotoydb import Client, KotoyError, LocalAccount, WriteRejectedError

RTT_MS = 60


def wait_until(condition, timeout=15, message="condition"):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return
        time.sleep(0.05)
    raise AssertionError(f"timed out waiting for {message}")


def get(url, **headers):
    with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=30) as reply:
        return json.loads(reply.read())


def post(url, body, content_type="application/json"):
    request = urllib.request.Request(url, data=json.dumps(body).encode(), headers={"Content-Type": content_type})
    with urllib.request.urlopen(request, timeout=30) as reply:
        return json.loads(reply.read())


def resend(call, timeout=30):
    """Repeats a call that fails without a result, such as during a leader election."""
    deadline = time.monotonic() + timeout
    while True:
        try:
            return call()
        except WriteRejectedError:
            raise
        except KotoyError:
            if time.monotonic() > deadline:
                raise
            time.sleep(0.2)


class AccountTest(unittest.TestCase):
    """Two regions (tokyo writes, osaka reads) and two partitions: six JVMs, twelve Raft groups."""

    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        cls.account = LocalAccount(cls.tmp.name, regions=("tokyo", "osaka"), partitions=2,
                                   rtt_ms={"tokyo/osaka": RTT_MS}).start()

    @classmethod
    def tearDownClass(cls):
        cls.account.stop()
        cls.tmp.cleanup()

    def converged(self, client):
        rows = client.status()
        return all("error" not in row["osaka"] and row["osaka"]["lsn"] == row["tokyo"]["lsn"] for row in rows)

    def test_1_conditions_batches_and_retries(self):
        with self.account.client("tokyo") as client:
            orders = client.container("orders")
            created = orders.create_item({"id": "o1", "customerId": "c1", "total": 30})
            self.assertEqual(created["total"], 30)
            self.assertGreater(created["_lsn"], 0)
            with self.assertRaises(WriteRejectedError) as raised:
                orders.create_item({"id": "o1", "customerId": "c1"})
            self.assertEqual(raised.exception.status, "conflict")
            # The same id in another logical partition is a different item.
            orders.create_item({"id": "o1", "customerId": "c9"})

            with self.assertRaises(WriteRejectedError) as raised:
                orders.replace_item({"id": "o1", "customerId": "c1", "total": 40}, if_match=created["_lsn"] + 100)
            self.assertEqual(raised.exception.status, "precondition_failed")
            replaced = orders.replace_item({"id": "o1", "customerId": "c1", "total": 40}, if_match=created["_lsn"])
            self.assertEqual(orders.read_item("o1", "c1")["total"], 40)
            with self.assertRaises(WriteRejectedError):
                orders.delete_item("o1", "c1", if_match=created["_lsn"])
            orders.delete_item("o1", "c1", if_match=replaced["_lsn"])
            self.assertIsNone(orders.read_item("o1", "c1"))

            with self.assertRaises(WriteRejectedError) as raised:
                with orders.batch("c2") as batch:
                    batch.create_item({"id": "b1", "customerId": "c2"})
                    batch.replace_item({"id": "missing", "customerId": "c2"})
            self.assertEqual(raised.exception.status, "not_found")
            self.assertEqual(orders.read_partition("c2"), [])
            with orders.batch("c2") as batch:
                batch.create_item({"id": "b2", "customerId": "c2", "n": 2})
                batch.create_item({"id": "b1", "customerId": "c2", "n": 1})
            self.assertEqual(len({item["_lsn"] for item in batch.items}), 1)
            self.assertEqual([item["id"] for item in orders.read_partition("c2")], ["b1", "b2"])
            with self.assertRaisesRegex(KotoyError, "partition key"):
                with orders.batch("c2") as batch:
                    batch.create_item({"id": "x", "customerId": "other"})

            # Resending a request ID returns the first result instead of writing again.
            request = uuid4()
            first = orders.upsert_item({"id": "u", "customerId": "c3", "v": 1}, request_id=request)
            again = orders.upsert_item({"id": "u", "customerId": "c3", "v": 1}, request_id=request)
            self.assertEqual(first["_lsn"], again["_lsn"])

    def test_2_session_token_carries_reads_across_regions(self):
        with self.account.client("tokyo") as tokyo, self.account.client("osaka") as osaka:
            tokyo.container("orders").upsert_item({"id": "s1", "customerId": "session", "step": 1})
            osaka.session_token = tokyo.session_token
            # Read-your-writes in another region without waiting for replication.
            self.assertEqual(osaka.container("orders").read_item("s1", "session")["step"], 1)
            self.assertEqual(len(osaka.container("orders").read_partition("session")), 1)
            wait_until(lambda: osaka.container("orders").read_item("s1", "session", consistency="eventual"),
                       message="osaka replication")

    def test_3_requests_may_only_weaken_the_account_level(self):
        with self.account.client("osaka") as osaka:
            with self.assertRaisesRegex(KotoyError, "stronger than the account default"):
                osaka.container("orders").read_item("x", "y", consistency="strong")
            for level in ("session", "prefix", "eventual"):
                osaka.container("orders").read_item("x", "y", consistency=level)

    def test_4_strong_writes_wait_for_every_region(self):
        strong = self.account.topology("strong.json", consistency="strong")
        with Client(strong, "tokyo", executable=self.account.binary) as tokyo, \
                Client(strong, "osaka", executable=self.account.binary) as osaka:
            orders = tokyo.container("orders")
            elapsed = []
            for i in range(5):
                started = time.monotonic()
                item = orders.upsert_item({"id": f"strong{i}", "customerId": "strong", "i": i})
                elapsed.append(time.monotonic() - started)
                # Acknowledged means osaka already has it: no stale read is possible afterwards.
                self.assertEqual(osaka.container("orders").read_item(f"strong{i}", "strong",
                                                                     consistency="eventual")["_lsn"], item["_lsn"])
                self.assertEqual(osaka.container("orders").read_item(f"strong{i}", "strong")["i"], i)
            self.assertGreaterEqual(sorted(elapsed)[2], RTT_MS / 1000)

    def test_5_logical_partitions_spread_and_regions_converge(self):
        with self.account.client("tokyo") as tokyo:
            orders = tokyo.container("orders")
            for i in range(20):
                orders.upsert_item({"id": "spread", "customerId": f"customer-{i}"})
            self.assertTrue(all(row["tokyo"]["lsn"] > 0 for row in tokyo.status()))
            wait_until(lambda: self.converged(tokyo), message="regions to converge")

    def test_6_queries_route_by_partition_key_or_fan_out(self):
        with self.account.client("tokyo") as tokyo:
            orders = tokyo.container("orders")
            for i in range(8):
                orders.upsert_item({"id": f"q{i}", "customerId": f"query-{i % 4}", "total": i * 10, "kind": "query"})
            rows = orders.query_items("SELECT c.id, c.total FROM c WHERE c.kind = 'query' AND c.total >= @min "
                                      "ORDER BY c.total DESC", parameters={"@min": 30})
            self.assertEqual([row["id"] for row in rows], ["q7", "q6", "q5", "q4", "q3"])
            # Without a partition key every physical partition is asked; with one, only the partition holding it.
            spread = tokyo._call("query", container="orders", parameters=[],
                                 query="SELECT VALUE COUNT(1) FROM c WHERE c.kind = 'query'")
            self.assertEqual((spread["items"], len(spread["partitions"]), spread["partitionKey"]), ([8], 2, None))
            routed = tokyo._call("query", container="orders", query="SELECT VALUE c.id FROM c WHERE c.customerId = @pk",
                                 parameters=[{"name": "@pk", "value": "query-1"}])
            self.assertEqual((sorted(routed["items"]), len(routed["partitions"]), routed["partitionKey"]),
                             (["q1", "q5"], 1, "query-1"))
            groups = orders.query_items("SELECT c.customerId, SUM(c.total) AS total FROM c WHERE c.kind = 'query' "
                                        "GROUP BY c.customerId")
            self.assertEqual(sorted((g["customerId"], g["total"]) for g in groups),
                             [("query-0", 40), ("query-1", 60), ("query-2", 80), ("query-3", 100)])
            # Pages of max_item_count rows; a continuation resumes after its page, and None ends the query.
            by_total = "SELECT VALUE c.id FROM c WHERE c.kind = 'query' ORDER BY c.total"
            pages = list(orders.query_pages(by_total, max_item_count=3))
            self.assertEqual(pages, [["q0", "q1", "q2"], ["q3", "q4", "q5"], ["q6", "q7"]])
            self.assertEqual(pages[-1].continuation, None)
            resumed = next(orders.query_pages(by_total, max_item_count=3, continuation=pages[0].continuation))
            self.assertEqual(resumed, ["q3", "q4", "q5"])
            self.assertEqual(sorted(orders.query_items("SELECT VALUE c.id FROM c WHERE c.kind = 'query'", max_item_count=2)),
                             [f"q{i}" for i in range(8)])
            with self.assertRaisesRegex(KotoyError, "another query"):
                next(orders.query_pages("SELECT VALUE c.id FROM c", max_item_count=3, continuation=pages[0].continuation))
            with self.assertRaisesRegex(KotoyError, "position"):
                orders.query_items("SELECT * FROM c WHERE")
            with self.assertRaisesRegex(KotoyError, "@missing"):
                orders.query_items("SELECT * FROM c WHERE c.id = @missing")
        with self.account.client("osaka") as osaka:
            wait_until(lambda: osaka.container("orders").query_items(
                "SELECT VALUE COUNT(1) FROM c WHERE c.kind = 'query'", consistency="eventual") == [8],
                message="osaka to answer the query")

    def test_7_console_shows_every_member_and_runs_operations(self):
        url = self.account.console()
        account = get(url + "api/account")
        self.assertEqual((account["writeRegions"], account["partitions"], account["members"]), (["tokyo", "tokyo"], 2, {"tokyo": [1, 2, 3], "osaka": [1, 2, 3]}))
        written = post(url + "api/execute", {"region": "osaka", "op": "upsert", "container": "orders",
                                             "doc": {"id": "console", "customerId": "console", "n": 1}})
        self.assertEqual(written["result"]["status"], "ok")
        partition = written["partition"]

        def one_leader_everywhere():
            rows = get(url + "api/status")
            return all(sum(member.get("raft", {}).get("role") == "leader" for member in members) == 1
                       for row in rows for members in row["regions"].values())
        wait_until(one_leader_everywhere, message="one leader in every group")
        # osaka's copy of the change feed eventually holds the write that went through tokyo.
        wait_until(lambda: any(write["id"] == "console" for entry in
                               get(url + f"api/feed?partition={partition}&region=osaka")["entries"]
                               for write in entry["writes"]), message="the write in osaka's feed")
        queried = post(url + "api/execute", {"region": "tokyo", "op": "query", "container": "orders",
                                             "query": "SELECT VALUE c.n FROM c WHERE c.customerId = 'console'"})
        self.assertEqual(queried["result"]["items"], [1])
        # A traced write shows the driver's call to the write region and when every member applied it.
        traced = post(url + "api/execute", {"region": "osaka", "op": "upsert", "container": "orders", "trace": True,
                                            "doc": {"id": "traced", "customerId": "console", "n": 2}})
        trace = traced["trace"]
        calls = [step for step in trace["steps"] if step["kind"] == "log"]
        self.assertEqual([(c["region"], c["op"], c["reply"]["status"]) for c in calls], [("tokyo", "doc_write", "ok")])
        self.assertGreaterEqual(calls[0]["end"] - calls[0]["start"], RTT_MS)
        lsn, partition = traced["result"]["lsn"], traced["partition"]

        def spread():
            regions = get(url + f"api/trace?partition={partition}&lsn={lsn}")["regions"]
            return regions if all(m.get("appliedAt") and m.get("globalAt") for ms in regions.values() for m in ms) else None
        wait_until(spread, message="every member to apply the traced write")
        regions = spread()
        committed = min(m["appliedAt"] for m in regions["tokyo"])
        self.assertLessEqual(committed, trace["end"])
        # osaka replays tokyo's feed, so it applies the write after tokyo committed it.
        self.assertGreater(min(m["appliedAt"] for m in regions["osaka"]), committed)
        # tokyo learns the write is global only after osaka committed it and acknowledged.
        self.assertGreaterEqual(min(m["globalAt"] for m in regions["tokyo"]), min(m["appliedAt"] for m in regions["osaka"]))
        # kotoy start serves the console, so it can stop, start, pause and resume the members.
        self.assertTrue(account["control"])
        self.assertEqual(set(get(url + "api/processes")["processes"].values()), {"running"})
        processes = post(url + "api/processes", {"region": "osaka", "member": 1, "action": "pause"})["processes"]
        self.assertEqual(processes["osaka/1"], "paused")
        try:
            # A read that would start at the frozen member fails over to the next one instead of waiting it out.
            started = time.monotonic()
            read = post(url + "api/execute", {"region": "osaka", "op": "read", "container": "orders",
                                              "id": "console", "partition_key": "console", "consistency": "eventual",
                                              "member": 1})
            self.assertEqual(read["result"]["item"]["n"], 1)
            self.assertNotEqual(read["result"]["member"], 1)
            self.assertLess(time.monotonic() - started, 5)
        finally:
            post(url + "api/processes", {"region": "osaka", "member": 1, "action": "resume"})
        with self.assertRaises(urllib.error.HTTPError) as raised:
            post(url + "api/processes", {"region": "osaka", "member": 1, "action": "reboot"})
        raised.exception.close()
        self.assertEqual(raised.exception.code, 400)
        # Only pages served by the console itself may call it.
        with self.assertRaises(urllib.error.HTTPError) as raised:
            get(url + "api/status", Host="evil.example")
        raised.exception.close()
        self.assertEqual(raised.exception.code, 403)
        with self.assertRaises(urllib.error.HTTPError) as raised:
            post(url + "api/execute", {"region": "tokyo", "op": "session"}, content_type="text/plain")
        raised.exception.close()
        self.assertEqual(raised.exception.code, 415)

    def acknowledged(self, client):
        """The write region has heard from every other region that it applied everything."""
        rows = client.status()
        return all(row["tokyo"]["acks"].get("osaka") == row["tokyo"]["lsn"] == row["tokyo"]["global"] for row in rows)

    def test_8_bounded_staleness_throttles_writes_while_a_region_is_away(self):
        bounded = self.account.topology("bounded.json", consistency="bounded",
                                        boundedStaleness=dict(versions=3, seconds=60), throttleTimeoutMs=1500)
        with Client(bounded, "tokyo", executable=self.account.binary) as tokyo:
            orders = tokyo.container("orders")
            orders.upsert_item({"id": "b", "customerId": "bounded", "n": 0})
            wait_until(lambda: self.acknowledged(tokyo), message="osaka to acknowledge")
            try:
                for member in (1, 2, 3):
                    self.account.stop_node("osaka", member)
                # osaka may trail by up to K = 3 writes; the write region refuses the fourth.
                for n in (1, 2, 3):
                    orders.upsert_item({"id": "b", "customerId": "bounded", "n": n})
                started = time.monotonic()
                with self.assertRaises(WriteRejectedError) as raised:
                    orders.upsert_item({"id": "b", "customerId": "bounded", "n": 4})
                self.assertEqual(raised.exception.status, "throttled")
                self.assertGreaterEqual(time.monotonic() - started, 1.4)  # retried for throttleTimeoutMs
            finally:
                for member in (1, 2, 3):
                    self.account.start_node("osaka", member)
            with self.account.client("osaka") as osaka:
                osaka.wait_ready()
            orders.upsert_item({"id": "b", "customerId": "bounded", "n": 4})
            self.assertEqual(orders.read_item("b", "bounded")["n"], 4)

    def test_9_replication_survives_a_remote_leader_failure(self):
        self.account.stop_node("osaka", 1)
        try:
            with self.account.client("tokyo") as tokyo:
                for i in range(10):
                    tokyo.container("orders").upsert_item({"id": f"f{i}", "customerId": "failover"})
                wait_until(lambda: self.converged(tokyo), timeout=30, message="osaka to catch up with two members")
        finally:
            self.account.start_node("osaka", 1)


class StandaloneTest(unittest.TestCase):
    """One region with one member: a single Raft member commits on its own."""

    def test_a_single_member_commits_alone_survives_a_restart_and_reopens(self):
        with tempfile.TemporaryDirectory() as tmp:
            with LocalAccount(tmp, regions=("local",), members=1, partitions=1) as account:
                with account.client("local") as client:
                    orders = client.container("orders")
                    item = orders.create_item({"id": "s1", "customerId": "c1", "total": 5})
                    (row,) = client.status()
                    self.assertEqual(row["local"]["global"], item["_lsn"])
                    self.assertEqual(orders.query_items("SELECT VALUE c.total FROM c"), [5])
                    account.stop_node("local", 1)
                    account.start_node("local", 1)
                    client.wait_ready()
                    self.assertEqual(orders.read_item("s1", "c1")["total"], 5)
            # A new LocalAccount on the same directory reopens its topology; the shape arguments are ignored.
            with LocalAccount(tmp, regions=("ignored",), members=3) as again:
                self.assertEqual((again.regions, again.members), (["local"], 1))
                with again.client("local") as client:
                    self.assertEqual(client.container("orders").read_item("s1", "c1")["total"], 5)


class SingleRegionTest(unittest.TestCase):
    """One region with Strong consistency: three JVMs, one Raft group. Nothing waits for other regions."""

    def test_strong_writes_commit_in_the_region_and_survive_a_member_crash(self):
        with tempfile.TemporaryDirectory() as tmp, \
                LocalAccount(tmp, regions=("tokyo",), partitions=1, consistency="strong") as account:
            with account.client("tokyo") as client:
                orders = client.container("orders")
                item = orders.create_item({"id": "s1", "customerId": "c1", "total": 1})
                self.assertEqual(orders.read_item("s1", "c1")["total"], 1)
                (row,) = client.status()
                self.assertEqual((row["tokyo"]["lsn"], row["tokyo"]["global"]), (item["_lsn"], item["_lsn"]))
                account.stop_node("tokyo", 1)
                try:
                    # A write sent while the region elects a new leader can fail; resending the same
                    # request_id is safe because the region keeps the first result.
                    for total in (2, 3):
                        request_id = uuid4()
                        resend(lambda: orders.replace_item({"id": "s1", "customerId": "c1", "total": total},
                                                           request_id=request_id))
                    self.assertEqual(orders.read_item("s1", "c1")["total"], 3)
                finally:
                    account.start_node("tokyo", 1)



class WriteRegionPerPartitionTest(unittest.TestCase):
    """tokyo writes p0 and osaka writes p1: each region commits its own partition and replays the other's."""

    def test_each_region_commits_its_own_partition_and_replays_the_other(self):
        with tempfile.TemporaryDirectory() as tmp, \
                LocalAccount(tmp, regions=("tokyo", "osaka"), write_regions=("tokyo", "osaka"), partitions=2, members=1,
                             consistency="strong", rtt_ms={"tokyo/osaka": RTT_MS}) as account:
            self.assertEqual([account.write_region(p) for p in (0, 1)], ["tokyo", "osaka"])
            url = account.console()
            self.assertEqual(get(url + "api/account")["writeRegions"], ["tokyo", "osaka"])
            # Write from osaka until both partitions have an item; logical partitions hash onto p0 and p1.
            written = {}
            for i in range(64):
                reply = post(url + "api/execute", {"region": "osaka", "op": "upsert", "container": "orders", "trace": True,
                                                   "doc": {"id": f"w{i}", "customerId": f"c{i}", "n": i}})
                written.setdefault(reply["partition"], reply)
                if len(written) == 2:
                    break
            for partition, region in ((0, "tokyo"), (1, "osaka")):
                calls = [s for s in written[partition]["trace"]["steps"] if s["kind"] == "log"]
                self.assertEqual([(c["op"], c["region"]) for c in calls], [("doc_write", region)])
            # Strong writes return once every region has them, so tokyo reads osaka's write of p1 at once.
            item = written[1]["result"]["items"][0]
            with account.client("tokyo") as tokyo:
                self.assertEqual(tokyo.container("orders").read_item(item["id"], item["customerId"])["n"], item["n"])
                for row in tokyo.status():
                    self.assertEqual(row["tokyo"]["lsn"], row["osaka"]["lsn"])
                    self.assertEqual(row["tokyo"]["global"], row["osaka"]["global"])


if __name__ == "__main__":
    unittest.main()
