"""Network partitions between regions and control plane replicas, injected through KOTOY_FAULTS, and control plane
replicas that stop.

The control plane runs as three replicas, in tokyo, osaka and a third site (witness). Isolating tokyo cuts every
link between tokyo and the other two sites: tokyo's members, the drivers of tokyo's clients and the tokyo replica
can still reach each other, and nothing else.
"""
import json
import os
import tempfile
import threading
import time
import unittest
from pathlib import Path

from kotoydb import Account, KotoyError, WriteRejectedError
from test_client import wait_until
from test_control import TOKEN, ControlledAccount

SITES = ("tokyo", "osaka", "witness")
# How soon an isolated write region stops: 0.75 s for the control plane to stop granting, 1 s of lease, some slack.
STOPS_WITHIN = 2.0


class Network:
    """Cuts and heals links between sites by rewriting the file every process watches (KOTOY_FAULTS)."""

    def __init__(self, path):
        self.path = Path(path)
        self.heal()

    def _write(self, cut):
        temporary = self.path.with_suffix(".tmp")
        temporary.write_text(json.dumps({"cut": cut}))
        temporary.replace(self.path)

    def isolate(self, site, others):
        self._write([[site, other] for other in others])

    def heal(self):
        self._write([])


class Writer(threading.Thread):
    """Writes new items through one client, one after another, recording when each started and ended (wall clock)."""

    def __init__(self, client, prefix):
        super().__init__(daemon=True)
        self.client, self.prefix = client, prefix
        self.results = []
        self.halt = threading.Event()

    def run(self):
        orders = self.client.container("orders")
        n = 0
        while not self.halt.is_set():
            n += 1
            key, start = f"{self.prefix}{n}", time.time()
            try:
                orders.upsert_item({"id": key, "customerId": "c1", "n": n})
                outcome = "ok"
            except WriteRejectedError as error:
                outcome = error.status
            except KotoyError:
                outcome = "error"
            self.results.append(dict(id=key, start=start, end=time.time(), outcome=outcome))

    def stop(self):
        self.halt.set()
        self.join(timeout=60)

    def acknowledged(self):
        return [r for r in self.results if r["outcome"] == "ok"]


class PartitionTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.network = Network(Path(self.tmp.name) / "faults.json")
        self.saved = os.environ.get("KOTOY_FAULTS")
        os.environ["KOTOY_FAULTS"] = str(self.network.path)

    def tearDown(self):
        if self.saved is None:
            os.environ.pop("KOTOY_FAULTS", None)
        else:
            os.environ["KOTOY_FAULTS"] = self.saved
        self.tmp.cleanup()

    def account(self, *options):
        hosts = ControlledAccount(Path(self.tmp.name) / "account", "tokyo=127.0.0.1,osaka=127.0.0.1", "--partitions", "1",
                                  *options, sites=SITES)
        try:
            hosts.start_node("tokyo", 1)
            hosts.start_node("osaka", 1)
        except BaseException:
            hosts.close()
            raise
        return hosts

    def majority(self, hosts):
        """The account as an operator on the osaka side sees it: through the osaka and witness replicas only."""
        return Account(hosts.urls[1:], token=TOKEN)

    def rejoin(self, hosts, client, epoch):
        """Heals the network and waits until tokyo has started the epoch, undoing what osaka never received."""
        self.network.heal()
        wait_until(lambda: client.status()[0]["tokyo"].get("epoch", {}).get("epoch") == epoch, timeout=60,
                   message="tokyo to rejoin as a replica")
        wait_until(lambda: len({s.get("lsn") for s in client.status()[0].values()}) == 1, timeout=60,
                   message="tokyo to catch up with osaka")

    def test_without_leases_a_forced_failover_undoes_writes_the_isolated_region_acknowledged(self):
        """The problem leases solve: tokyo, cut off, keeps acknowledging writes that osaka never receives."""
        with self.account() as hosts, hosts.account.client("tokyo") as tokyo, hosts.account.client("osaka") as osaka:
            tokyo.wait_ready()
            writer = Writer(tokyo, "t")
            writer.start()
            wait_until(lambda: len(writer.acknowledged()) >= 5, message="the first writes")
            self.network.isolate("tokyo", ["osaka", "witness"])
            majority = self.majority(hosts)
            # The operator on the osaka side forces the failover once osaka and the witness have elected a leader.
            wait_until(lambda: _succeeds(lambda: majority.failover(0, "osaka", force=True)), timeout=60,
                       message="a forced failover from the majority side")
            failed_over = time.time()
            time.sleep(2)
            writer.stop()
            late = [r for r in writer.acknowledged() if r["start"] > failed_over]
            self.assertGreater(len(late), 0, "tokyo kept accepting writes after osaka took over")
            self.rejoin(hosts, osaka, 1)
            items = {item["id"] for item in osaka.container("orders").read_partition("c1")}
            # Every write tokyo acknowledged after the failover is gone: tokyo undid it when it rejoined.
            self.assertFalse({r["id"] for r in late} & items)
            self.assertGreaterEqual(len(majority.lost_writes(0, "tokyo")), min(len(late), 100))

    def test_with_automatic_failover_an_isolated_write_region_stops_before_another_takes_over(self):
        with self.account("--auto-failover", "2") as hosts, \
                hosts.account.client("tokyo") as tokyo, hosts.account.client("osaka") as osaka:
            tokyo.wait_ready()
            writer = Writer(tokyo, "t")
            writer.start()
            wait_until(lambda: len(writer.acknowledged()) >= 5, message="the first writes")
            self.network.isolate("tokyo", ["osaka", "witness"])
            isolated = time.time()
            majority = self.majority(hosts)
            # The decision is recorded at once; osaka starts the epoch once tokyo's lease has surely run out.
            wait_until(lambda: _succeeds(lambda: any(e["kind"] == "failover" for e in majority.events())), timeout=60,
                       message="the automatic failover to osaka")
            moved = [e for e in majority.events() if e["kind"] == "failover"][-1]
            self.assertEqual(majority.write_region(0), "osaka")
            self.assertEqual((moved["to"], moved["reason"]), ("osaka", "automatic"))
            # osaka writes as soon as it holds the lease for the new epoch.
            self.assertEqual(osaka.container("orders").upsert_item({"id": "o1", "customerId": "c1"})["id"], "o1")
            time.sleep(2)
            writer.stop()
            acknowledged = writer.acknowledged()
            last = max(r["end"] for r in acknowledged)
            # tokyo's lease ran out before osaka started the new epoch: no write overlaps osaka's.
            self.assertLess(last, moved["startedAt"] / 1000, (last, moved["startedAt"]))
            # The control plane granted tokyo's last lease (1 s) at most 0.75 s after the cut: its leader grants one
            # only while a majority answered it in the last 0.75 s.
            self.assertLess(last - isolated, STOPS_WITHIN)
            # The write under way then waited for a lease until the driver gave up on it: tokyo refused it.
            refused = [r for r in writer.results if r["end"] > isolated + STOPS_WITHIN]
            self.assertTrue(refused and all(r["outcome"] == "no_lease" for r in refused), refused)
            self.rejoin(hosts, osaka, 1)
            items = {item["id"] for item in osaka.container("orders").read_partition("c1")}
            # What osaka never received is lost, but only from the moments before the lease ran out.
            missing = [r for r in acknowledged if r["id"] not in items]
            self.assertTrue(all(r["end"] > isolated - 0.5 for r in missing), missing)

    def test_the_control_plane_works_on_without_its_leader(self):
        with self.account() as hosts, hosts.account.client("osaka") as osaka:
            osaka.wait_ready()
            osaka.container("orders").upsert_item({"id": "before", "customerId": "c1"})
            leader = next(r["id"] for r in hosts.account.replicas() if r["leader"])
            hosts.stop_control(leader)
            account = Account([url for i, url in enumerate(hosts.urls, 1) if i != leader], token=TOKEN)
            # The two replicas left elect a leader, which moves the partition; drivers learn it from them.
            wait_until(lambda: _succeeds(lambda: account.failover(0, "osaka")), timeout=60, message="a failover without the old leader")
            self.assertEqual(osaka.container("orders").upsert_item({"id": "after", "customerId": "c1"})["_lsn"], 2)
            # The stopped replica catches up once it runs again.
            url = hosts.start_control(leader)
            wait_until(lambda: Account(url, token=TOKEN).write_region(0) == "osaka", message="the old leader to catch up")

    def test_a_planned_failover_its_leader_left_halfway_lets_the_write_region_write_again(self):
        with self.account() as hosts, hosts.account.client("tokyo") as tokyo:
            tokyo.wait_ready()
            tokyo.container("orders").upsert_item({"id": "before", "customerId": "c1"})
            # osaka never catches up, so the failover waits with tokyo fenced, and then its leader stops.
            hosts.nodes["osaka", 1].kill()
            leader = next(r["id"] for r in hosts.account.replicas() if r["leader"])
            moving = threading.Thread(target=lambda: _succeeds(lambda: hosts.account.failover(0, "osaka")), daemon=True)
            moving.start()
            wait_until(lambda: tokyo.status()[0]["tokyo"].get("fenced"), message="tokyo to be fenced")
            hosts.stop_control(leader)
            account = Account([url for i, url in enumerate(hosts.urls, 1) if i != leader], token=TOKEN)
            # Nothing was decided: the next leader lifts the fence and tokyo writes again, in the same epoch.
            self.assertEqual(tokyo.container("orders").upsert_item({"id": "after", "customerId": "c1"})["id"], "after")
            self.assertEqual((account.write_region(0), account.epoch(0)), ("tokyo", 0))
            # The leader records the event after it lifts the fence, so tokyo may write before the event shows.
            wait_until(lambda: "unfenced" in [e["kind"] for e in account.events()], message="the unfenced event")
            moving.join(timeout=60)


def _succeeds(call):
    try:
        return call() is not False
    except KotoyError:
        return False


if __name__ == "__main__":
    unittest.main()
