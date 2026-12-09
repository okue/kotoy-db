"""An account run by `kotoy control`, whose members are started on their own as they would be on other hosts.

Every member listens on loopback here, but nothing is shared with the control plane but its URL: members and
drivers read the topology through the HTTP API, with the token, as they would from another machine.
"""
import json
import os
import subprocess
import tempfile
import time
import unittest
import urllib.error
import urllib.request
from pathlib import Path

from kotoydb import Account, KotoyError
from kotoydb.client import _binary
from kotoydb.local import _free_ports
from test_client import wait_until

TOKEN = "test-token"


def _ready_line(log, process, timeout=60, offset=0):
    """The first JSON line with "ready" in the log after offset, once the process wrote it."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        text = log.read_bytes()[offset:].decode(errors="replace") if log.exists() else ""
        for line in text.splitlines():
            if line.startswith("{") and '"ready"' in line:
                return json.loads(line)
        if process.poll() is not None:
            raise AssertionError(f"{process.args[1]} exited: {log.read_text()}")
        time.sleep(0.1)
    raise AssertionError(f"{process.args[1]} did not start: {log}")


class ControlledAccount:
    """`kotoy control` and the account's members as separate `kotoy node URL ...` processes.

    With sites, the control plane runs as one replica per site (`--peers`, `--id`, `--site`), each in its own
    directory; the first replica creates the account and the others receive it.
    """

    def __init__(self, directory, hosts, *options, sites=None):
        self.directory = Path(directory)
        self.binary = _binary(None)
        self.env = {**os.environ, "KOTOY_TOKEN": TOKEN}
        self.processes = []
        self.nodes = {}
        self.controls = {}
        self.arguments = {}
        self.directory.mkdir(parents=True, exist_ok=True)
        if sites is None:
            self.arguments[1] = [str(self.directory / "account"), "--listen", "127.0.0.1:0"]
            self.urls = [self._start_control(1, ["--hosts", hosts, *options])]
        else:
            peers = ",".join(f"{i}=127.0.0.1:{port}" for i, port in enumerate(_free_ports(len(sites)), 1))
            for i, site in enumerate(sites, 1):
                self.arguments[i] = [str(self.directory / f"control-{site}"), "--peers", peers, "--id", str(i),
                                     "--site", site, "--listen", "127.0.0.1:0"]
            # Every replica starts at once: the others wait for the first one's topology.
            starting = {i: self._launch(i, ["--hosts", hosts, *options] if i == 1 else []) for i in self.arguments}
            self.urls = [self._await_control(i, *starting[i]) for i in self.arguments]
        self.url = self.urls[0]
        self.account = Account(self.urls, token=TOKEN)

    def _launch(self, replica, extra):
        log = self.directory / f"control-{replica}.log"
        offset = log.stat().st_size if log.exists() else 0
        with open(log, "ab") as output:
            process = subprocess.Popen([self.binary, "control", *self.arguments[replica], *extra],
                                       stdout=output, stderr=subprocess.STDOUT, env=self.env)
        self.processes.append(process)
        self.controls[replica] = process
        return process, log, offset

    def _await_control(self, replica, process, log, offset):
        return _ready_line(log, process, offset=offset)["console"]

    def _start_control(self, replica, extra=()):
        return self._await_control(replica, *self._launch(replica, list(extra)))

    def stop_control(self, replica):
        """Kills one control plane replica, like a crash."""
        process = self.controls.pop(replica)
        process.kill()
        process.wait(timeout=10)

    def start_control(self, replica):
        """Starts a stopped replica again from its directory; returns its new URL."""
        url = self._start_control(replica)
        self.urls[replica - 1] = url
        return url

    def data(self, region, member):
        return self.directory / "hosts" / f"{region}-n{member}"

    def start_node(self, region, member):
        """Starts the member as an operator would on its host: only the URLs and the token come along."""
        log = self.directory / f"{region}-n{member}.log"
        with open(log, "ab") as output:
            node = subprocess.Popen([self.binary, "node", ",".join(self.urls), str(self.data(region, member)), region,
                                     str(member)], stdout=output, stderr=subprocess.STDOUT, env=self.env)
        self.processes.append(node)
        self.nodes[region, member] = node
        _ready_line(log, node)
        return node

    def close(self):
        for process in reversed(self.processes):
            if process.poll() is None:
                process.terminate()
        for process in self.processes:
            try:
                process.wait(timeout=30)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=10)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


def status(url, headers=None):
    request = urllib.request.Request(url + "api/account", headers=headers or {})
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            return response.status
    except urllib.error.HTTPError as e:
        with e:
            return e.code


class ControlTest(unittest.TestCase):
    def test_members_and_drivers_follow_the_control_plane_over_http(self):
        with tempfile.TemporaryDirectory() as tmp, \
                ControlledAccount(tmp, "tokyo=127.0.0.1,osaka=127.0.0.1", "--partitions", "1") as hosts:
            # The API wants the token once KOTOY_TOKEN is set; the page itself does not.
            self.assertEqual(status(hosts.url), 401)
            self.assertEqual(status(hosts.url, {"Authorization": "Bearer wrong"}), 401)
            self.assertEqual(status(hosts.url, {"Authorization": f"Bearer {TOKEN}"}), 200)
            account = hosts.account
            topology = account._live()
            self.assertRegex(topology["partitions"][0]["tokyo"]["members"]["1"], r"^127\.0\.0\.1:\d+$")
            self.assertEqual(account._api("processes"), {"available": False})
            hosts.start_node("tokyo", 1)
            hosts.start_node("osaka", 1)
            with account.client("osaka") as osaka:
                osaka.wait_ready()
                orders = osaka.container("orders")
                orders.upsert_item({"id": "before", "customerId": "c1"})
                account.failover(0, "osaka")
                # The driver learns the new write region from the API and writes on in osaka.
                written = orders.upsert_item({"id": "after", "customerId": "c1"})
                self.assertEqual(written["_lsn"], 2)
                self.assertEqual(osaka.status()[0]["osaka"]["mode"], "writer")
                wait_until(lambda: osaka.status()[0]["tokyo"].get("lsn") == 2, message="tokyo to replay osaka's feed")
            # Each member keeps the last topology it saw, to start again while the control plane is down.
            cached = json.loads((hosts.data("tokyo", 1) / "topology.json").read_text())
            self.assertEqual((cached["partitions"][0]["writeRegion"], cached["version"]), ("osaka", topology["version"] + 1))

    def test_a_member_on_another_host_joins_once_it_runs_and_stops_once_removed(self):
        with tempfile.TemporaryDirectory() as tmp, \
                ControlledAccount(tmp, "local=127.0.0.1,local=127.0.0.1,local=127.0.0.1", "--partitions", "2") as hosts:
            account = hosts.account
            for member in (1, 2, 3):
                hosts.start_node("local", member)
            with account.client("local") as client:
                client.wait_ready()
                orders = client.container("orders")
                for i in range(20):
                    orders.upsert_item({"id": f"o{i}", "customerId": f"c{i % 4}", "n": i})
                # The control plane records the member, and waits for it to start before it changes Raft's members.
                self.assertEqual(account.add_member("local", host="127.0.0.1"), 4)
                self.assertEqual(account.members_of("local"), [1, 2, 3, 4])
                self.assertEqual([e["kind"] for e in account.events()], ["member_pending"])
                time.sleep(2)
                self.assertFalse(account.joined("local", 4))
                hosts.start_node("local", 4)
                wait_until(lambda: account.joined("local", 4), timeout=60, message="n4 to join every group")
                wait_until(lambda: [e["kind"] for e in account.events()][-1:] == ["member_added"], message="member_added")
                wait_until(lambda: sum(len(client._call("read_partition", container="orders", partition_key=f"c{k}",
                                                        member=4, consistency="eventual")["items"]) for k in range(4)) == 20,
                           message="n4 to hold every item")
                with self.assertRaisesRegex(KotoyError, "add the new member, start it, then remove"):
                    account.replace_member("local", 1)
                # A removed member sees that it left the topology and stops; its data stays on its host.
                account.remove_member("local", 2)
                self.assertEqual(hosts.nodes["local", 2].wait(timeout=30), 0)
                self.assertTrue((hosts.data("local", 2) / "p0").exists())
                self.assertEqual(account.members_of("local"), [1, 3, 4])
                orders.upsert_item({"id": "after-remove", "customerId": "c0"})
                self.assertEqual(len(orders.read_partition("c0")), 6)
                # Numbers are not reused: the next member is n5 even though n4 is the highest left.
                account.remove_member("local", 4)
                self.assertEqual(account.add_member("local", host="127.0.0.1"), 5)


if __name__ == "__main__":
    unittest.main()
