"""A local account for experiments: every region member runs as a `kotoy node` process on loopback.

    with LocalAccount("./kotoy-data", regions=("local",), members=1, partitions=1) as account:  # standalone
        with account.client("local") as client:
            client.container("orders").upsert_item({"id": "o1", "customerId": "c1", "total": 30})
"""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import hmac
import json
import os
from pathlib import Path
import secrets
import signal
import socket
import subprocess
import threading
import time
from uuid import uuid4

from .client import Client, KotoyError, _binary


def _free_ports(count):
    sockets = [socket.socket() for _ in range(count)]
    try:
        for sock in sockets:
            sock.bind(("127.0.0.1", 0))
        return [sock.getsockname()[1] for sock in sockets]
    finally:
        for sock in sockets:
            sock.close()


class LocalAccount:
    """Runs an account on loopback: one `kotoy node` process per region member, each hosting every partition.

    rtt_ms maps "regionA/regionB" to a simulated round trip in milliseconds for calls between regions.
    members is 3 (each group tolerates one failure) or 1: one region with one member is the standalone shape.
    A directory that already holds a topology.json is reopened with that topology, and the shape arguments
    (regions, partitions, members and the rest) are ignored, because its groups and ports are fixed.
    """

    def __init__(self, directory, *, regions=("tokyo", "osaka"), write_region=None, partitions=2,
                 members=3, consistency="session", rtt_ms=None, containers=None, bounded_staleness=(100, 5.0),
                 throttle_timeout_ms=10000, strong_timeout_ms=10000, executable=None):
        self.directory = Path(directory)
        self.binary = _binary(executable)
        existing = self.directory / "topology.json"
        if existing.exists():
            self.spec = json.loads(existing.read_text())
            self.regions = list(self.spec["regions"])
            self.members = len(self.spec["partitions"][0][self.regions[0]]["ports"])
        else:
            if members not in (1, 3):
                raise ValueError("members must be 1 or 3")
            self.regions = list(regions)
            self.members = members
            ports = iter(_free_ports(members * len(self.regions) * partitions))
            self.spec = dict(
                writeRegion=write_region or self.regions[0],
                regions=self.regions,
                consistency=consistency,
                boundedStaleness=dict(versions=bounded_staleness[0], seconds=bounded_staleness[1]),
                throttleTimeoutMs=throttle_timeout_ms,
                strongTimeoutMs=strong_timeout_ms,
                simulatedRttMs=dict(rtt_ms or {}),
                containers={name: dict(partitionKey=path) for name, path in
                            (containers or {"orders": "/customerId"}).items()},
                partitions=[{region: dict(group=str(uuid4()), ports=[next(ports) for _ in range(members)])
                             for region in self.regions} for _ in range(partitions)],
            )
        self.path = self.topology()
        self._nodes = {}
        self._paused = set()
        self._lock = threading.RLock()
        self._console = None
        self._control = None

    def topology(self, name="topology.json", **changes):
        """Write the topology, optionally with changed settings such as consistency, and return its path."""
        self.directory.mkdir(parents=True, exist_ok=True)
        path = self.directory / name
        path.write_text(json.dumps({**self.spec, **changes}, indent=2))
        return path

    def client(self, region, **options):
        return Client(self.path, region, executable=self.binary, **options)

    def start_node(self, region, member):
        """Starts the member process. Its data directory is kept across restarts."""
        logs = self.directory / "logs"
        logs.mkdir(parents=True, exist_ok=True)
        log = logs / f"{region}-n{member}.log"
        with self._lock:
            node = self._nodes.get((region, member))
            if node is not None and node.poll() is None:
                return log
            with open(log, "ab") as output:
                self._nodes[region, member] = subprocess.Popen(
                    [self.binary, "node", str(self.path), str(self.directory / region / f"n{member}"),
                     region, str(member)], stdout=output, stderr=subprocess.STDOUT)
            self._paused.discard((region, member))
        return log

    def stop_node(self, region, member):
        """Kills the process at once, like a crash. Its data stays, so start_node brings it back."""
        with self._lock:
            node = self._nodes.pop((region, member), None)
            self._paused.discard((region, member))
        if node is not None and node.poll() is None:
            node.kill()
            node.wait(timeout=10)

    def pause_node(self, region, member):
        """Freezes the process with SIGSTOP, like a long GC pause: it holds its sockets but answers nothing."""
        self._signal(region, member, signal.SIGSTOP)
        with self._lock:
            self._paused.add((region, member))

    def resume_node(self, region, member):
        """Lets a paused process run again with SIGCONT."""
        self._signal(region, member, signal.SIGCONT)
        with self._lock:
            self._paused.discard((region, member))

    def _signal(self, region, member, sig):
        with self._lock:
            node = self._nodes.get((region, member))
        if node is None or node.poll() is not None:
            raise KotoyError(f"{region} n{member} is not running")
        node.send_signal(sig)

    def node_states(self):
        """The state of every member process: running, paused or stopped."""
        with self._lock:
            states = {}
            for region in self.regions:
                for member in range(1, self.members + 1):
                    node = self._nodes.get((region, member))
                    if node is None or node.poll() is not None:
                        states[f"{region}/{member}"] = "stopped"
                    elif (region, member) in self._paused:
                        states[f"{region}/{member}"] = "paused"
                    else:
                        states[f"{region}/{member}"] = "running"
            return states

    def start(self, timeout=90):
        logs = [self.start_node(region, member) for region in self.regions
                for member in range(1, self.members + 1)]
        deadline = time.monotonic() + timeout
        for log in logs:
            while '"ready":true' not in log.read_text(errors="replace"):
                if time.monotonic() > deadline:
                    raise KotoyError(f"node did not start: {log}")
                time.sleep(0.1)
        with self.client(self.regions[0]) as client:
            client.wait_ready(max(1, deadline - time.monotonic()))
        return self

    def console(self, port=0, timeout=60, control=True):
        """Starts `kotoy console` for this account and returns its URL, such as http://127.0.0.1:8080/.

        With control, the console can also stop, start, pause and resume the member processes: it calls
        back a small HTTP endpoint of this object on 127.0.0.1, which only accepts a random token.
        """
        if self._console is not None and self._console[0].poll() is None:
            return self._console[1]
        log = self.directory / "logs" / "console.log"
        log.parent.mkdir(parents=True, exist_ok=True)
        log.write_bytes(b"")
        env = dict(os.environ)
        if control:
            url, token = self._start_control()
            env.update(KOTOY_CONTROL_URL=url, KOTOY_CONTROL_TOKEN=token)
        with open(log, "ab") as output:
            process = subprocess.Popen([self.binary, "console", str(self.path), str(port)],
                                       stdout=output, stderr=subprocess.STDOUT, env=env)
        deadline = time.monotonic() + timeout
        while True:
            for line in log.read_text(errors="replace").splitlines():
                if line.startswith("{") and '"url"' in line:
                    self._console = (process, json.loads(line)["url"])
                    return self._console[1]
            if process.poll() is not None or time.monotonic() > deadline:
                process.kill()
                raise KotoyError(f"console did not start: {log}")
            time.sleep(0.1)

    def _start_control(self):
        if self._control is not None:
            return self._control[1], self._control[2]
        account, token = self, secrets.token_hex(16)
        actions = {"stop": self.stop_node, "start": self.start_node,
                   "pause": self.pause_node, "resume": self.resume_node}

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def _reply(self, status, body):
                data = json.dumps(body).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def _allowed(self):
                if hmac.compare_digest(self.headers.get("X-Kotoy-Token", ""), token):
                    return True
                self._reply(403, {"error": "bad token"})
                return False

            def do_GET(self):
                if not self._allowed():
                    return
                if self.path != "/processes":
                    return self._reply(404, {"error": "not found"})
                self._reply(200, account.node_states())

            def do_POST(self):
                if not self._allowed():
                    return
                if self.path != "/processes":
                    return self._reply(404, {"error": "not found"})
                try:
                    body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))))
                    region, member, action = body["region"], int(body["member"]), body["action"]
                    if region not in account.regions or not 1 <= member <= account.members or action not in actions:
                        raise ValueError("expected a known region, member and action")
                    actions[action](region, member)
                    self._reply(200, account.node_states())
                except (KeyError, ValueError, KotoyError) as e:
                    self._reply(400, {"error": str(e)})

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=server.serve_forever, name="kotoy-control", daemon=True).start()
        self._control = (server, f"http://127.0.0.1:{server.server_address[1]}", token)
        return self._control[1], token

    def stop(self):
        if self._control is not None:
            self._control[0].shutdown()
            self._control[0].server_close()
            self._control = None
        if self._console is not None:
            process = self._console[0]
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=10)
            self._console = None
        with self._lock:
            members = list(self._nodes)
        for region, member in members:
            self.stop_node(region, member)

    def __enter__(self):
        try:
            return self.start()
        except BaseException:
            self.stop()
            raise

    def __exit__(self, *exc):
        self.stop()
