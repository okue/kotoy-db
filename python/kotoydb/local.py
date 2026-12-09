"""A local account for experiments: `kotoy start` runs every region member as a process on loopback.

    with LocalAccount("./kotoy-data", regions=("local",), members=1, partitions=1) as account:  # standalone
        with account.client("local") as client:
            client.container("orders").upsert_item({"id": "o1", "customerId": "c1", "total": 30})
"""
import json
import os
from pathlib import Path
import socket
import subprocess
import time
from uuid import uuid4

from .account import Account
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


class LocalAccount(Account):
    """Writes the account's topology.json and runs it with `kotoy start`, which owns the member processes.

    rtt_ms maps "regionA/regionB" to a simulated round trip in milliseconds for calls between regions.
    write_regions gives the partitions their write regions in turn (p0 the first, p1 the second, ...), so that
    each region commits the writes of its own partitions; by default write_region (the first region) commits all.
    members is 3 (each group tolerates one failure) or 1: one region with one member is the standalone shape.
    containers maps a container name to its partition key path, or to a dict with "partitionKey" and the
    "indexes" (paths) to keep in a secondary index. auto_failover is how many seconds a write region may have
    no working leader before another region takes over its partitions (None: only on request).
    A directory that already holds a topology.json is reopened with that topology, and the shape arguments
    (regions, partitions, members and the rest) are ignored, because its groups and addresses are fixed.
    Every member listens on loopback; clients run on this host and read topology.json directly.
    With faults, every process (members, the control plane and the drivers of clients) watches
    DIRECTORY/faults.json (KOTOY_FAULTS), so isolate() and heal() can cut and restore the network.
    """

    def __init__(self, directory, *, regions=("tokyo", "osaka"), write_region=None, write_regions=None, partitions=2,
                 members=3, consistency="session", rtt_ms=None, containers=None, bounded_staleness=(100, 5.0),
                 throttle_timeout_ms=10000, strong_timeout_ms=10000, auto_failover=None, feed_retention=1000,
                 snapshot_entries=10000, console_port=0, token=None, executable=None, faults=False):
        self.directory = Path(directory)
        self.faults = self.directory / "faults.json" if faults else None
        self.binary = _binary(executable)
        self.token = token or os.environ.get("KOTOY_TOKEN") or None
        self.console_port = console_port
        existing = self.directory / "topology.json"
        if existing.exists():
            self.spec = json.loads(existing.read_text())
            self.regions = list(self.spec["regions"])
            self.members = len(self.spec["partitions"][0][self.regions[0]]["members"])
        else:
            if members not in (1, 3):
                raise ValueError("members must be 1 or 3")
            self.regions = list(regions)
            self.members = members
            ports = iter(_free_ports(members * len(self.regions) * partitions))
            writers = list(write_regions or [write_region or self.regions[0]])
            if not set(writers) <= set(self.regions) or len(writers) > partitions:
                raise ValueError("write_regions must name regions, at most one per partition")
            self.spec = dict(
                writeRegion=writers[0],
                regions=self.regions,
                consistency=consistency,
                boundedStaleness=dict(versions=bounded_staleness[0], seconds=bounded_staleness[1]),
                throttleTimeoutMs=throttle_timeout_ms,
                strongTimeoutMs=strong_timeout_ms,
                feedRetention=feed_retention,
                snapshotEntries=snapshot_entries,
                simulatedRttMs=dict(rtt_ms or {}),
                containers={name: spec if isinstance(spec, dict) else dict(partitionKey=spec) for name, spec in
                            (containers or {"orders": "/customerId"}).items()},
                partitions=[dict(writeRegion=writers[p % len(writers)], epoch=0,
                                 **{region: dict(group=str(uuid4()),
                                                 members={str(m): f"127.0.0.1:{next(ports)}" for m in range(1, members + 1)})
                                    for region in self.regions}) for p in range(partitions)],
            )
            if auto_failover is not None:
                self.spec["automaticFailover"] = dict(afterMs=int(auto_failover * 1000))
        self.path = self.topology()
        self._process = None
        self._console = None

    def _live(self):
        """The topology as kotoy start keeps it: failovers and membership changes rewrite topology.json."""
        path = self.directory / "topology.json"
        return json.loads(path.read_text()) if path.exists() else self.spec

    def topology(self, name="topology.json", **changes):
        """Write the topology, optionally with changed settings such as consistency, and return its path."""
        self.directory.mkdir(parents=True, exist_ok=True)
        path = self.directory / name
        path.write_text(json.dumps({**self._live(), **changes}, indent=2))
        return path

    def _environment(self):
        """What every process of the account needs in its environment besides os.environ."""
        return {**({"KOTOY_TOKEN": self.token} if self.token else {}),
                **({"KOTOY_FAULTS": str(self.faults)} if self.faults else {})}

    def client(self, region, **options):
        return Client(self.path, region, executable=self.binary, environment=self._environment(), **options)

    def _cut(self, pairs):
        if self.faults is None:
            raise KotoyError("create the LocalAccount with faults=True to cut the network")
        self.directory.mkdir(parents=True, exist_ok=True)
        temporary = self.faults.with_suffix(".tmp")
        temporary.write_text(json.dumps({"cut": pairs}))
        temporary.replace(self.faults)

    def isolate(self, region):
        """Cuts every link between region and the other sites: the other regions and the control plane
        ("control"). Its members, and the drivers of its clients, still reach each other."""
        self._cut([[region, other] for other in [*self.regions, "control"] if other != region])

    def heal(self):
        """Restores every link that isolate() cut."""
        self._cut([])

    def start(self, timeout=90):
        """Runs `kotoy start` and waits until every member is ready and every Raft group has a leader."""
        if self._process is not None and self._process.poll() is None:
            return self
        log = self.directory / "logs" / "start.log"
        log.parent.mkdir(parents=True, exist_ok=True)
        offset = log.stat().st_size if log.exists() else 0
        if self.faults is not None and not self.faults.exists():
            self.heal()
        extra = self._environment()
        env = {**os.environ, **extra} if extra else None
        with open(log, "ab") as output:
            self._process = subprocess.Popen(
                [self.binary, "start", str(self.directory), "--listen", f"127.0.0.1:{self.console_port}"],
                stdout=output, stderr=subprocess.STDOUT, env=env)
        deadline = time.monotonic() + timeout
        while True:
            with open(log, "rb") as output:
                output.seek(offset)
                for line in output.read().decode(errors="replace").splitlines():
                    if line.startswith("{") and '"ready"' in line:
                        self._console = json.loads(line)["console"]
                        return self
            if self._process.poll() is not None or time.monotonic() > deadline:
                self.stop()
                raise KotoyError(f"account did not start: {log}")
            time.sleep(0.1)

    def console(self):
        """The URL of the account's web console, such as http://127.0.0.1:8080/."""
        if self._console is None:
            raise KotoyError("the account is not running")
        return self._console

    def _known(self):
        return [self.console()]

    def _processes(self, body=None):
        return self._api("processes", body)["processes"]

    def _act(self, action, region, member):
        return self._processes(dict(region=region, member=member, action=action))

    def start_node(self, region, member):
        """Starts the member process again. Its data directory is kept across restarts."""
        self._act("start", region, member)
        return self.directory / "logs" / f"{region}-n{member}.log"

    def stop_node(self, region, member):
        """Kills the process at once, like a crash. Its data stays, so start_node brings it back."""
        self._act("stop", region, member)

    def pause_node(self, region, member):
        """Freezes the process with SIGSTOP, like a long GC pause: it holds its sockets but answers nothing."""
        self._act("pause", region, member)

    def resume_node(self, region, member):
        """Lets a paused process run again with SIGCONT."""
        self._act("resume", region, member)

    def node_states(self):
        """The state of every member process: running, paused or stopped."""
        return self._processes()

    def stop(self):
        """Stops `kotoy start`, which stops every member first."""
        process, self._process, self._console = self._process, None, None
        if process is not None and process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=30)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=10)

    def __enter__(self):
        try:
            return self.start()
        except BaseException:
            self.stop()
            raise

    def __exit__(self, *exc):
        self.stop()
