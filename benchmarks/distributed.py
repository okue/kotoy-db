"""Loopback comparison of TCP, a Raft group, and a range database. Run with PYTHONPATH=python."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
import math
from pathlib import Path
import socket
import statistics
import subprocess
import tempfile
from threading import Barrier
import time
from uuid import uuid4

from kotoydb import KotoyDB
from kotoydb.cluster import ClusterDB
from kotoydb.ranges import RangeDB

ROOT = Path(__file__).resolve().parents[1]
CLI = ROOT / "cli/build/install/kotoy/bin/kotoy"
RAFT = ROOT / "raft/build/install/kotoy-raft/bin/kotoy-raft"


def start(stack, args):
    proc = subprocess.Popen(args, stdout=subprocess.PIPE, text=True)

    def stop():
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
        proc.stdout.close()

    stack.callback(stop)
    return proc


def raft_groups(stack, root):
    with ExitStack() as sockets:
        ports = []
        for _ in range(6):
            sock = sockets.enter_context(socket.socket())
            sock.bind(("127.0.0.1", 0))
            ports.append(str(sock.getsockname()[1]))
    groups = {}
    for addresses in (ports[:3], ports[3:]):
        group = str(uuid4())
        groups[group] = list(map(int, addresses))
        members = []
        for member in range(1, 4):
            members.append(start(stack, [RAFT, root / f"{group}-{member}", group, str(member), *addresses]))
        deadline = time.monotonic() + 45
        while time.monotonic() < deadline:
            if any(p.poll() is not None for p in members):
                raise RuntimeError("Raft member exited during startup")
            if any(" LEADER " in subprocess.run([RAFT, "--status", group, str(i), *addresses],
                    capture_output=True, text=True, timeout=10).stdout for i in range(1, 4)):
                break
        else:
            raise RuntimeError("Raft election timed out")
    return groups


def key(index):
    return f"{'a' if index % 2 == 0 else 'z'}/{index:08d}"


def value(index):
    return f"{index:064d}"


def measure(label, clients, count, op, expected=None):
    # Every worker owns a distinct session and a disjoint, interleaved slice of indices.
    barrier = Barrier(len(clients))

    def worker(worker_id, db):
        barrier.wait()
        samples = []
        reads = []
        begin = time.perf_counter_ns()
        for i in range(worker_id, count, len(clients)):
            tick = time.perf_counter_ns()
            result = op(db, i)
            samples.append((time.perf_counter_ns() - tick) / 1e6)
            if expected is not None:
                reads.append((i, result))
        end = time.perf_counter_ns()
        if expected is not None and any(v != expected[i] for i, v in reads):
            raise ValueError(f"{label}: unexpected read result")
        return begin, end, samples

    with ThreadPoolExecutor(len(clients)) as pool:
        futures = [pool.submit(worker, i, db) for i, db in enumerate(clients)]
        results = [f.result() for f in futures]
    times = sorted(t for _, _, samples in results for t in samples)
    seconds = (max(end for _, end, _ in results) - min(begin for begin, _, _ in results)) / 1e9
    print(f"{label:26s} {count:5d} {statistics.median(times):9.3f} "
          f"{times[math.ceil(count*.95)-1]:9.3f} {times[math.ceil(count*.99)-1]:9.3f} "
          f"{count/seconds:9.1f}", flush=True)


def point_workload(label, dbs, count, seed):
    db = dbs[0]
    keys = [key(i) for i in range(count)]
    values = [value(seed + i) for i in range(count)]
    for i in range(count):
        db.put(keys[i], value(0))
    for i in range(12):
        client = dbs[i % len(dbs)]
        client.put(keys[i % count], value(i))
        client.get(keys[i % count])
    measure(label + " put", dbs, count, lambda conn, i: conn.put(keys[i], values[i]))
    if len(dbs) == 1:
        measure(label + " get", [db], count, lambda conn, i: conn.get(keys[i]), expected=values)
    elif any(db.get(k) != v for k, v in zip(keys, values)):
        raise ValueError(f"{label}: concurrent write verification failed")


def transactions(label, db, count, seed):
    def commit(conn, i):
        with conn.transaction() as tx:
            tx.put("a/tx", value(seed + i))
            tx.put("z/tx", value(seed + i))

    for i in range(12):
        commit(db, i)
    measure(label + " txn2", [db], count, commit)
    for k in ("a/tx", "z/tx"):
        if db.get(k) != value(seed + count - 1):
            raise ValueError(f"{label}: unexpected transaction result")


def run(root, count):
    print("case                           n    p50-ms    p95-ms    p99-ms     ops/s", flush=True)
    with ExitStack() as stack:
        proc = start(stack, [CLI, root / "single", "serve", "0"])
        db = stack.enter_context(KotoyDB.connect(json.loads(proc.stdout.readline())["port"]))
        point_workload("TCP", [db], count, 1000)
        transactions("TCP", db, count, 2000)
    with ExitStack() as stack:
        groups = raft_groups(stack, root)
        home, right = groups
        config = root / "topology.json"
        config.write_text(json.dumps(dict(coordinator=home, groups=groups)))
        with ClusterDB(home, groups[home], executable=RAFT) as db:
            point_workload("Cluster", [db], count, 1000)
            transactions("Cluster", db, count, 2000)
        clients = [stack.enter_context(RangeDB(config, executable=RAFT)) for _ in range(4)]
        db = clients[0]
        for phase in ("before", "after"):
            if phase == "after":
                db.split("m", right)
            prefix = "Range " + phase
            point_workload(prefix, [db], count, 1000)
            transactions(prefix, db, count, 2000)
            point_workload(prefix + " 4c", clients, count, 3000)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--operations", type=int, default=100, help="total measured calls per row")
    args = parser.parse_args()
    if args.operations < 4:
        parser.error("--operations must be at least 4")
    with tempfile.TemporaryDirectory() as directory:
        run(Path(directory), args.operations)
