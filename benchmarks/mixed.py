"""Two TCP writers appending histories and two TCP readers querying their latest ten."""
import json
import os
import subprocess
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from kotoydb import KotoyDB
from single_node import compaction_intervals, report_overlap, summarize


def observe(samples, operation):
    start = time.time_ns() // 1000
    tick = time.perf_counter_ns()
    result = operation()
    elapsed = (time.perf_counter_ns() - tick) / 1e6
    samples.append((start, time.time_ns() // 1000, elapsed))
    return result


def run(directory):
    binary = os.environ.get("KOTOY_BIN") or Path(__file__).resolve().parents[1] / "cli/build/install/kotoy/bin/kotoy"
    ready = threading.Barrier(4, timeout=30)
    stop = threading.Event()
    payload = "x" * 16384
    sql = "SELECT k,v FROM kv WHERE k BETWEEN ? AND ? ORDER BY k DESC LIMIT 10"

    def write(series):
        samples = []
        with KotoyDB.connect(port) as db:
            ready.wait()
            for i in range(20000):
                key = f"{series}/{i:08d}"
                observe(samples, lambda: db.put(key, payload))
        return samples

    def read(series):
        samples = []
        with KotoyDB.connect(port) as db:
            ready.wait()
            while not stop.is_set():
                rows = observe(samples, lambda: db.query(sql, [series + "/", series + "/9"])["rows"])
                if rows:
                    last = int(rows[0][0].split("/")[1])
                    expected = [[f"{series}/{i:08d}", payload] for i in range(last, max(-1, last-10), -1)]
                    if rows != expected:
                        raise ValueError("inconsistent latest-ten result")
                stop.wait(.01)
        return samples

    with subprocess.Popen([binary, directory, "serve", "0"], stdout=subprocess.PIPE, text=True) as server:
        try:
            port = json.loads(server.stdout.readline())["port"]
            # Calibrate the same ten-row response and sync write on an idle TCP server.
            with KotoyDB.connect(port) as client:
                for i in range(10):
                    client.put(f"base/{i}", payload)
                for label, operation in [
                    ("idle latest-10", lambda: client.query(sql, ["base/", "base/9"])),
                    ("idle put", lambda: client.put("baseline", payload)),
                ]:
                    samples = []
                    for _ in range(220):
                        observe(samples, operation)
                    summarize(label, [x[2] for x in samples[20:]])
            with ThreadPoolExecutor(max_workers=4) as pool:
                writers = [pool.submit(write, series) for series in ("a", "b")]
                readers = [pool.submit(read, series) for series in ("a", "b")]
                try:
                    writes = [sample for task in writers for sample in task.result()]
                finally:
                    stop.set()
                reads = [sample for task in readers for sample in task.result()]
        finally:
            server.terminate()
            server.wait(timeout=10)
    intervals = compaction_intervals(directory)
    span = (max(x[1] for x in writes + reads) - min(x[0] for x in writes + reads)) / 1e6
    print(f"compactions={len(intervals)} wall={span:.1f}s mixed ops/s={(len(writes)+len(reads))/span:.1f}")
    for label, samples in [("put", writes), ("latest-10", reads)]:
        report_overlap(label, samples, intervals)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        run(directory)
