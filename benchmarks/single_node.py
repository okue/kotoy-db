"""Run with PYTHONPATH=python after :cli:installDist. Uses a disposable database."""
import argparse
import json
import math
import random
import statistics
import tempfile
import time
from pathlib import Path

from kotoydb import KotoyDB


def key(index):
    return f"run/{index:010d}"


def summarize(label, samples):
    if not samples:
        print(f"{label}: 0 observations")
        return
    times = sorted(samples)
    print(f"{label}: n={len(times)} p50={statistics.median(times):.3f} ms "
          f"p95={times[math.ceil(len(times) * .95) - 1]:.3f} ms "
          f"ops/s={1000 / statistics.mean(times):.1f}")


def baseline(directory):
    rng = random.Random(42)
    size = 4096
    value = '{"status":"done","errors":[]}'
    with KotoyDB(directory) as db:
        with db.transaction():
            for i in range(size):
                db.put(key(i), value)
    with KotoyDB(directory) as db:
        indices = [rng.randrange(size - 9) for _ in range(220)]
        operations = [
            ("put-sync", lambda i: db.put(key(size + i), value), lambda i: None),
            ("get-hit", lambda i: db.get(key(i)), lambda i: value),
            ("get-miss", lambda i: db.get(key(i) + "~"), lambda i: None),
            ("scan-10", lambda i: db.scan(key(i), key(i + 9)),
             lambda i: [[key(j), value] for j in range(i, i + 10)]),
            ("sql-first-10", lambda _: db.query("SELECT k, v FROM kv ORDER BY k LIMIT 10")["rows"],
             lambda _: [[key(j), value] for j in range(10)]),
            ("sql-get", lambda i: db.query("SELECT v FROM kv WHERE k = ?", [key(i)])["rows"],
             lambda i: [[value]]),
        ]
        for name, op, expected in operations:
            samples = []
            for n, i in enumerate(indices):
                start = time.perf_counter_ns()
                result = op(i)
                elapsed = (time.perf_counter_ns() - start) / 1e6
                if result != expected(i):
                    raise ValueError(f"unexpected result for {name}, key {i}")
                if n >= 20:
                    samples.append(elapsed)
            summarize(name, samples)


def compaction(directory):
    # Sustained sync overwrites, intentionally larger than the history workload.
    rng = random.Random(43)
    payload = rng.randbytes(8192).hex()
    observations = []
    with KotoyDB(directory) as db:
        for i in range(40000):
            row = key(i % 4096)
            start = time.time_ns() // 1000
            tick = time.perf_counter_ns()
            db.put(row, payload)
            elapsed = (time.perf_counter_ns() - tick) / 1e6
            observations.append((start, time.time_ns() // 1000, elapsed))
    intervals = compaction_intervals(directory)
    print(f"completed compactions={len(intervals)}")
    report_overlap("put-sync", observations, intervals)


def compaction_intervals(directory):
    jobs = {}
    for log in (Path(directory) / "kotoy-rocks-v1").glob("LOG*"):
        for line in log.read_text().splitlines():
            if "EVENT_LOG_v1 " not in line:
                continue
            event = json.loads(line.split("EVENT_LOG_v1 ", 1)[1])
            kind = event.get("event")
            if kind in ("compaction_started", "compaction_finished"):
                jobs.setdefault(event["job"], {})[kind] = event["time_micros"]
    intervals = [(j["compaction_started"], j["compaction_finished"]) for j in jobs.values()
                 if "compaction_started" in j and "compaction_finished" in j]
    if not intervals:
        raise RuntimeError("No completed compaction observed in RocksDB LOG")
    return intervals


def report_overlap(label, observations, intervals):
    during, outside = [], []
    for start, end, elapsed in observations:
        overlaps = any(start <= b and end >= a for a, b in intervals)
        (during if overlaps else outside).append(elapsed)
    summarize(label + " overlapping compaction", during)
    summarize(label + " outside compaction", outside)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--compaction", action="store_true", help="also run sustained 16 KiB writes")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as directory:
        baseline(directory)
    if args.compaction:
        with tempfile.TemporaryDirectory() as directory:
            compaction(directory)
