"""Compare consistency levels on a simulated three-region account.

Starts tokyo (write region), osaka and virginia on loopback with simulated round trips, then for each
account consistency level measures, from tokyo and from virginia:
  - write latency
  - read latency in the client's own region
  - how often virginia reads a value older than the one tokyo just acknowledged

    ./gradlew :server:installDist
    PYTHONPATH=python python3 benchmarks/multi_region.py --operations 20
"""
import argparse
import statistics
import tempfile
import time

from kotoydb import Client, LocalAccount

RTT = {"tokyo/osaka": 10, "tokyo/virginia": 150, "osaka/virginia": 160}
LEVELS = ("strong", "bounded", "session", "prefix", "eventual")


def p50(samples):
    return statistics.median(samples) * 1000


def measure(account, level, operations):
    topology = account.topology(f"{level}.json", consistency=level)
    binary = account.binary
    with Client(topology, "tokyo", executable=binary) as tokyo, \
            Client(topology, "virginia", executable=binary) as virginia:
        rows = {}
        for name, client in (("tokyo", tokyo), ("virginia", virginia)):
            orders = client.container("orders")
            writes, reads = [], []
            for i in range(operations):
                started = time.monotonic()
                orders.upsert_item({"id": f"{name}-{i}", "customerId": f"{level}-{name}", "n": i})
                writes.append(time.monotonic() - started)
                started = time.monotonic()
                orders.read_item(f"{name}-{i}", f"{level}-{name}")
                reads.append(time.monotonic() - started)
            rows[name] = (p50(writes), p50(reads))
        # tokyo acknowledges a new value; a separate virginia session reads it right away.
        stale = 0
        for i in range(operations):
            tokyo.container("orders").upsert_item({"id": "race", "customerId": f"{level}-race", "n": i})
            seen = virginia.container("orders").read_item("race", f"{level}-race")
            if seen is None or seen["n"] != i:
                stale += 1
        return rows, stale


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--operations", type=int, default=20)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as directory:
        account = LocalAccount(directory, regions=("tokyo", "osaka", "virginia"), partitions=1, rtt_ms=RTT,
                               bounded_staleness=(5, 5.0))
        with account:
            print(f"RTT ms: {RTT}  operations per cell: {args.operations}\n")
            print("| level | tokyo write p50 | tokyo read p50 | virginia write p50 | virginia read p50 | virginia stale reads |")
            print("| --- | ---: | ---: | ---: | ---: | ---: |")
            for level in LEVELS:
                rows, stale = measure(account, level, args.operations)
                (tw, tr), (vw, vr) = rows["tokyo"], rows["virginia"]
                print(f"| {level} | {tw:.1f} ms | {tr:.1f} ms | {vw:.1f} ms | {vr:.1f} ms | {stale}/{args.operations} |",
                      flush=True)


if __name__ == "__main__":
    main()
