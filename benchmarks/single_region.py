"""Latency of one client against standalone (one member) and a three-member single region.

Each shape runs on loopback with one physical partition. One Client sends requests one at a time
and times each round trip as the caller sees it, including the `kotoy driver` process. The account
default is Strong; reads and queries ask for Session, except where a row names the level. The last
rows time upserts while a second Client keeps querying every item.

    ./gradlew :server:installDist
    PYTHONPATH=python python3 benchmarks/single_region.py --operations 200 --items 2000
"""
import argparse
import math
import random
import statistics
import tempfile
import threading
import time
from contextlib import contextmanager

from kotoydb import LocalAccount

SHAPES = (("standalone (1 member)", 1), ("single region (3 members)", 3))


def percentile(samples, fraction):
    ordered = sorted(samples)
    return ordered[math.ceil(len(ordered) * fraction) - 1]


def timed(samples, call):
    started = time.perf_counter()
    result = call()
    samples.append((time.perf_counter() - started) * 1000)
    return result


FULL_SCAN = "SELECT VALUE COUNT(1) FROM c WHERE c.status = 'paid' AND c.total > 500"


def read_existing(orders, i):
    item = orders.read_item(f"o{i}", f"c{i % 50}", consistency="session")
    assert item is not None and item["id"] == f"o{i}", item
    return item


@contextmanager
def scanning(orders, consistency):
    """Queries every item over and over on another thread; yields a list whose length counts the queries."""
    done, stop = [], threading.Event()

    def loop():
        while not stop.is_set():
            orders.query_items(FULL_SCAN, consistency=consistency)
            done.append(1)

    thread = threading.Thread(target=loop, daemon=True)
    thread.start()
    try:
        yield done
    finally:
        stop.set()
        thread.join()


def measure(members, operations, items, warmup=20):
    rng = random.Random(42)
    with tempfile.TemporaryDirectory() as directory, \
            LocalAccount(directory, regions=("local",), members=members, partitions=1, consistency="strong") as account, \
            account.client("local") as client, account.client("local") as scanner:
        orders = client.container("orders")
        for i in range(items):
            orders.upsert_item({"id": f"o{i}", "customerId": f"c{i % 50}", "total": rng.randint(1, 1000),
                                "status": rng.choice(["new", "paid", "shipped"])})
        cases = {
            "upsert": lambda i: orders.upsert_item({"id": f"w{i}", "customerId": "writer", "total": i}),
            "read_item": lambda i: read_existing(orders, rng.randrange(items)),
            "query (one logical partition)": lambda i: orders.query_items(
                "SELECT VALUE COUNT(1) FROM c WHERE c.customerId = @pk", parameters={"@pk": f"c{i % 50}"},
                consistency="session"),
            f"query (all {items} items)": lambda i: orders.query_items(FULL_SCAN, consistency="session"),
            f"query (top 10 of {items} by total)": lambda i: orders.query_items(
                "SELECT TOP 10 c.id, c.total FROM c ORDER BY c.total DESC", consistency="session"),
            f"query (GROUP BY over {items})": lambda i: orders.query_items(
                "SELECT c.status, COUNT(1) AS n, SUM(c.total) AS total FROM c GROUP BY c.status", consistency="session"),
        }

        def run(case):
            for i in range(warmup):
                case(i)
            samples = []
            for i in range(operations):
                timed(samples, lambda: case(i))
            return statistics.median(samples), percentile(samples, 0.95)

        rows = {name: run(case) for name, case in cases.items()}
        for level in ("session", "strong"):
            with scanning(scanner.container("orders"), level) as done:
                started = time.perf_counter()
                rows[f"upsert, another client querying all items ({level})"] = run(cases["upsert"])
                print(f"{members} member(s), {level}: {len(done) / (time.perf_counter() - started):.0f} full queries/s alongside")
        return rows


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--operations", type=int, default=200)
    parser.add_argument("--items", type=int, default=2000)
    args = parser.parse_args()
    results = {label: measure(members, args.operations, args.items) for label, members in SHAPES}
    print("| operation | " + " | ".join(f"{label} p50 / p95 (ms)" for label, _ in SHAPES) + " |")
    print("| --- | " + " | ".join("---:" for _ in SHAPES) + " |")
    for name in next(iter(results.values())):
        cells = [f"{results[label][name][0]:.2f} / {results[label][name][1]:.2f}" for label, _ in SHAPES]
        print(f"| {name} | " + " | ".join(cells) + " |")


if __name__ == "__main__":
    main()
