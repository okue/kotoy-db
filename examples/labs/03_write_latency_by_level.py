"""Lab 3: what the account's consistency level costs a write.

Two accounts, one after the other, both tokyo (write region) / osaka with a 100 ms simulated RTT.
Under session a tokyo write returns once tokyo's Raft group commits it; under strong it also waits
until osaka has applied it, so it pays roughly one more round trip to osaka.

    PYTHONPATH=python python3 examples/labs/03_write_latency_by_level.py
"""
import statistics
import tempfile
import time

from kotoydb import LocalAccount

WRITES = 20

results = {}
for step, level in enumerate(("session", "strong"), start=1):
    with tempfile.TemporaryDirectory() as directory, \
            LocalAccount(directory, regions=("tokyo", "osaka"), partitions=1, consistency=level,
                         rtt_ms={"tokyo/osaka": 100}) as account, \
            account.client("tokyo") as tokyo, account.client("osaka") as osaka:
        orders = tokyo.container("orders")
        orders.upsert_item({"id": "warmup", "customerId": "c1"})
        osaka.container("orders").read_item("warmup", "c1", consistency="eventual")  # osaka's driver connects
        took = []
        for n in range(WRITES):
            started = time.monotonic()
            orders.upsert_item({"id": f"o{n}", "customerId": "c1", "n": n})
            took.append((time.monotonic() - started) * 1000)
        # Right after the last write returns, does osaka already have it?
        last = osaka.container("orders").read_item(f"o{WRITES - 1}", "c1", consistency="eventual")
        results[level] = statistics.median(took)
        print(f"[{step}] {level:7}: {WRITES} upserts from tokyo, median {statistics.median(took):6.1f} ms "
              f"(min {min(took):.1f}, max {max(took):.1f}); osaka has the last one at once: {last is not None}")

print(f"[3] strong costs {results['strong'] - results['session']:.0f} ms more per write: osaka must fetch, commit "
      f"and acknowledge it, at least one 100 ms round trip")
