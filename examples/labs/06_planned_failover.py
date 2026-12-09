"""Lab 6: a planned failover moves a partition's write region without losing a write.

tokyo writes; the control plane moves partition 0 to osaka (epoch 0 -> 1) while a tokyo client keeps writing.
The old write region is fenced until osaka has caught up, so nothing is undone, and the driver re-routes
the tokyo client's writes to osaka by itself. Afterwards tokyo's writes pay the 100 ms trip to osaka.

    PYTHONPATH=python python3 examples/labs/06_planned_failover.py
"""
import statistics
import tempfile
import threading
import time

from kotoydb import KotoyError, LocalAccount


def median_write_ms(orders, prefix, count=10):
    took = []
    for n in range(count):
        started = time.monotonic()
        orders.upsert_item({"id": f"{prefix}{n}", "customerId": "c1"})
        took.append((time.monotonic() - started) * 1000)
    return statistics.median(took)


with tempfile.TemporaryDirectory() as directory, \
        LocalAccount(directory, regions=("tokyo", "osaka"), partitions=1, rtt_ms={"tokyo/osaka": 100}) as account, \
        account.client("tokyo") as tokyo, account.client("osaka") as osaka:
    t_orders, o_orders = tokyo.container("orders"), osaka.container("orders")
    before = median_write_ms(t_orders, "before")
    print(f"[1] p0 write region {account.write_region(0)}, epoch {account.epoch(0)}; "
          f"tokyo client wrote 10 items, median {before:.0f} ms")

    outcomes, done = [], threading.Event()

    def keep_writing():
        n = 0
        while not done.is_set():
            n += 1
            started = time.monotonic()
            try:
                t_orders.upsert_item({"id": f"during{n}", "customerId": "c1"})
                outcomes.append((f"during{n}", "ok", time.monotonic() - started))
            except KotoyError as error:
                outcomes.append((f"during{n}", str(error), time.monotonic() - started))

    writer = threading.Thread(target=keep_writing, daemon=True)
    writer.start()
    time.sleep(0.5)
    moved = account.failover(0, "osaka")
    time.sleep(0.5)
    done.set()
    writer.join()
    print(f"[2] account.failover(0, 'osaka') returned {moved}")
    acknowledged = {f"before{n}" for n in range(10)} | {key for key, outcome, _ in outcomes if outcome == "ok"}
    failed = len(outcomes) + 10 - len(acknowledged)
    print(f"    meanwhile the tokyo client wrote {len(outcomes)} items: {failed} failed, "
          f"slowest {max(took for *_, took in outcomes) * 1000:.0f} ms (fenced, then re-routed by the driver)")
    print(f"[3] p0 write region {account.write_region(0)}, epoch {account.epoch(0)}")

    # With tokyo's session token, osaka's read waits until its members hold every write tokyo saw acknowledged.
    osaka.session_token = tokyo.session_token
    ids = {item["id"] for item in o_orders.read_partition("c1")}
    print(f"[4] osaka holds {len(ids)} items; of the {len(acknowledged)} the tokyo client had acknowledged, "
          f"missing: {sorted(acknowledged - ids) or 'none'}")

    after = median_write_ms(t_orders, "after")
    near = median_write_ms(o_orders, "near")
    status = tokyo.status()[0]
    print(f"[5] tokyo client writes now go to osaka: median {after:.0f} ms (was {before:.0f} ms); "
          f"osaka client: {near:.0f} ms")
    print(f"    modes: tokyo={status['tokyo']['mode']}, osaka={status['osaka']['mode']}; lsn right after the burst: "
          f"tokyo={status['tokyo']['lsn']}, osaka={status['osaka']['lsn']} (tokyo now replays osaka's feed)")
