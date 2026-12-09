"""Lab 2: asynchronous replication between regions, and what a session token buys you.

tokyo commits writes; osaka gets them later through the change feed (100 ms simulated RTT). An osaka read
right after a tokyo write can be stale. Handing osaka the tokyo session token makes osaka read its own writes.

    PYTHONPATH=python python3 examples/labs/02_replication_and_session.py
"""
import tempfile
import time

from kotoydb import LocalAccount

ROUNDS = 10

with tempfile.TemporaryDirectory() as directory, \
        LocalAccount(directory, regions=("tokyo", "osaka"), partitions=1, consistency="session",
                     rtt_ms={"tokyo/osaka": 100}) as account, \
        account.client("tokyo") as tokyo, account.client("osaka") as osaka:
    print(f"[1] account up: p0 write region {account.write_region(0)}, consistency session, tokyo/osaka RTT 100 ms")
    t_orders, o_orders = tokyo.container("orders"), osaka.container("orders")

    stale = 0
    for n in range(ROUNDS):
        t_orders.upsert_item({"id": "o1", "customerId": "c1", "n": n})
        seen = o_orders.read_item("o1", "c1", consistency="eventual")
        if seen is None or seen["n"] != n:
            stale += 1
    print(f"[2] {ROUNDS} times: tokyo writes o1, osaka reads it at once with eventual -> {stale} stale reads")

    written = t_orders.upsert_item({"id": "o1", "customerId": "c1", "n": "latest"})
    lsns = {region: state["lsn"] for region, state in tokyo.status()[0].items()}
    print(f"[3] tokyo committed LSN {written['_lsn']}; client.status() right after, lsn per region: {lsns}")
    time.sleep(0.5)
    lsns = {region: state["lsn"] for region, state in tokyo.status()[0].items()}
    print(f"    0.5 s later: {lsns} (each value is what one member of that region has applied)")

    written = t_orders.upsert_item({"id": "o2", "customerId": "c1", "note": "session demo"})
    print(f"[4] tokyo wrote o2 (_lsn={written['_lsn']}); session tokens: tokyo {tokyo.session_token}, "
          f"osaka {osaka.session_token}")
    seen = o_orders.read_item("o2", "c1")
    print(f"    osaka session read with its own token at once: {seen} (session = your own writes only)")
    osaka.session_token = tokyo.session_token
    started = time.monotonic()
    seen = o_orders.read_item("o2", "c1")
    print(f"[5] copied the token to osaka; its session read waited {time.monotonic() - started:.2f} s "
          f"and saw o2 (_lsn={seen['_lsn']})")
