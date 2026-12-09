"""Lab 4: bounded staleness caps how far a region may fall behind (K versions or T seconds).

With K = 5, tokyo keeps writing while every osaka member is stopped. Once osaka trails by K versions,
tokyo refuses writes with status "throttled"; when osaka is back and catches up, writes succeed again.

    PYTHONPATH=python python3 examples/labs/04_bounded_staleness.py
"""
import tempfile
import time

from kotoydb import LocalAccount, WriteRejectedError

K, T = 5, 60.0


def acked(client):
    """(the LSN osaka reported to tokyo as applied, tokyo's own LSN), as one tokyo member answers."""
    tokyo = client.status()[0]["tokyo"]
    return tokyo["acks"].get("osaka"), tokyo["lsn"]


def wait_caught_up(client, lsn):
    """Waits until the tokyo member that answers has applied `lsn` and osaka has acknowledged everything.

    That member may be a follower a little behind its leader, so waiting for acked == lsn alone could stop early.
    """
    while True:
        osaka, tokyo = acked(client)
        if osaka == tokyo and tokyo >= lsn:
            return osaka, tokyo
        time.sleep(0.1)


with tempfile.TemporaryDirectory() as directory, \
        LocalAccount(directory, regions=("tokyo", "osaka"), partitions=1, consistency="bounded",
                     bounded_staleness=(K, T), throttle_timeout_ms=2000, rtt_ms={"tokyo/osaka": 20}) as account, \
        account.client("tokyo") as tokyo:
    orders = tokyo.container("orders")
    first = orders.upsert_item({"id": "o0", "customerId": "c1"})
    print(f"[1] bounded staleness K={K} versions, T={T:.0f} s; "
          f"(osaka acked, tokyo lsn) = {wait_caught_up(tokyo, first['_lsn'])}")

    for member in account.members_of("osaka"):
        account.stop_node("osaka", member)
    states = {name: state for name, state in account.node_states().items() if name.startswith("osaka")}
    print(f"[2] stopped every osaka member: {states}")

    n = 0
    while True:
        n += 1
        started = time.monotonic()
        try:
            item = orders.upsert_item({"id": f"o{n}", "customerId": "c1"})
            print(f"    write o{n}: ok (_lsn={item['_lsn']})")
        except WriteRejectedError as error:
            print(f"[3] write o{n}: rejected with {error.status!r} after {time.monotonic() - started:.1f} s "
                  f"of retries; {n - 1} writes succeeded while osaka was away")
            break
    print(f"    (osaka acked, tokyo lsn) = {acked(tokyo)}: osaka already trails by K versions")

    for member in account.members_of("osaka"):
        account.start_node("osaka", member)
    with account.client("osaka") as osaka:
        osaka.wait_ready()
    started = time.monotonic()
    item = orders.upsert_item({"id": f"o{n}", "customerId": "c1"})
    print(f"[4] started osaka again: write o{n} ok in {time.monotonic() - started:.2f} s (_lsn={item['_lsn']}); "
          f"then (osaka acked, tokyo lsn) = {wait_caught_up(tokyo, item['_lsn'])}")
