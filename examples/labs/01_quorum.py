"""Lab 1: majority quorum in a single region (1 region x 3 members).

A Raft group of 3 commits a write once 2 members have it. Stop the leader and a new one takes over;
stop a second member and writes stop (the driver gives up after about 30 s); start one again and writes resume.

    PYTHONPATH=python python3 examples/labs/01_quorum.py
"""
import json
import tempfile
import time
import urllib.request
from uuid import uuid4

from kotoydb import KotoyError, LocalAccount


def raft_roles(account):
    """{member: role} of partition 0's group, from the console's /api/status ("?" for a member that is down)."""
    with urllib.request.urlopen(account.console() + "api/status", timeout=30) as reply:
        members = json.loads(reply.read())[0]["regions"]["local"]
    return {m["member"]: m.get("raft", {}).get("role", "?") for m in members}


def leader(account):
    return next((m for m, role in raft_roles(account).items() if role == "leader"), None)


def timed(call):
    started = time.monotonic()
    return call(), time.monotonic() - started


with tempfile.TemporaryDirectory() as directory, \
        LocalAccount(directory, regions=("local",), members=3, partitions=1) as account, \
        account.client("local") as client:
    orders = client.container("orders")
    item = orders.upsert_item({"id": "o1", "customerId": "c1", "step": 1})
    first = leader(account)
    print(f"[1] wrote o1 (_lsn={item['_lsn']}); Raft roles: {raft_roles(account)} -> leader is local/{first}")

    account.stop_node("local", first)
    item, took = timed(lambda: orders.upsert_item({"id": "o2", "customerId": "c1", "step": 2}))
    print(f"[2] stopped the leader local/{first}: write o2 still succeeded in {took:.2f} s (_lsn={item['_lsn']})")
    print(f"    Raft roles now: {raft_roles(account)} (2 of 3 members are a majority)")

    second = next(m for m in (1, 2, 3) if m not in (first, leader(account)))
    account.stop_node("local", second)
    print(f"[3] stopped local/{second} too: only 1 of 3 members runs ({account.node_states()})")
    request_id = uuid4()
    started = time.monotonic()
    try:
        orders.upsert_item({"id": "o3", "customerId": "c1", "step": 3}, request_id=request_id)
        print("    unexpected: write o3 succeeded without a majority")
    except KotoyError as error:
        print(f"    write o3 failed after {time.monotonic() - started:.1f} s: {str(error).split(',')[0]}")
    read, took = timed(lambda: orders.read_item("o1", "c1"))
    print(f"    a session read of o1 still answers from the surviving member in {took:.2f} s: step={read['step']}")

    account.start_node("local", second)
    client.wait_ready()
    # The failed write's outcome is unknown: it may sit in the leader's log and commit once a majority returns.
    seen = orders.read_item("o3", "c1")
    print(f"[4] started local/{second} again: o3 before any resend: "
          + (f"present (_lsn={seen['_lsn']}), the 'failed' write committed" if seen else "absent"))
    # Resending with the same request_id is safe: it returns the first result instead of writing twice.
    item, took = timed(lambda: orders.upsert_item({"id": "o3", "customerId": "c1", "step": 3}, request_id=request_id))
    print(f"    resent o3 with the same request_id: ok in {took:.2f} s (_lsn={item['_lsn']})")
    item = orders.upsert_item({"id": "o4", "customerId": "c1", "step": 4})
    print(f"    next write o4 got _lsn={item['_lsn']}; Raft roles: {raft_roles(account)}")
    print(f"    items in c1: {[i['id'] for i in orders.read_partition('c1')]}")
