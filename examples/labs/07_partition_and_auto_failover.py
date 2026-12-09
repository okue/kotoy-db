"""Lab 7: a network partition, the write lease, and automatic failover (RPO > 0 under session).

A tokyo client keeps writing while tokyo is cut off from osaka and the control plane. tokyo stops acknowledging
once its 1 s lease runs out; about 2 s later the control plane moves the partition to osaka. After the heal, tokyo
rejoins as a replica and undoes what it acknowledged but never sent to osaka: those writes are lost.

    PYTHONPATH=python python3 examples/labs/07_partition_and_auto_failover.py
"""
import json
import tempfile
import threading
import time
import urllib.request
from collections import Counter

from kotoydb import KotoyError, LocalAccount

ISOLATE_AT, HEAL_AFTER = 2.0, 8.0


def traced_write(account, region, doc):
    """A write through the console's driver for region; the trace lists every step, retries included."""
    body = dict(region=region, op="upsert", container="orders", doc=doc, trace=True)
    request = urllib.request.Request(account.console() + "api/execute", data=json.dumps(body).encode(),
                                     headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=60) as reply:
        return json.loads(reply.read())


def wait_for_event(account, kind):
    while True:
        found = [event for event in account.events() if event["kind"] == kind]
        if found:
            return found[-1]
        time.sleep(0.1)


with tempfile.TemporaryDirectory() as directory, \
        LocalAccount(directory, regions=("tokyo", "osaka"), partitions=1, consistency="session", auto_failover=2,
                     faults=True, rtt_ms={"tokyo/osaka": 10}) as account, \
        account.client("tokyo") as tokyo, account.client("osaka") as osaka:
    print(f"[1] p0 write region {account.write_region(0)}; auto failover after 2 s, so tokyo writes under a 1 s lease")
    acks, errors, done = [], [], threading.Event()  # acks: (id, wall-clock time the write returned ok)

    def keep_writing():
        orders, n = tokyo.container("orders"), 0
        while not done.is_set():
            n += 1
            try:
                orders.upsert_item({"id": f"t{n}", "customerId": "c1"})
                acks.append((f"t{n}", time.time()))
            except KotoyError as error:
                errors.append(str(error))

    writer = threading.Thread(target=keep_writing, daemon=True)
    writer.start()
    time.sleep(ISOLATE_AT)
    account.isolate("tokyo")
    isolated = time.time()
    print(f"[2] isolated tokyo from osaka and the control plane after {len(acks)} acknowledged writes")

    traced = {}
    time.sleep(1.5)  # tokyo's lease has surely run out by now
    probe = threading.Thread(daemon=True, target=lambda: traced.update(
        traced_write(account, "tokyo", {"id": "probe", "customerId": "c1"})))
    probe.start()
    moved = wait_for_event(account, "failover")
    print(f"[3] failover event: reason={moved['reason']}, force={moved['force']}; epoch {moved['epoch']} started in "
          f"osaka at +{moved['startedAt'] / 1000 - isolated:.2f} s from LSN {moved['start']}; "
          f"write_region(0) = {account.write_region(0)}")

    time.sleep(max(0.0, isolated + HEAL_AFTER - time.time()))
    account.heal()
    healed = time.time()
    rejoined = wait_for_event(account, "rejoined")
    print(f"[4] healed at +{healed - isolated:.1f} s; tokyo rejoined as a replica {time.time() - healed:.2f} s later "
          f"and undid {rejoined['undone']} writes")
    time.sleep(0.5)
    done.set()
    writer.join(timeout=40)
    probe.join(timeout=40)

    lost = {w["id"] for entry in account.lost_writes(0, "tokyo") for w in entry["writes"]}
    before = [key for key, at in acks if at < isolated]
    after = [(key, at) for key, at in acks if isolated <= at < healed]
    late = [(key, at) for key, at in acks if at >= healed]
    print(f"[5] tokyo client: {len(before)} acks before the cut ({len(lost & set(before))} later lost); "
          f"{len(after)} acks after it, the last at +{after[-1][1] - isolated:.2f} s "
          f"({len(lost & {key for key, _ in after})} later lost)")
    print(f"    its next write {late[0][0]} stalled until +{late[0][1] - isolated:.2f} s (after the heal), then landed "
          f"in osaka; errors the client saw: {dict(Counter(errors)) or 'none'}")
    retries = Counter(step["reason"] for step in traced["trace"]["steps"] if step["kind"] == "retry")
    print(f"    a traced tokyo write sent at +1.5 s shows why: the driver retried {dict(retries)}, "
          f"then got {traced['result']['status']!r} in epoch {traced['result']['epoch']}")

    print(f"[6] lost_writes(0, 'tokyo') holds {len(lost)} writes. tokyo's last ack was at "
          f"+{after[-1][1] - isolated:.2f} s and osaka started epoch {moved['epoch']} at "
          f"+{moved['startedAt'] / 1000 - isolated:.2f} s: thanks to the lease, never both at once")
    final = {item["id"] for item in osaka.container("orders").read_partition("c1")}
    print(f"[7] final read from osaka: {len(final)} items; lost ones present: {sorted(lost & final) or 'none'}")
