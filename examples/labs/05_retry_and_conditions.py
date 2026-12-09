"""Lab 5: safe retries (request_id), optimistic concurrency (if_match) and all-or-nothing batches.

A resent request_id returns the first result instead of writing twice; if_match with a stale _lsn is refused
with precondition_failed; a batch where one operation fails writes nothing. Runs on a standalone account (1 x 1).

    PYTHONPATH=python python3 examples/labs/05_retry_and_conditions.py
"""
import tempfile
from uuid import uuid4

from kotoydb import LocalAccount, WriteRejectedError


def lsn(client):
    """The last LSN the partition has assigned."""
    return client.status()[0]["local"]["lsn"]


with tempfile.TemporaryDirectory() as directory, \
        LocalAccount(directory, regions=("local",), members=1, partitions=1) as account, \
        account.client("local") as client:
    orders = client.container("orders")

    request_id = uuid4()
    first = orders.upsert_item({"id": "o1", "customerId": "c1", "total": 30}, request_id=request_id)
    again = orders.upsert_item({"id": "o1", "customerId": "c1", "total": 30}, request_id=request_id)
    print(f"[1] upsert o1 twice with request_id {str(request_id)[:8]}...: _lsn {first['_lsn']} then {again['_lsn']}; "
          f"partition LSN is {lsn(client)} (one write, not two)")
    fresh = orders.upsert_item({"id": "o1", "customerId": "c1", "total": 30})
    print(f"    the same body without request_id (a new id each time) writes again: _lsn {fresh['_lsn']}")

    read = orders.read_item("o1", "c1")
    orders.upsert_item({**read, "total": 35})  # someone else updates o1 after we read it
    try:
        orders.replace_item({**read, "total": read["total"] - 10}, if_match=read["_lsn"])
        print("[2] unexpected: the stale replace succeeded")
    except WriteRejectedError as error:
        print(f"[2] replace o1 with if_match={read['_lsn']} after another writer moved it to "
              f"_lsn {orders.read_item('o1', 'c1')['_lsn']}: rejected with {error.status!r}")
    current = orders.read_item("o1", "c1")
    updated = orders.replace_item({**current, "total": current["total"] - 10}, if_match=current["_lsn"])
    print(f"    re-read and retried with if_match={current['_lsn']}: ok, total={updated['total']} "
          f"(_lsn {updated['_lsn']})")

    before = lsn(client)
    try:
        with orders.batch("c1") as batch:
            batch.create_item({"id": "o2", "customerId": "c1", "total": 10})
            batch.upsert_item({"id": "o3", "customerId": "c1", "total": 20})
            batch.replace_item({"id": "missing", "customerId": "c1", "total": 0})
        print("[3] unexpected: the batch succeeded")
    except WriteRejectedError as error:
        print(f"[3] batch (create o2, upsert o3, replace missing): rejected with {error.status!r}, "
              f"per operation {error.results}")
    print(f"    items in c1 afterwards: {[i['id'] for i in orders.read_partition('c1')]}; "
          f"partition LSN {before} -> {lsn(client)} (nothing written)")
    with orders.batch("c1") as batch:
        batch.create_item({"id": "o2", "customerId": "c1", "total": 10})
        batch.upsert_item({"id": "o3", "customerId": "c1", "total": 20})
    print(f"    without the bad operation: committed as one write, _lsn {batch.lsn} for "
          f"{[i['id'] for i in batch.items]}")
