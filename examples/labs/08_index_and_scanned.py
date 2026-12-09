"""Lab 8: what a secondary index and a partition key equality save a query.

1,000 orders over 4 physical partitions; /status is indexed, /channel is not, and both split the items
the same way (4 values, 250 items each). The same filter reads 250 items through the index and all 1,000
without it; an equality on the partition key asks one physical partition instead of all four.

    PYTHONPATH=python python3 examples/labs/08_index_and_scanned.py
"""
import json
import tempfile
import urllib.request

from kotoydb import LocalAccount

STATUSES = ("open", "paid", "shipped", "closed")
CHANNELS = ("web", "store", "phone", "app")
CONTAINERS = {"orders": {"partitionKey": "/customerId", "indexes": ["/status"]}}


def explain(account, query):
    """Runs a query through the console, whose reply also says how each physical partition answered it."""
    body = dict(region="local", op="query", container="orders", query=query)
    request = urllib.request.Request(account.console() + "api/execute", data=json.dumps(body).encode(),
                                     headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=30) as reply:
        return json.loads(reply.read())["result"]


with tempfile.TemporaryDirectory() as directory, \
        LocalAccount(directory, regions=("local",), members=1, partitions=4, containers=CONTAINERS) as account, \
        account.client("local") as client:
    orders = client.container("orders")
    for customer in range(20):
        with orders.batch(f"c{customer}") as batch:
            for n in range(50):
                i = customer * 50 + n
                batch.create_item({"id": f"o{i}", "customerId": f"c{customer}", "total": i,
                                   "status": STATUSES[i % 4], "channel": CHANNELS[i % 4]})
    count = orders.query_items("SELECT VALUE COUNT(1) FROM c")[0]
    print(f"[1] wrote {count} orders for 20 customers in 20 batches; /status is indexed, /channel is not")

    queries = [
        ("indexed path", "SELECT VALUE COUNT(1) FROM c WHERE c.status = 'open'"),
        ("non-indexed path", "SELECT VALUE COUNT(1) FROM c WHERE c.channel = 'web'"),
        ("partition key", "SELECT VALUE COUNT(1) FROM c WHERE c.customerId = 'c7'"),
        ("partition key + index", "SELECT VALUE COUNT(1) FROM c WHERE c.customerId = 'c7' AND c.status = 'open'"),
    ]
    for step, (label, query) in enumerate(queries, start=2):
        result = explain(account, query)
        print(f"[{step}] {label}: {query}")
        scanned = result["scanned"]  # items read, per physical partition asked
        print(f"    rows={result['items']} partitionKey={result['partitionKey']} partitions asked={sorted(scanned)} "
              f"scanned={sum(scanned.values())} {scanned} indexes={set(result['indexes'].values())}")
