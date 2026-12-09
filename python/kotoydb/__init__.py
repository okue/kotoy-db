"""Python client for kotoy-db, a Cosmos DB style document database on Raft groups.

    from kotoydb import LocalAccount

    with LocalAccount("./kotoy-data", regions=("local",), members=1, partitions=1) as account:  # standalone
        with account.client("local") as client:
            orders = client.container("orders")
            orders.upsert_item({"id": "o1", "customerId": "c1", "total": 30})
            orders.query_items("SELECT * FROM c WHERE c.total > 10")
"""
from .account import Account
from .client import LEVELS, Client, KotoyError, QueryPage, WriteRejectedError
from .local import LocalAccount

__all__ = ["Account", "Client", "KotoyError", "LEVELS", "LocalAccount", "QueryPage", "WriteRejectedError"]
