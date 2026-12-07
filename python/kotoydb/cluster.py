"""Client for a single fixed Raft group on loopback."""
from contextlib import contextmanager
import os
from pathlib import Path
import shutil
from threading import RLock
from uuid import UUID, uuid4

from ._transport import JsonLinesTransport, KotoyError


class ClusterDB:
    def __init__(self, group, ports, *, member=1, executable=None):
        local = Path(__file__).resolve().parents[2] / "raft/build/install/kotoy-raft/bin/kotoy-raft"
        binary = executable or os.environ.get("KOTOY_RAFT_BIN") or shutil.which("kotoy-raft") or local
        self._command = [binary, "--session", str(UUID(str(group))), str(member), *map(str, ports)]
        self._connection = None
        self._lock = RLock()

    def __enter__(self):
        with self._lock:
            if self._connection is not None:
                raise KotoyError("client already open")
            self._connection = JsonLinesTransport(None, None, None, command=self._command)
        return self

    def __exit__(self, *exc):
        with self._lock:
            if self._connection is not None:
                self._connection.close()
                self._connection = None

    def _call(self, op, **args):
        with self._lock:
            if self._connection is None:
                raise KotoyError("open the client with a with statement")
            return self._connection.call(op, **args)

    def get(self, key, *, consistency="strong", member=None):
        return self._call("get", key=key, consistency=consistency, member=member)["value"]

    def query(self, sql, params=(), *, consistency="strong", member=None, request_id=None):
        return self._call("query", sql=sql, params=list(params), consistency=consistency, member=member,
                          id=str(request_id or uuid4()))["result"]

    def put(self, key, value, *, request_id=None):
        return self._call("put", key=key, value=value, id=str(request_id or uuid4()))

    def delete(self, key, *, request_id=None):
        return self._call("delete", key=key, id=str(request_id or uuid4()))

    def receipt(self, request_id):
        return self._call("receipt", id=str(request_id))["receipt"]

    @contextmanager
    def transaction(self, *, request_id=None):
        term = self._call("barrier")["term"]
        tx = _Transaction(self, str(request_id or uuid4()))
        try:
            yield tx
            result = self._call("commit", term=term, id=tx.request_id,
                                observed=tx._observed, writes=tx._writes)
            if result["result"] != "ok":
                raise KotoyError(result["result"])
        finally:
            tx._active = False


class _Transaction:
    def __init__(self, db, request_id):
        self._db = db
        self.request_id = request_id
        self._observed = {}
        self._writes = {}
        self._active = True

    def _check(self, key):
        if not isinstance(key, str):
            raise TypeError("key must be a string")
        if not self._active:
            raise KotoyError("transaction closed")

    def get(self, key):
        self._check(key)
        if key in self._writes:
            return self._writes[key]
        if key not in self._observed:
            self._observed[key] = self._db.get(key)
        return self._observed[key]

    def put(self, key, value):
        self._check(key)
        if not isinstance(value, str):
            raise TypeError("value must be a string")
        self._writes[key] = value

    def delete(self, key):
        self._check(key)
        self._writes[key] = None
