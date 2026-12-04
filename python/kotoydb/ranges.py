"""Strong ordered KV and serializable transactions spanning loopback Raft groups."""
from contextlib import contextmanager
from threading import RLock
from uuid import uuid4
import os
from pathlib import Path
import shutil

from ._transport import JsonLinesTransport, KotoyError


def _key(value):
    if not isinstance(value, str):
        raise TypeError("key must be a string")
    if len(value.encode("utf-8")) > 4096:
        raise ValueError("range key exceeds 4 KiB")
    return value.encode("utf-16-be")


def _ok(result):
    if result["result"] != "ok":
        raise KotoyError(result["result"])
    return result


class RangeDB:
    def __init__(self, topology, *, executable=None):
        local = Path(__file__).resolve().parents[2] / "raft/build/install/kotoy-raft/bin/kotoy-raft"
        binary = executable or os.environ.get("KOTOY_RAFT_BIN") or shutil.which("kotoy-raft") or local
        self._command = [binary, "--ranges", str(topology)]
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
            self._connection.close()
            self._connection = None

    def _call(self, op, **args):
        with self._lock:
            if self._connection is None:
                raise KotoyError("client closed")
            return self._connection.call(op, **args)

    def catalog(self):
        return self._call("catalog")

    def receipt(self, request_id):
        return self._call("receipt", id=str(request_id))

    def query(self, sql, params=()):
        return self._call("query", sql=sql, params=list(params))

    def split(self, boundary, destination, *, request_id=None, epoch=None):
        _key(boundary)
        if epoch is None:
            epoch = self.catalog()["epoch"]
        return _ok(self._call("split", epoch=epoch, id=str(request_id or uuid4()),
                              boundary=boundary, destination=str(destination)))

    def get(self, key):
        _key(key)
        return self._call("get", key=key)

    def scan(self, low=None, high=None, limit=2**31-1):
        if low is not None:
            _key(low)
        if high is not None:
            _key(high)
        if not 0 <= limit <= 2**31-1:
            raise ValueError("invalid limit")
        return list(self._call("scan", low=low, high=high, limit=limit)["rows"].items())

    @contextmanager
    def transaction(self, *, single_range=False, request_id=None, epoch=None):
        if epoch is None:
            epoch = self.catalog()["epoch"]
        tx = _RangeTransaction(self, epoch, single_range, str(request_id or uuid4()))
        try:
            yield tx
            _ok(self._call("commit", id=tx.request_id, epoch=epoch, transaction=tx._changes))
        finally:
            tx._active = False

    def put(self, key, value, **options):
        with self.transaction(**options) as tx:
            tx.put(key, value)

    def delete(self, key, **options):
        with self.transaction(**options) as tx:
            tx.delete(key)


class _RangeTransaction:
    def __init__(self, db, epoch, single_range, request_id):
        self._db = db
        self._epoch = epoch
        self._active = True
        self.request_id = request_id
        self._changes = dict(writes={}, predicates=[], observed={}, single=single_range)

    def _check(self):
        if not self._active:
            raise KotoyError("transaction closed")

    def get(self, key):
        self._check()
        _key(key)
        writes = self._changes["writes"]
        if key in writes:
            return writes[key]
        observed = self._changes["observed"]
        if key not in observed:
            observed[key] = self._db._call("get", key=key, epoch=self._epoch)
        return observed[key]

    def put(self, key, value):
        self._check()
        _key(key)
        if not isinstance(value, str):
            raise TypeError("value must be a string")
        self._changes["writes"][key] = value

    def delete(self, key):
        self._check()
        _key(key)
        self._changes["writes"][key] = None

    def scan(self, low=None, high=None, limit=2**31-1):
        self._check()
        if not 0 <= limit <= 2**31-1:
            raise ValueError("invalid limit")
        lower = None if low is None else _key(low)
        upper = None if high is None else _key(high)
        result = self._db._call("scan", low=low, high=high, epoch=self._epoch)
        self._changes["predicates"].append(dict(low=low, high=high, digest=result["digest"]))
        rows = result["rows"]
        for key, value in self._changes["writes"].items():
            encoded = _key(key)
            if (lower is None or encoded >= lower) and (upper is None or encoded <= upper):
                if value is None:
                    rows.pop(key, None)
                else:
                    rows[key] = value
        return [(k, rows[k]) for k in sorted(rows, key=_key)[:limit]]
