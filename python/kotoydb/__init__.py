"""Local Python client for the Kotlin kotoy CLI."""
from typing import Optional
import os
from pathlib import Path
import shutil
from threading import RLock
from contextlib import contextmanager


from ._transport import JsonLinesTransport, KotoyError


class KotoyDB:
    """Context-managed connection. One process owns a database directory at a time."""

    def __init__(self, directory=None, *, executable=None, port=None):
        if (directory is None) == (port is None):
            raise ValueError("specify a directory or a server port")
        self.directory = Path(directory).expanduser() if directory is not None else None
        self._port = port
        self._transport = None
        local = Path(__file__).resolve().parents[2] / "cli/build/install/kotoy/bin/kotoy"
        self.executable = executable or os.environ.get("KOTOY_BIN") or shutil.which("kotoy") or local
        self._lock = RLock()

    @classmethod
    def connect(cls, port: int):
        """Connect to a running local kotoy server."""
        return cls(port=port)

    def __enter__(self):
        with self._lock:
            if self._transport is not None:
                raise KotoyError("client already open")
            self._transport = JsonLinesTransport(self.directory, self.executable, self._port)
        return self

    def close(self):
        with self._lock:
            if self._transport is not None:
                transport, self._transport = self._transport, None
                transport.close()

    def __exit__(self, *exc):
        self.close()

    def _call(self, op, **args):
        with self._lock:
            if self._transport is None:
                raise KotoyError("open the client with a with statement")
            return self._transport.call(op, **args)

    @contextmanager
    def transaction(self):
        """Commit on normal exit, roll back on exception. Calls on other threads wait."""
        with self._lock:
            self._call("begin")
            try:
                yield self
            except BaseException:
                if self._transport is not None and not self._transport.closed:
                    self._call("rollback")
                raise
            else:
                self._call("commit")

    def put(self, key: str, value: str) -> None:
        self._call("put", key=key, value=value)

    def get(self, key: str) -> Optional[str]:
        return self._call("get", key=key)

    def delete(self, key: str) -> None:
        self._call("delete", key=key)

    def scan(self, start: str, end: str) -> list:
        """Read key/value pairs in key order, including both endpoints."""
        return self._call("scan", **{"from": start, "to": end})

    def query(self, sql: str, params=()) -> dict:
        """Return columns and positional rows. Bind parameters with ?."""
        return self._call("sql", query=sql, params=list(params))
