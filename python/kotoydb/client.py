"""The client: one session in one region, talking to a `kotoy driver` child process in JSON Lines.

    with Client("http://10.0.0.5:8080/", "osaka", token="...") as client:  # or Client("topology.json", "osaka")
        orders = client.container("orders")
        orders.create_item({"id": "o1", "customerId": "c1", "total": 30})
        orders.read_item("o1", "c1", consistency="eventual")
"""
from contextlib import ExitStack, contextmanager
import json
import os
from pathlib import Path
import shutil
import subprocess
from threading import RLock
from uuid import uuid4

LEVELS = ("eventual", "prefix", "session", "bounded", "strong")


class KotoyError(RuntimeError):
    """The driver refused a request (bad input, unknown container, timeout) or the session ended."""


class WriteRejectedError(KotoyError):
    """A write was rejected: conflict, not_found, precondition_failed, throttled, not_write_region, fenced or
    no_lease (the write region could not reach the control plane's majority to confirm it still writes).

    status holds the reason, and results the outcome of every operation of the request.
    """

    def __init__(self, status, results=None):
        super().__init__(status)
        self.status = status
        self.results = results


class _Driver:
    """JSON Lines over the stdin and stdout of a `kotoy driver` child process."""

    def __init__(self, command, env=None):
        self.closed = False
        self._resources = ExitStack()
        try:
            proc = self._resources.enter_context(subprocess.Popen(
                command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, encoding="utf-8", env=env))
            self._reader, self._writer = proc.stdout, proc.stdin
            if self._read() != {"ready": True}:
                raise KotoyError("unexpected startup response")
        except BaseException:
            self.close()
            raise

    def _read(self):
        line = self._reader.readline()
        if not line:
            raise KotoyError("kotoy connection closed")
        return json.loads(line)

    def call(self, op, **args):
        if self.closed:
            raise KotoyError("kotoy connection closed")
        message = json.dumps(dict(op=op, **args), allow_nan=False)
        try:
            self._writer.write(message + "\n")
            self._writer.flush()
            reply = self._read()
        except BaseException:
            self.close()
            raise
        if "error" in reply:
            raise KotoyError(reply["error"])
        return reply["result"]

    def close(self):
        self.closed = True
        self._resources.close()


def _binary(executable):
    local = Path(__file__).resolve().parents[2] / "server/build/install/kotoy/bin/kotoy"
    return str(executable or os.environ.get("KOTOY_BIN") or shutil.which("kotoy") or local)


class Client:
    """A session in one region. Writes go to the write region; reads are served according to the consistency.

    topology is the account's control plane URL (http://HOST:PORT/), whose API the driver follows, or the path
    of its topology.json on this machine. token is the control plane's API token; by default KOTOY_TOKEN.
    environment adds variables to the driver process's environment, such as KOTOY_FAULTS.
    """

    def __init__(self, topology, region, *, member=None, token=None, executable=None, environment=None):
        self._command = [_binary(executable), "driver", str(topology), region] + ([str(member)] if member else [])
        extra = {**(environment or {}), **({"KOTOY_TOKEN": token} if token else {})}
        self._env = {**os.environ, **extra} if extra else None
        self.region = region
        self._connection = None
        self._lock = RLock()

    def __enter__(self):
        with self._lock:
            if self._connection is not None:
                raise KotoyError("client already open")
            self._connection = _Driver(self._command, self._env)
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

    def container(self, name):
        return Container(self, name)

    def wait_ready(self, timeout=60):
        """Wait until every Raft group of every region has a leader."""
        self._call("ready", timeout_ms=int(timeout * 1000))

    def status(self):
        """Per partition, the LSN and global LSN each region has applied."""
        return self._call("status")

    @property
    def session_token(self):
        """Per partition, the highest epoch and LSN seen: {"0": {"epoch": 0, "lsn": 42}}. Pass it to another
        client to continue the session."""
        return self._call("session")

    @session_token.setter
    def session_token(self, token):
        self._call("set_session", token=token)

    def clear_session(self):
        """Forget the session token, so Session reads no longer wait for this client's own writes."""
        self._call("clear_session")


def _checked(result):
    if result["status"] != "ok":
        raise WriteRejectedError(result["status"], result.get("results"))
    return result


class Container:
    def __init__(self, client, name):
        self._client = client
        self.name = name

    def _write(self, op, request_id=None, **args):
        return _checked(self._client._call(op, container=self.name, request_id=str(request_id or uuid4()), **args))

    def create_item(self, body, *, request_id=None):
        """Insert a new item. Raises WriteRejectedError('conflict') if the id exists in its partition."""
        return self._write("create", request_id, doc=body)["items"][0]

    def upsert_item(self, body, *, if_match=None, request_id=None):
        return self._write("upsert", request_id, doc=body, if_match=if_match)["items"][0]

    def replace_item(self, body, *, if_match=None, request_id=None):
        """Replace an existing item. if_match is the _lsn you read; another writer in between fails the call."""
        return self._write("replace", request_id, doc=body, if_match=if_match)["items"][0]

    def delete_item(self, item, partition_key, *, if_match=None, request_id=None):
        self._write("delete", request_id, id=item, partition_key=partition_key, if_match=if_match)

    def read_item(self, item, partition_key, *, consistency=None):
        """Return the item, or None. consistency may only weaken the account default."""
        return self._client._call("read", container=self.name, id=item, partition_key=partition_key,
                                  consistency=consistency)["item"]

    def read_partition(self, partition_key, *, consistency=None):
        """All items of one logical partition in id order."""
        return self._client._call("read_partition", container=self.name, partition_key=partition_key,
                                  consistency=consistency)["items"]

    def query_items(self, query, *, parameters=None, partition_key=None, consistency=None, max_item_count=None):
        """Run a Cosmos DB style query, such as SELECT * FROM c WHERE c.total > @min ORDER BY c.total.

        parameters is a list of {"name": "@min", "value": 10}, as in the Azure SDK, or a dict {"@min": 10}.
        Without partition_key, and without an equality on the partition key in WHERE, every physical
        partition is asked. Returns every row; with max_item_count, they are fetched in pages of that
        size, one request each (see query_pages).
        """
        return [row for page in self.query_pages(query, parameters=parameters, partition_key=partition_key,
                                                 consistency=consistency, max_item_count=max_item_count)
                for row in page]

    def query_pages(self, query, *, max_item_count=None, continuation=None, parameters=None, partition_key=None,
                    consistency=None):
        """Yield the rows of a query a page at a time, each at most max_item_count rows (None: one page).

        Each page is a list with a continuation attribute: pass it as continuation to resume after that
        page, later or from another client. It is None on the last page. A page can hold fewer rows than
        max_item_count, even none, while a continuation follows.
        """
        if isinstance(parameters, dict):
            parameters = [dict(name=name, value=value) for name, value in parameters.items()]
        while True:
            reply = self._client._call("query", container=self.name, query=query, parameters=parameters or [],
                                       partition_key=partition_key, consistency=consistency,
                                       max_item_count=max_item_count, continuation=continuation)
            page = QueryPage(reply["items"], reply["continuation"])
            yield page
            continuation = page.continuation
            if continuation is None:
                return

    @contextmanager
    def batch(self, partition_key, *, request_id=None):
        """A transactional batch within one logical partition. It commits on normal exit, all or nothing."""
        batch = Batch(partition_key)
        yield batch
        result = self._write("batch", request_id, partition_key=partition_key, ops=batch._ops)
        batch.items, batch.lsn = result["items"], result["lsn"]


class QueryPage(list):
    """The rows of one query page, and the token that resumes after it (None after the last page)."""

    def __init__(self, rows, continuation):
        super().__init__(rows)
        self.continuation = continuation


class Batch:
    def __init__(self, partition_key):
        self.partition_key = partition_key
        self.items = None
        self.lsn = None
        self._ops = []

    def create_item(self, body):
        self._ops.append(dict(op="create", doc=body))

    def upsert_item(self, body, *, if_match=None):
        self._ops.append(dict(op="upsert", doc=body, if_match=if_match))

    def replace_item(self, body, *, if_match=None):
        self._ops.append(dict(op="replace", doc=body, if_match=if_match))

    def delete_item(self, item, *, if_match=None):
        self._ops.append(dict(op="delete", id=item, partition_key=self.partition_key, if_match=if_match))
