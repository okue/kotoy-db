"""Jepsen-style testing for an account: record a history under faults, then check it.

Workers in every region write unique values to a few items of one logical partition and read them back.
Every operation is recorded as an invoke event followed by ok, fail (it surely did not happen) or info
(the outcome is unknown). A nemesis kills, pauses or isolates nodes meanwhile. Afterwards the checker
verifies the guarantees of the consistency level.

All items share one logical partition, so every write has an LSN from one sequence: the version order is
known, and the checks are direct comparisons instead of a search for a linearization.

    with LocalAccount(directory, regions=("tokyo", "osaka"), consistency="strong") as account:
        history = run(account, duration=20, nemesis="kill")
    report = check(history, "strong")
    print(format_report(report))
"""
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
import json
import random
import threading
import time

from .client import LEVELS, KotoyError, WriteRejectedError

PARTITION_KEY = "jepsen"
NEMESES = ("none", "kill", "pause", "region", "mixed")

# Which checks each level must pass. The others are still reported, for comparison.
REQUIRED = {
    "strong": {"valid", "prefix", "linearizable", "session", "monotonic", "convergence"},
    "bounded": {"valid", "prefix", "bounded", "monotonic", "convergence"},
    "session": {"valid", "prefix", "session", "monotonic", "convergence"},
    "prefix": {"valid", "prefix", "convergence"},
    "eventual": {"valid", "convergence"},
}
CHECKS = ("valid", "prefix", "linearizable", "bounded", "session", "monotonic", "convergence")


# ---- recording ----

class History:
    """Thread-safe list of events. Times are seconds since the start of the run."""

    def __init__(self):
        self.events = []
        self._lock = threading.Lock()
        self._start = time.monotonic()

    def add(self, **event):
        with self._lock:
            event["time"] = round(time.monotonic() - self._start, 6)
            event["index"] = len(self.events)
            self.events.append(event)
            return event

    def dump(self, path):
        with open(path, "w") as output:
            for event in self.events:
                output.write(json.dumps(event) + "\n")

    @staticmethod
    def load(path):
        history = History()
        with open(path) as source:
            history.events = [json.loads(line) for line in source if line.strip()]
        return history


def _item(key, value):
    return {"id": key, "customerId": PARTITION_KEY, "v": value}


def _worker(client, history, process, region, keys, deadline, rng):
    counter = 0
    while time.monotonic() < deadline:
        key = rng.choice(keys)
        roll = rng.random()
        if roll < 0.5:
            counter += 1
            value = process * 1_000_000 + counter
            history.add(process=process, region=region, type="invoke", f="write", key=key, value=value)
            try:
                item = client.container("orders").upsert_item(_item(key, value))
                history.add(process=process, region=region, type="ok", f="write", key=key, value=value,
                            lsn=item["_lsn"])
            except WriteRejectedError as error:
                # The write region rejected it: nothing was written.
                history.add(process=process, region=region, type="fail", f="write", key=key, value=value,
                            error=error.status)
            except KotoyError as error:
                # Timeouts and lost connections: the write may or may not have happened.
                history.add(process=process, region=region, type="info", f="write", key=key, value=value,
                            error=str(error))
        else:
            f = "read" if roll < 0.85 else "read_all"
            history.add(process=process, region=region, type="invoke", f=f, key=key if f == "read" else None)
            try:
                if f == "read":
                    reply = client._call("read", container="orders", id=key, partition_key=PARTITION_KEY)
                    items = [reply["item"]] if reply["item"] else []
                else:
                    reply = client._call("read_partition", container="orders", partition_key=PARTITION_KEY)
                    items = reply["items"]
                history.add(process=process, region=region, type="ok", f=f, key=key if f == "read" else None,
                            lsn=reply["lsn"], items={item["id"]: [item["v"], item["_lsn"]] for item in items})
            except KotoyError as error:
                # A read changes nothing, so a failed read is simply a failure.
                history.add(process=process, region=region, type="fail", f=f, key=key if f == "read" else None,
                            error=str(error))


class Nemesis:
    """Injects one fault at a time: each lasts `interval` seconds, then the system heals for as long."""

    def __init__(self, account, history, kind, interval, rng):
        if kind not in NEMESES:
            raise ValueError(f"nemesis must be one of {NEMESES}")
        self.account, self.history, self.kind, self.interval, self.rng = account, history, kind, interval, rng
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._undo = None

    def _record(self, f, value):
        self.history.add(process="nemesis", type="info", f=f, value=value)

    def _fault(self, kind):
        regions = self.account.regions
        if kind == "region":
            writers = {self.account.write_region(p) for p in range(len(self.account.spec["partitions"]))}
            region = self.rng.choice([r for r in regions if r not in writers] or regions)
            self._record("stop_region", region)
            for member in (1, 2, 3):
                self.account.stop_node(region, member)

            def undo():
                for member in (1, 2, 3):
                    self.account.start_node(region, member)
                self._record("start_region", region)
            return undo
        node = (self.rng.choice(regions), self.rng.randint(1, 3))
        if kind == "kill":
            self._record("kill", list(node))
            self.account.stop_node(*node)

            def undo():
                self.account.start_node(*node)
                self._record("start", list(node))
            return undo
        self._record("pause", list(node))
        self.account.pause_node(*node)

        def undo():
            self.account.resume_node(*node)
            self._record("resume", list(node))
        return undo

    def _loop(self):
        while not self._stop.wait(self.interval):
            kind = self.rng.choice(("kill", "pause", "region")) if self.kind == "mixed" else self.kind
            self._undo = self._fault(kind)
            if self._stop.wait(self.interval):
                break
            self._undo()
            self._undo = None

    def __enter__(self):
        if self.kind != "none":
            self._thread.start()
        return self

    def __exit__(self, *exc):
        self._stop.set()
        if self._thread.is_alive():
            self._thread.join()
        if self._undo is not None:
            self._undo()


def run(account, *, duration=20.0, nemesis="none", interval=3.0, clients_per_region=1, keys=4, seed=None,
        converge_timeout=60.0):
    """Runs workers in every region for `duration` seconds under the nemesis, heals, and reads the end state.

    The account's topology decides the consistency level. Every item lives in one logical partition, so the
    account must have exactly one physical partition. Returns the History.
    """
    if len(account.spec["partitions"]) != 1:
        raise ValueError("run the Jepsen workload on an account with partitions=1")
    rng = random.Random(seed)
    history = History()
    names = [f"k{i}" for i in range(keys)]
    clients = []
    try:
        for region in account.regions:
            for _ in range(clients_per_region):
                clients.append((region, account.client(region).__enter__()))
        deadline = time.monotonic() + duration
        workers = [threading.Thread(target=_worker, daemon=True, args=(
            client, history, process, region, names, deadline, random.Random(rng.random())))
            for process, (region, client) in enumerate(clients)]
        with Nemesis(account, history, nemesis, interval, rng):
            for worker in workers:
                worker.start()
            for worker in workers:
                worker.join()
        _final_reads(account, history, converge_timeout)
    finally:
        for _, client in clients:
            client.__exit__(None, None, None)
    return history


def _final_reads(account, history, timeout):
    """After healing, reads every member of every region once they all agree on the last LSN (or time is up)."""
    write_region = account.write_region()
    deadline = time.monotonic() + timeout
    clients = {}
    try:
        for region in account.regions:
            clients[region] = account.client(region).__enter__()
        clients[write_region].wait_ready(timeout)
        while True:
            # An Eventual read with a member serves that member's state, without waiting for others.
            replies = {(region, member): client._call("read_partition", container="orders", member=member,
                                                      partition_key=PARTITION_KEY, consistency="eventual")
                       for region, client in clients.items() for member in (1, 2, 3)}
            lsns = {reply["lsn"] for reply in replies.values()}
            if len(lsns) == 1 or time.monotonic() > deadline:
                break
            time.sleep(0.2)
    finally:
        for client in clients.values():
            client.__exit__(None, None, None)
    for (region, member), reply in replies.items():
        history.add(process="final", region=region, member=member, type="ok", f="read_all", lsn=reply["lsn"],
                    items={item["id"]: [item["v"], item["_lsn"]] for item in reply["items"]})


# ---- checking ----

def _operations(events):
    """Pairs each invoke with the completion of the same process."""
    pending, operations = {}, []
    for event in events:
        process = event.get("process")
        if process in ("nemesis", "final"):
            if process == "final" and event["type"] == "ok":
                operations.append(dict(event, invoke=event["time"], complete=event["time"], final=True))
            continue
        if event["type"] == "invoke":
            pending[process] = event
            continue
        invoke = pending.pop(process)
        operations.append(dict(event, invoke=invoke["time"], complete=None if event["type"] == "info" else event["time"]))
    for process, invoke in pending.items():
        # The run ended while the operation was in flight.
        operations.append(dict(invoke, type="info", invoke=invoke["time"], complete=None))
    return operations


class Checker:
    def __init__(self, history, consistency, bound_versions=None):
        if consistency not in LEVELS:
            raise ValueError(f"consistency must be one of {LEVELS}")
        self.consistency = consistency
        self.bound_versions = bound_versions
        self.ops = _operations(history.events)
        self.anomalies = defaultdict(list)
        self.writes = {op["value"]: op for op in self.ops if op["f"] == "write"}
        self.reads = [op for op in self.ops if op["f"] in ("read", "read_all") and op["type"] == "ok"]
        self.keys = sorted({op["key"] for op in self.ops if op.get("key")} |
                           {key for op in self.reads for key in op["items"]})

    def flag(self, check, op, message, **detail):
        self.anomalies[check].append(dict(message=message, process=op.get("process"), region=op.get("region"),
                                          index=op.get("index"), time=op.get("time"), **detail))

    def _validate(self):
        """Every value read was written by an attempt that did not fail, with the LSN it was given."""
        self.lsn = {}
        for value, op in self.writes.items():
            if op["type"] == "ok":
                self.lsn[value] = op["lsn"]
        for op in self.reads:
            for key, (value, version) in op["items"].items():
                write = self.writes.get(value)
                if write is None or write["key"] != key:
                    self.flag("valid", op, "read a value nobody wrote", key=key, value=value)
                elif write["type"] == "fail":
                    self.flag("valid", op, "read the value of a failed write", key=key, value=value)
                elif self.lsn.setdefault(value, version) != version:
                    self.flag("valid", op, "the same write has two LSNs", key=key, value=value,
                              lsns=[self.lsn[value], version])
                elif op.get("complete") is not None and write["invoke"] > op["complete"]:
                    self.flag("valid", op, "read a write that started after the read ended", key=key, value=value)
        # Per key, the LSNs of the writes known to have happened, in order.
        self.versions = defaultdict(list)
        for value, lsn in self.lsn.items():
            self.versions[self.writes[value]["key"]].append(lsn)
        for lsns in self.versions.values():
            lsns.sort()

    def _expected(self, key, lsn):
        """The version of key in the state after LSN `lsn`: the last known write to it at or below."""
        lsns = self.versions.get(key, [])
        position = bisect_right(lsns, lsn)
        return lsns[position - 1] if position else None

    def _prefix(self):
        """Each read shows exactly the state after the LSN it reports: no gaps, nothing from later."""
        for op in self.reads:
            for key in ([op["key"]] if op["f"] == "read" else self.keys):
                observed = op["items"].get(key, [None, None])[1]
                expected = self._expected(key, op["lsn"])
                if observed != expected:
                    self.flag("prefix", op, "the read is not the state after its LSN", key=key, lsn=op["lsn"],
                              observed=observed, expected=expected)

    def _realtime(self):
        """Linearizability with a known version order: a read reflects every write and read that finished
        before it started."""
        finished = sorted((op["complete"], op["lsn"]) for op in self.ops
                          if op["type"] == "ok" and not op.get("final") and op["f"] in ("write", "read", "read_all"))
        times = [t for t, _ in finished]
        highest, running = [], 0
        for _, lsn in finished:
            running = max(running, lsn)
            highest.append(running)
        self.highest_before = lambda t: highest[bisect_left(times, t) - 1] if bisect_left(times, t) else 0
        for op in self.reads:
            if op.get("final"):
                continue
            before = self.highest_before(op["invoke"])
            if op["lsn"] < before:
                self.flag("linearizable", op, "stale read: an operation that finished earlier saw a later LSN",
                          lsn=op["lsn"], finished_before=before)

    def _bounded(self):
        if self.bound_versions is None:
            return
        writes = sorted((op["complete"], op["lsn"]) for op in self.ops if op["f"] == "write" and op["type"] == "ok")
        times = [t for t, _ in writes]
        highest, running = [], 0
        for _, lsn in writes:
            running = max(running, lsn)
            highest.append(running)
        for op in self.reads:
            if op.get("final"):
                continue
            position = bisect_left(times, op["invoke"])
            head = highest[position - 1] if position else 0
            if head - op["lsn"] > self.bound_versions:
                self.flag("bounded", op, "the read lags more versions than the bound", lsn=op["lsn"],
                          acknowledged=head, bound=self.bound_versions)

    def _sessions(self):
        """Per client: reads never go below what it wrote (session) or read before (monotonic)."""
        seen, last_read = {}, {}
        for op in sorted((op for op in self.ops if not op.get("final")), key=lambda op: op["index"]):
            process = op["process"]
            if op["type"] != "ok":
                continue
            if op["f"] == "write":
                seen[process] = max(seen.get(process, 0), op["lsn"])
                continue
            if op["lsn"] < seen.get(process, 0):
                self.flag("session", op, "the session read below an LSN it had written or read",
                          lsn=op["lsn"], session=seen[process])
            if op["lsn"] < last_read.get(process, 0):
                self.flag("monotonic", op, "the read went back in time for this client", lsn=op["lsn"],
                          previous=last_read[process])
            seen[process] = max(seen.get(process, 0), op["lsn"])
            last_read[process] = op["lsn"]

    def _convergence(self):
        """After healing, every member of every region holds the same state, and no acknowledged write is lost."""
        finals = [op for op in self.reads if op.get("final")]
        if not finals:
            return
        states = Counter(json.dumps([op["lsn"], sorted(op["items"].items())]) for op in finals)
        if len(states) > 1:
            for op in finals:
                self.flag("convergence", op, "members disagree after healing", member=op.get("member"),
                          lsn=op["lsn"])
        end = max(op["lsn"] for op in finals)
        for value, op in self.writes.items():
            if op["type"] == "ok" and op["lsn"] > end:
                self.flag("convergence", op, "an acknowledged write is missing at the end", value=value, lsn=op["lsn"])

    def check(self):
        self._validate()
        self._prefix()
        self._realtime()
        self._bounded()
        self._sessions()
        self._convergence()
        required = REQUIRED[self.consistency] - ({"bounded"} if self.bound_versions is None else set())
        outcomes = Counter(op["type"] for op in self.ops if op["f"] in ("write", "read", "read_all") and not op.get("final"))
        return dict(
            consistency=self.consistency,
            valid=not any(self.anomalies[name] for name in required),
            operations=dict(outcomes),
            checks={name: dict(required=name in required, violations=len(self.anomalies[name]),
                               examples=self.anomalies[name][:3]) for name in CHECKS},
        )


def check(history, consistency, *, bound_versions=None):
    """Checks a history against the guarantees of `consistency`. bound_versions is K for bounded staleness."""
    return Checker(history, consistency, bound_versions).check()


def format_report(report):
    lines = [f"consistency={report['consistency']} valid={report['valid']} operations={report['operations']}",
             "| check | required | violations |", "| --- | --- | ---: |"]
    for name, result in report["checks"].items():
        lines.append(f"| {name} | {'yes' if result['required'] else 'no'} | {result['violations']} |")
    for name, result in report["checks"].items():
        for example in result["examples"]:
            lines.append(f"  {name}: {json.dumps(example)}")
    return "\n".join(lines)
