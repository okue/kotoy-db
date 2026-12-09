"""Jepsen-style testing for an account: record a history under faults, then check it.

Workers in every region write unique values to a few items of one logical partition and read them back.
Some writes are batches of two items, and some replace an item only if it is still the version the worker
read (if_match).
Every operation is recorded as an invoke event followed by ok, fail (it surely did not happen) or info
(the outcome is unknown). A nemesis kills, pauses, stops or isolates nodes meanwhile. Afterwards the checker
verifies the guarantees of the consistency level.

All items share one logical partition, so every write has an LSN from one sequence: the version order is
known, and the checks are direct comparisons instead of a search for a linearization. A forced failover
starts a new epoch at the LSN the new write region has, so after one an LSN may name two writes: every
position is therefore an (epoch, LSN) pair, and the epochs' start LSNs tell which history it belongs to.

    with LocalAccount(directory, regions=("tokyo", "osaka"), consistency="strong", faults=True) as account:
        history = run(account, duration=20, nemesis="partition")
    report = check(history, "strong")
    print(format_report(report))
"""
from bisect import bisect_right
from collections import Counter, defaultdict
import json
import random
import threading
import time

from .client import LEVELS, KotoyError, WriteRejectedError

PARTITION_KEY = "jepsen"
NEMESES = ("none", "kill", "pause", "region", "partition", "skip", "mixed")
MIXED = ("kill", "pause", "region", "partition")

# Which checks each level must pass. The others are still reported, for comparison.
# Batches and conditional writes are decided in the write region, so every level keeps their promises.
WRITES = {"valid", "atomic", "conditional", "convergence"}
REQUIRED = {
    "strong": WRITES | {"prefix", "linearizable", "session", "monotonic", "lost"},
    "bounded": WRITES | {"prefix", "bounded", "monotonic"},
    "session": WRITES | {"prefix", "session", "monotonic"},
    "prefix": WRITES | {"prefix"},
    "eventual": set(WRITES),
}
CHECKS = ("valid", "atomic", "conditional", "prefix", "linearizable", "bounded", "session", "monotonic",
          "convergence", "lost")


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


def _items(items):
    return {item["id"]: [item["v"], item["_lsn"]] for item in items}


def _worker(client, history, process, region, keys, deadline, rng):
    orders = client.container("orders")
    counter = 0
    # key -> [value, version, epoch] this worker last read, the version a conditional write expects.
    seen = {}

    def values(chosen):
        nonlocal counter
        result = {}
        for key in chosen:
            counter += 1
            result[key] = process * 1_000_000 + counter
        return result

    def write(call, **event):
        """Records a write: its invoke, then ok with its position, fail if surely not written, or info."""
        history.add(process=process, region=region, type="invoke", f="write", **event)
        try:
            result = call()
            history.add(process=process, region=region, type="ok", f="write", lsn=result["lsn"],
                        epoch=result["epoch"], **event)
        except WriteRejectedError as error:
            # The write region rejected it: nothing was written.
            history.add(process=process, region=region, type="fail", f="write", error=error.status, **event)
        except KotoyError as error:
            # Timeouts and lost connections: the write may or may not have happened.
            history.add(process=process, region=region, type="info", f="write", error=str(error), **event)

    while time.monotonic() < deadline:
        key = rng.choice(keys)
        roll = rng.random()
        batch = 0.3 <= roll < 0.4 and len(keys) > 1
        conditional = 0.4 <= roll < 0.5 and key in seen
        if roll < 0.5 and not (batch or conditional):
            [(key, value)] = values([key]).items()
            write(lambda: orders._write("upsert", doc=_item(key, value)), key=key, value=value)
        elif batch:
            # A batch of two items; half of them replace the second only if it is the version last read.
            first, second = rng.sample(keys, 2)
            writes = values([first, second])
            base = {second: seen[second]} if second in seen and rng.random() < 0.5 else {}
            ops = [dict(op="upsert", doc=_item(first, writes[first])),
                   dict(op="replace", doc=_item(second, writes[second]), if_match=base[second][1]) if base
                   else dict(op="upsert", doc=_item(second, writes[second]))]
            write(lambda: orders._write("batch", partition_key=PARTITION_KEY, ops=ops), writes=writes, base=base)
        elif conditional:
            [(key, value)] = values([key]).items()
            base = {key: seen[key]}
            write(lambda: orders._write("replace", doc=_item(key, value), if_match=base[key][1]),
                  key=key, value=value, base=base)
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
                            lsn=reply["lsn"], epoch=reply["epoch"], items=_items(items))
                for name, (value, version) in _items(items).items():
                    seen[name] = [value, version, reply["epoch"]]
            except KotoyError as error:
                # A read changes nothing, so a failed read is simply a failure.
                history.add(process=process, region=region, type="fail", f=f, key=key if f == "read" else None,
                            error=str(error))


class Nemesis:
    """Injects one fault at a time: each lasts `interval` seconds, then the system heals for as long."""

    def __init__(self, account, history, kind, interval, rng):
        if kind not in NEMESES:
            raise ValueError(f"nemesis must be one of {NEMESES}")
        if kind in ("partition", "skip", "mixed") and getattr(account, "faults", None) is None:
            raise ValueError(f"nemesis {kind} cuts the network: create the LocalAccount with faults=True")
        if kind == "skip" and len(account.regions) < 3:
            raise ValueError("nemesis skip moves the writes twice past a stopped region: it needs three regions")
        self.account, self.history, self.kind, self.interval, self.rng = account, history, kind, interval, rng
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._undo = None

    def _record(self, f, value):
        self.history.add(process="nemesis", type="info", f=f, value=value)

    def _positions(self):
        """Each region's (epoch, LSN), the furthest any of its members that answer reports; None if none answers."""
        [partition] = self.account._api("status")
        return {region: max(((m["epoch"]["epoch"], m["lsn"]) for m in members if "error" not in m), default=None)
                for region, members in partition["regions"].items()}

    def _wait_epoch(self, region, epoch, timeout=30.0):
        deadline = time.monotonic() + timeout
        while (self._positions()[region] or (-1, 0))[0] < epoch:
            if time.monotonic() > deadline:
                raise TimeoutError(f"{region} did not join epoch {epoch} in {timeout} s")
            time.sleep(0.2)

    def _wait_caught_up(self, region, other, timeout=10.0):
        """Waits, at most `timeout` seconds, until region has every LSN other has now; region is a replica of other."""
        target = self._positions()[other]
        deadline = time.monotonic() + timeout
        while target and (self._positions()[region] or (-1, 0)) < target and time.monotonic() < deadline:
            time.sleep(0.2)

    def _undone(self, region, epoch, timeout=5.0):
        """How many writes region undid when it joined epoch, as the control plane's events tell (None if unknown).
        The control plane records the event just after the region joins, so it may take a moment to appear."""
        deadline = time.monotonic() + timeout
        while True:
            for event in reversed(self.account.events()):
                if event.get("kind") == "rejoined" and event.get("region") == region and event.get("epoch") == epoch:
                    return event.get("undone")
            if time.monotonic() > deadline:
                return None
            time.sleep(0.2)

    def _force(self, region):
        reply = self.account.failover(0, region, force=True)
        self._record("failover", dict(to=region, epoch=reply["epoch"], start=reply.get("start")))
        return reply["epoch"]

    def _skip(self):
        """Stops one region through two forced failovers, so that it comes back two epochs behind.

        The write region is cut off first, and of the other two regions the one further along is stopped: it then
        holds writes that the other, which takes over, never received. The first failover undoes them while the
        stopped region is away; it undoes them when it joins the epoch after, even below where that one started.
        The writes move back to the first write region, once it has caught up with the second (at most 10 s).
        """
        first = self.account.write_region()
        self._record("isolate", first)
        self.account.isolate(first)
        # A call sent before the cut still returns, and a feed request waits up to 1 s for writes: let those land
        # before comparing, or the region that looks behind may still catch up.
        time.sleep(1.5)
        positions = self._positions()
        stopped, second = sorted((r for r in self.account.regions if r != first),
                                 key=lambda r: positions[r] or (-1, 0), reverse=True)[:2]
        self._record("stop_region", dict(region=stopped, ahead=(positions[stopped] or (0, 0))[1]
                                         - (positions[second] or (0, 0))[1]))
        for member in (1, 2, 3):
            self.account.stop_node(stopped, member)

        def undo():
            self.account.heal()
            for member in (1, 2, 3):
                self.account.start_node(stopped, member)
            self._record("start_region", stopped)
            epoch = self.account.epoch()
            try:
                self._wait_epoch(stopped, epoch)
                self._record("rejoined", dict(region=stopped, epoch=epoch, undone=self._undone(stopped, epoch)))
            except TimeoutError as error:
                self._record("error", str(error))

        try:
            epoch = self._force(second)
            self.account.heal()
            self._record("heal", first)
            self._wait_epoch(first, epoch)
            self._wait_caught_up(first, second)
            self._record("isolate", second)
            self.account.isolate(second)
            self._force(first)
            self.account.heal()
            self._record("heal", second)
        except (KotoyError, TimeoutError) as error:
            self._record("error", str(error))
        return undo

    def _fault(self, kind):
        regions = self.account.regions
        if kind == "skip":
            return self._skip()
        if kind == "partition":
            # The write region, cut off from the other regions and the control plane: the case failovers are for.
            region = self.account.write_region()
            self._record("isolate", region)
            self.account.isolate(region)

            def undo():
                self.account.heal()
                self._record("heal", region)
            return undo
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
            kind = self.rng.choice(MIXED) if self.kind == "mixed" else self.kind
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
    account must have exactly one physical partition. The partition nemesis needs LocalAccount(faults=True).
    Returns the History.
    """
    if len(account.spec["partitions"]) != 1:
        raise ValueError("run the Jepsen workload on an account with partitions=1")
    rng = random.Random(seed)
    history = History()
    faults = Nemesis(account, history, nemesis, interval, rng)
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
        with faults:
            for worker in workers:
                worker.start()
            for worker in workers:
                worker.join()
        _final_reads(account, history, converge_timeout)
        _final_records(account, history)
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
            positions = {(reply["epoch"], reply["lsn"]) for reply in replies.values()}
            if len(positions) == 1 or time.monotonic() > deadline:
                break
            time.sleep(0.2)
    finally:
        for client in clients.values():
            client.__exit__(None, None, None)
    for (region, member), reply in replies.items():
        history.add(process="final", region=region, member=member, type="ok", f="read_all", lsn=reply["lsn"],
                    epoch=reply["epoch"], items=_items(reply["items"]))


def _final_records(account, history):
    """Records where each epoch started, and every write a failover undid, as the account reports them."""
    starts = {}
    for event in account.events():
        if event.get("kind") in ("failover", "resumed") and event.get("start") is not None:
            starts[str(event["epoch"])] = event["start"]
    history.add(process="final", type="info", f="epochs", value=starts)
    for region in account.regions:
        entries = [dict(lsn=entry["lsn"], epoch=entry["epoch"], undone_in=entry["undoneInEpoch"],
                        writes={w["id"]: w["doc"]["v"] if w["doc"] else None for w in entry["writes"]})
                   for entry in account.lost_writes(0, region)]
        history.add(process="final", region=region, type="info", f="lost", value=entries)


# ---- checking ----

def _operations(events):
    """Pairs each invoke with the completion of the same process."""
    pending, operations = {}, []
    for event in events:
        process = event.get("process")
        if process in ("nemesis", "final"):
            if process == "final" and event["type"] == "ok" and event["f"] == "read_all":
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


class Histories:
    """The histories a run went through. Epoch e continues epoch e-1's history up to its start LSN, then writes
    its own; whatever e-1 had wrote above that start is a branch that a failover cut off."""

    def __init__(self, starts):
        self.starts = {int(epoch): start for epoch, start in starts.items()}

    def start(self, epoch):
        if epoch not in self.starts:
            raise KeyError(f"no start LSN recorded for epoch {epoch}")
        return self.starts[epoch]

    def agree(self, a, b):
        """The LSN up to which the histories of epochs a and b are the same."""
        if a == b:
            return float("inf")
        return min(self.start(epoch) for epoch in range(min(a, b) + 1, max(a, b) + 1))

    def writer(self, epoch, lsn):
        """The epoch that wrote LSN `lsn` of epoch `epoch`'s history."""
        while epoch > 0 and lsn <= self.start(epoch):
            epoch -= 1
        return epoch

    def covers(self, p, q):
        """Whether the state at position p (epoch, LSN) holds everything the state at q holds."""
        return q[1] <= p[1] and q[1] <= self.agree(p[0], q[0])

    def undoer(self, position, last):
        """The epoch whose failover cut position off on the way to epoch `last`'s history, or None if it is part of it."""
        epoch, lsn = position
        return next((later for later in range(epoch + 1, last + 1) if lsn > self.start(later)), None)


class Checker:
    def __init__(self, history, consistency, bound_versions=None):
        if consistency not in LEVELS:
            raise ValueError(f"consistency must be one of {LEVELS}")
        self.consistency = consistency
        self.bound_versions = bound_versions
        self.events = history.events
        self.ops = _operations(history.events)
        for op in self.ops:
            if op["type"] == "ok" and op["f"] in ("write", "read", "read_all"):
                op["epoch"] = op.get("epoch", 0)
                op["position"] = (op["epoch"], op["lsn"])
            if op["f"] == "write":
                # A write sets one item, or several in a batch; base holds the versions a conditional one expects.
                op["writes"] = op.get("writes") or {op["key"]: op["value"]}
                op["base"] = op.get("base") or {}
        self.anomalies = defaultdict(list)
        self.write_ops = [op for op in self.ops if op["f"] == "write"]
        self.writes = {value: op for op in self.write_ops for value in op["writes"].values()}
        self.reads = [op for op in self.ops if op["f"] in ("read", "read_all") and op["type"] == "ok"]
        self.finals = [op for op in self.reads if op.get("final")]
        self.keys = sorted({key for op in self.write_ops for key in op["writes"]} |
                           {op["key"] for op in self.ops if op.get("key")} |
                           {key for op in self.reads for key in op["items"]})
        records = [e for e in history.events if e.get("process") == "final" and e["type"] == "info"]
        self.histories = Histories(next((e["value"] for e in records if e["f"] == "epochs"), {}))
        self.undone = [(e["region"], entry) for e in records if e["f"] == "lost" for entry in e["value"]]
        # The epoch whose history every region ends with.
        self.last = max((op["epoch"] for op in self.finals), default=max(self.histories.starts, default=0))

    def flag(self, check, op, message, after_loss=False, **detail):
        self.anomalies[check].append(dict(message=message, process=op.get("process"), region=op.get("region"),
                                          index=op.get("index"), time=op.get("time"), after_loss=after_loss, **detail))

    def lost(self, position):
        """Whether a failover undid the state at this position: it is not part of the history every region ends with."""
        return position[1] > self.histories.agree(position[0], self.last)

    def after_loss(self, op, missed):
        """Whether op misses position `missed` only because a failover undid it: op is on the history every region
        ends with, at or past the point where that history parted from `missed`, so all it lacks is what the
        failover undid. A read on a cut-off branch, or one behind the parting point, is judged as any other. (A read
        at the parting point before the failover looks the same, and counts here too.)"""
        epoch, lsn = op["position"]
        return (self.lost(missed) and not self.lost(op["position"])
                and lsn >= self.histories.agree(missed[0], self.last))

    def _refer(self, references, position):
        """Adds position to references: the highest LSN per epoch, apart for the positions a failover undid."""
        key = (position[0], self.lost(position))
        references[key] = max(references.get(key, 0), position[1])

    def _uncovered(self, check, op, references, message):
        """Flags op if its position misses one of the references. A reference missed because a failover undid it
        is dropped once flagged, so that one loss counts once instead of once for every later read."""
        missed = {key: (key[0], lsn) for key, lsn in references.items()
                  if not self.histories.covers(op["position"], (key[0], lsn))}
        lost = {key for key, position in missed.items() if self.after_loss(op, position)}
        for key in lost:
            del references[key]
        genuine = [position for key, position in missed.items() if key not in lost]
        if missed:
            first = (genuine or list(missed.values()))[0]
            self.flag(check, op, message, after_loss=not genuine, epoch=op["epoch"], lsn=op["lsn"], missed=list(first))

    def _validate(self):
        """Every value read was written by an attempt that did not fail, at one place of one history. A batch is
        one write: wherever one of its values shows up, all of them are."""
        # (writing epoch, LSN) -> the write there: the writes the history knows, from acknowledgements, reads and
        # undo records.
        self.places = {}

        def learn(op, place, write, source):
            known = self.places.setdefault(place, write)
            if known is not write:
                self.flag("valid", op, "two writes at one place of the history", place=list(place),
                          values=[list(known["writes"].values()), list(write["writes"].values())], source=source)

        def writer(key, value):
            write = self.writes.get(value)
            return write if write is not None and write["writes"].get(key) == value else None

        for op in self.write_ops:
            if op["type"] == "ok":
                learn(op, op["position"], op, "write")
        for op in self.reads:
            for key, (value, version) in op["items"].items():
                write = writer(key, value)
                if write is None:
                    self.flag("valid", op, "read a value nobody wrote", key=key, value=value)
                    continue
                if write["type"] == "fail":
                    self.flag("valid", op, "read the value of a failed write", key=key, value=value)
                elif op.get("complete") is not None and write["invoke"] > op["complete"]:
                    self.flag("valid", op, "read a write that started after the read ended", key=key, value=value)
                learn(op, (self.histories.writer(op["epoch"], version), version), write, "read")
        for region, entry in self.undone:
            record = dict(process="final", region=region)
            for key, value in entry["writes"].items():
                write = writer(key, value)
                if write is None or write["type"] == "fail":
                    self.flag("valid", record, "a failover undid a write that never succeeded", key=key, value=value,
                              lsn=entry["lsn"])
                    continue
                learn(record, (entry["epoch"], entry["lsn"]), write, "undone")
                if set(entry["writes"]) != set(write["writes"]):
                    self.flag("atomic", record, "a failover undid part of a batch", lsn=entry["lsn"],
                              undone=sorted(entry["writes"]), batch=sorted(write["writes"]))
        # A write at two places is one retried after a failover: only one of them may remain.
        kept, self.place_of = defaultdict(list), {}
        for place, write in self.places.items():
            self.place_of.setdefault(write["index"], place)
            if not self.lost(place):
                kept[write["index"]].append((place, write))
        for found in kept.values():
            if len(found) > 1:
                write = found[0][1]
                self.flag("valid", write, "a write applied twice", values=list(write["writes"].values()),
                          places=sorted(place for place, _ in found))
        # Per key, the writes known to have happened, by LSN.
        self.versions = defaultdict(list)
        for (epoch, lsn), write in self.places.items():
            for key, value in write["writes"].items():
                self.versions[key].append((lsn, epoch, value))
        for writes in self.versions.values():
            writes.sort()

    def _atomic(self):
        """A batch is all or nothing: a read of the whole partition that shows one of a batch's values shows the
        batch's other items too, at its version or a later one. (A read of one item cannot tell.)"""
        for op in self.reads:
            if op["f"] != "read_all":
                continue
            batches = {}
            for key, (value, version) in op["items"].items():
                write = self.writes.get(value)
                if write is not None and len(write["writes"]) > 1 and write["writes"].get(key) == value:
                    batches[write["index"]] = (write, version)
            for write, version in batches.values():
                missing = sorted(key for key in write["writes"] if (op["items"].get(key) or [None, -1])[1] < version)
                if missing:
                    self.flag("atomic", op, "the read shows part of a batch", epoch=op["epoch"], lsn=op["lsn"],
                              batch=[version, list(write["writes"].values())], missing=missing)

    def _conditional(self):
        """A conditional write that took effect replaced the very version its worker read: no other write to the
        item came between them in the history it was written in."""
        for op in self.write_ops:
            place = op.get("position") if op["type"] == "ok" else self.place_of.get(op["index"])
            if not op["base"] or place is None:
                continue
            epoch, lsn = place
            for key, (value, version, _) in op["base"].items():
                replaced = self._expected(key, (epoch, lsn - 1))
                if replaced != value:
                    self.flag("conditional", op, "the write replaced another version than the one it expected",
                              key=key, expected=[value, version], replaced=replaced, epoch=epoch, lsn=lsn)

    def _expected(self, key, position):
        """The value of key in the state at position: the last known write to it in that position's history."""
        epoch, lsn = position
        writes = self.versions.get(key, [])
        for index in range(bisect_right(writes, (lsn, float("inf"))) - 1, -1, -1):
            version, writer, value = writes[index]
            if self.histories.writer(epoch, version) == writer:
                return value
        return None

    def _prefix(self):
        """Each read shows exactly the state after the position it reports: no gaps, nothing from later."""
        for op in self.reads:
            for key in ([op["key"]] if op["f"] == "read" else self.keys):
                observed = op["items"].get(key, [None, None])[0]
                expected = self._expected(key, op["position"])
                if observed != expected:
                    self.flag("prefix", op, "the read is not the state after its position", key=key,
                              epoch=op["epoch"], lsn=op["lsn"], observed=observed, expected=expected)

    def _realtime(self):
        """Linearizability with a known version order: a read reflects every write and read that finished
        before it started."""
        finished = sorted((op for op in self.ops if op["type"] == "ok" and not op.get("final")
                           and op["f"] in ("write", "read", "read_all")), key=lambda op: op["complete"])
        highest, position = {}, 0
        for op in sorted((op for op in self.reads if not op.get("final")), key=lambda op: op["invoke"]):
            while position < len(finished) and finished[position]["complete"] < op["invoke"]:
                self._refer(highest, finished[position]["position"])
                position += 1
            self._uncovered("linearizable", op, highest,
                            "stale read: an operation that finished earlier saw a later position")

    def _bounded(self):
        if self.bound_versions is None:
            return
        acknowledged = sorted((op for op in self.ops if op["f"] == "write" and op["type"] == "ok"),
                              key=lambda op: op["complete"])
        highest, position = {}, 0
        for op in sorted((op for op in self.reads if not op.get("final")), key=lambda op: op["invoke"]):
            while position < len(acknowledged) and acknowledged[position]["complete"] < op["invoke"]:
                self._refer(highest, acknowledged[position]["position"])
                position += 1
            for key, lsn in list(highest.items()):
                # The versions of that history the read lacks.
                lag = lsn - min(op["lsn"], self.histories.agree(op["epoch"], key[0]))
                if lag > self.bound_versions:
                    after_loss = self.after_loss(op, (key[0], lsn))
                    self.flag("bounded", op, "the read lags more versions than the bound", epoch=op["epoch"],
                              lsn=op["lsn"], acknowledged=[key[0], lsn], bound=self.bound_versions, after_loss=after_loss)
                    if after_loss:
                        del highest[key]
                    break
        # A failover may undo only writes the other regions were within the bound of.
        for op in acknowledged:
            undoer = self.histories.undoer(op["position"], self.last)
            if undoer is not None:
                undone = op["lsn"] - self.histories.start(undoer)
                if undone > self.bound_versions:
                    self.flag("bounded", op, "a failover undid an acknowledged write more versions back than the bound",
                              epoch=op["epoch"], lsn=op["lsn"], versions=undone, bound=self.bound_versions)

    def _sessions(self):
        """Per client: reads never miss what it wrote (session) or read before (monotonic)."""
        seen, last_read = defaultdict(dict), {}
        for op in sorted((op for op in self.ops if not op.get("final")), key=lambda op: op["index"]):
            process = op["process"]
            if op["type"] != "ok":
                continue
            if op["f"] != "write":
                self._uncovered("session", op, seen[process], "the session read missed a position it had written or read")
                if process in last_read:
                    previous = {}
                    self._refer(previous, last_read[process])
                    self._uncovered("monotonic", op, previous, "the read went back in time for this client")
                last_read[process] = op["position"]
            self._refer(seen[process], op["position"])

    def _convergence(self):
        """After healing, every member of every region holds the same state, and no acknowledged write is missing
        (except those a failover undid, which `lost` counts)."""
        if not self.finals:
            return
        states = Counter(json.dumps([op["epoch"], op["lsn"], sorted(op["items"].items())]) for op in self.finals)
        if len(states) > 1:
            for op in self.finals:
                self.flag("convergence", op, "members disagree after healing", member=op.get("member"),
                          epoch=op["epoch"], lsn=op["lsn"])
        end = max(op["position"] for op in self.finals)
        for op in self.write_ops:
            if op["type"] == "ok" and not self.lost(op["position"]) and not self.histories.covers(end, op["position"]):
                self.flag("convergence", op, "an acknowledged write is missing at the end",
                          values=list(op["writes"].values()), epoch=op["epoch"], lsn=op["lsn"])

    def _lost(self):
        """Operations whose result a failover undid: acknowledged writes, and reads of state that included them."""
        for op in self.ops:
            if op["type"] != "ok" or op.get("final") or not self.lost(op["position"]):
                continue
            if op["f"] == "write":
                self.flag("lost", op, "a failover undid an acknowledged write", values=list(op["writes"].values()),
                          epoch=op["epoch"], lsn=op["lsn"])
            else:
                self.flag("lost", op, "the read saw writes that a failover undid", epoch=op["epoch"], lsn=op["lsn"])

    def failovers(self):
        """What each failover cost: the acknowledged writes it undid, how many versions back, and over how long."""
        cuts = [event["time"] for event in self.events if event.get("process") == "nemesis" and event["f"] == "isolate"]
        undone = defaultdict(list)
        for op in self.ops:
            if op["f"] == "write" and op["type"] == "ok":
                undoer = self.histories.undoer(op["position"], self.last)
                if undoer is not None:
                    undone[undoer].append(op)
        summary = []
        for epoch in sorted(self.histories.starts):
            start = self.histories.start(epoch)
            entry = dict(epoch=epoch, start=start, writes=len(undone[epoch]))
            if undone[epoch]:
                first = min(op["invoke"] for op in undone[epoch])
                last = max(op["complete"] for op in undone[epoch])
                cut = max((t for t in cuts if t <= last), default=None)
                entry.update(versions=max(op["lsn"] for op in undone[epoch]) - start, seconds=round(last - first, 3),
                             since_cut=None if cut is None else [round(first - cut, 3), round(last - cut, 3)])
            summary.append(entry)
        return summary

    def check(self):
        try:
            self._validate()
        except KeyError as error:
            raise ValueError(f"the history lacks epoch start LSNs: {error}") from None
        self._atomic()
        self._conditional()
        self._prefix()
        self._realtime()
        self._bounded()
        self._sessions()
        self._convergence()
        self._lost()
        required = REQUIRED[self.consistency] - ({"bounded"} if self.bound_versions is None else set())

        def counted(name, after_loss):
            return [a for a in self.anomalies[name] if a["after_loss"] == after_loss]
        outcomes = Counter(op["type"] for op in self.ops if op["f"] in ("write", "read", "read_all") and not op.get("final"))
        return dict(
            consistency=self.consistency,
            valid=not any(counted(name, False) for name in required),
            operations=dict(outcomes),
            failovers=self.failovers(),
            checks={name: dict(required=name in required, violations=len(counted(name, False)),
                               after_loss=len(counted(name, True)), examples=counted(name, False)[:3])
                    for name in CHECKS},
        )


def check(history, consistency, *, bound_versions=None):
    """Checks a history against the guarantees of `consistency`. bound_versions is K for bounded staleness.

    An anomaly that only misses a state a failover undid counts as after_loss, not as a violation of its check:
    the `lost` check counts the loss itself."""
    return Checker(history, consistency, bound_versions).check()


def format_report(report):
    lines = [f"consistency={report['consistency']} valid={report['valid']} operations={report['operations']}"]
    for failover in report["failovers"]:
        line = f"failover to epoch {failover['epoch']} at LSN {failover['start']}: {failover['writes']} acknowledged writes undone"
        if failover["writes"]:
            line += f", up to {failover['versions']} versions back, over {failover['seconds']} s"
            if failover["since_cut"]:
                line += " ({:+.2f} to {:+.2f} s from the cut)".format(*failover["since_cut"])
        lines.append(line)
    lines += ["| check | required | violations | after loss |", "| --- | --- | ---: | ---: |"]
    for name, result in report["checks"].items():
        lines.append(f"| {name} | {'yes' if result['required'] else 'no'} | {result['violations']} | {result['after_loss']} |")
    for name, result in report["checks"].items():
        for example in result["examples"]:
            lines.append(f"  {name}: {json.dumps(example)}")
    return "\n".join(lines)
