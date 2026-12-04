import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

from kotoydb import KotoyError
from kotoydb.ranges import RangeDB


class RangeIntegration(unittest.TestCase):
    def test_two_independent_raft_groups(self):
        binary = os.environ["KOTOY_RAFT_BIN"]
        home, right = str(uuid4()), str(uuid4())
        sockets = [socket.socket() for _ in range(6)]
        try:
            for s in sockets:
                s.bind(("127.0.0.1", 0))
            ports = [s.getsockname()[1] for s in sockets]
        finally:
            for s in sockets:
                s.close()
        groups = {home: ports[:3], right: ports[3:]}
        nodes = []
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            config = root / "topology.json"
            config.write_text(json.dumps(dict(coordinator=home, groups=groups)))

            def start():
                for group, addresses in groups.items():
                    for i in range(3):
                        nodes.append(subprocess.Popen([binary, str(root / f"{group}-{i}"), group,
                            str(i + 1), *map(str, addresses)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
                for group, addresses in groups.items():
                    deadline = time.monotonic() + 30
                    while time.monotonic() < deadline:
                        for i in range(3):
                            reply = subprocess.run([binary, "--status", group, str(i+1), *map(str, addresses)],
                                capture_output=True, timeout=10)
                            if b" LEADER " in reply.stdout:
                                break
                        else:
                            continue
                        break
                    else:
                        self.fail("Raft election timeout")

            def stop():
                for node in nodes:
                    if node.poll() is None:
                        node.kill()
                for node in nodes:
                    node.wait(timeout=10)
                nodes.clear()

            try:
                start()
                with RangeDB(config) as a, RangeDB(config) as b:
                    initial = {"": "", "a": "1", "m": "boundary", "z": "2", "𐀀": "astral", "\ue000": "bmp"}
                    with a.transaction() as tx:
                        for k, v in initial.items():
                            tx.put(k, v)
                    baseline = a.scan()
                    old = a.catalog()["epoch"]
                    split_id = uuid4()
                    result = a.split("m", right, request_id=split_id, epoch=old)
                    self.assertEqual(result, b.split("m", right, request_id=split_id, epoch=old))
                    self.assertEqual(a.scan(), baseline)
                    self.assertEqual(a.scan("a", "z", 2), [("a", "1"), ("m", "boundary")])
                    self.assertEqual(a.query("SELECT k,v FROM kv WHERE k BETWEEN ? AND ? ORDER BY k LIMIT 2",
                        ["a", "z"])["rows"], [["a", "1"], ["m", "boundary"]])
                    self.assertEqual(a.scan("𐀀", "\ue000"), baseline[-2:])
                    with self.assertRaisesRegex(KotoyError, "stale_epoch"):
                        a.put("z", "stale", epoch=old)
                    with self.assertRaisesRegex(KotoyError, "cross_range"):
                        with a.transaction(single_range=True) as tx:
                            tx.put("a", "wrong")
                            tx.put("z", "wrong")
                    with a.transaction(single_range=True) as tx:
                        tx.put("b", "ok")
                    with self.assertRaisesRegex(KotoyError, "conflict"):
                        with a.transaction() as tx:
                            tx.scan("b", "m")
                            b.put("c", "phantom")
                            tx.delete("z")
                    self.assertEqual(a.get("z"), "2")
                    with self.assertRaisesRegex(KotoyError, "conflict"):
                        with a.transaction() as tx:
                            self.assertEqual(tx.get("a"), "1")
                            b.put("a", "competing")
                            tx.put("z", "partial")
                    # Two transactions observe the same interval. Only one insert can commit.
                    with self.assertRaisesRegex(KotoyError, "conflict"):
                        with a.transaction() as outer:
                            self.assertEqual(outer.scan("d", "s"), [("m", "boundary")])
                            with b.transaction() as inner:
                                self.assertEqual(inner.scan("d", "s"), [("m", "boundary")])
                                inner.put("q", "winner")
                            outer.put("e", "loser")
                    self.assertIsNone(a.get("e"))
                    self.assertEqual(a.get("q"), "winner")
                    done = uuid4()
                    with a.transaction(request_id=done) as tx:
                        tx.put("a", "both")
                        tx.put("z", "both")
                        self.assertEqual(tx.scan("a", "z", 1), [("a", "both")])
                    # An independent reader must never observe one participant's result in isolation.
                    def change():
                        for n in range(3):
                            with b.transaction() as tx:
                                tx.put("a", str(n))
                                tx.put("z", str(n))
                    with ThreadPoolExecutor(1) as pool:
                        updating = pool.submit(change)
                        for _ in range(4):
                            rows = dict(a.scan("a", "z"))
                            self.assertEqual(rows["a"], rows["z"])
                        updating.result(30)
                    final = a.scan()
                stop()
                start()
                with RangeDB(config) as db:
                    self.assertEqual(db.scan(), final)
                    self.assertEqual(db.receipt(done)["result"], "ok")
                    self.assertEqual(db.catalog()["epoch"], old + 1)
            finally:
                stop()
