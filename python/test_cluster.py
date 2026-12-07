import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time
import unittest
from uuid import uuid4

from kotoydb import KotoyError
from kotoydb.cluster import ClusterDB


class ClusterTest(unittest.TestCase):
    def test_session_sql_and_transaction_across_election(self):
        binary = os.environ["KOTOY_RAFT_BIN"]
        group = uuid4()
        sockets = [socket.socket() for _ in range(3)]
        try:
            for sock in sockets:
                sock.bind(("127.0.0.1", 0))
            ports = [s.getsockname()[1] for s in sockets]
        finally:
            for sock in sockets:
                sock.close()
        nodes = {}
        with tempfile.TemporaryDirectory() as directory:
            def args(op, member):
                return [binary, str(op), str(group), str(member), *map(str, ports)]

            def start(member):
                nodes[member] = subprocess.Popen(args(Path(directory) / str(member), member),
                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

            def leader():
                deadline = time.monotonic() + 25
                while time.monotonic() < deadline:
                    for member, node in nodes.items():
                        if node.poll() is None:
                            status = subprocess.run(args("--status", member), capture_output=True, timeout=10)
                            if b" LEADER " in status.stdout:
                                return member
                    time.sleep(.1)
                self.fail("leader election timed out")

            try:
                for member in (1, 2, 3):
                    start(member)
                first = leader()
                with ClusterDB(group, ports, member=first) as db:
                    create = "CREATE TABLE tasks (id BIGINT PRIMARY KEY, title VARCHAR)"
                    request = uuid4()
                    db.query(create, request_id=request)
                    db.query(create, request_id=request)
                    with self.assertRaisesRegex(KotoyError, "already exists"):
                        db.query(create)
                    insert = "INSERT INTO tasks VALUES (?, ?)"
                    db.query(insert, [1, "pending"])
                    with self.assertRaisesRegex(KotoyError, "Duplicate"):
                        db.query(insert, [1, "again"])
                    for member in nodes:
                        self.assertEqual(db.query("SELECT title FROM tasks", member=member,
                            consistency="session")["rows"], [["pending"]])
                    done = uuid4()
                    with db.transaction(request_id=done) as tx:
                        tx.put("key", "確定")
                        tx.put("other", "")
                        self.assertEqual(tx.get("key"), "確定")
                    self.assertEqual(db.receipt(done)["result"], "ok")
                    for member in nodes:
                        self.assertEqual(db.get("key", member=member, consistency="session"), "確定")
                        self.assertEqual(db.query("select v from kv where k = ?", ["key"],
                            member=member, consistency="session")["rows"], [["確定"]])
                    with self.assertRaisesRegex(KotoyError, "conflict"):
                        with db.transaction() as tx:
                            self.assertEqual(tx.get("key"), "確定")
                            db.put("key", "changed")
                            tx.put("other", "should abort")
                    self.assertEqual(db.get("other"), "")
                    aborted = uuid4()
                    with self.assertRaisesRegex(KotoyError, "term_changed"):
                        with db.transaction(request_id=aborted) as tx:
                            tx.put("other", "old term")
                            nodes[first].kill()
                            nodes[first].wait(timeout=10)
                            leader()
                    self.assertEqual(db.receipt(aborted)["result"], "term_changed")
                    self.assertEqual(db.receipt(done)["result"], "ok")
                    start(first)
                    self.assertEqual(db.query("SELECT id FROM tasks", member=leader())["rows"], [[1]])
                    self.assertEqual(db.query("select k from kv order by k", member=leader())["rows"],
                                     [["key"], ["other"]])
            finally:
                for node in nodes.values():
                    if node.poll() is None:
                        node.terminate()
                for node in nodes.values():
                    try:
                        node.wait(timeout=8)
                    except subprocess.TimeoutExpired:
                        node.kill()
                        node.wait()
