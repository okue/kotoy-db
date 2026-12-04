import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from kotoydb import KotoyDB, KotoyError


class InteropTest(unittest.TestCase):
    def test_interrupted_reply_discards_connection_and_aborts_transaction(self):
        from unittest.mock import patch
        with tempfile.TemporaryDirectory() as directory:
            with KotoyDB(directory) as db:
                db.put("k", "old")
                with self.assertRaises(KeyboardInterrupt):
                    with db.transaction():
                        db.put("k", "pending")
                        with patch.object(db._transport, "_read", side_effect=KeyboardInterrupt):
                            db.get("k")
                with self.assertRaisesRegex(KotoyError, "connection closed"):
                    db.get("k")
            with KotoyDB(directory) as db:
                self.assertEqual(db.get("k"), "old")

    def test_unicode_literal_matches_binding(self):
        with tempfile.TemporaryDirectory() as directory, KotoyDB(directory) as db:
            db.put("完了🍵", "更新")
            query = "SELECT v FROM kv WHERE k = "
            self.assertEqual(db.query(query + "'完了🍵'")["rows"], [["更新"]])
            self.assertEqual(db.query(query + "?", ["完了🍵"])["rows"], [["更新"]])

    def test_scan_validates_both_bounds_before_early_return(self):
        with tempfile.TemporaryDirectory() as directory, KotoyDB(directory) as db:
            key = "é" * 32768
            db.put(key, "")
            self.assertEqual(db.scan(key, key), [[key, ""]])
            for bounds in [(key + "a", ""), ("", key + "a")]:
                with self.assertRaisesRegex(KotoyError, "Key exceeds"):
                    db.scan(*bounds)
                with self.assertRaisesRegex(KotoyError, "Key exceeds"):
                    db.query("SELECT k,v FROM kv WHERE k BETWEEN ? AND ? ORDER BY k LIMIT 0", bounds)

    def test_wal_recovery(self):
        binary = os.environ["KOTOY_BIN"]
        with tempfile.TemporaryDirectory() as directory:
            store = Path(directory)
            with subprocess.Popen([binary, directory, "session"], stdin=subprocess.PIPE,
                                  stdout=subprocess.PIPE, text=True) as session:
                try:
                    self.assertTrue(json.loads(session.stdout.readline())["ready"])
                    for value in ("更新前", "更新後"):
                        session.stdin.write(json.dumps(dict(op="put", key="status", value=value)) + "\n")
                        session.stdin.flush()
                        self.assertEqual(json.loads(session.stdout.readline()), {"result": None})
                finally:
                    session.kill()
                    session.wait()
            self.assertTrue((store / "kotoy-rocks-v1" / "CURRENT").is_file())
            with KotoyDB(directory, executable=binary) as db:
                self.assertEqual(db.get("status"), "更新後")
                self.assertEqual(db.query("SELECT v FROM kv")["rows"], [["更新後"]])

    def test_unknown_directory_refused(self):
        with tempfile.TemporaryDirectory() as directory:
            existing = Path(directory) / "notes.txt"
            existing.write_bytes(b"keep")
            proc = subprocess.run([os.environ["KOTOY_BIN"], directory, "get", "k"], capture_output=True)
            self.assertNotEqual(proc.returncode, 0)
            self.assertEqual(list(Path(directory).iterdir()), [existing])
            self.assertEqual(existing.read_bytes(), b"keep")

    def test_incomplete_database_is_not_reinitialized(self):
        with tempfile.TemporaryDirectory() as directory:
            data = Path(directory) / "kotoy-rocks-v1"
            data.mkdir()
            proc = subprocess.run([os.environ["KOTOY_BIN"], directory, "get", "k"], capture_output=True)
            self.assertNotEqual(proc.returncode, 0)
            self.assertEqual(list(data.iterdir()), [])

    def test_key_order(self):
        with tempfile.TemporaryDirectory() as directory, KotoyDB(directory) as db:
            keys = ["", "a", "𐀀", "\ue000"]
            for key in keys:
                db.put(key, "")
            self.assertEqual(db.scan("", "\ue000"), [[key, ""] for key in keys])
            with db.transaction():
                db.delete("𐀀")
                db.put("𐀁", "pending")
                self.assertEqual(db.scan("𐀀", "\ue000"), [["𐀁", "pending"], ["\ue000", ""]])

    def test_transaction(self):
        from concurrent.futures import ThreadPoolExecutor
        from threading import Event
        with tempfile.TemporaryDirectory() as directory, KotoyDB(directory) as db:
            db.put("a", "old")
            with self.assertRaisesRegex(ValueError, "abort"):
                with db.transaction():
                    db.delete("a")
                    db.put("b", "pending")
                    self.assertEqual(db.query("SELECT k,v FROM kv")["rows"], [["b", "pending"]])
                    raise ValueError("abort")
            self.assertEqual(db.scan("a", "b"), [["a", "old"]])
            started = Event()
            def read():
                started.set()
                return db.scan("a", "b")
            with ThreadPoolExecutor(max_workers=1) as pool:
                with db.transaction():
                    db.put("a", "new")
                    future = pool.submit(read)
                    self.assertTrue(started.wait(5))
                    db.put("b", "new")
                    self.assertFalse(future.done())
                self.assertEqual(future.result(timeout=5), [["a", "new"], ["b", "new"]])

    def test_transaction_crash_boundaries(self):
        binary = os.environ["KOTOY_BIN"]
        with tempfile.TemporaryDirectory() as directory:
            with KotoyDB(directory) as db:
                db.put("a", "old")
                db.put("b", "old")
            for commit in (False, True):
                with subprocess.Popen([binary, directory, "session"], stdin=subprocess.PIPE,
                                      stdout=subprocess.PIPE, text=True) as proc:
                    try:
                        self.assertTrue(json.loads(proc.stdout.readline())["ready"])
                        requests = [dict(op="begin"), dict(op="put", key="a", value="new"),
                                    dict(op="put", key="b", value="new")]
                        if commit:
                            requests.append(dict(op="commit"))
                        for request in requests:
                            proc.stdin.write(json.dumps(request) + "\n")
                            proc.stdin.flush()
                            self.assertEqual(json.loads(proc.stdout.readline()), {"result": None})
                    finally:
                        proc.kill()
                        proc.wait()
                value = "new" if commit else "old"
                with KotoyDB(directory) as db:
                    self.assertEqual(db.scan("a", "b"), [["a", value], ["b", value]])

    def test_sql_writes(self):
        with tempfile.TemporaryDirectory() as directory:
            with KotoyDB(directory) as db:
                self.assertEqual(db.query("INSERT INTO kv(v,k) VALUES (?, ?)", ["", "a"]),
                                 {"columns": ["ROWCOUNT"], "rows": [[1]]})
                with self.assertRaisesRegex(KotoyError, "Duplicate"):
                    db.query("INSERT INTO kv VALUES ('a', 'duplicate')")
                with self.assertRaisesRegex(ValueError, "abort"):
                    with db.transaction():
                        db.query("UPDATE kv SET v = ? WHERE k = ?", ["更新", "a"])
                        self.assertEqual(db.get("a"), "更新")
                        self.assertEqual(db.query("DELETE FROM kv WHERE k = 'a'")["rows"], [[1]])
                        self.assertIsNone(db.get("a"))
                        raise ValueError("abort")
                for sql, params in [("DELETE FROM kv", []), ("DELETE FROM kv WHERE k = ?", ["a", "b"]),
                                    ("UPDATE kv SET k = 'b' WHERE k = 'a'", [])]:
                    with self.assertRaises(KotoyError):
                        db.query(sql, params)
                self.assertEqual(db.get("a"), "")
                self.assertEqual(db.query("UPDATE kv SET v = 'x' WHERE k = 'missing'")["rows"], [[0]])
                self.assertEqual(db.query("DELETE FROM kv WHERE k = 'missing'")["rows"], [[0]])
            with KotoyDB(directory) as db:
                self.assertEqual(db.get("a"), "")

    def test_server_connections(self):
        from concurrent.futures import ThreadPoolExecutor
        import socket
        binary = os.environ["KOTOY_BIN"]
        with tempfile.TemporaryDirectory() as directory:
            with subprocess.Popen([binary, directory, "serve", "0"], stdout=subprocess.PIPE,
                                  text=True) as server:
                try:
                    port = json.loads(server.stdout.readline())["port"]
                    with KotoyDB.connect(port) as first, KotoyDB.connect(port) as second:
                        with ThreadPoolExecutor(max_workers=1) as pool:
                            with first.transaction():
                                first.put("a", "new")
                                future = pool.submit(second.get, "a")
                                from concurrent.futures import TimeoutError
                                with self.assertRaises(TimeoutError):
                                    future.result(timeout=0.15)
                            self.assertEqual(future.result(timeout=5), "new")
                        second.query("UPDATE kv SET v = 'shared' WHERE k = 'a'")
                        self.assertEqual(first.get("a"), "shared")
                        with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
                            with sock.makefile("rb") as reader:
                                self.assertTrue(json.loads(reader.readline())["ready"])
                                for request in [dict(op="begin"), dict(op="delete", key="a")]:
                                    sock.sendall((json.dumps(request) + "\n").encode())
                                    self.assertEqual(json.loads(reader.readline()), {"result": None})
                        self.assertEqual(first.get("a"), "shared")
                finally:
                    server.terminate()
                    server.wait(timeout=10)
            with KotoyDB(directory) as db:
                self.assertEqual(db.get("a"), "shared")

    def test_repeated_query_rebinds(self):
        with tempfile.TemporaryDirectory() as directory, KotoyDB(directory) as db:
            sql = "SELECT v FROM kv WHERE k = ?"
            db.put("a", "old")
            db.put("b", "other")
            self.assertEqual(db.query(sql, ["a"])["rows"], [["old"]])
            with self.assertRaises(KotoyError):
                db.query(sql)
            with db.transaction():
                db.put("a", "new")
                self.assertEqual(db.query(sql, ["a"])["rows"], [["new"]])
                self.assertEqual(db.query(sql, ["b"])["rows"], [["other"]])
            self.assertEqual(db.query(sql, [None])["rows"], [])

    def test_checkpoint(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "db"
            target = Path(directory) / "checkpoint"
            cmd = [os.environ["KOTOY_BIN"], source, "checkpoint"]
            with KotoyDB(source) as db:
                with db.transaction():
                    db.put("a", "original")
                    db.put("b", "")
            subprocess.run([*cmd, target], check=True, capture_output=True)
            self.assertNotEqual(subprocess.run([*cmd, target], capture_output=True).returncode, 0)
            self.assertNotEqual(subprocess.run([*cmd, source / "nested"], capture_output=True).returncode, 0)
            with KotoyDB(source) as db:
                db.put("a", "later")
                db.delete("b")
            with KotoyDB(target) as restored:
                self.assertEqual(restored.scan("a", "z"), [["a", "original"], ["b", ""]])

    def test_ordered_limit(self):
        with tempfile.TemporaryDirectory() as directory, KotoyDB(directory) as db:
            for k in ("c", "a", "b"):
                db.put(k, k)
            query = "SELECT k, v FROM kv ORDER BY k LIMIT "
            self.assertEqual(db.query(query + "0")["rows"], [])
            self.assertEqual(db.query(query + "2"), {"columns": ["K", "V"], "rows": [["a","a"], ["b","b"]]})
            with db.transaction():
                db.delete("a")
                db.put("aa", "new")
                self.assertEqual(db.query(query + "2")["rows"], [["aa","new"], ["b","b"]])
            self.assertEqual(db.query("SELECT k,v FROM kv WHERE v='c' ORDER BY k LIMIT 1")["rows"], [["c","c"]])
            self.assertEqual(db.query("SELECT k,v FROM kv ORDER BY k DESC LIMIT 1")["rows"], [["c","c"]])

    def test_bounded_range_reference(self):
        with tempfile.TemporaryDirectory() as directory, KotoyDB(directory) as db:
            for i in range(100):
                db.put(f"{i:02}", str(i))
            with db.transaction():
                for k in ("18", "19", "20", "30", "31"):
                    db.delete(k)
                db.put("19a", "pending")
                db.put("27", "replaced")
                for lo, hi in [("18", "31"), ("19a", "19a"), ("22", "20"), ("zz", "zzz")]:
                    expected = {f"{i:02}": str(i) for i in range(100) if i not in (18, 19, 20, 30, 31)}
                    expected.update({"19a": "pending", "27": "replaced"})
                    rows = [[k, expected[k]] for k in sorted(expected) if lo <= k <= hi]
                    self.assertEqual(db.scan(lo, hi), rows)
                    for order in ("ASC", "DESC"):
                        ordered = rows if order == "ASC" else rows[::-1]
                        for n in (0, 1, 5, 100):
                            sql = f"SELECT k,v FROM kv WHERE k BETWEEN ? AND ? ORDER BY k {order} LIMIT {n}"
                            self.assertEqual(db.query(sql, [lo, hi])["rows"], ordered[:n])
                sql = "SELECT k,v FROM kv WHERE k >= ? AND k <= ? AND v = ? ORDER BY k DESC LIMIT 1"
                self.assertEqual(db.query(sql, ["18", "31", "pending"])["rows"], [["19a", "pending"]])

    def test_crash_and_restore_after_contention(self):
        import shutil
        import socket
        from concurrent.futures import ThreadPoolExecutor, TimeoutError
        binary = os.environ["KOTOY_BIN"]
        # Set the parent to a mounted backup volume to exercise that filesystem.
        with tempfile.TemporaryDirectory() as local, tempfile.TemporaryDirectory(
            dir=os.environ.get("KOTOY_RESTORE_PARENT")
        ) as remote:
            source = Path(local) / "source"
            snapshot = Path(local) / "checkpoint"
            copy = Path(remote) / "restored"
            expected = [[k, k] for k in ("a", "b", "𐀀", "\ue000")]
            with subprocess.Popen([binary, source, "serve", "0"], stdout=subprocess.PIPE, text=True) as server:
                try:
                    port = json.loads(server.stdout.readline())["port"]
                    with KotoyDB.connect(port) as writer:
                        with writer.transaction():
                            for k, v in expected:
                                writer.put(k, v)
                    with socket.create_connection(("127.0.0.1", port)) as sock, sock.makefile("rb") as reply:
                        self.assertTrue(json.loads(reply.readline())["ready"])
                        for req in [{"op":"begin"}, {"op":"delete", "key":"a"}, {"op":"put","key":"x","value":"x"}]:
                            sock.sendall((json.dumps(req) + "\n").encode())
                            self.assertIn("result", json.loads(reply.readline()))
                        from threading import Event
                        connected = Event()

                        def competing_read():
                            with KotoyDB.connect(port) as client:
                                connected.set()
                                return client.get("a")
                        with ThreadPoolExecutor(max_workers=1) as pool:
                            future = pool.submit(competing_read)
                            try:
                                self.assertTrue(connected.wait(timeout=5))
                                with self.assertRaises(TimeoutError):
                                    future.result(timeout=0.2)
                            finally:
                                server.kill()
                                server.wait(timeout=10)
                            with self.assertRaises((KotoyError, OSError)):
                                future.result(timeout=5)
                finally:
                    if server.poll() is None:
                        server.kill()
                        server.wait()
            subprocess.run([binary, source, "checkpoint", snapshot], check=True, capture_output=True)
            shutil.copytree(snapshot, copy)
            for path in (copy, source):
                with KotoyDB(path) as db:
                    self.assertEqual(db.scan("", "\uffff"), expected)
                    self.assertEqual(db.query("SELECT k,v FROM kv ORDER BY k")["rows"], expected)

    def test_shared_store(self):
        with tempfile.TemporaryDirectory() as directory:
            binary = os.environ["KOTOY_BIN"]
            cli = [binary, directory]
            subprocess.run(cli + ["put", "job/42", "queued"], check=True, capture_output=True)
            with KotoyDB(directory, executable=binary) as db:
                self.assertEqual(db.get("job/42"), "queued")
                self.assertIsNone(db.get("missing"))
                db.put("job/42", "完了")
                db.put("job/43", "")
                self.assertEqual(db.scan("job/42", "job/43"), [["job/42", "完了"], ["job/43", ""]])
                self.assertEqual(db.query("SELECT v FROM kv WHERE k = ?", ["job/42"]),
                                 {"columns": ["V"], "rows": [["完了"]]})
                with self.assertRaises(KotoyError):
                    db.query("SELECT missing FROM kv")
                db.delete("job/42")
                self.assertIsNone(db.get("job/42"))
            result = subprocess.check_output(cli + ["sql", "SELECT k, v FROM kv"])
            self.assertEqual(json.loads(result)["rows"], [["job/43", ""]])



if __name__ == "__main__":
    unittest.main()
