"""Local ticket board backed by kotoy-db. Run with PYTHONPATH=python."""
import argparse
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import re

from kotoydb import KotoyDB

HERE = Path(__file__).resolve().parent
ROOT = "ticket-board/"
STATES = ("open", "doing", "done")


class RequestError(Exception):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status


def record_key(number):
    return f"{ROOT}ticket/{number}"


def index_key(ticket):
    return f"{ROOT}status/{ticket['status']}/{ticket['id']:016d}"


def load(db, number):
    raw = db.get(record_key(number))
    if raw is None:
        raise RequestError(404, "チケットが見つかりません。一覧を更新してください。")
    return json.loads(raw)


def list_tickets(db):
    tickets = []
    with db.transaction():
        for status in STATES:
            prefix = f"{ROOT}status/{status}/"
            for _, number in db.scan(prefix + "0", prefix + ":"):
                tickets.append(load(db, int(number)))
    return tickets


def change(db, method, number, fields):
    with db.transaction():
        if method == "POST":
            number = int(db.get(ROOT + "sequence") or 0) + 1
            db.put(ROOT + "sequence", str(number))
            version = 1
        else:
            current = load(db, number)
            if type(fields.get("version")) is not int or fields["version"] != current["version"]:
                raise RequestError(409, "別の画面で変更されています。一覧を更新してから編集してください。")
            db.delete(index_key(current))
            version = current["version"] + 1
        if method == "DELETE":
            db.delete(record_key(number))
            return None
        title = fields.get("title")
        status = fields.get("status", "open")
        if not isinstance(title, str) or not 1 <= len(title.strip()) <= 120 or status not in STATES:
            raise RequestError(400, "タイトルは1〜120文字、状態は一覧から選択してください。")
        ticket = dict(id=number, title=title.strip(), status=status, version=version)
        db.put(record_key(number), json.dumps(ticket, ensure_ascii=False))
        db.put(index_key(ticket), str(number))
        return ticket


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, data):
        body = json.dumps(data, ensure_ascii=False).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/":
            body = (HERE / "index.html").read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        elif self.path == "/api/tickets":
            self.reply(200, list_tickets(self.server.db))
        else:
            self.send_error(404)

    def mutate(self):
        try:
            if self.headers.get_content_type() != "application/json":
                raise RequestError(415, "JSON が必要です。")
            match = re.fullmatch(r"/api/tickets/([1-9][0-9]{0,18})", self.path)
            if self.command == "POST" and self.path == "/api/tickets":
                number = None
            elif self.command in ("PUT", "DELETE") and match:
                number = int(match[1])
            else:
                raise RequestError(404, "URL が見つかりません。")
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= 8192:
                raise RequestError(400, "リクエストのサイズが不正です。")
            fields = json.loads(self.rfile.read(length).decode())
            if not isinstance(fields, dict):
                raise RequestError(400, "JSON オブジェクトが必要です。")
            result = change(self.server.db, self.command, number, fields)
        except RequestError as error:
            self.reply(error.status, {"error": str(error)})
        except (ValueError, UnicodeError):
            self.reply(400, {"error": "入力形式が不正です。"})
        else:
            self.reply(HTTPStatus.CREATED if self.command == "POST" else HTTPStatus.OK, result)

    do_POST = do_PUT = do_DELETE = mutate


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--db", type=Path, default=HERE / "data")
    args = parser.parse_args()
    with KotoyDB(args.db) as db, ThreadingHTTPServer(("127.0.0.1", args.port), Handler) as server:
        server.db = db
        print(f"http://127.0.0.1:{server.server_port}", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
