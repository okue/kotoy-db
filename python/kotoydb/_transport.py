"""JSON Lines transport for subprocess and TCP sessions."""
from contextlib import ExitStack
import json
import socket
import subprocess


class KotoyError(RuntimeError):
    pass


class JsonLinesTransport:
    def __init__(self, directory, executable, port):
        self._resources = ExitStack()
        try:
            if port is None:
                proc = self._resources.enter_context(subprocess.Popen(
                    [executable, directory, "session"], stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE, text=True, encoding="utf-8",
                ))
                self._reader, self._writer = proc.stdout, proc.stdin
            else:
                sock = self._resources.enter_context(socket.create_connection(("127.0.0.1", port)))
                self._reader = self._resources.enter_context(sock.makefile("r", encoding="utf-8"))
                self._writer = self._resources.enter_context(sock.makefile("w", encoding="utf-8"))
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
        message = json.dumps(dict(op=op, **args), allow_nan=False)
        self._writer.write(message + "\n")
        self._writer.flush()
        reply = self._read()
        if "error" in reply:
            raise KotoyError(reply["error"])
        return reply["result"]

    def close(self):
        self._resources.close()
