"""Child-bound ports and explicit control gates for real lifecycle checks."""
import http.client
import socket
import time
from lab_child import ManagedChild, ROOT

BINARY = ROOT / "target/debug/servlet-fixture-process"


class Child(ManagedChild):
    def __init__(self, mode, env=None, nofile=None, capture_bytes=2 * 1024 * 1024):
        super().__init__([str(BINARY), mode], env=env, nofile=nofile, capture_bytes=capture_bytes)

    @property
    def port(self):
        return int(self.address("application").rsplit(":", 1)[1])

    def release(self):
        port = int(self.address("CONTROL_ADDR").rsplit(":", 1)[1])
        with socket.create_connection(("127.0.0.1", port), timeout=2) as control:
            control.sendall(b"R")
            assert control.recv(2) == b"OK"

    def request(self, path="/"):
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=3)
        try:
            connection.request("GET", path, headers={"Connection": "close"})
            response = connection.getresponse()
            return response.status, response.read()
        finally:
            connection.close()

    def ready(self):
        self.event("WORKER_STARTED")
        deadline = time.monotonic() + 4
        while time.monotonic() < deadline:
            try:
                if self.request() == (200, b"hello"):
                    return
            except OSError:
                pass
            time.sleep(.01)
        raise AssertionError(f"application never ready: {self.errors}")
