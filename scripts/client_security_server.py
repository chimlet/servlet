"""Owned loopback-only TLS, HTTP, reset, and handshake-stall fixtures."""
import socket
import socketserver
import ssl
import struct
import threading


class Server:
    def __init__(self, mode, certificate=None, key=None):
        self.mode = mode
        self.requests = []
        self.connections = 0
        self.lock = threading.Lock()
        self.stop = threading.Event()
        context = None
        if certificate:
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.load_cert_chain(certificate, key)
        owner = self

        class Handler(socketserver.BaseRequestHandler):
            def handle(self):
                with owner.lock:
                    owner.connections += 1
                stream = self.request
                stream.settimeout(3)
                if mode == "stall":
                    owner.stop.wait(3)
                    return
                try:
                    if context:
                        stream = context.wrap_socket(stream, server_side=True)
                    data = bytearray()
                    while b"\r\n\r\n" not in data:
                        block = stream.recv(4096)
                        if not block:
                            return
                        data.extend(block)
                        if len(data) > 32768:
                            raise AssertionError("unbounded fixture request")
                    head, body = bytes(data).split(b"\r\n\r\n", 1)
                    lines = head.decode("ascii").split("\r\n")
                    headers = dict(line.split(": ", 1) for line in lines[1:])
                    length = int(headers.get("content-length", "0"))
                    while len(body) < length:
                        block = stream.recv(4096)
                        if not block:
                            return
                        body += block
                    with owner.lock:
                        owner.requests.append({"line": lines[0], "credential": headers.get("authorization") == "Bearer private-client-token",
                                               "body_is_write": body == b"write"})
                    if mode == "reset":
                        stream.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
                        return
                    stream.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 7\r\nConnection: close\r\n\r\ntrusted")
                except (ssl.SSLError, OSError):
                    # Rejected roots/hostnames and cancellation deliberately close sockets.
                    return
                finally:
                    stream.close()

        class Listener(socketserver.ThreadingTCPServer):
            daemon_threads = False
            block_on_close = True

        self.server = Listener(("127.0.0.1", 0), Handler)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.05})
        self.thread.start()

    def close(self):
        self.stop.set()
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)
        assert not self.thread.is_alive(), "fixture failed to stop"

    def snapshot(self):
        with self.lock:
            return {"connections": self.connections, "requests": list(self.requests)}
