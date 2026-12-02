"""One bounded, process-group-owned supervisor for process fixtures."""
import json
import os
import queue
import signal
import subprocess
import sys
import threading
import time
import uuid
from collections import deque
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


class Capture:
    def __init__(self, path, tail_bytes=65536, storage_bytes=2 * 1024 * 1024):
        self.path, self.tail_limit, self.storage_limit = path, tail_bytes, storage_bytes
        self.tail, self.size, self.total = deque(), 0, 0
        self.truncated = False
        self.lock = threading.Lock()
        self.file = path.open("wb")

    def append(self, data):
        with self.lock:
            remaining = max(0, self.storage_limit - self.total)
            self.file.write(data[:remaining])
            self.file.flush()
            self.total += len(data)
            self.truncated = self.total > self.storage_limit
            self.tail.append(data[-self.tail_limit:])
            self.size += min(len(data), self.tail_limit)
            while self.size > self.tail_limit:
                self.size -= len(self.tail.popleft())

    def lines(self):
        with self.lock:
            return b"".join(self.tail).decode(errors="replace").splitlines()

    def summary(self):
        return {"path": str(self.path), "bytes": self.total, "storage_limit_bytes": self.storage_limit,
                "tail_limit_bytes": self.tail_limit, "storage_truncated": self.truncated,
                "tail_truncated": self.total > self.tail_limit}


class ManagedChild:
    def __init__(self, command, env=None, cwd=ROOT, nofile=None, capture_bytes=2 * 1024 * 1024, artifact_dir=None):
        assert 0 < capture_bytes <= 16 * 1024 * 1024, "capture budget must be at most 16 MiB per stream"
        base = Path(artifact_dir or os.environ.get("SERVLET_LAB_RUN_DIR", ROOT / "work/lab"))
        self.artifacts = base / uuid.uuid4().hex
        self.artifacts.mkdir(parents=True)
        self.stdout = Capture(self.artifacts / "stdout.log", storage_bytes=capture_bytes)
        self.stderr = Capture(self.artifacts / "stderr.log", storage_bytes=capture_bytes)
        self.events = queue.Queue(maxsize=256)
        self.incomplete = False
        self.addresses = {}
        self.condition = threading.Condition()
        self.closed = False
        if nofile is not None:
            command = [sys.executable, str(ROOT / "scripts/limit_exec.py"), str(nofile), *command]
        self.process = subprocess.Popen(command, cwd=cwd, env=env, stdout=subprocess.PIPE,
                                        stderr=subprocess.PIPE, start_new_session=True)
        self.readers = [threading.Thread(target=self._read, args=(self.process.stdout, self.stdout, True), daemon=True),
                        threading.Thread(target=self._read, args=(self.process.stderr, self.stderr, False), daemon=True)]
        for reader in self.readers:
            reader.start()

    def _line(self, line, stdout):
        # Full bytes were already captured by _drain. Only the fixed listener
        # event participates in stderr control/address discovery; parsing traffic
        # events would compete with the load generator for the Python GIL.
        if not stdout and b"listener bound" not in line:
            return
        text = line.decode(errors="replace").strip()
        if stdout:
            if "_ADDR=" in text:
                name, address = text.split("=", 1)
                with self.condition:
                    self.addresses[name] = address
                    self.condition.notify_all()
            elif text in {"WORKER_STARTED", "WORKER_STOPPED", "REQUEST_STARTED", "ADMISSION_CLOSED", "CLEANED"}:
                try:
                    self.events.put_nowait(text)
                except queue.Full:
                    self.incomplete = True
        else:
            try:
                fields = json.loads(text).get("fields", {})
                if fields.get("message") == "listener bound":
                    with self.condition:
                        self.addresses[fields["listener"]] = fields["address"]
                        self.condition.notify_all()
            except (ValueError, TypeError, KeyError):
                pass

    def _read(self, pipe, capture, stdout):
        try:
            self._drain(pipe, capture, stdout)
        except BaseException:
            self.incomplete = True
        finally:
            capture.file.close()
            pipe.close()
            with self.condition:
                self.condition.notify_all()

    def _drain(self, pipe, capture, stdout):
        pending = b""
        while data := pipe.read1(4096):
            capture.append(data)
            pending += data
            while b"\n" in pending:
                line, pending = pending.split(b"\n", 1)
                self._line(line, stdout)
            if len(pending) > 16384:
                self.incomplete = True
                pending = b""
        if pending:
            self._line(pending, stdout)

    @property
    def output(self):
        return self.stdout.lines()

    @property
    def errors(self):
        return self.stderr.lines()

    def address(self, name, seconds=5):
        deadline = time.monotonic() + seconds
        with self.condition:
            while name not in self.addresses:
                remaining = deadline - time.monotonic()
                if remaining <= 0 or self.process.poll() is not None:
                    raise AssertionError(f"missing address {name}: {self.errors}; artifacts={self.artifacts}")
                self.condition.wait(min(.1, remaining))
            return self.addresses[name]

    def event(self, expected):
        deadline = time.monotonic() + 4
        while time.monotonic() < deadline:
            try:
                event = self.events.get(timeout=max(.001, deadline - time.monotonic()))
            except queue.Empty:
                break
            if event == expected:
                return
        raise AssertionError(f"missing {expected}: {self.output}; artifacts={self.artifacts}")

    def assert_complete(self):
        assert not (self.incomplete or self.stdout.truncated or self.stderr.truncated
                    or any(reader.is_alive() for reader in self.readers)), (
            f"incomplete/truncated child evidence: {self.artifacts}")

    def wait(self, seconds=5):
        deadline = time.monotonic() + seconds
        try:
            code = self.process.wait(timeout=max(0, deadline - time.monotonic()))
            self._finish_capture(deadline)
            return code
        except subprocess.TimeoutExpired:
            self.incomplete = True
            self._kill_group()
            raise

    def _finish_capture(self, deadline):
        for reader in self.readers:
            reader.join(timeout=max(0, deadline - time.monotonic()))
        if any(reader.is_alive() for reader in self.readers) or time.monotonic() > deadline:
            raise subprocess.TimeoutExpired(self.process.args, 0, "capture deadline expired")
        self.assert_complete()

    def _kill_group(self):
        # The owned group can outlive its leader while retaining capture pipes.
        try:
            os.killpg(self.process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass

    def close(self):
        if self.closed:
            return
        self.closed = True
        self._kill_group()
        self.process.wait(timeout=5)
        for reader in self.readers:
            reader.join(timeout=2)
        self.incomplete |= any(reader.is_alive() for reader in self.readers)
        # Readers close their pipes. Closing here could block on a live reader's lock.
        (self.artifacts / "capture.json").write_text(json.dumps({
            "returncode": self.process.returncode, "incomplete": self.incomplete,
            "stdout": self.stdout.summary(), "stderr": self.stderr.summary()}, indent=2) + "\n")
