"""Contained descriptor pressure, blocked logging, and repeated process ownership."""
import json
import signal
import socket
import sys
import time
import unittest
from lab_child import ManagedChild
from process_support import Child, BINARY


class BlockedLogs(ManagedChild):
    def _read(self, pipe, capture, stdout):
        if not stdout:
            self.process.wait(timeout=5)
        super()._read(pipe, capture, stdout)


class PressureTests(unittest.TestCase):
    def test_blocked_logging_drops_events_and_cannot_hold_exit(self):
        started = time.monotonic()
        child = BlockedLogs([str(BINARY), "logging"])
        self.addCleanup(child.close)
        self.assertEqual(child.wait(), 0)
        self.assertLess(time.monotonic() - started, 5)
        dropped = next(line for line in child.output if line.startswith("DROPPED_LOGS="))
        self.assertGreater(int(dropped.split("=")[1]), 0)

    def test_repeated_start_stop_in_one_process(self):
        child = Child("cycles")
        self.addCleanup(child.close)
        self.assertEqual(child.wait(), 0, child.errors)
        self.assertIn("CYCLES=24", child.output)

    def test_descriptor_pressure_recovers_and_does_not_prevent_shutdown(self):
        for recover in [True, False]:
            child = Child("normal", nofile=64)
            self.addCleanup(child.close)
            child.ready()
            sockets = []
            try:
                for _ in range(90):
                    try:
                        sockets.append(socket.create_connection(("127.0.0.1", child.port), timeout=.1))
                    except TimeoutError:
                        break
                deadline = time.monotonic() + 3
                while time.monotonic() < deadline:
                    if any('"message":"accept retry"' in line for line in child.errors):
                        break
                    time.sleep(.01)
                else:
                    self.fail(f"pressure was not observed: {child.errors}")
                self.assertIsNone(child.process.poll())
                if recover:
                    for stream in sockets:
                        stream.close()
                    sockets.clear()
                    self.assertEqual(child.request(), (200, b"hello"))
                started = time.monotonic()
                child.process.send_signal(signal.SIGTERM)
                self.assertEqual(child.wait(), 0, child.errors)
                self.assertLess(time.monotonic() - started, 3)
            finally:
                for stream in sockets:
                    stream.close()

    def test_group_cleanup_reaps_descendant_pipe_owners(self):
        source = 'import subprocess,sys; subprocess.Popen([sys.executable,"-c","import time; time.sleep(30)"]); print("parent done",flush=True)'
        child = ManagedChild([sys.executable, "-c", source])
        self.addCleanup(child.close)
        child.process.wait(timeout=3)
        child.close()
        self.assertFalse(any(reader.is_alive() for reader in child.readers))
        report = json.loads((child.artifacts / "capture.json").read_text())
        self.assertFalse(report["incomplete"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
