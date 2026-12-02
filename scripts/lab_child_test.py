"""Process exit alone cannot certify capture; one budget includes final pipe EOF."""
import json
import subprocess
import sys
import time
import unittest
from unittest.mock import patch
from lab_child import ManagedChild


class ChildCaptureTests(unittest.TestCase):
    def test_traffic_logs_remain_captured_without_json_address_parsing(self):
        traffic = '{"fields":{"message":"ordinary event","value":7}}\n'
        listener = '{"fields":{"message":"listener bound","listener":"application","address":"127.0.0.1:1234"}}\n'
        expected = traffic * 1000 + listener + traffic
        source = "import sys; sys.stderr.write(" + repr(expected) + ")"
        with patch("lab_child.json.loads", wraps=json.loads) as parse:
            child = ManagedChild([sys.executable, "-c", source])
            self.addCleanup(child.close)
            self.assertEqual(child.wait(3), 0)
            self.assertEqual(child.address("application"), "127.0.0.1:1234")
            self.assertEqual(parse.call_count, 1)
            self.assertEqual(child.stderr.path.read_bytes(), expected.encode())
            self.assertFalse(child.stderr.truncated)

    def test_zero_exit_with_inherited_pipes_cannot_certify_success(self):
        source = 'import subprocess,sys; subprocess.Popen([sys.executable,"-c","import time; time.sleep(30)"]); print("parent done",flush=True)'
        child = ManagedChild([sys.executable, "-c", source])
        self.addCleanup(child.close)
        child.process.wait(timeout=3)
        self.assertEqual(child.process.returncode, 0)
        self.assertTrue(any(reader.is_alive() for reader in child.readers))
        began = time.monotonic()
        with self.assertRaises(subprocess.TimeoutExpired):
            child.wait(.2)
        self.assertLess(time.monotonic() - began, 1)
        self.assertTrue(child.incomplete)
        # wait() itself must contain the group, before close() is called.
        for reader in child.readers:
            reader.join(timeout=2)
        self.assertFalse(any(reader.is_alive() for reader in child.readers))
        with self.assertRaises(AssertionError):
            child.assert_complete()
        child.close()
        report = json.loads((child.artifacts / "capture.json").read_text())
        self.assertTrue(report["incomplete"])

    def test_wait_captures_final_descendant_output_within_shared_budget(self):
        source = 'import subprocess,sys; subprocess.Popen([sys.executable,"-c","import time,sys; time.sleep(.15); print(\\"final stdout\\"); print(\\"final stderr\\",file=sys.stderr)"])'
        child = ManagedChild([sys.executable, "-c", source])
        self.addCleanup(child.close)
        self.assertEqual(child.wait(3), 0)
        self.assertFalse(any(reader.is_alive() for reader in child.readers))
        self.assertIn("final stdout", child.output)
        self.assertIn("final stderr", child.errors)

    def test_larger_capture_budget_still_fails_when_exceeded(self):
        child = ManagedChild([sys.executable, "-c", "import sys; sys.stdout.write('x\\n' * 200)"], capture_bytes=128)
        self.addCleanup(child.close)
        with self.assertRaises(AssertionError):
            child.wait(3)
        self.assertEqual(child.stdout.path.stat().st_size, 128)
        self.assertTrue(child.stdout.truncated)

    def test_live_parent_timeout_is_incomplete_and_contained(self):
        child = ManagedChild([sys.executable, "-c", "import time; time.sleep(30)"])
        self.addCleanup(child.close)
        with self.assertRaises(subprocess.TimeoutExpired):
            child.wait(.2)
        child.process.wait(timeout=2)
        self.assertNotEqual(child.process.returncode, 0)
        self.assertTrue(child.incomplete)


if __name__ == "__main__":
    unittest.main(verbosity=2)
