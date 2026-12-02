"""Real signals, child exit status, draining, and bounded executor teardown."""

import concurrent.futures
import http.client
import json
import os
import re
import signal
import time
import unittest

from process_support import Child


@unittest.skipUnless(os.name == "posix", "TERM and SIGINT require a Unix host")
class ProcessLifecycle(unittest.TestCase):
    def child(self, mode="normal"):
        child = Child(mode)
        self.addCleanup(child.close)
        return child

    def test_term_drains_an_accepted_request_and_runs_cleanup(self):
        child = self.child()
        child.ready()
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            response = pool.submit(child.request, "/slow")
            child.event("REQUEST_STARTED")
            child.process.send_signal(signal.SIGTERM)
            child.process.send_signal(signal.SIGTERM)
            child.event("ADMISSION_CLOSED")
            self.assertFalse(response.done(), "request must still be gated during shutdown")
            child.release()
            self.assertEqual(response.result(timeout=4), (200, b"drained"))
        self.assertEqual(child.wait(), 0, child.errors)
        self.assertIn("WORKER_STOPPED", child.output)
        self.assertIn("CLEANED", child.output)

    def test_environment_precedence_and_invalid_value_redaction(self):
        env = {key: value for key, value in os.environ.items() if not key.startswith("SERVLET_")}
        env.update(SERVLET_BIND="127.0.0.1:1", SERVLET_ADMIN_BIND="0.0.0.0:0", SERVLET_ALLOW_REMOTE_ADMIN="false")
        child = Child("environment", env=env)
        self.addCleanup(child.close)
        deadline = time.monotonic() + 4
        while time.monotonic() < deadline:
            try:
                if child.request() == (200, b"hello"):
                    break
            except OSError:
                pass
            time.sleep(.01)
        else:
            self.fail(f"explicit field overrides did not win: {child.errors}")
        child.process.send_signal(signal.SIGTERM)
        self.assertEqual(child.wait(), 0, child.errors)
        env["SERVLET_REQUEST_TIMEOUT"] = "known-secret"
        invalid = Child("environment", env=env)
        self.addCleanup(invalid.close)
        self.assertNotEqual(invalid.wait(), 0)
        self.assertIn("CLEANED", invalid.output)
        self.assertNotIn("known-secret", "".join(invalid.errors))
        self.assertIn("SERVLET_REQUEST_TIMEOUT", "".join(invalid.errors))

    def test_process_logs_are_structured_and_do_not_capture_request_secrets(self):
        child = self.child()
        child.ready()
        connection = http.client.HTTPConnection("127.0.0.1", child.port, timeout=3)
        try:
            connection.request("GET", "/unknown?token=known-secret", headers={"Authorization": "Bearer known-secret", "X-Request-Id": "known-secret"})
            response = connection.getresponse()
            response.read()
            self.assertEqual(response.status, 404)
            self.assertNotEqual(response.getheader("x-request-id"), "known-secret")
        finally:
            connection.close()
        child.process.send_signal(signal.SIGTERM)
        self.assertEqual(child.wait(), 0, child.errors)
        text = "".join(child.errors)
        self.assertNotIn("known-secret", text)
        events = [json.loads(line) for line in child.errors]
        self.assertTrue(any(event["fields"]["message"] == "response started" for event in events))
        self.assertTrue(any(event["fields"]["message"] == "application stopped" for event in events))
        handler = next(event for event in events if event["fields"]["message"] == "loading account")
        self.assertEqual(handler["span"]["route"], "/")
        self.assertEqual(handler["span"]["method"], "GET")
        self.assertTrue(handler["span"]["request_id"])
        terminal = next(event for event in events if event["fields"]["message"] == "exchange finished")
        self.assertIn(terminal["fields"]["outcome"], {"completed", "failed", "timed_out", "cancelled"})

    def test_default_json_format_preserves_fields_and_filters(self):
        child = self.child("telemetry-filter")
        self.assertEqual(child.wait(), 0, child.errors)
        self.assertIn("BOOTSTRAP_RAN", child.output)
        events = [json.loads(line) for line in child.errors]
        self.assertEqual(len(events), 1, events)
        event = events[0]
        self.assertEqual(event["level"], "DEBUG")
        self.assertEqual(event["target"], "orders::db")
        self.assertEqual(event["fields"], {"message": "debug operation", "attempt": 2})
        self.assertEqual(event["span"]["name"], "business_operation")
        self.assertEqual(event["span"]["order_count"], 1)

    def test_human_formats_preserve_fields_and_filters(self):
        ansi_style = re.compile(r"\x1b\[[0-9;]*m")
        for mode, ansi in (("telemetry-human", False), ("telemetry-human-ansi", True)):
            with self.subTest(mode=mode):
                child = self.child(mode)
                self.assertEqual(child.wait(), 0, child.errors)
                self.assertIn("BOOTSTRAP_RAN", child.output)
                self.assertEqual(len(child.errors), 1, child.errors)
                line = child.errors[0]
                self.assertEqual(bool(ansi_style.search(line)), ansi, line)
                text = ansi_style.sub("", line)
                self.assertNotIn("\x1b", text)
                for value in ("DEBUG", "orders::db", "business_operation", "order_count=1",
                              "debug operation", "attempt=2"):
                    self.assertIn(value, text)

    def test_facade_attribute_records_selected_fields_after_await(self):
        child = self.child("telemetry-instrument")
        self.assertEqual(child.wait(), 0, child.errors)
        events = [json.loads(line) for line in child.errors]
        self.assertEqual(len(events), 1, events)
        self.assertEqual(events[0]["fields"]["message"], "instrumented operation")
        self.assertEqual(events[0]["span"], {"name": "orders.create", "count": 7})

    def test_explicit_host_telemetry_is_preserved(self):
        child = self.child("telemetry-host")
        self.assertEqual(child.wait(), 0, child.errors)
        self.assertIn("BOOTSTRAP_RAN", child.output)
        self.assertEqual(child.errors, [])

    def test_subscriber_conflicts_and_invalid_filters_fail_before_main(self):
        for mode, diagnostic in (("telemetry-conflict", "already installed"),
                                 ("telemetry-invalid", "invalid log filter")):
            with self.subTest(mode=mode):
                child = self.child(mode)
                self.assertNotEqual(child.wait(), 0)
                self.assertNotIn("BOOTSTRAP_RAN", child.output)
                errors = "".join(child.errors)
                self.assertIn(diagnostic, errors)
                self.assertNotIn("known-secret", errors)

    def test_configured_logging_flushes_when_main_unwinds(self):
        child = self.child("telemetry-panic")
        self.assertNotEqual(child.wait(), 0)
        events = [json.loads(line) for line in child.errors if line.startswith("{")]
        self.assertEqual(len(events), 1, child.errors)
        self.assertEqual(events[0]["fields"]["message"], "debug operation")

    def test_request_ids_are_distinct_zlids_across_processes(self):
        identifiers = []
        for _ in range(2):
            child = self.child()
            child.ready()
            connection = http.client.HTTPConnection("127.0.0.1", child.port, timeout=3)
            try:
                connection.request("GET", "/", headers={"Connection": "close"})
                response = connection.getresponse()
                response.read()
                identifiers.append(response.getheader("x-request-id"))
            finally:
                connection.close()
            child.process.send_signal(signal.SIGTERM)
            self.assertEqual(child.wait(), 0, child.errors)
        for identifier in identifiers:
            # The random-family tag occupies the low four bits.
            self.assertRegex(identifier, r"^[0-7][0-9A-HJKMNP-TV-Z]{24}[5N]$")
        self.assertNotEqual(*identifiers)

    def test_interrupt_uses_the_same_graceful_shutdown(self):
        child = self.child()
        child.ready()
        child.process.send_signal(signal.SIGINT)
        self.assertEqual(child.wait(), 0, child.errors)
        self.assertIn("CLEANED", child.output)

    def test_worker_failure_is_a_nonzero_exit_after_cleanup(self):
        child = self.child("worker-error")
        child.ready()
        try:
            child.request("/fail")
        except (OSError, RuntimeError):
            pass
        self.assertNotEqual(child.wait(), 0)
        self.assertIn("CLEANED", child.output)
        self.assertIn("injected worker failure", "".join(child.errors))

    def test_term_during_startup_rolls_back_without_waiting_for_startup_timeout(self):
        child = self.child("never-ready")
        child.event("WORKER_STARTED")
        started = time.monotonic()
        child.process.send_signal(signal.SIGTERM)
        self.assertNotEqual(child.wait(), 0)
        self.assertLess(time.monotonic() - started, 3)
        self.assertIn("WORKER_STOPPED", child.output)
        self.assertIn("CLEANED", child.output)
        self.assertIn("StartupCancelled", "".join(child.errors))

    def test_blocking_work_cannot_hold_process_bootstrap_open_forever(self):
        started = time.monotonic()
        child = self.child("blocking")
        self.assertEqual(child.wait(), 0, child.errors)
        self.assertLess(time.monotonic() - started, 5)

    def test_unwinding_main_also_has_bounded_executor_teardown(self):
        started = time.monotonic()
        child = self.child("panic-blocking")
        self.assertNotEqual(child.wait(), 0)
        self.assertLess(time.monotonic() - started, 5)
        self.assertIn("entry-point panic", "".join(child.errors))


if __name__ == "__main__":
    unittest.main(verbosity=2)
