"""Failure-path contracts for the live S3 post-commit driver (no S3 access)."""

import contextlib
import io
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import s3_post_commit as driver


class S3DriverContracts(unittest.TestCase):
    def test_timeout_is_failure_even_after_all_pass_events(self):
        records = [
            {"Package": driver.PACKAGE, "Action": "run", "Test": name}
            for name in driver.CASES
        ] + [
            {"Package": driver.PACKAGE, "Action": "pass", "Test": name}
            for name in driver.CASES
        ] + [{"Package": driver.PACKAGE, "Action": "pass"}]
        output = "\n".join(json.dumps(record) for record in records)
        source = {
            "GITHUB_RUN_ID": "123", "GITHUB_RUN_ATTEMPT": "1",
            "IDC_ENDPOINT": "local", "IDC_REGION": "local", "IDC_BUCKET": "local",
            "IDC_KEY": "local", "IDC_SECRET": "local",
        }
        with mock.patch.dict(os.environ, source, clear=True), \
             mock.patch.object(driver, "run_live_test", return_value=(0, output, True, True, False, False)), \
             mock.patch.object(driver, "clean_run_prefix", return_value=(True, set())), \
             contextlib.redirect_stdout(io.StringIO()) as printed:
            self.assertEqual(driver.main("unused"), 1)
        self.assertIn("test_timeout", printed.getvalue())
        self.assertIn("S3 check failed", printed.getvalue())
        self.assertNotIn("All three live S3 cases passed", printed.getvalue())

    def test_cleanup_failure_reports_only_safe_diagnostics(self):
        with tempfile.TemporaryDirectory() as temp:
            binary = Path(temp) / "fake-test"
            binary.write_text("#!/bin/sh\nprintf 'HTTP 403 AccessDenied secret=DO_NOT_PRINT\\n'\nexit 2\n")
            binary.chmod(0o700)
            with contextlib.redirect_stdout(io.StringIO()) as printed:
                passed, signals = driver.clean_run_prefix(binary, temp, {})
        self.assertFalse(passed)
        self.assertIn("cleanup_http_403", signals)
        self.assertIn("cleanup_access_denied", signals)
        self.assertIn("cleanup_exit_2", signals)
        self.assertNotIn("DO_NOT_PRINT", printed.getvalue())
        self.assertIn("cleanup_http_403", printed.getvalue())

    @unittest.skipUnless(sys.platform == "linux", "Linux subreaper contract")
    def test_lingering_descendant_holding_pipe_is_bounded(self):
        # The parent exits with 0 after publishing all three PASS events. Its
        # child keeps stdout open; run_live_test must report timeout and reap
        # the process group before exact-prefix cleanup can run.
        records = [
            {"Package": driver.PACKAGE, "Action": "pass", "Test": name}
            for name in driver.CASES
        ] + [{"Package": driver.PACKAGE, "Action": "pass"}]
        program = (
            "import json, subprocess, sys, time\n"
            "subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'])\n"
            f"records={records!r}\n"
            "for record in records: print(json.dumps(record), flush=True)\n"
        )
        with tempfile.TemporaryDirectory() as temp, \
             contextlib.redirect_stdout(io.StringIO()):
            status, output, timed_out, stopped, limited, interrupted = driver.run_live_test(
                [sys.executable, "-c", program], temp, {}, runtime_limit=0.5
            )
        self.assertEqual(status, 0)
        self.assertTrue(timed_out)
        self.assertTrue(stopped)
        self.assertFalse(limited)
        self.assertFalse(interrupted)
        self.assertEqual(driver.collect_results(io.StringIO(output), emit=False)[2], ["pass"])


if __name__ == "__main__":
    unittest.main()
