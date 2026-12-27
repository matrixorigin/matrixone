# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.
"""Exercise per-invocation report collection without Docker or a live database."""

from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[2]


class ReportDirectoryTest(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name)
        optools = self.root / "optools"
        optools.mkdir()
        for name in ("mongodb_ci.bash", "mo_e2e_common.bash"):
            shutil.copy2(ROOT / "optools" / name, optools / name)
        self.bin = self.root / "bin"
        self.bin.mkdir()
        # Pin time so two real invocations deterministically share a UTC second.
        for name, script in {
            "date": "echo 20261218T172357Z",
            "docker": 'printf "%s\\n" "$RUN_MARKER"',
            "go": "exit 99",
            "openssl": "exit 99",
        }.items():
            path = self.bin / name
            path.write_text("#!/bin/sh\n" + script + "\n")
            path.chmod(0o755)

    def run_until_preflight_error(self, marker, report_dir=None):
        env = dict(os.environ)
        for key in list(env):
            if key.startswith("MO_MONGODB_"):
                del env[key]
        env.update(
            PATH=str(self.bin) + os.pathsep + env["PATH"],
            RUN_MARKER=marker,
            MO_MONGODB_TMPDIR=str(self.root),
            MO_MONGODB_LOG_PORT_BASE="20000",
            # Fail before any port is opened, services are built or keys created.
            MO_MONGODB_FRONTEND_PORT="65536",
        )
        if report_dir is not None:
            env["MO_MONGODB_REPORT_DIR"] = str(report_dir)
        result = subprocess.run(
            ["bash", str(self.root / "optools/mongodb_ci.bash"), "e2e-local"],
            env=env, cwd=self.root, capture_output=True, text=True, check=False,
        )
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("MO_MONGODB_FRONTEND_PORT must be between 1 and 65535", result.stderr)

    def test_same_second_runs_keep_both_diagnostics(self):
        for marker in ("first", "second"):
            self.run_until_preflight_error(marker)
        reports = self.root / "test/mongodb/reports"
        markers = sorted(log.read_text().strip() for log in reports.glob("*/mongodb.log"))
        self.assertEqual(markers, ["first", "second"])

    def test_concurrent_runs_preserve_every_report(self):
        markers = [f"runner-{index}" for index in range(4)]
        with ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(self.run_until_preflight_error, markers))
        reports = self.root / "test/mongodb/reports"
        observed = sorted(log.read_text().strip() for log in reports.glob("*/mongodb.log"))
        self.assertEqual(observed, markers)
        self.assertEqual(len(list(reports.iterdir())), len(markers))

    def test_explicit_directory_is_used_verbatim(self):
        report_dir = self.root / "custom reports"
        self.run_until_preflight_error("chosen", report_dir)
        self.assertEqual((report_dir / "mongodb.log").read_text().strip(), "chosen")
        self.assertFalse((self.root / "test/mongodb/reports").exists())


if __name__ == "__main__":
    unittest.main()
