# Copyright 2026 Matrix Origin
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Exercise the benchmark's file handling without a database service."""

import importlib.util
import io
import json
import sys
import tempfile
import unittest
from contextlib import redirect_stderr
from pathlib import Path
from unittest.mock import Mock, patch


class PilotFilesTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        script = Path(__file__).with_name("float_decimal_bench.py")
        spec = importlib.util.spec_from_file_location(script.stem, script)
        self.bench = importlib.util.module_from_spec(spec)
        with patch.dict(sys.modules, pymysql=Mock()):
            spec.loader.exec_module(self.bench)

    def pilot(self, plan, report):
        argv = [
            "float_decimal_bench.py",
            "--port",
            "26433",
            "--pilot",
            str(plan),
            "--output",
            str(report),
        ]
        with patch.object(sys, "argv", argv):
            self.bench.main()

    def test_separate_new_directories_produce_reusable_plan_and_report(self):
        plan = self.root / "plans" / "baseline" / "plan.json"
        report = self.root / "reports" / "pilot.json"
        # One integral cohort has identical source and converted groups.
        self.bench.COHORTS = [("control", 16, 0, [1.0, 2.0])]
        self.bench.CANDIDATES = [1_000_000]

        def query(conn, sql):
            if sql.startswith("select d,count(*)"):
                return [(value, 250_000) for value in (-2, -1, 1, 2)]
            if sql.startswith("select count(*)"):
                return ((1_000_000, -2, 2),)
            return ()

        self.bench.query = query
        self.pilot(plan, report)
        self.assertEqual(self.bench.load_plan(plan)["control"]["rows"], 1_000_000)
        saved = json.loads(report.read_text())
        self.assertEqual(saved["cohorts"][0]["name"], "control")
        self.assertNotIn("error", saved)

    def test_conflicting_files_are_rejected_before_connecting(self):
        self.bench.pymysql.connect.side_effect = AssertionError("unexpected connection")
        for plan, report in [
            ("same", "same"),
            ("a", "a/report"),
            ("b/plan", "b"),
            ("c", "c/../report"),
        ]:
            with self.subTest(plan=plan, report=report):
                stderr = io.StringIO()
                with redirect_stderr(stderr), self.assertRaises(SystemExit) as error:
                    self.pilot(self.root / plan, self.root / report)
                self.assertEqual(error.exception.code, 2)
                self.assertIn("distinct", stderr.getvalue())
                self.assertEqual(list(self.root.iterdir()), [])


if __name__ == "__main__":
    unittest.main()
