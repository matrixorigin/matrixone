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

    def run_bench(self, plan, report, mode="--pilot"):
        argv = [
            "float_decimal_bench.py",
            "--port",
            "26433",
            mode,
            str(plan),
            "--output",
            str(report),
        ]
        with patch.object(sys, "argv", argv):
            self.bench.main()

    def write_pilot(self, plan, report):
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
        self.run_bench(plan, report)

    def test_separate_new_directories_produce_reusable_plan_and_report(self):
        plan = self.root / "plans" / "baseline" / "plan.json"
        report = self.root / "reports" / "pilot.json"
        self.write_pilot(plan, report)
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
            ("p/../p", "reports/report.json"),
            ("plans/plan.json", "r/../r"),
        ]:
            with self.subTest(plan=plan, report=report):
                stderr = io.StringIO()
                with redirect_stderr(stderr), self.assertRaises(SystemExit) as error:
                    self.run_bench(self.root / plan, self.root / report)
                self.assertEqual(error.exception.code, 2)
                self.assertIn("distinct", stderr.getvalue())
                self.assertEqual(list(self.root.iterdir()), [])

    def test_normalized_paths_preserve_existing_plan_and_report(self):
        for mode, plan, report, message in [
            ("--pilot", "a/../plan", "out", "existing pilot plan"),
            ("--pilot", "new", "b/../report", "new file"),
            ("--plan", "plan", "c/../plan", "new file"),
            ("--plan", "plan", "r/../r", "distinct"),
        ]:
            case = self.subTest(mode=mode, plan=plan, report=report)
            with case, tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                self.write_pilot(root / "plan", root / "report")
                original = {p: p.read_bytes() for p in root.iterdir()}
                self.bench.pymysql.connect.reset_mock()
                stderr = io.StringIO()
                with redirect_stderr(stderr), self.assertRaises(SystemExit) as error:
                    self.run_bench(root / plan, root / report, mode)
                self.assertEqual(error.exception.code, 2)
                self.assertIn(message, stderr.getvalue())
                self.bench.pymysql.connect.assert_not_called()
                self.assertEqual(set(root.iterdir()), set(original))
                for path, content in original.items():
                    self.assertEqual(path.read_bytes(), content)


if __name__ == "__main__":
    unittest.main()
