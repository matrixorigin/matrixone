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
"""Exit-status contracts for the log-rate checker; no database is needed."""

import os
from pathlib import Path
import subprocess
import tempfile
import unittest


CHECK = Path(__file__).with_name("check_log_count.sh")
MYSQL = """#!/bin/sh
case "$*" in
    *"select 1;"*) exit 0 ;;
    *"from system_metrics.metric"*)
        case "$LOG_COUNT_CASE" in
            query-error) exit 7 ;;
            below) exit 0 ;;
            above|above-details-error) printf '%s\\n' 'collecttime cnt_per_second node role level' '2026-01-01 00:00:00 1200.00 n1 ALL info'; exit 0 ;;
        esac ;;
    *"from system.log_info"*)
        if [ "$LOG_COUNT_CASE" = above-details-error ]; then exit 8; fi
        for arg do
            case "$arg" in *"from system.log_info"*) printf '%s\\n' "$arg" ;; esac
        done
        printf '%s\\n' 'fixture caller details'; exit 0 ;;
esac
exit 9
"""


class LogCountStatusTest(unittest.TestCase):
    def run_case(self, case, *args):
        with tempfile.TemporaryDirectory() as tmp:
            mysql = Path(tmp) / "mysql"
            mysql.write_text(MYSQL)
            mysql.chmod(0o755)
            env = dict(os.environ, PATH=tmp + os.pathsep + os.environ["PATH"], TMPDIR=tmp, LOG_COUNT_CASE=case)
            result = subprocess.run(
                ["bash", str(CHECK), *args], stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                env=env, text=True, timeout=10,
            )
            self.assertFalse(list(Path(tmp).glob("log_count.*")))
            return result.returncode, result.stdout

    def test_below_threshold_is_success(self):
        status, output = self.run_case("below")
        self.assertEqual(status, 0, output)
        self.assertIn("OK!", output)

    def test_above_threshold_fails_even_when_details_succeed(self):
        status, output = self.run_case("above")
        self.assertIn("fixture caller details", output)
        self.assertNotEqual(status, 0, output)

    def test_above_threshold_fails_even_when_details_fail(self):
        status, output = self.run_case("above-details-error")
        self.assertNotEqual(status, 0, output)
        self.assertIn("NOT ok", output)

    def test_caller_details_use_the_selected_metric_interval(self):
        for interval in ("15", "60", "120"):
            with self.subTest(interval=interval):
                status, output = self.run_case("above", "1000", interval)
                self.assertNotEqual(status, 0, output)
                self.assertIn(f"interval {interval} second", output)
                self.assertIn(f"count(1) / {interval} as decimal", output)
                self.assertIn("fixture caller details", output)

    def test_nonpositive_or_nonnumeric_metric_interval_is_rejected(self):
        for interval in ("0", "000", "abc"):
            with self.subTest(interval=interval):
                status, output = self.run_case("above", "1000", interval)
                self.assertNotEqual(status, 0, output)
                self.assertIn("metric_interval must be a positive integer", output)
                self.assertNotIn("fixture caller details", output)

    def test_failed_metrics_query_is_not_a_healthy_empty_result(self):
        status, output = self.run_case("query-error")
        self.assertNotEqual(status, 0, output)
        self.assertNotIn("OK!", output)


if __name__ == "__main__":
    unittest.main()
