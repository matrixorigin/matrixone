# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.

import importlib.util
import io
import json
import pathlib
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch

ROOT = pathlib.Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location("compare_results", ROOT / "test/mongodb/compare_results.py")
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)


class CompareResultsTest(unittest.TestCase):
    def test_numeric_tolerance_and_exact_hash_contract(self):
        key = MODULE.canonical_values(["device-001", "site-east", "2026-07-27 10:00:00"])
        expected = {key: {"device_id": "device-001", "site_id": "site-east", "window_start": key[2], "measurement_avg": 1.0}}
        actual = {key: {"device_id": "device-001", "site_id": "site-east", "window_start": key[2], "measurement_avg": 1.0 + 1e-10}}
        failures, comparisons, counts = MODULE.compare(expected, actual, {"measurement_avg"}, 1e-9, {})
        self.assertFalse(failures)
        self.assertEqual(1, counts["tolerance-equal"])
        hashes = [item for item in comparisons if item["class"] == "exact-hash"]
        self.assertEqual(hashes[0]["expected"], hashes[0]["actual"])

    def test_expected_difference_is_exact_and_must_be_used(self):
        key_values = ["device-001", "site-east", "t"]
        key = MODULE.canonical_values(key_values)
        expected = {key: {"device_id": "device-001", "site_id": "site-east", "window_start": "t", "source_batch": "old"}}
        actual = {key: {"device_id": "device-001", "site_id": "site-east", "window_start": "t", "source_batch": None}}
        rule = {"key": key_values, "column": "source_batch", "expected": "old", "actual": None,
                "rule": "latest-document-missing-source-batch"}
        failures, _, counts = MODULE.compare(expected, actual, set(), 0, {(key, "source_batch"): rule})
        self.assertFalse(failures)
        self.assertEqual(1, counts["expected-inconsistent"])

        failures, _, _ = MODULE.compare(expected, expected, set(), 0, {(key, "source_batch"): rule})
        self.assertEqual("unused-expected-rule", failures[0]["class"])

    def test_duplicate_row_key_is_rejected(self):
        with tempfile.NamedTemporaryFile("w", encoding="utf-8") as source:
            source.write('{"device_id":"device-001","site_id":"site-east","window_start":"t","measurement":1}\n')
            source.write('{"device_id":"device-001","site_id":"site-east","window_start":"t","measurement":2}\n')
            source.flush()
            with self.assertRaises(ValueError):
                MODULE.load_rows(source.name, ["device_id", "site_id", "window_start"])

    def test_row_key_identity_is_type_sensitive(self):
        with tempfile.NamedTemporaryFile("w", encoding="utf-8") as source:
            source.write('{"device_id":1,"site_id":"site-east","window_start":"t","measurement":1}\n')
            source.write('{"device_id":"1","site_id":"site-east","window_start":"t","measurement":2}\n')
            source.flush()
            rows = MODULE.load_rows(source.name, ["device_id", "site_id", "window_start"])
        self.assertEqual(2, len(rows))

    def test_expected_difference_key_identity_is_type_sensitive(self):
        with tempfile.NamedTemporaryFile("w", encoding="utf-8") as source:
            source.write('{"rules":['
                         '{"key":[1,"site-east","t"],"column":"source_batch","expected":1,"actual":2,"rule":"integer"},'
                         '{"key":["1","site-east","t"],"column":"source_batch","expected":1,"actual":2,"rule":"string"}'
                         ']}')
            source.flush()
            rules = MODULE.load_rules(source.name)
        self.assertEqual(2, len(rules))

    def test_exact_contract_is_type_sensitive(self):
        key = MODULE.canonical_values(["device-001", "site-east", "t"])
        expected = {key: {"device_id": "device-001", "site_id": "site-east", "window_start": "t", "count": 1}}
        actual = {key: {"device_id": "device-001", "site_id": "site-east", "window_start": "t", "count": 1.0}}
        failures, _, _ = MODULE.compare(expected, actual, set(), 0, {})
        self.assertEqual(["must-equal", "exact-hash-mismatch"], [item["class"] for item in failures])

    def test_missing_column_is_not_explicit_null(self):
        key = MODULE.canonical_values(["device-001", "site-east", "t"])
        expected = {key: {"device_id": "device-001", "site_id": "site-east", "window_start": "t", "source_batch": None}}
        actual = {key: {"device_id": "device-001", "site_id": "site-east", "window_start": "t"}}
        failures, _, _ = MODULE.compare(expected, actual, set(), 0, {})
        self.assertEqual("missing-column", failures[0]["class"])
        self.assertIn("exact-hash-mismatch", [item["class"] for item in failures])

    def test_result_rows_require_every_key_column(self):
        with tempfile.NamedTemporaryFile("w", encoding="utf-8") as source:
            source.write('{"device_id":"device-001","window_start":"t","measurement":1}\n')
            source.flush()
            with self.assertRaisesRegex(ValueError, "missing key columns"):
                MODULE.load_rows(source.name, ["device_id", "site_id", "window_start"])

    def test_boolean_does_not_use_numeric_tolerance(self):
        key = MODULE.canonical_values(["device-001", "site-east", "t"])
        expected = {key: {"device_id": "device-001", "site_id": "site-east", "window_start": "t", "measurement_avg": False}}
        actual = {key: {"device_id": "device-001", "site_id": "site-east", "window_start": "t", "measurement_avg": 0}}
        failures, _, counts = MODULE.compare(expected, actual, {"measurement_avg"}, 1, {})
        self.assertEqual("must-equal", failures[0]["class"])
        self.assertEqual(0, counts["tolerance-equal"])

    def test_exact_comparison_is_recursively_type_sensitive(self):
        self.assertFalse(MODULE.exact_equal({"nested": [1]}, {"nested": [1.0]}))
        self.assertFalse(MODULE.exact_equal({"zero": -0.0}, {"zero": 0.0}))

    def test_expected_difference_document_shape_is_validated(self):
        with tempfile.NamedTemporaryFile("w", encoding="utf-8") as source:
            source.write('[]')
            source.flush()
            with self.assertRaisesRegex(ValueError, "rules array"):
                MODULE.load_rules(source.name)

    def test_cli_rejects_duplicate_json_members_before_comparison(self):
        row = '{"id":1,"batch":{"v":"old"}}'
        changed = '{"id":1,"batch":{"v":"new"}}'
        conflict = ('{"rules":[{"key":[1],"column":"batch","expected":{"v":"old"},'
                    '"actual":null,"actual":{"v":"new"},"rule":"batch update"}]}')
        cases = [
            ('\n{"id":2,"id":1,"batch":{"v":"old"}}', row, '{}', "id", "old:2"),
            (row, r'{"id":1,"batch":{"v":"new","\u0076":"old"}}', '{}', "v", "new:1"),
            (row, changed, conflict, "actual", "rules"),
        ]
        with tempfile.TemporaryDirectory() as directory:
            expected, actual, rules = [pathlib.Path(directory) / name for name in ("old", "new", "rules")]
            argv = ["compare_results.py", str(expected), str(actual), "--keys", "id",
                    "--expected-differences", str(rules)]
            for left, right, exceptions, field, location in cases:
                with self.subTest(field=field):
                    expected.write_text(left, encoding="utf-8")
                    actual.write_text(right, encoding="utf-8")
                    rules.write_text(exceptions, encoding="utf-8")
                    with patch.object(sys, "argv", argv), redirect_stdout(io.StringIO()) as output:
                        self.assertEqual(MODULE.main(), 2, output.getvalue())
                    failure = json.loads(output.getvalue())["failures"][0]
                    self.assertEqual(failure["class"], "invalid-input")
                    self.assertIn(f"{location}: duplicate JSON member {field!r}", failure["error"])

    def test_cli_only_accepts_exact_named_exceptions(self):
        row = {"device_id": "a", "site_id": "b", "window_start": "c"}
        rule = {"key": ["a", "b", "c"], "column": "source_batch", "expected": "old",
                "actual": None, "rule": "missing-source-batch"}
        with tempfile.TemporaryDirectory() as directory:
            expected, actual, rules = [pathlib.Path(directory) / name for name in ("old", "new", "rules")]
            expected.write_text(json.dumps(dict(row, source_batch="old")), encoding="utf-8")
            actual.write_text(json.dumps(dict(row, source_batch=None)), encoding="utf-8")

            def run(entries, status):
                rules.write_text(json.dumps({"rules": entries}), encoding="utf-8")
                argv = ["compare_results.py", str(expected), str(actual), "--expected-differences", str(rules)]
                with patch.object(sys, "argv", argv), redirect_stdout(io.StringIO()) as output:
                    self.assertEqual(MODULE.main(), status, output.getvalue())
                return json.loads(output.getvalue())

            self.assertEqual(run([rule], 0)["summary"]["expected-inconsistent"], 1)
            self.assertEqual(run([], 1)["failures"][0]["class"], "must-equal")
            for field, value in (("key", "abc"), ("key", {"a": 1, "b": 2, "c": 3}),
                                 ("key", None), ("key", []), ("column", ["source_batch"]),
                                 ("column", " "), ("rule", True), ("rule", "  ")):
                with self.subTest(field=field, value=value):
                    report = run([{**rule, field: value}], 2)
                    self.assertEqual(report["failures"][0]["class"], "invalid-input")


if __name__ == "__main__":
    unittest.main()
