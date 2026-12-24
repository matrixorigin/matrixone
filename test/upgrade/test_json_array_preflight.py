# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0 (the "License").
# You may obtain a copy at https://www.apache.org/licenses/LICENSE-2.0
"""Run with python3 -m unittest discover -s test/upgrade."""

import io
import unittest
from contextlib import redirect_stderr
from unittest.mock import MagicMock

import pymysql

from json_array_preflight import IncompleteInventory, inventory


class InventoryTest(unittest.TestCase):
    def setUp(self):
        self.conn = MagicMock()
        self.cur = self.conn.cursor.return_value.__enter__.return_value
        self.cur.fetchall.return_value = [("a", "x"), ("z", "t`1")]

    def test_bad_table_does_not_hide_later_candidate(self):
        self.cur.execute.side_effect = [None, pymysql.OperationalError(1105, "bad DDL"), None]
        ddl = "CREATE TABLE t (id INT CHECK (id > 0))"
        self.cur.fetchone.return_value = ("table", ddl)
        errors = io.StringIO()
        with redirect_stderr(errors):
            rows = inventory(self.conn, None)
            self.assertEqual(next(rows), {"schema": "z", "table": "t`1", "ddl": ddl})
            with self.assertRaisesRegex(IncompleteInventory, "1 of 2"):
                next(rows)
        self.cur.execute.assert_called_with("SHOW CREATE TABLE `z`.`t``1`")
        self.assertIn("`a`.`x`", errors.getvalue())
        self.assertIn("1105", errors.getvalue())

    def test_missing_ddl_is_incomplete(self):
        self.cur.fetchone.side_effect = [None, ("table", "CREATE TABLE t (id INT)")]
        with redirect_stderr(io.StringIO()), self.assertRaisesRegex(IncompleteInventory, "1 of 2"):
            list(inventory(self.conn, None))
        self.assertEqual(self.cur.fetchone.call_count, 2)

    def test_connection_loss_stops_scan(self):
        self.cur.execute.side_effect = [None, pymysql.OperationalError(2013, "lost connection")]
        with self.assertRaises(pymysql.OperationalError):
            list(inventory(self.conn, None))
        self.assertEqual(self.cur.execute.call_count, 2)

    def test_empty_scope_is_incomplete(self):
        self.cur.fetchall.return_value = []
        with self.assertRaises(IncompleteInventory):
            list(inventory(self.conn, "missing"))


if __name__ == "__main__":
    unittest.main()
