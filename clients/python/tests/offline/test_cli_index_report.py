# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.

"""Index health reports use the selected database for all index types."""

from contextlib import closing
import sqlite3
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from matrixone import cli_tools


def test_fulltext_only_table_is_reported_without_primary_or_other_database(monkeypatch, capsys):
    monkeypatch.setattr(cli_tools, 'PROMPT_TOOLKIT_AVAILABLE', False)
    with closing(sqlite3.connect(':memory:')) as database:
        database.executescript(
            "ATTACH DATABASE ':memory:' AS mo_catalog;"
            "CREATE TABLE mo_catalog.mo_tables(rel_id INT, relname TEXT, reldatabase TEXT);"
            "CREATE TABLE mo_catalog.mo_indexes(table_id INT, type TEXT);"
            "INSERT INTO mo_catalog.mo_tables VALUES(1,'ft_only','main'),(2,'primary_only','main'),(3,'other_db','other');"
            "INSERT INTO mo_catalog.mo_indexes VALUES(1,'FULLTEXT'),(1,'FULLTEXT'),(2,'PRIMARY'),(3,'FULLTEXT');"
            "CREATE TABLE ft_only(id INT); INSERT INTO ft_only VALUES(1);"
        )

        def execute(sql, params=()):
            with closing(database.execute(sql, params)) as cursor:
                rows = cursor.fetchall()
            return SimpleNamespace(fetchall=lambda: rows, fetchone=lambda: rows[0] if rows else None)

        details = []

        def indexes(table, schema):
            details.append((table, schema))
            return [dict(index_name='ft_body', algo='fulltext')]

        client = SimpleNamespace(
            _connection_params=dict(database='main'), execute=execute, get_table_indexes_detail=indexes
        )
        cli_tools.MatrixOneCLI(client).onecmd('show_all_indexes')
        output = capsys.readouterr().out
        assert details == [('ft_only', 'main')]
        assert 'ft_only' in output and 'Fulltext index' in output and '1 rows' in output
        assert 'Total: 1 tables with indexes' in output
        assert 'primary_only' not in output and 'other_db' not in output


@pytest.mark.parametrize('algo', [None, 'fulltext', 'ivfflat'])
def test_explicit_database_scopes_index_counts_and_ivf_stats(monkeypatch, capsys, algo):
    monkeypatch.setattr(cli_tools, 'PROMPT_TOOLKIT_AVAILABLE', False)
    with closing(sqlite3.connect(':memory:')) as database:
        database.executescript(
            "ATTACH DATABASE ':memory:' AS mo_catalog;"
            "ATTACH DATABASE ':memory:' AS `sales-q4`;"
            "CREATE TABLE mo_catalog.mo_tables(rel_id INT, relname TEXT, reldatabase TEXT);"
            "CREATE TABLE mo_catalog.mo_indexes(table_id INT, type TEXT);"
            "INSERT INTO mo_catalog.mo_tables VALUES(1,'docs','sales-q4');"
            "INSERT INTO mo_catalog.mo_indexes VALUES(1,'MULTIPLE');"
            "CREATE TABLE main.docs(id INT); INSERT INTO main.docs VALUES(1);"
            "CREATE TABLE `sales-q4`.docs(id INT); INSERT INTO `sales-q4`.docs VALUES(2),(3);"
        )
        client = Mock(_connection_params={'database': 'main'})
        client.execute.side_effect = database.execute
        client.get_table_indexes_detail.return_value = [dict(index_name='ix', algo=algo, columns=['v'])]
        client.verify_table_index_counts.side_effect = lambda target: database.execute(
            f'SELECT COUNT(*) FROM {target}'
        ).fetchone()[0]
        client.vector_ops.get_ivf_stats.return_value = {
            'distribution': {'centroid_id': [1], 'centroid_count': [2]}
        }

        cli_tools.MatrixOneCLI(client).onecmd('show_all_indexes sales-q4')
        output = capsys.readouterr().out
        client.get_table_indexes_detail.assert_called_once_with('docs', 'sales-q4')
        assert '2 rows' in output and '1 rows' not in output
        if algo == 'ivfflat':
            client.vector_ops.get_ivf_stats.assert_called_once_with('docs', 'v', database='sales-q4')
            assert '2 vectors' in output
