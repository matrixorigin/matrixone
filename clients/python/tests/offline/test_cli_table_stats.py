# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.

"""Table statistics must label and scan only the requested sources."""

from types import SimpleNamespace

import pytest

from matrixone import cli_tools
from matrixone.metadata import MetadataManager


@pytest.fixture
def show_stats(monkeypatch, capsys):
    monkeypatch.setattr(cli_tools, 'PROMPT_TOOLKIT_AVAILABLE', False)
    queries = []
    indexes = []

    def execute(sql, params=()):
        queries.append(sql)
        if 'SELECT DISTINCT mo_indexes.name' in sql:
            return SimpleNamespace(fetchall=lambda: [('Ix',), ('other',)])
        base = "('demo.orders'," in sql or "('demo.tombstone'," in sql
        rows = 100 if base else 7
        if '?orders_tombstone' in sql:
            rows = 9
        values = dict(col_name='id', is_hidden=False, obj_loc='loc', create_ts=0, delete_ts=0)
        values.update(null_cnt=0, origin_size=0, compress_size=0, object_name=f'part-{rows}', rows_cnt=rows)
        return SimpleNamespace(fetchall=lambda: [SimpleNamespace(_mapping=values)])

    client = SimpleNamespace(
        execute=execute,
        get_secondary_index_tables=lambda *_: [i['physical_table_name'] for i in indexes],
        get_table_indexes_detail=lambda *_: indexes,
    )
    client.metadata = MetadataManager(client)
    cli = cli_tools.MatrixOneCLI(client)

    def show(args, catalog=(('tombstone', 'idx', ''),)):
        for name, physical, kind in catalog:
            indexes.append(dict(index_name=name, physical_table_name=physical, algo_table_type=kind))
        cli.onecmd(f'show_table_stats {args}')
        return capsys.readouterr().out.replace(cli_tools.Colors.RESET, ''), queries

    return show


@pytest.mark.parametrize(
    'args, expected, tombstones',
    [
        ('tombstone demo', 'tombstone', False),
        ('tombstone demo -d', 'Table: tombstone', False),
        ('orders demo -i tombstone', 'index: tombstone', False),
        ('orders demo -i tombstone -d', 'Index: tombstone', False),
        ('orders demo -t', '└─ tombstone', True),
        ('orders demo -t -d', 'Tombstone (', True),
    ],
)
def test_show_table_stats_labels_tombstones_only_when_requested(args, expected, tombstones, show_stats):
    output, _ = show_stats(args)
    assert expected in output
    assert output.count('| 100 ') == 1
    assert output.count('| 7 ') == (0 if args.startswith('tombstone ') else 1)
    assert ('Tombstone (' in output or '└─ tombstone' in output) == tombstones


def test_detailed_stats_keep_distinct_index_names(show_stats):
    output, _ = show_stats('orders demo -i tombstone,orders_tombstone -d')
    assert output.count('Index: tombstone (') == 1
    assert output.count('Index: orders_tombstone (') == 1
    assert output.index('Index: tombstone (') < output.index('part-7') < output.index('Index: orders_tombstone (')
    assert output.index('Index: orders_tombstone (') < output.index('part-9')


@pytest.mark.parametrize(
    'flags, show_other', [('-i Ix', False), ('-i Ix -t', False), ('-i Ix,other', True), ('-a', True)]
)
def test_brief_stats_only_scan_selected_physical_indexes(flags, show_other, show_stats):
    catalog = [('Ix', 'ix_meta', 'metadata'), ('Ix', 'ix_entries', 'entries'), ('other', 'other_idx', '')]
    output, queries = show_stats(f'orders demo {flags}', catalog)
    assert 'index: Ix (metadata)' in output
    assert 'index: Ix (entries)' in output
    assert ('index: other' in output) == show_other
    assert any('demo.ix_meta' in sql for sql in queries)
    assert any('demo.ix_entries' in sql for sql in queries)
    assert any('demo.other_idx' in sql for sql in queries) == show_other
