# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.

"""Table statistics must label and scan only the requested sources."""

import re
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
        base = "('demo.orders'," in sql or "('demo.tombstone'," in sql
        rows = 100 if base else 7
        if '?orders_tombstone' in sql:
            rows = 9
        values = dict(col_name='id', is_hidden=False, obj_loc='loc', create_ts=0, delete_ts=0)
        values.update(null_cnt=0, origin_size=0, compress_size=0, object_name=f'part-{rows}', rows_cnt=rows)
        return SimpleNamespace(fetchall=lambda: [SimpleNamespace(_mapping=values)])

    client = SimpleNamespace(
        execute=execute,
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


@pytest.fixture
def multi_column_stats(monkeypatch, capsys):
    monkeypatch.setattr(cli_tools, 'PROMPT_TOOLKIT_AVAILABLE', False)
    # Reuse an object name across sources; aggregation must remain local.
    sources = {
        'demo.orders': [('part-shared', 4, 100, 50, (1, 2)), ('part-other', 6, 200, 100, (0, 3))],
        'demo.orders.#': [('part-shared', 3, 80, 40, (0, 2))],
        'demo.ix_physical': [('part-shared', 7, 90, 45, (1, 4))],
        'demo.ix_physical.#': [('part-shared', 2, 30, 15, (0, 2))],
    }
    sources['demo.orders.?ix'] = sources['demo.ix_physical']

    def show(flags, single_column, *, omit=False):
        def execute(sql, params=()):
            if 'SELECT rel_id' in sql:
                return SimpleNamespace(fetchone=lambda: (1,))
            scans = re.findall(r"metadata_scan\('([^']+)', '([^']+)'\)", sql)
            ref, column = scans[0]
            wildcard = column == '*'
            rows = []
            for name, count, original, compressed, nulls in sources[ref]:
                for col, null_count in zip(('first', 'second'), nulls[:1] if single_column else nulls):
                    if not wildcard and ((ref, col) not in scans or (omit and col == 'second')):
                        continue
                    rows.append(
                        SimpleNamespace(
                            _mapping=dict(
                                col_name=col,
                                object_name=name,
                                is_hidden=False,
                                obj_loc='loc',
                                create_ts=0,
                                delete_ts=0,
                                rows_cnt=count,
                                null_cnt=0 if wildcard else null_count,
                                origin_size=original if wildcard else 17,
                                compress_size=compressed if wildcard else 9,
                            )
                        )
                    )
            return SimpleNamespace(fetchall=lambda: rows)

        client = SimpleNamespace(
            execute=execute,
            get_table_indexes_detail=lambda *_: [
                dict(index_name='ix', physical_table_name='ix_physical', algo_table_type='')
            ],
        )
        client.metadata = MetadataManager(client)
        cli_tools.MatrixOneCLI(client).onecmd(f'show_table_stats orders demo {flags}')
        return re.sub(r'\x1b\[[0-9;]*m', '', capsys.readouterr().out)

    return show


@pytest.mark.parametrize('single_column', [False, True])
def test_hierarchical_stats_sum_column_nulls_once_per_object(multi_column_stats, single_column):
    output = multi_column_stats('-a -d', single_column)
    expected = [1, 0, 1, 0] if single_column else [6, 2, 5, 2]
    groups = [
        (2, 10, expected[0], 300, 150),
        (1, 3, expected[1], 80, 40),
        (1, 7, expected[2], 90, 45),
        (1, 2, expected[3], 30, 15),
    ]
    summary = [line.strip() for line in output.splitlines() if 'Objects: ' in line and ' | Rows:' in line]
    assert summary == [
        f'Objects: {count} | Rows: {rows} | Null: {nulls} | Original: {original} B | Compressed: {compressed} B'
        for count, rows, nulls, original, compressed in groups
    ]
    detail = [
        [part.strip() for part in line.split('|')] for line in output.splitlines() if line.strip().startswith('part-')
    ]
    assert detail == [
        ['part-shared', '4', str(1 if single_column else 3), '100 B', '50 B'],
        ['part-other', '6', str(0 if single_column else 3), '200 B', '100 B'],
        ['part-shared', '3', str(expected[1]), '80 B', '40 B'],
        ['part-shared', '7', str(expected[2]), '90 B', '45 B'],
        ['part-shared', '2', str(expected[3]), '30 B', '15 B'],
    ]


@pytest.mark.parametrize('flags', ['-a', '-i ix -t'])
@pytest.mark.parametrize('single_column', [False, True])
def test_brief_stats_physical_index_null_totals_match_main_api(multi_column_stats, flags, single_column):
    output = multi_column_stats(flags, single_column)
    lines = [[part.strip() for part in line.split('|')] for line in output.splitlines() if '|' in line]
    actual = [line for line in lines if line[0] in ('orders', '└─ tombstone', '└─ index: ix')]
    expected = [1, 0, 1, 0] if single_column else [6, 2, 5, 2]
    assert actual == [
        ['orders', '2', '10', str(expected[0]), '300 B', '150 B'],
        ['└─ tombstone', '1', '3', str(expected[1]), '80 B', '40 B'],
        ['└─ index: ix', '1', '7', str(expected[2]), '90 B', '45 B'],
        ['└─ tombstone', '1', '2', str(expected[3]), '30 B', '15 B'],
    ]


def test_incomplete_column_scan_does_not_publish_partial_statistics(multi_column_stats):
    output = multi_column_stats('-a', False, omit=True)
    assert 'Missing object column' in output
    assert '└─ index:' not in output
    assert not any(line.startswith('orders ') for line in output.splitlines())


@pytest.mark.parametrize('columns', [('*',), ('id', '*')])
@pytest.mark.parametrize('flags', ['-d', '-a', '-a -d'])
def test_literal_star_preserves_object_totals_without_inventing_nulls(monkeypatch, capsys, columns, flags):
    monkeypatch.setattr(cli_tools, 'PROMPT_TOOLKIT_AVAILABLE', False)
    scans = []

    def execute(sql, params=()):
        if 'SELECT rel_id' in sql:
            return SimpleNamespace(fetchone=lambda: (1,))
        scans.append(sql)
        rows = [
            SimpleNamespace(
                _mapping=dict(
                    object_name='part',
                    col_name=col,
                    rows_cnt=5,
                    null_cnt=0,
                    origin_size=100,
                    compress_size=60,
                    create_ts=0,
                )
            )
            for col in columns
        ]
        return SimpleNamespace(fetchall=lambda: [] if '.#' in sql else rows)

    client = SimpleNamespace(execute=execute, get_table_indexes_detail=lambda *_: [])
    client.metadata = MetadataManager(client)
    cli_tools.MatrixOneCLI(client).onecmd(f'show_table_stats orders demo {flags}')
    output = capsys.readouterr().out
    assert "treats '*' as a wildcard" in output
    assert 'Metadata changed' not in output
    line = next(line for line in output.splitlines() if '100 B' in line and 'Objects:' not in line)
    assert [field.strip() for field in line.split('|')][-4:] == ['5', 'N/A', '100 B', '60 B']
    assert len([sql for sql in scans if '.#' not in sql]) == 1


def test_plain_summary_only_reads_object_inventory(show_stats):
    output, queries = show_stats('orders demo')
    assert len(queries) == 1
    assert "metadata_scan('demo.orders', '*')" in queries[0]
    assert 'N/A' in output and '--null-counts' in output


def test_explicit_null_counts_distinguish_zero_from_unknown(show_stats):
    output, queries = show_stats('orders demo --null-counts')
    assert len(queries) == 2
    line = next(line for line in output.splitlines() if line.startswith('orders '))
    assert [field.strip() for field in line.split('|')][1:4] == ['1', '100', '0']
