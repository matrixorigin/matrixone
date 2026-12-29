# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.
"""Read index details through the SDK against a synthetic in-memory catalog."""

from sqlalchemy import create_engine

from matrixone import Client


def test_index_details_preserve_column_boundaries_and_order():
    client = Client()
    client._engine = create_engine('sqlite://')
    try:
        with client._engine.begin() as conn:
            conn.connection.create_function('DATABASE', 0, lambda: 'test')
            conn.connection.create_function('CURRENT_ACCOUNT_ID', 0, lambda: 1)
            conn.exec_driver_sql("ATTACH DATABASE ':memory:' AS mo_catalog")
            conn.exec_driver_sql("CREATE TABLE mo_catalog.mo_tables (rel_id, relname, reldatabase, account_id)")
            conn.exec_driver_sql("INSERT INTO mo_catalog.mo_tables VALUES (1, 'ixnames', 'test', 1)")
            conn.exec_driver_sql("""
                CREATE TABLE mo_catalog.mo_indexes (
                    table_id, id, name, type, algo, algo_table_type, index_table_name,
                    column_name, ordinal_position, algo_params
                )
            """)
            conn.exec_driver_sql("""
                INSERT INTO mo_catalog.mo_indexes VALUES
                    (1, 1, 'single_col', 'UNIQUE', '', '', 'single', 'y, x', 1, ''),
                    (1, 2, 'pair_cols', 'UNIQUE', '', '', 'pair', 'x', 2, ''),
                    (1, 2, 'pair_cols', 'UNIQUE', '', '', 'pair', 'y', 1, ''),
                    (1, 3, 'vec', 'MULTIPLE', 'ivfflat', 'entries', 've', 'v', 1, 'p'),
                    (1, 4, 'vec', 'MULTIPLE', 'ivfflat', 'metadata', 'vm', 'v', 1, 'p')
            """)

        details = client.get_table_indexes_detail('ixnames')
        assert [(i['index_name'], i['columns']) for i in details] == [
            ('pair_cols', ['y', 'x']),
            ('single_col', ['y, x']),
            ('vec', ['v']),
            ('vec', ['v']),
        ]
        assert [(i['algo_table_type'], i['physical_table_name']) for i in details[2:]] == [
            ('metadata', 'vm'),
            ('entries', 've'),
        ]
        assert [(i['index_type'], i['algo'], i['algo_params']) for i in details] == [
            ('UNIQUE', None, None),
            ('UNIQUE', None, None),
            ('MULTIPLE', 'ivfflat', 'p'),
            ('MULTIPLE', 'ivfflat', 'p'),
        ]
        assert client.get_table_indexes_detail('missing') == []
    finally:
        client.disconnect()
