# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.
"""Read index details through the SDK against a synthetic in-memory catalog."""

from sqlalchemy import create_engine

from matrixone import Client


def _catalog_client(lower_case_table_names=0):
    client = Client()
    client._engine = create_engine('sqlite://')
    with client._engine.begin() as conn:
        conn.connection.create_function('DATABASE', 0, lambda: 'test')
        conn.connection.create_function('CURRENT_ACCOUNT_ID', 0, lambda: 1)
        conn.exec_driver_sql("ATTACH DATABASE ':memory:' AS mo_catalog")
        conn.exec_driver_sql("CREATE TABLE mo_catalog.mo_tables (rel_id, relname, reldatabase, account_id)")
        conn.exec_driver_sql("""
            CREATE TABLE mo_catalog.mo_indexes (
                table_id, id, name, type, algo, algo_table_type, index_table_name,
                column_name, ordinal_position, algo_params
            )
        """)

    # SQLite has no session variables; bind the variable as a scalar for the fixture.
    execute = client.execute
    client.execute = lambda sql, params=None: execute(
        sql.replace('@@lower_case_table_names', str(lower_case_table_names)), params
    )
    return client


def test_index_details_preserve_column_boundaries_and_order():
    client = _catalog_client()
    try:
        with client._engine.begin() as conn:
            conn.exec_driver_sql("INSERT INTO mo_catalog.mo_tables VALUES (1, 'ixnames', 'test', 1)")
            conn.exec_driver_sql("""
                INSERT INTO mo_catalog.mo_indexes VALUES
                    (1, 1, 'single_col', 'UNIQUE', '', '', 'single', 'y, x', 1, ''),
                    (1, 2, 'pair_cols', 'UNIQUE', '', '', 'pair', 'x', 2, ''),
                    (1, 2, 'pair_cols', 'UNIQUE', '', '', 'pair', 'y', 1, ''),
                    (1, 3, 'vec', 'MULTIPLE', 'ivfflat', 'entries', 've', 'v', 1, 'p'),
                    (1, 3, 'vec', 'MULTIPLE', 'ivfflat', 'metadata', 'vm', 'v', 1, 'p')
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


def test_index_details_follow_table_name_case_mode():
    for mode in (0, 1, 2):
        client = _catalog_client(mode)
        try:
            with client._engine.begin() as conn:
                conn.exec_driver_sql("INSERT INTO mo_catalog.mo_tables VALUES (2, 'stockitems', 'test', 1)")
                conn.exec_driver_sql("""
                    INSERT INTO mo_catalog.mo_indexes VALUES
                        (2, 5, 'byqty', 'UNIQUE', '', '', 'byqty_table', 'qty', 1, '')
                """)

            assert [i['index_name'] for i in client.get_table_indexes_detail('stockitems')] == ['byqty']
            assert [i['index_name'] for i in client.get_table_indexes_detail('stockitems', 'test')] == ['byqty']
            for mixed_case in (
                client.get_table_indexes_detail('StockItems'),
                client.get_table_indexes_detail('StockItems', 'TEST'),
            ):
                assert [i['index_name'] for i in mixed_case] == (['byqty'] if mode else [])
        finally:
            client.disconnect()
