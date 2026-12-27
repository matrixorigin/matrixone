# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.
"""Simplified table DDL preserves the declared order of a composite key."""

import pytest
from sqlalchemy import MetaData, Table, create_engine, inspect
from sqlalchemy.orm import Session as ORMSession, registry
from sqlalchemy.dialects import mysql
from sqlalchemy.schema import CreateTable

from matrixone import Client
from matrixone.client import Session
from matrixone.sqlalchemy_ext.table_builder import simplified_table


@pytest.fixture
def client():
    engine = create_engine('sqlite://')
    sdk = Client()
    sdk._engine = engine
    try:
        yield sdk
    finally:
        engine.dispose()


@pytest.mark.parametrize('entry_point', ['client', 'session'])
def test_composite_identity_uses_requested_order(client, entry_point):
    engine = client.get_sqlalchemy_engine()
    columns = {'event': 'varchar(20)', 'body': 'varchar(80)', 'tenant': 'varchar(20)'}
    if entry_point == 'client':
        client.create_table('events', columns, primary_key=['tenant', 'event'])
    else:
        with Session(bind=engine, client=client) as session:
            session.create_table('events', columns, primary_key=('tenant', 'event'))
            session.commit()

    table = Table('events', MetaData(), autoload_with=engine)
    assert list(table.c.keys()) == list(columns)
    with engine.begin() as conn:
        conn.execute(
            table.insert(),
            [
                {'tenant': 'west', 'event': 'east', 'body': 'expected'},
                {'tenant': 'east', 'event': 'west', 'body': 'other'},
            ],
        )

    class Event:
        pass

    mapper = registry()
    try:
        mapper.map_imperatively(Event, table)
        with ORMSession(engine) as session:
            assert session.get(Event, ('west', 'east')).body == 'expected'
    finally:
        mapper.dispose()


def test_explicit_key_order_keeps_additional_inline_keys(client):
    client.create_table(
        'items',
        {'item': 'int primary key', 'revision': 'int primary key', 'tenant': 'int'},
        primary_key=['tenant', 'item'],
    )
    assert inspect(client.get_sqlalchemy_engine()).get_pk_constraint('items')['constrained_columns'] == [
        'tenant', 'item', 'revision',
    ]


def test_mysql_ddl_uses_requested_order():
    table = simplified_table('events', {'event': 'int', 'tenant': 'int'}, primary_key=['tenant', 'event'])
    ddl = str(CreateTable(table).compile(dialect=mysql.dialect()))
    assert 'PRIMARY KEY (tenant, event)' in ddl


def test_explicit_single_key_precedes_inline_key():
    table = simplified_table('items', {'item': 'int primary key', 'tenant': 'int'}, primary_key='tenant')
    assert list(table.primary_key.columns.keys()) == ['tenant', 'item']


def test_inline_only_keeps_column_order():
    table = simplified_table('items', {'item': 'int primary key', 'tenant': 'int primary key'})
    assert list(table.primary_key.columns.keys()) == ['item', 'tenant']


def test_indexed_table_preserves_primary_key_order_and_validates_before_registration():
    from matrixone.sqlalchemy_ext.table_builder import indexed_table

    metadata = MetaData()
    columns = {'event': 'int', 'tenant': 'int', 'embedding': 'vecf32(3)'}
    indexes = [{'name': 'idx', 'column': 'embedding', 'type': 'ivfflat'}]
    with pytest.raises(ValueError, match='repeat'):
        indexed_table('events', columns, indexes, primary_key=['event', 'event'], metadata=metadata)
    assert not metadata.tables
    table, _ = indexed_table('events', columns, indexes, primary_key=['tenant', 'event'], metadata=metadata)
    assert list(table.primary_key.columns.keys()) == ['tenant', 'event']
    assert list(table.columns.keys()) == list(columns)
