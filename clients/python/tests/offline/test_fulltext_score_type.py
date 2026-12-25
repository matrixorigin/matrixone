# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.

"""MATCH projections retain numeric scores through SQLAlchemy result processing."""

import pytest
from sqlalchemy import Column, Float, Integer, MetaData, Table, create_engine, desc, event, select
from sqlalchemy.dialects import mysql

from matrixone.sqlalchemy_ext.fulltext_search import FulltextFilter, FulltextSearchMode, boolean_match, natural_match


@pytest.fixture
def score_connection():
    engine = create_engine('sqlite:///:memory:')
    docs = Table('docs', MetaData(), Column('id', Integer, primary_key=True), Column('search_score', Float))
    docs.metadata.create_all(engine)
    with engine.begin() as connection:
        connection.execute(
            docs.insert(),
            [{'id': i, 'search_score': score} for i, score in enumerate([0.0, 0.09061906, 0.75, -0.25, None])],
        )
    try:
        with engine.connect() as connection:
            yield connection, docs
    finally:
        engine.dispose()


@pytest.fixture(params=['boolean', 'natural', 'expansion'])
def scored_docs(request, score_connection):
    connection, docs = score_connection
    mode = request.param
    if mode == 'boolean':
        match = boolean_match('content').must('needle')
    elif mode == 'natural':
        match = natural_match('content', query='needle')
    else:
        match = FulltextFilter(['content'], FulltextSearchMode.QUERY_EXPANSION).must('needle')

    @event.listens_for(connection, 'before_cursor_execute', retval=True)
    def substitute_scores(conn, cursor, sql, parameters, context, executemany):
        return sql.replace(match.compile(), 'search_score'), parameters

    return connection, docs, match


@pytest.mark.parametrize('predicate', ['none', 'match', 'threshold'])
def test_fulltext_projection_preserves_scores(scored_docs, predicate):
    connection, docs, match = scored_docs
    statement = select(docs.c.id, match).select_from(docs).order_by(docs.c.id)
    expected = [(0, 0.0), (1, 0.09061906), (2, 0.75), (3, -0.25), (4, None)]
    if predicate == 'match':
        statement = statement.where(match)
        expected = expected[1:4]
    elif predicate == 'threshold':
        statement = statement.where(match > 0.5)
        expected = [expected[2]]

    # Confirm production SQL still uses MATCH, including bare predicate use.
    sql = str(statement.compile(dialect=mysql.dialect()))
    assert match.compile() in sql
    if predicate == 'match':
        assert 'WHERE ' + match.compile() in sql
        assert '= 1' not in sql

    rows = connection.execute(statement).all()
    assert rows == expected
    assert all(type(row[1]) is float for row in rows if row[1] is not None)


def test_labeled_fulltext_score_orders_pages_and_preserves_mapping(scored_docs):
    connection, docs, match = scored_docs
    connection.execute(docs.insert(), {'id': 5, 'search_score': 0.75})
    score = match.label('relevance')
    statement = select(docs.c.id, score).order_by(desc('relevance'), docs.c.id)
    sql = str(statement.compile(dialect=mysql.dialect()))
    assert ' AS relevance' in sql
    assert 'ORDER BY relevance DESC, docs.id' in sql
    assert sql.count(match.compile()) == 1

    first = connection.execute(statement.limit(2)).mappings().all()
    second = connection.execute(statement.limit(2).offset(2)).mappings().all()

    assert [dict(row) for row in first] == [{'id': 2, 'relevance': 0.75}, {'id': 5, 'relevance': 0.75}]
    assert [dict(row) for row in second] == [{'id': 1, 'relevance': 0.09061906}, {'id': 0, 'relevance': 0.0}]
    assert all(type(row['relevance']) is float for row in first + second)
