"""Catalog text must not interpret identifiers as index definitions."""

import pytest
from matrixone.search_vector_index import PineconeCompatibleIndex


def test_quoted_index_text_is_not_an_index():
    handle = PineconeCompatibleIndex(None, 't', 'v')
    sql = """CREATE TABLE `t` (
        `id` INT PRIMARY KEY,
        `v` VECF32(2),
        `KEY fake USING ivfflat (v) op_type 'vector_cosine_ops'` INT,
        `other` VARCHAR(100) DEFAULT 'KEY fake USING hnsw (v)',
        `misleading, v vecf32(99)` INT
    )"""
    assert handle._parse_index_info(sql) == dict(algorithm=None, metric='l2', dimensions=2, parameters={})
    sql = sql.rsplit(')', 1)[0] + ", KEY `real` USING ivfflat (`v`) LISTS 1 op_type 'vector_l2_ops')"
    info = handle._parse_index_info(sql)
    assert (info['algorithm'], info['metric'], info['dimensions']) == ('ivfflat', 'l2', 2)


def test_distinct_vector_columns_have_distinct_algorithms():
    sql = """CREATE TABLE `t` (`a` vecf32(2), `b` vecf32(3),
      KEY `ivf` USING ivfflat (`a`) LISTS 1 op_type 'vector_cosine_ops',
      KEY `hnsw` USING hnsw (`b`) m = 16 op_type 'vector_l2_ops')"""
    a = PineconeCompatibleIndex(None, 't', 'a')._parse_index_info(sql)
    b = PineconeCompatibleIndex(None, 't', 'b')._parse_index_info(sql)
    assert (a['algorithm'], a['metric'], a['dimensions']) == ('ivfflat', 'cosine', 2)
    assert (b['algorithm'], b['metric'], b['dimensions']) == ('hnsw', 'l2', 3)


def test_upsert_eligibility_is_column_specific_and_independent_of_search_metric():
    handle = PineconeCompatibleIndex(None, 't', 'a')
    sql = """CREATE TABLE t (a vecf32(2), b vecf32(2),
        KEY `h` USING hnsw (`a`) op_type 'vector_l2_ops',
        KEY `i` USING ivfflat (`b`) op_type 'vector_cosine_ops')"""
    assert handle._parse_index_info(sql, for_upsert=True)['algorithm'] == 'hnsw'
    mixed = sql.replace('(`b`)', '(`a`)')
    assert handle._parse_index_info(mixed, for_upsert=True)['algorithm'] == 'ivfflat'
    with pytest.raises(ValueError, match='different metrics'):
        handle._parse_index_info(mixed)


def test_search_indexes_share_quoted_column_grammar():
    from matrixone.sqlalchemy_ext.dialect import MatrixOneDialect

    parser = MatrixOneDialect()._tabledef_parser
    key = "KEY `vi` USING ivfflat (`v),``x`) lists = 2 op_type 'vector_cosine_ops'"
    sql = f"CREATE TABLE `t` (`v),``x` vecf32(2), {key})"
    _, vector = parser._parse_constraints('  ' + key + ',')
    assert [col[0] for col in vector['columns']] == ['v),`x']
    info = PineconeCompatibleIndex(None, 't', 'v),`x')._parse_index_info(sql)
    assert (info['metric'], info['dimensions']) == ('cosine', 2)
    _, text = parser._parse_constraints(' FULLTEXT `ft`(`a)b`, `c,d`) WITH PARSER ngram')
    assert [col[0] for col in text['columns']] == ['a)b', 'c,d']
    assert text['parser'] == 'ngram'
