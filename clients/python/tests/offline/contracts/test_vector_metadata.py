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
    assert handle._parse_index_info(sql) == dict(
        algorithm=None, metric='l2', dimensions=2, precision='f32', parameters={}
    )
    sql = sql.rsplit(')', 1)[0] + ", KEY `real` USING ivfflat (`v`) LISTS 1 op_type 'vector_l2_ops')"
    info = handle._parse_index_info(sql)
    assert (info['algorithm'], info['metric'], info['dimensions']) == ('ivfflat', 'l2', 2)


@pytest.mark.parametrize('declaration', ['vecf32', 'vecf16(0)', 'vecf32(2,3)', 'vecf64(abc)', 'vecfuture(2)', 'INT'])
def test_unresolved_vector_dimension_is_not_silently_ignored(declaration):
    handle = PineconeCompatibleIndex(None, 't', 'v')
    with pytest.raises(ValueError, match="dimension"):
        handle._parse_index_info(f"CREATE TABLE t (v {declaration}, other vecf32(2))")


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


@pytest.mark.parametrize('operator', ['vector_l1_ops', 'vector_l2sq_ops'])
def test_upsert_does_not_require_a_search_scorer(operator):
    handle = PineconeCompatibleIndex(None, 't', 'v')
    sql = f"""CREATE TABLE t (v vecf32(4),
        KEY h USING hnsw (v) op_type 'vector_l2_ops',
        KEY i USING ivfflat (v) op_type '{operator}')"""
    assert handle._parse_index_info(sql, for_upsert=True)['algorithm'] == 'ivfflat'
    with pytest.raises(ValueError, match='Unsupported vector index operator'):
        handle._parse_index_info(sql)


def test_vector_options_preserve_quoted_data_and_reject_unknown_options():
    from matrixone.sqlalchemy_ext.dialect import MatrixOneDialect

    parser = MatrixOneDialect()._tabledef_parser
    key = "  KEY `vi` USING ivfflat (`v`) lists = 2 quantization 'int8' INCLUDE (`x,y`, `z``x`)"
    comment = " COMMENT 'original lists = 8, op_type ''vector_ip_ops'''"
    _, spec = parser._parse_constraints(key + comment)
    assert spec['vector'] == dict(
        index_type='ivfflat',
        lists=2,
        quantization='int8',
        include=('x,y', 'z`x'),
        comment="original lists = 8, op_type 'vector_ip_ops'",
    )
    info = PineconeCompatibleIndex(None, 't', 'v')._parse_index_info(f'CREATE TABLE t (v vecf32(4), {key}{comment})')
    assert info['metric'] == 'l2' and info['parameters']['lists'] == 2
    with pytest.raises(ValueError, match='Unsupported'):
        parser._parse_constraints(key + ' unknown_option = 9')
    with pytest.raises(ValueError, match='Unexpected'):
        parser._parse_constraints(key + ' lists = 9')


@pytest.mark.parametrize(
    'algorithm,options,expected',
    [
        ('hnsw', 'max_index_capacity = 1000000', {'max_index_capacity': 1000000}),
        (
            'ivfflat',
            'lists = 2 kmeans_train_percent = 5 kmeans_max_iteration = 20',
            {'lists': 2, 'kmeans_train_percent': 5, 'kmeans_max_iteration': 20},
        ),
        (
            'ivfflat',
            'async auto_update = true day = 1 hour = 0',
            {'async': True, 'auto_update': True, 'day': 1, 'hour': 0},
        ),
    ],
)
def test_released_vector_tuning_options(algorithm, options, expected):
    from matrixone.sqlalchemy_ext.dialect import MatrixOneDialect

    key = f"  KEY `vi` USING {algorithm} (`v`) op_type 'vector_l2_ops' {options}"
    _, spec = MatrixOneDialect()._tabledef_parser._parse_constraints(key)
    assert spec['vector'] == dict(expected, index_type=algorithm, op_type='vector_l2_ops')
    handle = PineconeCompatibleIndex(None, 't', 'v')
    info = handle._parse_index_info(f'CREATE TABLE t (v vecf32(4), {key})')
    assert info['metric'] == 'l2'
    assert info['parameters'] == dict(expected, op_type='vector_l2_ops')


def test_search_ignores_unrelated_options_but_never_guesses_the_metric():
    from matrixone.sqlalchemy_ext.dialect import MatrixOneDialect

    key = """  KEY `vi` USING ivfflat (`v`) future = (op_type 'vector_ip_ops')
        note 'op_type ''vector_l2_ops''' op_type 'vector_cosine_ops'"""
    key = ' '.join(key.split())
    handle = PineconeCompatibleIndex(None, 't', 'v')
    ddl = f'CREATE TABLE t (v vecf32(4), {key})'
    assert handle._parse_index_info(ddl)['metric'] == 'cosine'
    with pytest.raises(ValueError, match='Unsupported'):
        MatrixOneDialect()._tabledef_parser._parse_constraints(key)
    with pytest.raises(ValueError, match='operator'):
        handle._parse_index_info(ddl.replace("'vector_cosine_ops'", 'unrecognized'))


def test_fulltext_options_are_distinct_from_comment_text():
    import sqlalchemy as sa
    from matrixone.sqlalchemy_ext.dialect import MatrixOneDialect

    dialect = MatrixOneDialect()
    parse = dialect._tabledef_parser._parse_constraints
    key = ' FULLTEXT `ft`(`body`)'
    _, spec = parse(key + " COMMENT 'WITH PARSER ngram ASYNC'")
    assert spec['parser'] is None
    assert spec['fulltext'] == {'comment': 'WITH PARSER ngram ASYNC'}
    _, spec = parse(key + " INCLUDE (`c,d`, `a``b`) WITH PARSER ngram ASYNC INVISIBLE COMMENT 'it''s ok',")
    assert spec['parser'] == 'ngram'
    assert spec['fulltext'] == {'include': ('c,d', 'a`b'), 'async': True, 'invisible': True, 'comment': "it's ok"}
    table = sa.Table('t', sa.MetaData(), sa.Column('body', sa.Text))
    idx = sa.Index('ft', table.c.body, matrixone_prefix='FULLTEXT', matrixone_fulltext=spec['fulltext'])
    ddl = str(sa.schema.CreateIndex(idx).compile(dialect=dialect))
    assert ddl.endswith(" INCLUDE (`c,d`, `a``b`) ASYNC INVISIBLE COMMENT 'it''s ok'")
    for invalid in (" COMMENT 'unfinished", " WITH PARSER x WITH PARSER y", " UNKNOWN 1"):
        with pytest.raises(ValueError, match='FULLTEXT'):
            parse(key + invalid)


@pytest.mark.parametrize(
    'version, escapes, expected',
    [
        ('4.2.9', True, r'`path`\\new\nend'),
        ('4.2.9-hotfix-20261219', False, r'`path`\\new\nend'),
        ('4.2.10', True, '``path``\\new\nend'),
        # InitServerVersion uses this banner when the build version is empty.
        ('1.3.0', True, '``path``\\new\nend'),
        ('1.3.0', False, r'``path``\\new\nend'),
        ('4.2', True, '``path``\\new\nend'),
        ('', True, '``path``\\new\nend'),
        ('', False, r'``path``\\new\nend'),
    ],
)
def test_index_comment_respects_server_format_and_sql_mode(version, escapes, expected):
    from matrixone.sqlalchemy_ext.dialect import MatrixOneDialect, _decode_index_comment

    raw = r'``path``\\new\nend'
    parse = MatrixOneDialect()._tabledef_parser._parse_constraints
    for kind, key in [('fulltext', 'FULLTEXT `ft`(`body`)'), ('vector', 'KEY `vi` USING ivfflat (`v`)')]:
        _, spec = parse(f" {key} COMMENT '{raw}'")
        assert spec[kind]['comment'] == raw
        assert _decode_index_comment(raw, '8.0.30-MatrixOne-v' + version, escapes) == expected


@pytest.mark.parametrize('newline', ['\n', '\r\n'])
def test_search_key_lines_keep_quoted_newlines_and_partition_text(newline):
    from matrixone.sqlalchemy_ext.dialect import MatrixOneDialect

    comment = f"one, PARTITION{newline}  KEY `fake` USING hnsw (`v`){newline}two''s"
    ddl = (
        "CREATE TABLE `t` (\n  `id` int NOT NULL,\n  PRIMARY KEY (`id`),\n"
        f" FULLTEXT `ft`(`b`) COMMENT '{comment}',\n"
        f"  KEY `iv` USING ivfflat (`v`) lists 1 COMMENT '{comment}',\n"
        f"  KEY `h` USING hnsw (`v`) COMMENT '{comment}'\n)"
    )
    state = MatrixOneDialect()._tabledef_parser.parse(ddl, None)
    assert [key['name'] for key in state.keys] == [None, 'ft', 'iv', 'h']
    for key in state.keys[1:]:
        options = key['fulltext'] if key['name'] == 'ft' else key['vector']
        assert options['comment'] == comment.replace("''", "'")


def test_ordinary_index_comment_cannot_create_a_phantom_search_key():
    from matrixone.sqlalchemy_ext.dialect import MatrixOneDialect

    ddl = """CREATE TABLE `items` (
  `id` int NOT NULL,
  UNIQUE KEY `u``q` (`id`) COMMENT 'PARTITION
 FULLTEXT `fake`(`id`)
it''s one index'
)"""
    state = MatrixOneDialect()._tabledef_parser.parse(ddl, None)
    (key,) = state.keys
    assert (key['name'], key['type']) == ('u`q', 'UNIQUE')
    assert key['comment'] == "PARTITION\n FULLTEXT `fake`(`id`)\nit's one index"


@pytest.mark.parametrize('newline', ['\n', '\r\n'])
@pytest.mark.parametrize('real_index', [False, True])
def test_column_comment_cannot_declare_indexes(newline, real_index):
    import warnings
    import sqlalchemy as sa
    from matrixone.sqlalchemy_ext.dialect import MatrixOneDialect

    comment = newline.join(
        [
            "doc's example, (",
            ' FULLTEXT `proposed`(`body`)',
            '  KEY `fake` (`id`)',
            '  `invented` int,',
            ') PARTITION',
        ]
    )
    escaped = comment.replace("'", "''")
    genuine = ',\n FULLTEXT `real`(`body`)' if real_index else ''
    ddl = (
        "CREATE TABLE `t` (\n  `id` int NOT NULL,\n"
        f"  `body` text COMMENT '{escaped}',\n  PRIMARY KEY (`id`){genuine}\n)"
        f" COMMENT='notes{newline}  KEY `phantom` (`id`){newline}end'"
    )
    with warnings.catch_warnings():
        warnings.simplefilter('error', sa.exc.SAWarning)
        state = MatrixOneDialect()._tabledef_parser.parse(ddl, None)
    assert [col['name'] for col in state.columns] == ['id', 'body']
    assert state.columns[1]['comment'] == comment
    assert state.table_options['matrixone_comment'] == f'notes{newline}  KEY `phantom` (`id`){newline}end'
    assert [key['name'] for key in state.keys] == ([None, 'real'] if real_index else [None])
