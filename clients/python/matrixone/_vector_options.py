# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.

"""Parse the complete option list emitted by SHOW CREATE for vector keys."""

import re

from ._sql_literals import INDEX_COLUMNS, _quoted_or_comment_end, index_columns

_IVF = ('kmeans_train_percent', 'kmeans_max_iteration')
_HNSW = ('max_index_capacity',)
_SHARED = ('day', 'hour', 'second', 'max_bad_records')
_NUMERIC = '|'.join(('lists', 'm', 'ef_construction', 'ef_search') + _IVF + _HNSW + _SHARED)
_WORD = re.compile(r'[\w$]+')

_OPTION = re.compile(
    rf'(?:(?P<number>{_NUMERIC})\s*=?\s*(?P<int>\d+)'
    r'|(?P<flag>async)|auto_update\s*=\s*(?P<boolean>true|false)'
    r'|(?P<string>op_type|quantization|comment)\s*=?\s*(?P<text>\x27(?:\x27\x27|[^\x27])*\x27|"(?:""|[^"])*")'
    rf'|include\s*\(\s*(?P<include>{INDEX_COLUMNS})\s*\))(?=\s|,|$)',
    re.I,
)


def vector_options(text, algorithm, *, for_search=False):
    """DDL must be lossless. Search needs only an unambiguous top-level operator."""
    allowed = (
        {'lists', 'include', *_IVF}
        if algorithm in ('ivf', 'ivfflat')
        else {'m', 'ef_construction', 'ef_search', *_HNSW}
    )
    allowed.update(('async', 'auto_update', 'op_type', 'quantization', 'comment', *_SHARED))
    result = {}
    pos = depth = 0
    while pos < len(text):
        if text[pos].isspace() or text[pos] == ',':
            pos += 1
            continue
        token = _OPTION.match(text, pos) if not depth else None
        if not token:
            if not for_search:
                raise ValueError(f'Unsupported {algorithm} index option at offset {pos}')
            # Skip unknown tuning syntax without treating quoted or nested
            # words as scoring options. Never fall back to L2 for a bad op.
            end = _quoted_or_comment_end(text, pos, (), require_closed=True)
            if end is not None:
                pos = end
                continue
            word = _WORD.match(text, pos)
            if word:
                if not depth and word[0].lower() == 'op_type':
                    raise ValueError('Invalid vector index operator')
                pos = word.end()
                continue
            depth += (text[pos] == '(') - (text[pos] == ')')
            if depth < 0:
                raise ValueError('Unbalanced vector index options')
            pos += 1
            continue
        if token['number']:
            key, value = token['number'].lower(), int(token['int'])
        elif token['flag']:
            key, value = 'async', True
        elif token['boolean']:
            key, value = 'auto_update', token['boolean'].lower() == 'true'
        elif token['string']:
            key = token['string'].lower()
            literal = token['text']
            value = literal[1:-1].replace(literal[0] * 2, literal[0])
        else:
            key, value = 'include', tuple(index_columns(token['include']))
        if (not for_search or key == 'op_type') and (key in result or key not in allowed):
            raise ValueError(f'Unexpected {algorithm} index option: {key}')
        result[key] = value
        pos = token.end()
    if depth:
        raise ValueError('Unbalanced vector index options')
    return result


def pop_tuning_sql(options):
    """Remove reflected tuning fields before constructing the SDK VectorIndex."""
    clauses = []
    if options.pop('async', False):
        clauses.append('ASYNC')
    if 'auto_update' in options:
        clauses.append('AUTO_UPDATE = ' + ('TRUE' if options.pop('auto_update') else 'FALSE'))
    for key in _SHARED + _IVF + _HNSW:
        if key in options:
            value = options.pop(key)
            if type(value) is not int or value < 0:
                raise ValueError(f'Invalid vector index option: {key}')
            clauses.append(f'{key} = {value}')
    return ''.join(' ' + clause for clause in clauses)
