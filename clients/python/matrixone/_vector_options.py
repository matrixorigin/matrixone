# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.

"""Parse the complete option list emitted by SHOW CREATE for vector keys."""

import re

from ._sql_literals import INDEX_COLUMNS, index_columns

_OPTION = re.compile(
    r'(?:(?P<number>lists|m|ef_construction|ef_search)\s*=?\s*(?P<int>\d+)'
    r'|(?P<string>op_type|quantization|comment)\s*=?\s*(?P<text>\x27(?:\x27\x27|[^\x27])*\x27|"(?:""|[^"])*")'
    rf'|include\s*\(\s*(?P<include>{INDEX_COLUMNS})\s*\))(?=\s|,|$)',
    re.I,
)


def vector_options(text, algorithm):
    """Consume one option at a time so comment contents can never override DDL."""
    allowed = (
        {'lists', 'quantization', 'include'}
        if algorithm in ('ivf', 'ivfflat')
        else {'m', 'ef_construction', 'ef_search'}
    )
    result = {}
    pos = 0
    while pos < len(text):
        if text[pos].isspace() or text[pos] == ',':
            pos += 1
            continue
        token = _OPTION.match(text, pos)
        if not token:
            raise ValueError(f'Unsupported {algorithm} index option at offset {pos}')
        key = (token['number'] or token['string'] or 'include').lower()
        if key in result or (key not in allowed and key not in ('op_type', 'comment')):
            raise ValueError(f'Unexpected {algorithm} index option: {key}')
        if token['number']:
            value = int(token['int'])
        elif token['string']:
            literal = token['text']
            value = literal[1:-1].replace(literal[0] * 2, literal[0])
        else:
            value = tuple(index_columns(token['include']))
        result[key] = value
        pos = token.end()
    return result
