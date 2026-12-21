# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.
"""SELECT metadata for buffered queries. The original SQL is never rewritten."""

import re
from collections import Counter
from typing import NamedTuple, Optional

from sqlalchemy import Column
from sqlalchemy.sql.elements import Label, TextClause
from sqlalchemy.sql.functions import FunctionElement

from ._sql_literals import _SIMPLE_IDENTIFIER, _WORD, _quoted_or_comment_end, identifier_parts


def projection_fields(sql):
    """Split a raw SELECT list for result metadata only. Never rewrite the SQL."""
    if _SIMPLE_IDENTIFIER.fullmatch(sql):
        return [sql]
    if '\\' not in sql:
        return _projection_fields(sql, ())
    # Raw fragments carry no session mode. Never guess a processor slot
    # when two valid interpretations disagree on projection boundaries.
    candidates = []
    for modes in ((), ('NO_BACKSLASH_ESCAPES',)):
        try:
            candidates.append(_projection_fields(sql, modes))
        except ValueError:
            continue
    if not candidates or candidates[0] != candidates[-1]:
        raise ValueError('Cannot determine projection boundaries with backslash escapes')
    return candidates[0]


# Match the server's select_option_list before a wildcard. The cursor
# width check in the ORM remains mandatory for unknown expansions.
_SELECT_OPTIONS = re.compile(
    r'(?i)^(?:(?:ALL|DISTINCT(?:ROW)?|HIGH_PRIORITY|STRAIGHT_JOIN|SQL_(?:SMALL_RESULT|BIG_RESULT|'
    r'BUFFER_RESULT|CALC_FOUND_ROWS|NO_CACHE))\s+)+'
)
_COMMENT_VERSION = re.compile(r'[0-9]*')
_PROJECTION_NAME = r'(?:"(?:[^"]|"")*"|`(?:[^`]|``)*`|[\w$]+)'
_QUALIFIED_STAR = re.compile(rf'(?:({_PROJECTION_NAME})\s*\.\s*)?({_PROJECTION_NAME})\s*\.\s*\*')
_COLUMN_REFERENCE = re.compile(
    rf'(?P<left>(?:\(\s*)*)(?P<prefix>(?:{_PROJECTION_NAME}\s*\.\s*)?(?P<table>{_PROJECTION_NAME})\s*\.\s*)?'
    rf'(?P<name>{_PROJECTION_NAME})(?P<right>(?:\s*\))*)'
)
_JOIN_NAME = re.compile(
    rf'(?:({_PROJECTION_NAME})\s*\.\s*)?({_PROJECTION_NAME})(?:\s+(?:AS\s+)?({_PROJECTION_NAME}))?',
    re.IGNORECASE,
)
_ALIAS = re.compile(rf'\s({_PROJECTION_NAME})$')


def _unquote(name):
    if name[0] in ('"', '`'):
        return name[1:-1].replace(name[0] * 2, name[0])
    return name


def _raw_field(sql, expression):
    """A cursor label alone never authorizes assignment to a model key."""
    sql = _SELECT_OPTIONS.sub('', sql.strip())
    match = _COLUMN_REFERENCE.fullmatch(sql)
    if match and match['left'].count('(') == match['right'].count(')'):
        name = match['name']
        prefix = match['prefix']
        source = _unquote(match['table']) if prefix else None
        ambiguous = not prefix and (name.startswith('"') or name.isdigit() or name.lower() in ('null', 'true', 'false'))
        return _Field(expression, storage=_unquote(name), source=source, needs_source=ambiguous)
    alias = _ALIAS.search(sql)
    return _Field(expression, alias=_unquote(alias[1]) if alias else None)


def join_name(target):
    """Record the visible name of a simple raw JOIN. Complex SQL stays opaque."""
    match = _JOIN_NAME.fullmatch(target.strip()) if isinstance(target, str) else None
    if not match:
        return None
    schema, name, alias = match.groups()
    if alias:
        return None, identifier_parts(alias)[0]
    return identifier_parts(schema)[0] if schema else None, identifier_parts(name)[0]


def _projection_field(parts):
    field = ' '.join(parts).strip()
    if field.endswith('*'):
        # Normalize SELECT modifiers and whitespace only in result metadata.
        field = _SELECT_OPTIONS.sub('', field)
        match = _QUALIFIED_STAR.fullmatch(field)
        if match:
            field = '.'.join(name for name in match.groups() if name) + '.*'
    return field


def _projection_fields(sql, modes):
    fields, parts = [], []
    start = depth = i = 0
    executable = False
    while i < len(sql):
        if sql.startswith('/*!', i):
            # 4.2.9 executes even future guards. Newer servers skip those
            # above pkg/version.MySQLCompatibilityVersion (80030).
            guard = _COMMENT_VERSION.match(sql, i + 3).group()
            version = guard.lstrip('0')
            if len(version) > 5 or (version and int(version) > 80030):
                raise ValueError('Version-dependent executable comment in projection')
            parts.append(sql[start:i])
            start = i = i + 3 + len(guard)
            executable = True
            continue
        if executable and sql.startswith('*/', i):
            parts.append(sql[start:i])
            start = i = i + 2
            executable = False
            continue
        end = _quoted_or_comment_end(sql, i, modes, require_closed=True)
        if end is not None:
            if sql[i] in '#/-':
                # Keep comments in the emitted SQL, but ignore them when
                # recognizing a wildcard or an explicit result alias.
                parts.append(sql[start:i])
                start = end
            i = end
            continue
        if sql[i] == '(':
            depth += 1
        elif sql[i] == ')':
            depth -= 1
        elif sql[i] == ',' and not depth:
            parts.append(sql[start:i])
            fields.append(_projection_field(parts))
            parts.clear()
            start = i + 1
        else:
            word = _WORD.match(sql, i)
            if word:
                i = word.end()
                continue
        i += 1
    parts.append(sql[start:])
    fields.append(_projection_field(parts))
    return fields


class _Field(NamedTuple):
    expression: object = None
    storage: Optional[str] = None
    source: Optional[str] = None
    alias: Optional[str] = None
    needs_source: bool = False
    star: Optional[tuple] = None  # () is *, (table,) and (schema, table) are qualified.


def _fields(column):
    # A typed expression is already a single slot. Never compile it to
    # discover a name or evaluate a bound callable while mapping results.
    if isinstance(column, str):
        sql = column
    elif isinstance(column, TextClause):
        sql = column.text
    elif getattr(column, 'is_literal', False):
        sql = column.name
    else:
        if isinstance(column, Column):
            yield _Field(column, storage=column.name, source=getattr(column.table, 'name', None))
        else:
            yield _Field(column, alias=column.name if isinstance(column, Label) else None)
        return
    parts = projection_fields(sql)
    for part in parts:
        if part == '*':
            yield _Field(star=())
        elif part.endswith('.*'):
            yield _Field(star=identifier_parts(part[:-2], qualified=True))
        else:
            yield _raw_field(part, column if len(parts) == 1 else None)


def _source_columns(qualifier, sources, raw_names):
    """Resolve qualifiers against visible sources, preferring exact names."""
    if not qualifier:
        return [col for source in sources if source is not None for col in source.c], any(source is None for source in sources)

    candidates = []
    for source in sources:
        name = getattr(source, 'name', None)
        if name is not None:
            candidates.append((getattr(source, 'schema', None), name, source))
    candidates.extend((*raw, None) for raw in raw_names if raw is not None)
    schema = qualifier[0] if len(qualifier) == 2 else None
    table = qualifier[-1]
    matches = []
    for db, name, source in candidates:
        if name.lower() != table.lower():
            continue
        if schema and db is not None and db.lower() != schema.lower():
            continue
        implicit = bool(schema and db is None)
        folded = name != table or bool(schema and db and db != schema)
        matches.append(((implicit, folded), source))
    if not matches:
        return [], True
    best = min(rank for rank, _ in matches)
    winners = [source for rank, source in matches if rank == best]
    if len(winners) != 1 or (best[0] and None in raw_names):
        raise ValueError('Ambiguous wildcard source')
    winner = winners[0]
    return ([], True) if winner is None else (list(winner.c), False)


def _align(columns, names, dialect):
    """Use order if verified, otherwise only uniquely attributable names."""
    if [col.name for col in columns] == list(names):
        return columns
    counts = Counter(names)
    declared = Counter(col.name for col in columns)
    matched = {}
    for col in columns:
        if counts[col.name] == declared[col.name] == 1:
            matched[col.name] = col
        elif counts[col.name] and col.type._cached_result_processor(dialect, None) is not None:
            raise ValueError('Ambiguous wildcard result processor for ' + col.name)
    return [matched.get(name) for name in names]


class Projection:
    """Keep SQL inputs and their result slots together across query copies."""

    def __init__(self, columns=()):
        self.columns = tuple(columns)
        self.fields = tuple(field for col in self.columns for field in _fields(col))

    def __bool__(self):
        return bool(self.columns)

    def bind(self, names, sources, raw_names=(), dialect=None):
        """Expand stars once per cursor. Never run a processor on an unverified slot."""
        stars = sum(field.star is not None for field in self.fields)
        if not stars:
            if len(self.fields) != len(names):
                raise ValueError('Projection width does not match query result')
            return self.fields
        slots = []
        for field in self.fields:
            if field.star is None:
                slots.append(field)
                continue
            columns, opaque = _source_columns(field.star, sources, raw_names)
            width = len(names) - len(self.fields) + 1 if stars == 1 else len(columns)
            actual = names[len(slots):len(slots) + width]
            if width < 1 or (stars > 1 and (opaque or list(actual) != [c.name for c in columns])):
                raise ValueError('Cannot determine wildcard boundaries for query result')
            if dialect is None:
                source = field.star[-1] if field.star else None
                slots.extend(_Field(storage=name, source=source, star=field.star) for name in actual)
            else:
                slots.extend(_Field(expression=col) for col in _align(columns, actual, dialect))
        if len(slots) != len(names):
            raise ValueError('Wildcard projection does not match result width')
        return slots

    @staticmethod
    def labels(slots, names):
        # SQLAlchemy functions expose a stable name even without a label.
        # For raw SQL use the actual cursor label, including quoted spaces.
        return [
            getattr(slot.expression, 'name', None) or name
            if isinstance(slot.expression, FunctionElement) else name
            for slot, name in zip(slots, names)
        ]

    def attributes(self, names, model, mapped, sources=(), *, joined=False):
        """Map legacy rows to physical columns or explicitly named properties."""
        table = model.__table__
        physical = {name: key for key, name in mapped.items()}
        readable = model.__mapper__.column_attrs
        declared = {col.name for col in table.columns}
        folded = {}
        for name in declared:
            folded.setdefault(name.lower(), []).append(name)
        slots = self.bind(names, [table])
        attributes = []
        for index, (field, label) in enumerate(zip(slots, names)):
            # The visible table alias distinguishes self-joins. An explicit
            # label is the only way to map a foreign field onto this model.
            origin = sources[index] if len(sources) == len(names) else None
            if field.needs_source and not origin:
                raise ValueError('Cannot map unverified quoted column. Use backticks or an explicit alias.')
            name = field.storage
            if name is None:
                if field.alias != label or field.alias is None:
                    raise ValueError('Cannot map unverified expression. Use an explicit alias.')
                if label not in readable and label not in physical:
                    raise ValueError(f'Unknown projected model attribute: {label}')
                attributes.append(label if label in readable else physical[label])
                continue
            if joined and (field.source != table.name or (origin and origin != table.name)):
                raise ValueError('JOIN projections require root-qualified fields or explicit aliases')
            if name not in declared:
                candidates = folded.get(name.lower(), ())
                if field.star is not None and not candidates:
                    attributes.append(None)  # Partial model, extra wildcard column.
                    continue
                if len(candidates) != 1:
                    raise ValueError(f'Unknown or ambiguous physical column: {name}')
                name = candidates[0]
            attributes.append(physical.get(name))  # Excluded columns have no key.
        return attributes


class RowData:
    """Preserve positional values, including duplicate result labels."""

    def __init__(self, values, labels):
        self.__dict__.update(zip(labels, values))
        self._values = values

    def __getitem__(self, index):
        return self._values[index]

    def __len__(self):
        return len(self._values)
