# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.
"""SELECT metadata for buffered queries. The original SQL is never rewritten."""

import re
from collections import Counter
from functools import cached_property
from typing import NamedTuple, Optional

from sqlalchemy import Column
from sqlalchemy.sql.elements import Label, TextClause
from sqlalchemy.sql.functions import FunctionElement

from ._query_compilation import outer_scope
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
    rf'(?P<left>(?:\(\s*)*)(?:(?:(?P<schema>{_PROJECTION_NAME})\s*\.\s*)?(?P<table>{_PROJECTION_NAME})\s*\.\s*)?'
    rf'(?P<name>{_PROJECTION_NAME})(?P<right>(?:\s*\))*)'
)
_JOIN_NAME = re.compile(
    rf'(?:({_PROJECTION_NAME})\s*\.\s*)?({_PROJECTION_NAME})(?:\s+(?:AS\s+)?({_PROJECTION_NAME}))?',
    re.IGNORECASE,
)
_JOIN_ALIAS = re.compile(rf'\bAS\s+({_PROJECTION_NAME})\s*$', re.IGNORECASE)
_ALIAS = re.compile(rf'\s({_PROJECTION_NAME})$')


def _unquote(name):
    if name[0] in ('"', '`'):
        return name[1:-1].replace(name[0] * 2, name[0])
    return name


def join_name(target):
    """Record the visible name of a simple raw JOIN. Complex SQL stays opaque."""
    match = _JOIN_NAME.fullmatch(target.strip()) if isinstance(target, str) else None
    if not match:
        alias = _JOIN_ALIAS.search(target.strip()) if isinstance(target, str) else None
        if alias:
            return None, identifier_parts(alias.group(1))[0]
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


def entity_columns(target, inspected, fields=None):
    """Include only descendant fields provided by the selected inheritance source."""
    mapper = inspected.mapper
    if fields is None:
        fields = {prop.key: getattr(target, prop.key) for prop in mapper.column_attrs}
    if mapper.polymorphic_on is not None:
        fields = fields.copy()
        for child in mapper.self_and_descendants:
            if child is mapper or child.concrete:
                continue
            for prop in child.column_attrs:
                if prop.key not in fields and prop not in fields and isinstance(prop.columns[0], Column):
                    column = inspected.selectable.corresponding_column(prop.columns[0])
                    if column is not None:
                        # Siblings can map the same Python name to different columns.
                        fields[prop] = column
    return fields


def _attribute(mapper, key):
    if isinstance(key, str) or key is None:
        return key
    return key.key if mapper.column_attrs.get(key.key) is key else None


def materialize(mapper, keys, row):
    """Populate buffered ORM state without running application constructors."""
    from sqlalchemy.orm.attributes import set_committed_value

    if mapper.polymorphic_on is not None:
        key = mapper.get_property_by_column(mapper.polymorphic_on).key
        if key in keys:
            subtype = mapper.polymorphic_map.get(row[keys.index(key)])
            if subtype is None or not subtype.isa(mapper):
                raise ValueError(f"Invalid polymorphic identity for {mapper.class_.__name__}")
            mapper = subtype
    obj = mapper.class_manager.new_instance()
    for key, value in zip(keys, row):
        if not isinstance(key, str):
            key = _attribute(mapper, key)
        if key is not None and key in mapper.column_attrs:
            set_committed_value(obj, key, value)
    return obj


class EntitySlot:
    """One ORM result occupying consecutive columns of the SQL cursor."""

    def __init__(self, target, inspected):
        self.target = target
        self.mapper = inspected.mapper
        self.name = inspected.name if inspected.is_aliased_class else self.mapper.class_.__name__
        self.columns = entity_columns(target, inspected)
        self.keys = tuple(self.columns)
        self.primary = tuple(
            self.keys.index(self.mapper.get_property_by_column(col).key) for col in self.mapper.primary_key
        )

    def load(self, row, start, session):
        from sqlalchemy.orm.attributes import set_committed_value

        # A missing outer-join side has no identity.
        if all(row[start + i] is None for i in self.primary):
            return None
        if session is not None:
            identity = self.mapper.identity_key_from_primary_key(tuple(row[start + i] for i in self.primary))
            existing = session.identity_map.get(identity)
            if existing is not None:
                from sqlalchemy import inspect

                # Reassignment can leave the expiration marker in place.
                # Only fill attributes that still have no local value.
                state = inspect(existing)
                missing = state.unloaded
                for i, key in enumerate(self.keys):
                    key = _attribute(state.mapper, key)
                    if key in missing and key in state.mapper.column_attrs:
                        set_committed_value(existing, key, row[start + i])
                return existing
        obj = materialize(self.mapper, self.keys, row[start : start + len(self.keys)])
        if session is None:
            return obj
        # Wildcards require the real cursor width before we can locate an
        # entity. Attach this clean snapshot without another SELECT.
        from sqlalchemy.orm import make_transient_to_detached

        make_transient_to_detached(obj)
        return session.merge(obj, load=False)


class _Field(NamedTuple):
    expression: object = None
    reference: Optional[str] = None  # Requested SQL token, not a verified storage name.
    qualifier: tuple = ()
    alias: Optional[str] = None
    star: bool = False
    opaque: bool = False  # Raw SQL with no verifiable column reference.
    result_key: Optional[str] = None
    entity: Optional[EntitySlot] = None

    def source_expression(self, table, joins):
        """A raw alias names the destination, never the decoder."""
        if table is None or not self.reference or hasattr(self.expression, 'type'):
            return self.expression
        if (self.qualifier or joins) and not _root_qualifier(self.qualifier, table.name, joins):
            return None
        name = _unquote(self.reference)
        if self.reference.startswith('"') or name.isdigit():
            return None
        matches = [col for col in table.columns if col.name.lower() == name.lower()]
        return matches[0] if len(matches) == 1 else None

    def storage_name(self, label, origin, reserved):
        """Verify a physical slot against this cursor, independently of alias mapping."""
        if self.star:
            requested = label
        elif isinstance(self.expression, Column):
            requested = self.expression.name
        elif self.reference:
            requested = _unquote(self.reference)
            # GROUP BY can erase table provenance even for physical columns.
            # With no table, ambiguous tokens require an explicit destination.
            if not (origin and origin[0]) and not self.qualifier and not self.reference.startswith('`'):
                if self.reference.startswith('"') or requested.isdigit() or requested.lower() in reserved:
                    raise ValueError('Cannot map unverified column. Use backticks or an explicit alias.')
        else:
            raise ValueError('Cannot map unverified expression. Use an explicit alias.')

        # Grouped references can include the qualifier in the cursor label
        # and, on 4.2.9, in org_name too. Never strip an unrelated prefix.
        actual = origin[1] if origin is not None else label
        if self.qualifier and actual:
            qualified = '.'.join((*self.qualifier, requested))
            if actual.lower() == qualified.lower():
                actual = actual[-len(requested) :]
        if not actual or actual.lower() != requested.lower():
            raise ValueError('Cannot map unverified column name. Use an explicit alias.')
        return actual


def _raw_field(sql, expression):
    sql = _SELECT_OPTIONS.sub('', sql.strip())
    match = _COLUMN_REFERENCE.fullmatch(sql)
    alias = None
    if not match:
        suffix = _ALIAS.search(sql)
        if suffix:
            alias = _unquote(suffix[1])
            source = re.sub(r'(?i)\s+AS$', '', sql[: suffix.start()].rstrip())
            match = _COLUMN_REFERENCE.fullmatch(source)
    if match and match['left'].count('(') == match['right'].count(')'):
        qualifier = tuple(_unquote(part) for part in (match['schema'], match['table']) if part)
        return _Field(expression, reference=match['name'], qualifier=qualifier, alias=alias)
    return _Field(expression, alias=alias, opaque=True)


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
            table = getattr(column.table, 'name', None)
            yield _Field(column, qualifier=(table,) if table else ())
        else:
            yield _Field(column, alias=column.name if isinstance(column, Label) else None)
        return
    parts = projection_fields(sql)
    for part in parts:
        if part == '*':
            yield _Field(star=True)
        elif part.endswith('.*'):
            qualifier = identifier_parts(part[:-2], qualified=True)
            yield _Field(star=True, qualifier=qualifier)
        else:
            yield _raw_field(part, column if len(parts) == 1 else None)


def _source_columns(qualifier, sources, raw_names):
    """Resolve qualifiers against visible sources, preferring exact names."""
    if not qualifier:
        columns = [col for source in sources if source is not None for col in source.c]
        return columns, any(source is None for source in sources)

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


def _root_qualifier(qualifier, root, joins):
    if not qualifier:
        return False
    name = qualifier[-1]
    if name == root:
        return True
    # A case variant is safe only if no visible or opaque JOIN can own it.
    folded = root.lower()
    return name.lower() == folded and all(join and join[1].lower() != folded for join in joins)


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

    def __init__(self, columns=(), *, result_keys=None, entities=None):
        self.columns = tuple(columns)
        self._entities = entities
        self._result_keys = result_keys
        fields = []
        for i, col in enumerate(self.columns):
            for field in _fields(col):
                if result_keys and i in result_keys:
                    field = field._replace(result_key=result_keys[i])
                if entities and i in entities:
                    field = field._replace(entity=entities[i])
                fields.append(field)
        self.fields = tuple(fields)

    @cached_property
    def scope(self):
        return outer_scope(self.columns)

    @property
    def has_entities(self):
        return bool(self._entities)

    def for_cte(self):
        """Name function outputs in both the inner SELECT and the exported fields."""
        if not any(isinstance(col, FunctionElement) for col in self.columns):
            return self
        used = {
            name.casefold()
            for field in self.fields
            if not isinstance(field.expression, FunctionElement)
            for name in (field.alias, field.reference, field.result_key, getattr(field.expression, 'name', None))
            if name
        }
        columns = list(self.columns)
        for i, col in enumerate(columns):
            if not isinstance(col, FunctionElement) or not getattr(col, 'name', None):
                continue
            name = col.name
            suffix = 0
            while name.casefold() in used:
                suffix += 1
                name = f'{col.name}_{suffix}'
            used.add(name.casefold())
            columns[i] = col.label(name)
        return Projection(columns, result_keys=self._result_keys, entities=self._entities)

    @staticmethod
    def result_slots(fields):
        i = 0
        while i < len(fields):
            field = fields[i]
            yield i, field
            i += len(field.entity.keys) if field.entity else 1

    def session_columns(self):
        from sqlalchemy import column

        targets, columns, seen = [], [], set()
        for i, field in self.result_slots(self.fields):
            if field.star:
                return None
            if field.entity:
                entity = field.entity
                targets.append(entity.target)
                # Repeated entities share the first ORM mapping. Give the
                # additional physical columns distinct positional identities.
                for key in entity.keys:
                    attr = entity.columns[key]
                    columns.append(attr.label(None) if entity.target in seen else attr)
                seen.add(entity.target)
                continue
            # Textual outputs have no label() implementation. The SELECT
            # already exists, so only their positional result metadata is needed.
            expr = field.expression
            if expr is None or isinstance(expr, (str, TextClause)):
                scalar = column(field.alias or field.reference or f'anon_{i}')
            else:
                scalar = expr.label(field.result_key or getattr(expr, 'key', None))
            targets.append(scalar)
            columns.append(scalar)
        return targets, columns

    def rows(self, rows, slots, names, session=None):
        labels = self.labels(slots, names)
        if not self.has_entities:
            return RowData.from_rows(rows, labels)
        # Resolve positions after wildcard expansion and type conversion.
        plan, keys = [], []
        for i, field in self.result_slots(slots):
            plan.append((i, field.entity))
            keys.append((field.entity.name or labels[i]) if field.entity else labels[i])
        values = (tuple(entity.load(row, pos, session) if entity else row[pos] for pos, entity in plan) for row in rows)
        return RowData.from_rows(values, keys)

    def __bool__(self):
        return bool(self.columns)

    def bind(self, names, sources, raw_names=(), dialect=None):
        """Expand stars once per cursor. Never run a processor on an unverified slot."""
        stars = sum(field.star for field in self.fields)
        if not stars:
            if len(self.fields) != len(names):
                raise ValueError('Projection width does not match query result')
            return self.fields
        slots = []
        for field in self.fields:
            if not field.star:
                slots.append(field)
                continue
            columns, opaque = _source_columns(field.qualifier, sources, raw_names)
            width = len(names) - len(self.fields) + 1 if stars == 1 else len(columns)
            actual = names[len(slots) : len(slots) + width]
            if width < 1 or (stars > 1 and (opaque or list(actual) != [c.name for c in columns])):
                raise ValueError('Cannot determine wildcard boundaries for query result')
            if dialect is None:
                slots.extend([field] * width)
            else:
                slots.extend(_Field(expression=col) for col in _align(columns, actual, dialect))
        if len(slots) != len(names):
            raise ValueError('Wildcard projection does not match result width')
        return slots

    @staticmethod
    def labels(slots, names):
        # SQLAlchemy functions expose a stable name even without a label.
        # For raw SQL use the actual cursor label, including quoted spaces.
        labels = []
        for slot, name in zip(slots, names):
            if slot.result_key is not None:
                name = slot.result_key
            elif isinstance(slot.expression, FunctionElement):
                name = slot.expression.name or name
            labels.append(name)
        return labels

    def attributes(self, names, model, mapped, sources=None, *, joins=(), reserved=(), slots=None):
        """Map legacy rows to physical columns or explicitly named properties."""
        table = model.__table__
        physical = {name: key for key, name in mapped.items()}
        mapper = model.__mapper__
        if mapper.polymorphic_on is not None:
            for key, column in entity_columns(model, mapper).items():
                if not isinstance(key, str):
                    physical[column.name] = key
        readable = mapper.column_attrs
        declared = {col.name for col in table.columns}
        folded = {}
        for name in declared:
            folded.setdefault(name.lower(), []).append(name)
        if slots is None:
            slots = self.bind(names, [table])
        if sources is not None and len(sources) != len(names):
            raise ValueError('Column origin metadata does not match projection width')
        attributes = []
        for index, (field, label) in enumerate(zip(slots, names)):
            if field.alias is not None:
                if field.alias != label or (label not in readable and label not in physical):
                    raise ValueError(f'Unknown projected model attribute: {label}')
                attributes.append(label if label in readable else physical[label])
                continue

            origin = sources[index] if sources is not None else None
            name = field.storage_name(label, origin, reserved)
            # Derived self-joins can report the root table on both sides.
            if joins and not _root_qualifier(field.qualifier, table.name, joins):
                raise ValueError('JOIN projections require root-qualified fields or explicit aliases')
            if origin and origin[0] and origin[0].lower() != table.name.lower():
                raise ValueError('Cannot map unverified column origin. Use an explicit alias.')
            if name not in declared:
                candidates = folded.get(name.lower(), ())
                if field.star and not candidates:
                    attributes.append(None)  # Partial model, extra wildcard column.
                    continue
                if len(candidates) != 1:
                    raise ValueError(f'Unknown or ambiguous physical column: {name}')
                name = candidates[0]
            attributes.append(physical.get(name))  # Excluded columns have no key.
        return attributes


class RowData:
    """Preserve positional values, including duplicate result labels."""

    @classmethod
    def from_rows(cls, rows, labels):
        if len(set(labels)) == len(labels) and not any(' ' in label for label in labels):
            return [cls(row, labels) for row in rows]

        # Resolve duplicate labels and space-normalized aliases once per result.
        # Exact names win, and ambiguous alias spellings stay unavailable.
        first, aliases = {}, {}
        for i, name in enumerate(labels):
            first.setdefault(name, i)
        for name, i in first.items():
            alias = name.replace(' ', '_')
            if alias not in first and alias != '_values':
                aliases[alias] = i if alias not in aliases else None
        first.update((alias, i) for alias, i in aliases.items() if i is not None)
        positions = first.values()
        return [cls(row, first, positions) for row in rows]

    def __init__(self, values, labels, positions=None):
        fields = values if positions is None else (values[i] for i in positions)
        self.__dict__.update(zip(labels, fields))
        self._values = values

    def __getitem__(self, index):
        return self._values[index]

    def __len__(self):
        return len(self._values)
