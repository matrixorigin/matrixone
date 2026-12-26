# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.

"""Literal rendering for legacy SQL APIs; independent of backslash SQL modes.

New execution APIs should use driver-bound parameters. Legacy builders return a
complete SQL string, so substitutions must respect SQL lexical boundaries.
"""

import json
import math
import operator
import re
import sys
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from uuid import UUID
from typing import Optional, cast

import numpy as np
from sqlalchemy.dialects.mysql.base import MySQLIdentifierPreparer

_MAX_DECIMAL_LITERAL_CHARS = 4096

_NAME = re.compile(r'[A-Za-z_][A-Za-z0-9_]*')
# Native unquoted identifiers allow digits, dollar signs and BMP characters.
_WORD = re.compile(r'[A-Za-z0-9_$\u0080-\uffff]+')
_DOLLAR_TAG = re.compile(r'\$[A-Za-z0-9_\u0080-\uffff]*\$')
# Decimal points and signed exponents end numeric tokens before identifiers.
# Native integer/unsigned-exponent tokens can instead promote to identifiers.
_NUMBER = re.compile(r'(?:[0-9]+\.[0-9]*|\.[0-9]+)(?:[eE](?:[+-][0-9]*|[0-9]+))?|[0-9]+[eE][+-][0-9]*')
# Jump between potential bind/quote/comment starts, copying untouched spans.
# With dollar strings we also need whole tokens: name$tag$ is an identifier.
_SQL_TOKEN = re.compile(r"""[?%:'"`#/-]""")
_SQL_TOKEN_WITH_DOLLARS = re.compile('|'.join((_SQL_TOKEN.pattern, _NUMBER.pattern, _WORD.pattern)))


def integer_or_none(value) -> Optional[int]:
    """Return a plain SQL integer for indexable values, excluding booleans."""
    if isinstance(value, (bool, np.bool_)):
        return None
    try:
        # Before Python 3.10 index() could retain a subclass's display format.
        return int.__int__(operator.index(value))
    except TypeError:
        return None


def _json_scalar(value):
    if isinstance(value, np.bool_):
        return bool(value)
    if isinstance(value, np.integer):
        return int(value)
    if isinstance(value, np.floating):
        return float(value)
    raise TypeError('Unsupported JSON parameter type: %s' % type(value).__name__)


def connection_sql_mode(connection):
    # Only raw SQL containing a backslash needs mode discovery. Read from the
    # connection that will execute it; engine defaults can be stale after SET.
    if connection.dialect.name == 'sqlite':
        return 'NO_BACKSLASH_ESCAPES'
    closes_with_result = getattr(connection, 'should_close_with_result', False)
    if closes_with_result:
        connection.should_close_with_result = False
    try:
        result = connection.exec_driver_sql('SELECT @@SESSION.sql_mode')
        try:
            return result.scalar() or ''
        finally:
            result.close()
    finally:
        if closes_with_result:
            connection.should_close_with_result = True


_SIMPLE_IDENTIFIER = re.compile(r'^[A-Za-z_][A-Za-z0-9_]*$')
# Reuse the keyword authority of the SDK's MySQL-derived dialect.
_RESERVED = MySQLIdentifierPreparer.reserved_words


def sql_identifier(name, qualified=False, *, force=False) -> str:
    if not isinstance(name, str):
        raise TypeError('SQL identifier must be a string')
    force = force or getattr(name, 'quote', None) is True
    parts = name.split('.') if qualified else [name]
    quoted = []
    for part in parts:
        if not part or len(part) > 64 or '\x00' in part:
            raise ValueError('SQL identifiers require 1..64 characters and no NUL')
        if not force and _SIMPLE_IDENTIFIER.fullmatch(part) and part.casefold() not in _RESERVED:
            quoted.append(part)  # Preserve ordinary legacy SQL rendering.
        else:
            quoted.append('`' + part.replace('`', '``') + '`')
    return '.'.join(quoted)


# SHOW CREATE uses doubled backticks. Delimiters inside names are data.
INDEX_IDENTIFIER = r'(?:`(?:``|[^`])+`|[A-Za-z_][\w$]*)'
INDEX_COLUMNS = rf'{INDEX_IDENTIFIER}(?:\s*,\s*{INDEX_IDENTIFIER})*'


def split_table_ddl(sql, *, backslash_escapes=False):
    """Split SHOW CREATE's outer definition list, respecting quoted tokens."""
    depth = 0
    quote = None
    start = None
    definitions = []
    i = 0
    while i < len(sql):
        ch = sql[i]
        if quote:
            if ch == quote:
                if i + 1 < len(sql) and sql[i + 1] == quote:
                    i += 2
                    continue
                quote = None
            elif backslash_escapes and ch == '\\' and quote != '`':
                i += 2
                continue
        elif ch in ("'", '"', '`'):
            quote = ch
        elif ch == '(':
            depth += 1
            if depth == 1:
                start = i + 1
                header = sql[:start]
        elif ch == ')':
            depth -= 1
            if depth == 0 and start is not None:
                definitions.append(sql[start:i].strip())
                return header, definitions, sql[i:]
        elif ch == ',' and depth == 1:
            definitions.append(sql[start:i].strip())
            start = i + 1
        i += 1
    raise ValueError('Malformed SHOW CREATE TABLE definition')


def index_columns(text):
    return [
        token[1:-1].replace('``', '`') if token.startswith('`') else token
        for token in re.findall(INDEX_IDENTIFIER, text)
    ]


def identifier_parts(name, qualified=False, *, preserve_quoting=False, max_parts=2):
    """Normalize complete legacy quoted names, never trailing SQL fragments."""
    if not isinstance(name, str):
        raise TypeError('SQL identifier must be a string')
    if not name or len(name) > ((131 * max_parts - 1) if qualified else 130):
        raise ValueError('Invalid SQL object name')
    if getattr(name, 'quote', None) is True:
        sql_identifier(name)
        return (name if preserve_quoting else str(name),)
    parts = []
    offset = 0
    while offset < len(name):
        if name[offset] in ('`', '"'):
            quote = name[offset]
            match = re.match(quote + r'((?:' + quote * 2 + '|[^' + quote + r'])*)' + quote, name[offset:])
            if match is None:
                raise ValueError('Unterminated quoted SQL identifier')
            part = match[1].replace(quote * 2, quote)
            offset += match.end()
            if offset < len(name) and name[offset] != '.':
                raise ValueError('Unexpected SQL after quoted identifier')
            if preserve_quoting:
                from sqlalchemy.sql.elements import quoted_name

                part = quoted_name(part, True)
        else:
            end = name.find('.', offset) if qualified else -1
            if end < 0:
                end = len(name)
            part = name[offset:end]
            offset = end
        sql_identifier(part)  # Apply the same length/NUL contract to decoded parts.
        parts.append(part)
        if offset < len(name):
            if not qualified or len(parts) >= max_parts or offset + 1 == len(name):
                raise ValueError('Too many or empty SQL identifier components')
            offset += 1
    return tuple(parts)


def sql_object_name(name, qualified=False, force=False):
    """Render a manager name, including complete legacy backtick quoting."""
    return '.'.join(sql_identifier(part, force=force) for part in identifier_parts(name, qualified))


def _datetime_text(value):
    # pandas is optional. Its Timestamp stores nanoseconds outside the
    # datetime fields, and NaT's underlying datetime is year one.
    if type(value) is not datetime:
        pd = sys.modules.get('pandas')
        if value is getattr(pd, 'NaT', None):
            raise ValueError('NaT is not a SQL datetime. Use None for SQL NULL.')
        timestamp = getattr(pd, 'Timestamp', None)
        if timestamp is not None and isinstance(value, timestamp):
            if not value.nanosecond:
                return timestamp.isoformat(value, sep=' ')
            # Older pandas inserts nanoseconds inside second-resolution
            # UTC offsets. Split after the six microsecond digits instead.
            text = datetime.isoformat(value, ' ', timespec='microseconds')
            end = text.index('.') + 1 + 6
            return f'{text[:end]}{value.nanosecond:03d}{text[end:]}'
    return datetime.isoformat(value, ' ')


def _timedelta_text(value):
    # Combine the signed duration before taking its magnitude. For -1 ns
    # pandas stores -1 microsecond and a positive remainder of 999 ns.
    total_us = (value.days * 86400 + value.seconds) * 1_000_000 + value.microseconds
    nanos = 0
    if type(value) is not timedelta:
        duration = getattr(sys.modules.get('pandas'), 'Timedelta', None)
        if duration is not None and isinstance(value, duration):
            nanos = value.nanoseconds
    total_ns = total_us * 1000 + nanos
    sign = '-' if total_ns < 0 else ''
    seconds, fraction = divmod(abs(total_ns), 1_000_000_000)
    hours, seconds = divmod(seconds, 3600)
    minutes, seconds = divmod(seconds, 60)
    text = f'{sign}{hours}:{minutes:02d}:{seconds:02d}'
    if fraction:
        text += f'.{fraction:09d}' if nanos else f'.{fraction // 1000:06d}'
    return text


def sql_literal(value):
    if value is None:
        return 'NULL'
    if isinstance(value, (bool, np.bool_)):
        return '1' if value else '0'
    # Render the stored number, never a subclass's display text (e.g. IntEnum).
    # Retain NumPy precision rather than widening a float32 to Python float.
    if isinstance(value, (np.integer, np.floating)):
        if isinstance(value, np.timedelta64):
            raise TypeError('Unsupported SQL parameter type: timedelta64')
        value = value.dtype.type(value)
        if isinstance(value, np.floating) and not np.isfinite(value):
            raise ValueError('Non-finite SQL numeric parameters are unsupported')
        return str(value)
    if isinstance(value, int):
        return int.__repr__(value)
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError('Non-finite SQL numeric parameters are unsupported')
        return float.__repr__(value)
    if isinstance(value, Decimal):
        value = Decimal(value)
        if not value.is_finite():
            raise ValueError('Non-finite SQL numeric parameters are unsupported')
        parts = value.as_tuple()
        exponent = cast(int, parts.exponent)
        digits = len(parts.digits)
        length = parts.sign + (digits + exponent if exponent >= 0 else max(digits + exponent, 1) + 1 - exponent)
        if length > _MAX_DECIMAL_LITERAL_CHARS:
            raise ValueError('Decimal SQL literal exceeds the 4096-character expansion budget')
        # Scientific notation is a floating-point token in MatrixOne SQL.
        # Preserve exact decimal comparison/storage without context rounding.
        return format(value, 'f')
    if isinstance(value, (bytes, bytearray, memoryview)):
        return "X'%s'" % bytes(value).hex()
    if isinstance(value, timedelta):
        value = _timedelta_text(value)
    elif isinstance(value, dict):
        value = json.dumps(value, default=_json_scalar, allow_nan=False)
    elif isinstance(value, (list, tuple)):
        value = json.dumps(value, separators=(',', ':'), default=_json_scalar, allow_nan=False)
    # Call the base encoders directly. A display override can produce a
    # different, valid key. datetime must precede its base class date.
    elif isinstance(value, datetime):
        value = _datetime_text(value)
    elif isinstance(value, date):
        value = date.isoformat(value)
    elif isinstance(value, time):
        value = time.isoformat(value)
    elif isinstance(value, UUID):
        value = UUID.__str__(value)
    if not isinstance(value, str):
        raise TypeError('Unsupported SQL parameter type: %s' % type(value).__name__)
    # A quoted backslash has different meanings across NO_BACKSLASH_ESCAPES.
    # Hex text also keeps NUL out of SQL/driver strings and works in both modes.
    if '\\' in value or '\x00' in value:
        return "CONVERT(X'%s' USING utf8mb4)" % value.encode('utf-8').hex()
    return "'%s'" % value.replace("'", "''")


def _quoted_or_comment_end(sql, i, modes, *, require_closed=False):
    """Return the exclusive end of an opaque SQL token, or None for code."""
    char = sql[i]
    if char == '$':
        opener = _DOLLAR_TAG.match(sql, i)
        if opener:
            delimiter = opener.group()
            end = sql.find('$', opener.end())
            # MatrixOne ends the body at the first dollar, then validates
            # its tag. Searching for a later matching delimiter differs.
            if end < 0 or not sql.startswith(delimiter, end):
                raise ValueError('Unterminated or mismatched SQL dollar string')
            return end + len(delimiter)
    if char in ("'", '"', '`'):
        quote = char
        i += 1
        while i < len(sql):
            identifier = quote == '`' or (quote == '"' and 'ANSI_QUOTES' in modes)
            if sql[i] == '\\' and not identifier and 'NO_BACKSLASH_ESCAPES' not in modes:
                i += 2
            elif sql[i] == quote:
                i += 1
                if i < len(sql) and sql[i] == quote:
                    i += 1
                else:
                    break
            else:
                i += 1
        else:
            if require_closed:
                raise ValueError('Unterminated quote in projection')
        return i
    if (
        char == '#'
        or (char == '/' and sql.startswith('//', i))
        or (char == '-' and sql.startswith('--', i) and (i + 2 == len(sql) or sql[i + 2].isspace()))
    ):
        end = sql.find('\n', i)
        return len(sql) if end < 0 else end
    if char == '/' and sql.startswith('/*', i) and not sql.startswith('/*!', i):
        end = sql.find('*/', i + 2)
        return len(sql) if end < 0 else end + 2
    return None


def substitute_parameters(sql, params, *, sql_mode='', qmark_only=False):
    """Render data once; qmark-only builders retain raw SQL modulo expressions."""
    if params is None:
        return sql
    named = isinstance(params, dict)
    if not named and not isinstance(params, (tuple, list)):
        raise TypeError('SQL parameters must be a mapping, tuple or list')
    # Even without binds, dollar strings and executable comments need validation.
    if not params and not any(marker in sql for marker in ('?', '%s', ':', '$', '/*!')):
        return sql
    tokens = _SQL_TOKEN_WITH_DOLLARS if '$' in sql else _SQL_TOKEN
    values = None if named else iter(params)
    used = set()
    modes = {mode.strip().upper() for mode in sql_mode.split(',')}
    output = []
    i = start = 0
    while token := tokens.search(sql, i):
        i = token.start()
        char = sql[i]
        if not named and (char == '?' or (not qmark_only and char == '%' and sql.startswith('%s', i))):
            try:
                value = next(values)
            except StopIteration as error:
                raise ValueError('Not enough SQL parameters') from error
            output.append(sql[start:i])
            output.append(sql_literal(value))
            i += 1 if char == '?' else 2
            start = i
            continue
        if named and char == ':' and (i == 0 or sql[i - 1] != ':'):
            match = _NAME.match(sql, i + 1)
            if match:
                key = match.group()
                if key not in params:
                    raise ValueError('Missing named SQL parameter: %s' % key)
                output.append(sql[start:i])
                output.append(sql_literal(params[key]))
                used.add(key)
                start = i = match.end()
                continue
        end = _quoted_or_comment_end(sql, i, modes)
        if end is not None:
            i = end
            continue
        if sql.startswith('/*!', i):
            i += 3
            if i < len(sql) and '0' <= sql[i] <= '9':
                version = sql[i : i + 5]
                if len(version) != 5 or any(ch < '0' or ch > '9' for ch in version):
                    raise ValueError('Invalid SQL executable-comment version')
                i += 5
            continue
        i = token.end()
    output.append(sql[start:])
    if named:
        if set(params) != used:
            raise ValueError('Unused named SQL parameters: %s' % sorted(set(params) - used))
    else:
        try:
            next(values)
        except StopIteration:
            pass
        else:
            raise ValueError('Too many SQL parameters')
    return ''.join(output)


def sql_string_token(value, *, context='LOAD') -> str:
    """Render a grammar STRING, rejecting SQL-mode-dependent escapes.

    LOAD's STRING positions cannot use CAST/hex or dollar-quoted expressions.
    Inline data containing backslashes must use a caller-owned input file;
    paths/options themselves must not contain backslashes or NUL bytes.
    """
    if not isinstance(value, str) or '\x00' in value or '\\' in value:
        advice = '; use a file for such inline data' if context == 'LOAD' else ''
        raise ValueError(context + ' string tokens require text without NUL or backslashes' + advice)
    return "'" + value.replace("'", "''") + "'"


def string_grammar_token(value, *, context="Fulltext search term"):
    """Render a STRING token for AGAINST/SHOW LIKE/PICK, independent of sql_mode.

    NUL and combined backslash/dollar input cannot be represented safely by
    the supported server lexer and are rejected before query execution.
    """
    if not isinstance(value, str):
        raise TypeError(f'{context} must be a string')
    if '\x00' in value or ('\\' in value and '$' in value):
        raise ValueError(f'{context} cannot contain NUL or both backslash and dollar')
    if '\\' in value:
        return '$sdk$' + value + '$sdk$'
    return sql_string_token(value)
