# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.
"""Validate scalar DATA BRANCH PICK keys using the source column's domain."""

import re
from collections.abc import Mapping
from datetime import date, time, timedelta
from decimal import Decimal, InvalidOperation
from numbers import Integral
from uuid import UUID

import numpy as np

from ._sql_literals import sql_literal, string_grammar_token, timedelta_text, validate_grammar_string
from ._utils import rows_from_result
from .exceptions import BranchError


def pick_keys(keys):
    """Consume once and reject invalid input before the metadata read."""
    binary = (bytes, bytearray, memoryview)
    if isinstance(keys, (str, Mapping, *binary)):
        raise BranchError('PICK requires a nonempty iterable of scalar keys')
    try:
        values = tuple(keys)
        for key in values:
            if isinstance(key, binary):
                raise BranchError('PICK does not support binary keys')
            if key is None or isinstance(key, (tuple, list, Mapping)):
                raise BranchError('PICK requires non-null scalar keys')
            if isinstance(key, str):
                validate_grammar_string(key, 'PICK key')
    except (TypeError, ValueError) as exc:
        raise BranchError(str(exc)) from exc
    if not values:
        raise BranchError('PICK requires at least one key')
    return values


# The server accepts these four wire formats. UUID(text) also accepts
# misplaced separators and repeated braces, silently repairing invalid keys.
_UUID = r'[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}'
_UUID_TEXT = re.compile(rf'(?:[0-9a-f]{{32}}|(?:urn:uuid:)?{_UUID}|\{{{_UUID}\}})', re.ASCII | re.I)
_CLOCK = re.compile(r'(-?)([0-9]{1,3}):([0-5][0-9]):([0-5][0-9])(?:\.([0-9]+))?')
_DECIMAL = re.compile(r'[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?')
_BITS = {'tinyint': 8, 'smallint': 16, 'mediumint': 24, 'int': 32, 'bigint': 64}


def _uuid(key):
    if isinstance(key, UUID):
        return str(key)
    if isinstance(key, str) and _UUID_TEXT.fullmatch(key):
        return key
    raise BranchError('Invalid UUID primary key for PICK')


def _text(key):
    if isinstance(key, bool) or not isinstance(key, (str, Integral)):
        raise BranchError('PICK text keys require strings or integers')
    return key if isinstance(key, str) else int(key)


def _integer(key, lower, upper):
    if not isinstance(key, Integral):
        raise BranchError('PICK requires an integer primary key')
    value = int(key)
    if not lower <= value < upper:
        raise BranchError('PICK requires an in-range integer primary key')
    return value


def _temporal(key, kind, scale):
    if isinstance(key, timedelta):
        key = timedelta_text(key)
    elif isinstance(key, (date, time)):
        key = str(key)
    if not isinstance(key, str):
        raise ValueError
    if kind != 'time':
        day, sep, clock = key.partition(' ')
        if date.fromisoformat(day).isoformat() != day:
            raise ValueError
        if kind == 'date':
            if sep or scale:
                raise ValueError
            return day
    else:
        clock = key
    match = _CLOCK.fullmatch(clock)
    if not match:
        raise ValueError
    sign, hours, minutes, seconds, fraction = match.groups()
    if kind != 'time' and (sign or len(hours) != 2 or int(hours) > 23):
        raise ValueError
    fraction = (fraction or '').rstrip('0')
    if len(fraction) > scale:
        raise ValueError
    prefix = '' if kind == 'time' else day + ' '
    suffix = '.' + fraction if fraction else ''
    return f'{prefix}{sign}{hours.zfill(2)}:{minutes}:{seconds}{suffix}'


def _decimal(key, precision, scale):
    if not isinstance(key, (str, Decimal, Integral, float, np.floating, np.bool_)):
        raise BranchError('Invalid DECIMAL primary key for PICK')
    text = str(int(key)) if isinstance(key, (Integral, np.bool_)) else str(key).strip()
    if not _DECIMAL.fullmatch(text):
        raise BranchError('Invalid DECIMAL primary key for PICK')
    value = Decimal(text)
    if not value.is_finite():
        raise BranchError('Invalid DECIMAL primary key for PICK')
    if not value:
        return 0
    # Tuple inspection is exact even under a low-precision Python context.
    _, digits, exponent = value.as_tuple()
    excess = -scale - exponent
    if value.adjusted() >= precision - scale or (excess > 0 and any(digits[-excess:])):
        raise BranchError('PICK key cannot be represented exactly by the DECIMAL primary key')
    return Decimal(format(value, f'.{scale}f'))


def _validator(kind):
    """Resolve one validator per batch, including 4.2.9 storage widths."""
    if kind in ('bool', 'boolean', 'bool(0)', 'boolean(0)'):
        return lambda key: _integer(key, 0, 2)
    if kind in ('uuid', 'uuid(0)'):
        return _uuid
    if re.fullmatch(r'(?:var)?char(?:\([0-9]+\))?', kind):
        return _text
    integer = re.fullmatch(r'(tinyint|smallint|mediumint|int|bigint|bit)( unsigned)?(?:\(([0-9]{1,2})\))?', kind)
    if integer:
        name, unsigned, width = integer.groups()
        bits = int(width or _BITS.get(name, 0))
        if name == 'bit':
            if 1 <= bits <= 64:
                return lambda key: _integer(key, 0, 1 << bits)
        elif bits == _BITS[name] or (name == 'int' and bits == 24):
            bound = 1 << (bits if unsigned else bits - 1)
            return lambda key: _integer(key, 0 if unsigned else -bound, bound)
    temporal = re.fullmatch(r'(date|time|datetime|timestamp)(?:\(([0-6])\))?', kind)
    if temporal:
        scale = int(temporal[2] or 0)
        return lambda key: _temporal(key, temporal[1], scale)
    decimal = re.fullmatch(r'(?:decimal|numeric)\(([0-9]{1,2}),\s*([0-9]{1,2})\)(?: unsigned)?(?: zerofill)?', kind)
    if decimal:
        precision, scale = map(int, decimal.groups())
        if 0 <= scale <= precision <= 76:
            return lambda key: _decimal(key, precision, scale)
    raise BranchError('Unsupported primary key type for PICK: ' + kind.split('(')[0])


def render_keys(result, keys):
    rows = rows_from_result(result)
    if len(rows) != 1 or len(rows[0]) < 2 or not isinstance(rows[0][1], str):
        raise BranchError('Cannot determine the scalar primary key type for PICK')
    kind = rows[0][1].strip().lower()
    validate = _validator(kind)
    try:
        values = map(validate, keys)
        return ', '.join(
            string_grammar_token(value, context='PICK key') if isinstance(value, str) else sql_literal(value)
            for value in values
        )
    except (TypeError, ValueError, InvalidOperation) as exc:
        domain = 'temporal' if kind.startswith(('time', 'date')) else 'numeric'
        raise BranchError(f'Invalid or lossy {domain} primary key for PICK') from exc
