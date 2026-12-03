"""Shared internal utilities for MatrixOne SDK modules."""

from typing import Optional, Union, Type

try:
    from sqlalchemy import Table
    from sqlalchemy.orm import DeclarativeMeta as _unused  # noqa: F401

    SQLALCHEMY_AVAILABLE = True
except ImportError:
    SQLALCHEMY_AVAILABLE = False


def get_table_name(table: Union[str, Type], *, quoted=False) -> str:
    """Extract table name from string or ORM model.

    Supports:
    - "table_name"
    - "db.table_name"
    - ORM model's resolved table name and schema for db.table
    """
    from ._sql_literals import sql_identifier, sql_object_name

    if isinstance(table, str):
        return sql_object_name(table, qualified=True) if quoted else table
    if SQLALCHEMY_AVAILABLE:
        mapped_table = getattr(table, '__table__', None)
        if isinstance(mapped_table, Table):
            if quoted:
                name = sql_identifier(mapped_table.name)
                return sql_identifier(mapped_table.schema) + '.' + name if mapped_table.schema else name
            return mapped_table.fullname
    if SQLALCHEMY_AVAILABLE and hasattr(table, '__tablename__'):
        name = table.__tablename__
        if hasattr(table, '__table_args__'):
            args = table.__table_args__
            if isinstance(args, dict) and 'schema' in args:
                return (
                    sql_identifier(args['schema']) + '.' + sql_identifier(name)
                    if quoted
                    else f"{args['schema']}.{name}"
                )
        return sql_identifier(name) if quoted else name
    raise ValueError(f"Invalid table parameter: {table}. Expected string or ORM model.")


def require_non_empty(value: str, param_name: str) -> str:
    """Validate that a string parameter is non-empty."""
    if not value:
        raise ValueError(f"{param_name} must be a non-empty string")
    return value


# Client.execute() is documented as per-statement autocommit and must not
# send a server BEGIN: MatrixOne rejects a large, growing set of DDL/DCL
# inside an explicit transaction (20101). Only a short allowlist of
# transactional DML uses engine.begin(); everything else is routed onto a
# STATEMENT_AUTOCOMMIT checkout that is switched to server autocommit for
# that statement. No engine-level BEGIN is installed; only client.session()
# starts server transactions.
# Classification is a bounded linear scan, not a regex: every user query
# passes through it, so it must not backtrack.
#
# The historical cases (DATA BRANCH MERGE/PICK, ALTER TABLE/TRUNCATE,
# CREATE SEQUENCE, ACCOUNT admin) are a subset of this default.


def _skip_space_and_comments(sql: str, pos: int) -> int:
    """Advance past whitespace and MatrixOne comments, returning the index of
    the next meaningful character.

    Mirrors pkg/sql/parsers/dialect/mysql/scanner.go: `/* ... */` block
    comments are inert, `// ...` and `# ...` are line comments, `-- ...` is a
    line comment only when the dashes are followed by whitespace or
    end-of-line. `/*! ... */` is an executable MySQL comment: the scanner
    steps inside (skipping an optional 5-digit version) because the server
    executes its contents. Its `*/` terminator is likewise transparent; that
    can only affect leading-word matching for statements that are invalid SQL
    either way. A comment that never terminates consumes the rest of the
    string.
    """
    n = len(sql)
    while pos < n:
        ch = sql[pos]
        if ch.isspace():
            pos += 1
            continue
        if sql.startswith("/*!", pos):
            pos += 3
            if sql[pos : pos + 5].isdigit():
                pos += 5
            continue
        if sql.startswith("*/", pos):
            # terminator of an enclosing executable comment; transparent
            pos += 2
            continue
        if sql.startswith("/*", pos):
            end = sql.find("*/", pos + 2)
            if end == -1:
                return n
            pos = end + 2
            continue
        if sql.startswith("--", pos) and (pos + 2 == n or sql[pos + 2].isspace()):
            end = sql.find("\n", pos + 2)
            if end == -1:
                return n
            pos = end + 1
            continue
        if sql.startswith("//", pos):
            end = sql.find("\n", pos + 2)
            if end == -1:
                return n
            pos = end + 1
            continue
        if ch == "#":
            end = sql.find("\n", pos + 1)
            if end == -1:
                return n
            pos = end + 1
            continue
        break
    return pos


def _read_word(sql: str, pos: int) -> tuple:
    """Read one SQL word ([A-Za-z0-9_$]*) starting at pos; return (word, next)."""
    n = len(sql)
    end = pos
    while end < n and (sql[end].isalnum() or sql[end] in "_$"):
        end += 1
    return sql[pos:end], end


# Standalone execute() may start a server transaction only for these.
_TRANSACTIONAL_DML_LEADERS = frozenset(
    {
        'select',
        'insert',
        'update',
        'delete',
        'replace',
        'load',
        'with',
    }
)


def _statement_text(sql):
    if isinstance(sql, str):
        return sql
    from sqlalchemy.sql.ddl import DDL
    from sqlalchemy.sql.elements import TextClause

    if isinstance(sql, TextClause):
        return sql.text
    if isinstance(sql, DDL):
        return sql.statement
    return None


def _leading_sql_words(sql, n: int = 1):
    """Return up to n leading keywords, or None if *sql* is not textual."""
    sql = _statement_text(sql)
    if sql is None:
        return None
    if not sql:
        return []
    pos = 0
    words = []
    for _ in range(n):
        pos = _skip_space_and_comments(sql, pos)
        word, pos = _read_word(sql, pos)
        if not word:
            break
        words.append(word.lower())
    return words


def is_transactional_dml(sql: Optional[str]) -> bool:
    """True for the short DML allowlist that may use engine.begin()."""
    words = _leading_sql_words(sql, 1)
    return bool(words) and words[0] in _TRANSACTIONAL_DML_LEADERS


def is_non_transactional_statement(sql: Optional[str]) -> bool:
    """True when Client.execute() must not start a server transaction.

    Leading and inter-keyword whitespace/comments are consumed with the
    server's lexical rules, so "data /* trace */ branch merge ...",
    "// trace\\ndata branch merge ..." and "/*! data branch merge src into
    dst */" (MySQL executable comment) classify like the server executes
    them, while a MERGE/PICK-shaped phrase sitting only inside an inert
    comment (e.g. "-- data branch merge a into b\\nSELECT 1") does not.

    Typed SQLAlchemy Core constructs (select/insert/...) are not standalone
    SQL text and keep the SQLAlchemy execution path.
    """
    words = _leading_sql_words(sql, 1)
    if words is None:
        return False
    return not is_transactional_dml(sql)


def _set_identifier(sql, pos, ansi_quotes):
    delimiter = sql[pos:pos + 1]
    if delimiter == '`' or (ansi_quotes and delimiter == '"'):
        word, end = _read_word(sql, pos + 1)
        if sql.startswith(delimiter, end):
            return word, end + 1
        return '', pos
    return _read_word(sql, pos)


def _set_target_is_session_autocommit(sql: str, pos: int, ansi_quotes: bool) -> bool:
    """True when the SET-list item at *pos* assigns the session autocommit."""
    system_variable = sql.startswith('@@', pos)
    if system_variable:
        pos = _skip_space_and_comments(sql, pos + 2)
    elif sql.startswith('@', pos):
        return False  # user variable, e.g. SET @autocommit = 1
    name, pos = _set_identifier(sql, pos, ansi_quotes)
    pos = _skip_space_and_comments(sql, pos)
    if name.lower() in ('local', 'session'):
        if system_variable:
            if not sql.startswith('.', pos):
                return False
            pos = _skip_space_and_comments(sql, pos + 1)
        name, pos = _set_identifier(sql, pos, ansi_quotes)
        pos = _skip_space_and_comments(sql, pos)
    return name.lower() == 'autocommit' and sql.startswith(('=', ':='), pos)


def _next_set_item(sql: str, pos: int, ansi_quotes: bool, backslash_escapes: bool):
    """Index after the next top-level comma of a SET list, or None at the end.

    Quoted strings, backquoted identifiers, parentheses and comments are
    skipped so commas inside values do not start a new assignment.
    """
    n = len(sql)
    depth = 0
    while True:
        pos = _skip_space_and_comments(sql, pos)
        if pos >= n:
            return None
        ch = sql[pos]
        if ch in '\'"`':
            is_string = ch == "'" or (ch == '"' and not ansi_quotes)
            pos += 1
            while pos < n:
                if sql[pos] == '\\' and is_string and backslash_escapes:
                    pos += 2
                    continue
                if sql[pos] == ch:
                    if sql.startswith(ch * 2, pos):
                        pos += 2
                        continue
                    break
                pos += 1
            pos += 1
            continue
        if ch == '(':
            depth += 1
        elif ch == ')':
            depth = max(depth - 1, 0)
        elif ch == ',' and depth == 0:
            return pos + 1
        elif ch == ';' and depth == 0:
            return None
        pos += 1


def sets_session_autocommit(sql, sql_mode='') -> bool:
    """Recognize assignments to the checkout's own autocommit variable.

    MatrixOne's SET accepts a comma-separated assignment list, so every item
    is checked, e.g. ``SET @probe = 1, autocommit = 1``.
    """
    sql = _statement_text(sql)
    if not sql:
        return False
    leader, pos = _read_word(sql, _skip_space_and_comments(sql, 0))
    if leader.lower() != 'set':
        return False
    modes = {token.strip().upper() for token in sql_mode.split(',')}
    ansi_quotes = bool(modes & {'ANSI', 'ANSI_QUOTES'})
    backslash_escapes = 'NO_BACKSLASH_ESCAPES' not in modes
    while pos is not None:
        pos = _skip_space_and_comments(sql, pos)
        if _set_target_is_session_autocommit(sql, pos, ansi_quotes):
            return True
        pos = _next_set_item(sql, pos, ansi_quotes, backslash_escapes)
    return False


def discard_unrestored_connection(conn):
    """Remove an unrestorable checkout and terminate it without pool reset IO.

    Detach before termination: SQLAlchemy 1.4 invalidate listeners can raise
    before disposal. Invalidation alone after detach does not close the DBAPI
    handle, so retain and terminate it even if a detach callback raises.
    """
    if conn.closed or conn.invalidated:
        return
    proxy = conn.connection
    raw = getattr(proxy, "dbapi_connection", None)
    if raw is None:  # SQLAlchemy < 1.4.24
        raw = proxy.connection
    try:
        conn.detach()
    finally:
        try:
            conn.dialect.do_terminate(raw)
        finally:
            conn.invalidate()


def result_returns_rows(result):
    """CursorResult declares its shape; ORM row results expose keys/fetchall."""
    declared = getattr(result, 'returns_rows', None)
    if declared is not None:
        return bool(declared)
    return callable(getattr(result, 'keys', None)) and callable(getattr(result, 'fetchall', None))


def rows_from_result(result):
    """Read a manager-owned result from buffered Client or SQLAlchemy Session."""
    if result is None:
        return []
    rows = getattr(result, 'rows', None)
    return rows if rows is not None else result.fetchall()


def stage_file_uri(name, filename):
    """Encode a logical Stage identifier while preserving legacy filename syntax."""
    import re
    from urllib.parse import quote
    from ._sql_literals import sql_identifier

    sql_identifier(name)  # Shared identifier bounds/NUL validation.
    root = 'stage://' + name if re.fullmatch(r'[A-Za-z0-9_.-]+', name) else 'stage:///' + quote(name, safe='')
    return root + '/' + filename

def set_needs_sql_mode(sql):
    statement = _statement_text(sql)
    return bool(statement and ('"' in statement or '\\' in statement)
                and _leading_sql_words(statement) == ['set'])


def preserves_session_autocommit(sql, sql_mode=''):
    """Run variable inspection and explicit assignments with the checkout's setting."""
    words = _leading_sql_words(sql, 3) or []
    return (words[:2] == ['show', 'variables']
            or words[:3] in (['show', 'session', 'variables'], ['show', 'local', 'variables'])
            or sets_session_autocommit(sql, sql_mode))
