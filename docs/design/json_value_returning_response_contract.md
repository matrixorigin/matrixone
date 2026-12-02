# JSON_VALUE RETURNING and response contract

Implements [issue #28037](https://github.com/matrixorigin/matrixone/issues/28037).

## Contract

`JSON_VALUE` accepts a document and path, with optional `RETURNING`, `ON EMPTY`,
and `ON ERROR` clauses. MatrixOne keeps its existing extension that permits an
expression (including a prepared marker) as the path. In the clause-bearing
form, a NULL path returns SQL NULL, and every non-NULL path is validated before
the SQL NULL document shortcut. An invalid path remains a statement error. Bare
two-argument calls preserve the legacy SQL NULL document shortcut, including
when the supplied path is invalid. The new grammar accepts the same expression
path as the legacy form.

For clause-bearing calls, the default return type is nullable `VARCHAR(512)`
in `utf8mb4_bin`. Bare two-argument overloads 0/1 retain their legacy unbounded
VARCHAR metadata and text behavior. Supported
explicit targets are `CHAR`, `BINARY`, `SIGNED`, `UNSIGNED`, `DECIMAL`, `FLOAT`,
`DOUBLE`, `DATE`, `TIME`, `DATETIME`, `YEAR`, and `JSON`. `DEFAULT` values are
signed literals and are converted and validated while binding/preparing the
statement. A default NULL, expression, column, or parameter is rejected.

The extraction state is separated from response policy. A row can be SQL NULL,
path NULL, empty, a single JSON value, multiple values, or an error. Empty
rows use `ON EMPTY`. Multiple matches and value conversion errors use
`ON ERROR`. Malformed source JSON, invalid paths, and excessive JSON depth
are statement errors. After the clause-form path check, SQL NULL documents and
JSON null values return SQL NULL directly.

For a single scalar match, explicit character targets return canonical text
(strings are unquoted), `RETURNING JSON` preserves JSON values, and
numeric/temporal targets use strict conversion. The omitted `RETURNING` form
keeps the legacy text behavior for composite values. A composite value selected
by an explicit scalar target, or a conversion that exceeds the target or loses
data, is an `ON ERROR` event rather than a silently truncated value.

## Plan representation

The parser attaches JSON_VALUE clauses to the function expression. The AST
retains the document, path, target type, and both response policies. Its formatter preserves an omitted
target so reparsing retains `VARCHAR(512)` rather than an explicit `CHAR(512)`,
and preserves explicit policies. The binder keeps an expression with no
`RETURNING`, `ON EMPTY`, or `ON ERROR` clause on the existing two-argument
JSON_VALUE overload. When any new clause is present, it lowers the expression
to an internal seven-argument JSON_VALUE overload. The target type is carried
by the existing plan `Expr_T`. Response modes are integer constants and
validated defaults are typed constants. The internal overload is not reachable
through the public grammar, and no protobuf change is required.

The executor performs extraction first and applies the selected policy per row.
It does not use a limiting ordinary cast for a document or prepared value. The
function is nullable. The generic evaluator supplies only selected rows, and
conversion failures handled by NULL or DEFAULT emit one warning per evaluated
row through the statement warning sink.

## Shutdown upgrade

Follow MatrixOne's [shutdown-upgrade contract](../../.agents/skills/mo-dev/references/upgrade-compatibility.md).
Stop all services, replace their binaries, and restart with the existing
data. Mixed-version operation, old-node rejoin, and downgrade are outside
this contract.

Overloads 0 and 1 keep their execution path and result metadata. Stored
generated values keep their materialized values across restart. Views rebind
from the stored SQL, which preserves whether RETURNING was omitted. The
catalog and RPC use the existing expression representation. Independent
capability floors still apply, including the v129 opaque-JSON text contract
for JSON-typed inputs.

The restart regression exercises persisted defaults, generated columns,
indexes, views, and snapshot restore using the same binary. Supported-release
upgrade qualification uses data created by a pinned supported release.
