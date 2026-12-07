# JSON_VALUE RETURNING and response contract

For [issue #28037](https://github.com/matrixorigin/matrixone/issues/28037), a
call with `RETURNING`, `ON EMPTY`, or `ON ERROR` binds to overload 2 with
seven internal arguments. They carry the document, path, target type, and
each response mode with its typed default. The default result type is
nullable `VARCHAR(512)` in `utf8mb4_bin`. Binding checks the document's SQL
type, parses literal paths, and validates DEFAULT literals before execution.
The document can be JSON, a SQL string, or NULL. Evaluating a non-NULL
binary string as a document raises a charset error.

A missing match uses ON EMPTY. Multiple distinct matches and conversion
failures use ON ERROR. When a recursive path revisits a node, it counts once.
Traversal stops at the second distinct node. If the query is canceled while
walking the path, execution returns that cancellation as a statement error.
The conversion follows the extracted JSON domain. For example,
SIGNED rounds a JSON double to the nearest integer with ties to even and
requires a complete base-ten integer in a JSON string. Text documents
use the MySQL 8.0 floating-point decoder for approximate JSON numbers.
Stored JSON keeps the number domain already present in its binary value.
FLOAT narrows the decoded double once. A DEFAULT for FLOAT is checked
against its finite range during binding.
The binder converts each DEFAULT once and puts the typed value in the plan.
A typed TIME default converted to DATE or DATETIME uses the session's
statement date at binding. A string DEFAULT with an explicit datetime offset
is normalized to the session time zone when bound to TIME or DATETIME.

At runtime, DATETIME extraction stores the wall time as a microsecond count.
It drops the source offset, so materializing the result in a derived table
cannot normalize it to the session time zone as MySQL does. Preserving this
per-row offset is tracked in [issue #33998](https://github.com/matrixorigin/matrixone/issues/33998).

The response behavior is checked against MySQL 8.0.46. Handled malformed JSON
text reports one warning per evaluated row. Handled type conversion failures
return the requested fallback without a warning. Excessive depth, invalid
paths and corrupt stored JSON are statement errors. A NULL path or a matched
JSON null returns SQL NULL. MatrixOne also supports expression-valued paths
and validates each non-NULL path before evaluating the document.

Character results use a MatrixOne collation identity. Without a charset
clause they use `utf8mb4_bin`. With a charset clause they use the requested
charset's supported default. Charset admission uses MatrixOne's SQL
collation catalog, where ASCII is currently unavailable. Scalar comparison
follows that identity's
MatrixOne implementation. A BINARY result without a length uses the
existing MatrixOne BLOB field type in the MySQL protocol. Shared collation
behavior and protocol field type codes are separate compatibility work.

## Execution and upgrade

Two-argument calls retain their legacy overloads, result type, and execution
kernel. That kernel returns SQL NULL before parsing either argument when
either input is NULL. Overload 2 validates binary JSON before following
stored offsets. It uses the generic vector evaluator and its row selection.
Optimizing validation and traversal for general `T_json` vectors is separate
RFC work.

For a shutdown upgrade, stop all services, replace their binaries, and
restart with the existing data. The catalog and RPC keep their existing
expression representation. Views rebind from stored SQL and existing
capability floors continue to apply. Mixed-version operation, old-node
rejoin, and downgrade are outside the upgrade contract. The restart regression
covers persisted expressions and snapshot restore with one binary.
