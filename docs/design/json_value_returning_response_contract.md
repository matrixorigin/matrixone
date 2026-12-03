# JSON_VALUE RETURNING and response contract

For [issue #28037](https://github.com/matrixorigin/matrixone/issues/28037), a
call with `RETURNING`, `ON EMPTY`, or `ON ERROR` binds to overload 2 with
seven internal arguments. They carry the document, path, target type, and
each response mode with its typed default. The default result type is
nullable `VARCHAR(512)` in `utf8mb4_bin`. The binder validates DEFAULT literals
even when no row takes that response.

A missing match uses ON EMPTY. Multiple matches and strict conversion failures
use ON ERROR. Handled conversion failures report one warning per evaluated row.
Malformed documents, excessive depth, and invalid paths are statement errors.
A NULL path returns SQL NULL. Overload 2 validates a non-NULL path even when
the document is SQL NULL. A matched JSON null also returns SQL NULL.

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
