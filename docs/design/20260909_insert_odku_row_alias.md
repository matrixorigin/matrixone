# INSERT ODKU row aliases: design approval

- Original design approval: #29202; implementation review covers the compatibility and acceptance updates below
- Tracking issue: https://github.com/matrixorigin/matrixone/issues/28160
- Original implementation PR: https://github.com/matrixorigin/matrixone/pull/28439
- Compatibility baseline: `main@e9bfd9bbdde3b2a66b36fb9f1f39b0d4e31749f5` (2026-09-21)
- Historical eager-evaluation control: implementation PR #28439 at
  `dd2b0b38f056ac56671a5d78c9de33b68b06ef07`
- Scope: MySQL-compatible `INSERT ... VALUES/SET ... AS row_alias[(column_alias, ...)]`
- Oracle: MySQL 8.4 grammar and `insert_update.test`
- Frozen legacy corpus: `legacy-odku-v1` below, pinned to the compatibility baseline and file blobs.

The implementation must satisfy the parser, planner, integration, and BVT
gates below before becoming Ready. Exact-head CI and maintainer review of
this design revision gate merge. Deployment rehearsal and compatibility QA
follow the merge as part of the QA handoff for #28160.

## Decision requested

Approve the following restricted contract for the first implementation:

1. Keep the row alias in the INSERT AST and create a statement-local mapping
   only after the target table and effective INSERT columns are known.
2. Bind `row_alias.column` to the immutable incoming-row identity and
   `target.column` to the target-row identity. Apply the subquery gate in
   decision 5 before binding any nested scope in a row-alias RHS.
3. Remap by target-column identity after generated/default projection is built.
   A generated column may occupy an incoming alias-mapping slot and its
   materialized generated value may be read through the row alias. The source
   value for that slot must be `DEFAULT`; an explicit non-`DEFAULT` value is
   rejected. The same rule applies to an ODKU assignment whose target is a
   generated column: `DEFAULT` is allowed, any other value is rejected. Never
   use a source-array position, expose hidden columns, mutate catalog metadata,
   or persist execution values.
4. Keep `VALUES(column)` semantics and diagnostics unchanged. The feature adds
   no catalog field, plan operator, protobuf field, protocol capability,
   feature flag, or persisted state.
5. Treat duplicate-key arbitration as the boundary for every UPDATE-only RHS.
   The first implementation supports row-alias RHS expressions only when their
   expression tree contains no subquery. A row-alias RHS containing any
   scalar, `EXISTS`, `IN`, nested, or other subquery is rejected before key
   lookup, flattening, or build-side execution. This applies to both keyed and
   no-key targets. `OndupUpdateBinder.BindSubquery` also rejects subqueries
   introduced during SQL UDF expansion before they can be lowered or executed.
6. Preserve `main` behavior for legacy ODKU without a row alias, including
   direct expressions, `VALUES(column)`, uncorrelated subqueries, and the
   target-correlated forms supported by dependent execution since #30116.
   Legacy name resolution, result/error behavior, and no-key fallback follow
   `main` for every legacy shape.

The first implementation therefore chooses a conservative reject path. A
future lazy execution path may expand the row-alias subquery matrix only in a
separate approved design revision. An `ON` predicate cannot substitute for
that gate because the current join executor can materialize a subquery input
before duplicate-key arbitration.

## Supported and rejected matrix

“Direct” below means that the UPDATE RHS expression tree contains no `Subquery`
node. Function calls, casts, `CASE`, `NULL`, literals, and prepared markers are
direct expressions when they contain no subquery.

| Shape | Decision | Required terminal behavior |
|---|---|---|
| `VALUES (...) AS new` with direct `new.column` expressions | Supported | Candidate values reach the selected INSERT/UPDATE row exactly once |
| `SET ... AS new` with direct `new.column` expressions | Supported | Same identity and assignment-order guarantees as `VALUES` |
| `AS new(c1, c2, ...)` with a one-to-one visible target mapping | Supported | Invalid, duplicate, hidden, or count-mismatched names fail before execution; a generated target name is legal when its source slot is `DEFAULT` |
| An unqualified incoming alias column after `AS new(c1, ...)` | Supported when unique | It binds to the incoming identity; unknown or ambiguous names fail before execution |
| Qualified `target.column` in a direct RHS | Supported | It binds to the target identity; value visibility keeps the existing left-to-right ODKU assignment contract |
| `VALUES(column)` in legacy syntax | Supported unchanged | Existing result, error, and diagnostic semantics remain unchanged |
| Any subquery in a new row-alias ODKU RHS, including uncorrelated scalar/`EXISTS`/`IN`, correlated, nested, and multi-row forms | Rejected in this revision | `ErrUnsupportedDML` before key lookup/flatten/build; exact wire error is specified below; no target mutation and the connection remains usable |
| Legacy target-correlated ODKU subquery without a row alias | Supported where `main` supports it | Keep #30116 dependent execution, local name resolution, and the existing no-key behavior |
| Legacy uncorrelated ODKU subquery and other legacy forms without a row alias | Compatibility preserved | Result, error code/text, diagnostics, and state match the target `main` revision |
| No-key target with a direct row-alias RHS and generated-column `DEFAULT` | Supported boundary | Preserve generated slots while validating the alias mapping, accept `DEFAULT`, materialize the generated value, remap by target identity, discard the unreachable UPDATE arm, and perform the ordinary insert |
| No-key target with a row-alias RHS containing a subquery | Rejected by the same pre-binding gate | Return the row-alias subquery error without evaluating the unreachable subquery or partially inserting |
| `INSERT ... SELECT`, `VALUES ROW(...)`, `REPLACE`, `INSERT OVERWRITE` row-alias forms | Rejected | Parser/planner error with no partial target mutation |

The mapping-count rule is fixed before generated/default rewriting:

- With an explicit `INSERT` or `SET` target list, the effective source list is
  the user-listed visible target columns in their written order. Its width,
  the source tuple/assignment width, and an optional row-alias column-list
  width must agree. A generated column counts as one slot when it is listed
  with `DEFAULT`; it is removed only from the executable projection after the
  alias identity has been recorded.
- With an implicit `VALUES` list, the effective alias-mapping list is the
  table's non-hidden columns in table order, including generated columns. For
  a non-empty tuple, the tuple width and an optional alias column-list width
  must equal that effective width. `VALUES()` is the explicit all-default
  exception: its input tuple width is zero, while an optional alias column list
  still has the full effective width and maps names to every target identity.
  The default projection is materialized after that mapping is recorded, so an
  empty tuple does not become a zero-column alias mapping.
- Hidden columns never enter either effective list and cannot be named by an
  alias. A generated slot with any non-`DEFAULT` source expression, or an
  ODKU assignment other than `generated_col = DEFAULT`, is an invalid write and
  fails before any row is changed.

For example, this explicit generated-column slot is supported on the no-key
INSERT path and produces `(a, g) = (1, 2)`:

```sql
CREATE TABLE t(a INT, g INT GENERATED ALWAYS AS (a + 1) STORED);
INSERT INTO t(a, g) VALUES (1, DEFAULT) AS n(x, y)
  ON DUPLICATE KEY UPDATE a = n.x;
```

The corresponding implicit form keeps `g` in the source/alias width until the
`DEFAULT` rewrite, and `n.g` reads the materialized value. Replacing either
`DEFAULT` with an explicit value is a generated-column write and is rejected.

An empty tuple uses the same full-width alias mapping while supplying defaults
for every source column:

```sql
CREATE TABLE t(id INT PRIMARY KEY DEFAULT 1, b INT DEFAULT 7);
INSERT INTO t VALUES (1, 99);
INSERT INTO t VALUES () AS n(k, v)
  ON DUPLICATE KEY UPDATE b = n.v;
```

The candidate is `(1, 7)`, so the duplicate update stores `b = 7`. The input
tuple has width zero; `n(k, v)` still has two mapped identities. The same
exception applies when the full-width mapping includes a generated column;
the generated value is materialized from its default dependency before it is
read through the alias.

The row-alias subquery rejection is deliberate. For example:

```sql
CREATE TABLE t(id INT PRIMARY KEY, b INT);
CREATE TABLE s(y INT);
INSERT INTO s VALUES (10), (20);
INSERT INTO t VALUES (1, 5) AS new
  ON DUPLICATE KEY UPDATE b = new.b + (SELECT y FROM s);
```

With an empty `t`, a lazy future implementation could insert one row without
evaluating the UPDATE arm. The first implementation instead rejects the
row-alias shape before key lookup or flatten/build. The required terminal state
is: the specified unsupported-DML error, `t` unchanged, and a following
statement on the same connection succeeds. This closes both the empty-target
and duplicate-target cases; it does not claim that the current eager path is
safe.

The ordering is explicit. Parser syntax errors and structural row-alias
declaration errors (unknown, duplicate, hidden, or count-mismatched columns)
are reported first, except that `VALUES()` is allowed to have input width zero
when its optional alias list has the full effective mapping width. Generated-
column legality is then checked against the source/assignment expression:
`DEFAULT` is accepted, while a non-`DEFAULT` write is rejected before
execution. An AST-only walk rejects any RHS subquery before recursive
binding or the keyed/no-key decision. The binder applies the same rejection
if SQL UDF expansion introduces a subquery. A direct RHS enters ordinary
name and type binding. A row-alias INSERT on a no-key table validates the
UPDATE arm through the common binder and discards the unreachable action.
Prepare retains parameter ordinals from the original SQL AST.
Legacy statements use the existing `main` binding and fallback paths.

## Error contract

For a subquery in a new row-alias UPDATE RHS, the MySQL client receives
error number `20313` and SQLSTATE `HY000`. The server raises
`moerr.ErrUnsupportedDML` (internal code `20313`). Its `MySQLCode()` returns
`ER_UNKNOWN_ERROR` (`1105`), which tells the frontend to send the internal
code in the error packet. The client receives this exact message:

```text
unsupported DML: row-alias subqueries in on duplicate key update cannot be evaluated before duplicate-key action
```

The row-alias error also applies to subqueries introduced by SQL UDF
expansion. Legacy ODKU without an alias keeps `main`'s existing result and
error contract, including errors from dependent execution.

## Frozen baseline corpus and stateful acceptance oracle

`legacy-odku-v1` is a fixed comparison corpus, not a moving copy of whatever
happens to be in the test tree. Its compatibility baseline is exactly
`main@e9bfd9bbdde3b2a66b36fb9f1f39b0d4e31749f5`. The source fixtures are pinned
by both commit and blob:

- `test/distributed/cases/dml/insert/on_duplicate_key.sql`, blob
  `524d3c5da01055c0efdfe8fb93b2da75c23e2e9d`, SHA-256
  `20a146fdddc790dbc0cf694e2f3468c937f18810852ab6439dc5a4db92bd3639`;
  include the legacy direct/`VALUES()`/secondary-key, partitioned, no-op, and
  NULL cases from normal ranges 1–25, 43–89, 96–115, 145–180, and 190–214 of
  that blob. Lines 90–95 are a separate `@bvt:issue#4423` case, not part of
  the normal typed-multiset corpus: retain its lines 90–92 setup/statement and
  93–95 marker/result handling, then apply the runner's explicit BVT issue
  skip/expected-output classification.
- `test/distributed/cases/prepare/prepare.test`, blob
  `256b4b81406985b6794ec1cce58e5682ef02eab0`, SHA-256
  `bb526265ff9b7bb603eeb8140604741b506060517a74b1b7fe3ed300ac364cfc`;
  include the legacy `SET`/ODKU prepared cases from lines 282–319.
- `test/distributed/cases/function/row_count.sql`, blob
  `3bba97990bef1142c3bf417917b21a8427a8973c`, SHA-256
  `ab6df81eaf252b9f7469370539e00e44b5ea16d88634016877823e9b907737b8`;
  use lines 64–76 as the affected-row oracle for an insert, a changed ODKU
  duplicate, and a `CLIENT_FOUND_ROWS` no-op.

Each listed line range is an independent corpus case. The runner must create a
fresh schema/connection or apply the exact setup and cleanup surrounding that
range, including omitted `DROP`/`CREATE` statements needed by a range that
reuses names such as `t1` or `s1`; it must not concatenate the ranges into one
session. The setup/cleanup identity is recorded with the source blob. Result
sets without an explicit `ORDER BY` are compared as typed row multisets, not
by physical row order. In particular, split the `43–115` range at its
`t1` DROP/CREATE boundaries and at the issue case (`43–89`, `90–95`, and
`96–115`), split `145–180` at each partition/secondary-key fixture and
deallocate `s1` after its four executions, and run the `1–25` and `190–214`
ranges from their own fresh setup/cleanup. The prepared `282–319` range
likewise uses its `prepare_test` database and its included
`DEALLOCATE PREPARE` boundaries; no prepared name is carried into another
case.

The corpus also has this small deterministic control fixture for the legacy
statement shapes that the existing files do not isolate. The runner must set
and record `sql_mode = 'STRICT_TRANS_TABLES'` and the session autocommit mode
before each case, capture the protocol status flags described below, use the
same schema/seed on baseline and implementation, and compare
result rows, affected-row/OK-packet fields, error code, SQLSTATE, full message,
and table state. Result rows are compared as ordered rows only when the SQL
contains an explicit `ORDER BY`; otherwise compare typed row multisets. If the
server does not accept the requested mode, the case is `NOT_RUN`; it must not
silently use the server default.

```sql
DROP TABLE IF EXISTS odku_legacy_v1;
CREATE TABLE odku_legacy_v1 (
    id INT PRIMARY KEY,
    u INT UNIQUE,
    v INT NOT NULL
);
INSERT INTO odku_legacy_v1 VALUES (1, 10, 100), (2, 20, 200);

-- L1: direct keyed ODKU.
INSERT INTO odku_legacy_v1 VALUES (1, 11, 101)
    ON DUPLICATE KEY UPDATE v = v + 1;
-- L2: legacy VALUES(column) keyed ODKU.
INSERT INTO odku_legacy_v1 VALUES (1, 12, 102)
    ON DUPLICATE KEY UPDATE v = VALUES(v);
-- L3: legacy uncorrelated scalar subquery.
INSERT INTO odku_legacy_v1 VALUES (1, 13, 103)
    ON DUPLICATE KEY UPDATE v = (SELECT 13);
-- L4: legacy uncorrelated EXISTS subquery.
INSERT INTO odku_legacy_v1 VALUES (1, 14, 104)
    ON DUPLICATE KEY UPDATE v = IF(EXISTS (SELECT 1), VALUES(v), v);

DROP TABLE IF EXISTS odku_legacy_v1_nokey;
CREATE TABLE odku_legacy_v1_nokey (a INT, b INT);
-- L5: direct no-key fallback; the UPDATE arm is unreachable.
INSERT INTO odku_legacy_v1_nokey VALUES (1, 2)
    ON DUPLICATE KEY UPDATE b = b + 1;
```

The stateful acceptance has three independent controls. It uses an actual
`NOT NULL` constraint, never division by zero, a default cast failure, or a
scheduler-dependent expression. The baseline and implementation do not run
the same SQL text: the baseline cannot parse row aliases, so it supplies the
transaction/error envelope with the old `VALUES(v)` form, while the
implementation head supplies the row-alias syntax oracle. These are compared
as corresponding contracts, not claimed as byte-for-byte SQL parity.

For the transaction/error envelope, run each form against a fresh copy of the
same seed with `sql_mode = 'STRICT_TRANS_TABLES'` and an explicitly recorded
session autocommit mode. The status oracle is the MySQL protocol's
`SERVER_STATUS_IN_TRANS` bit (`0x0001`) and `SERVER_STATUS_AUTOCOMMIT` bit
(`0x0002`). Record both bits from the status-bearing OK packet after the
transaction begins and from the successful no-side-effect query after the
failed statement; an ERR packet itself has no status field.

```sql
SET sql_mode = 'STRICT_TRANS_TABLES';
SET autocommit = 1;
DROP TABLE IF EXISTS odku_stateful_v1;
CREATE TABLE odku_stateful_v1 (id INT PRIMARY KEY, v INT NOT NULL);
INSERT INTO odku_stateful_v1 VALUES (1, 10);
START TRANSACTION;
INSERT INTO odku_stateful_v1 VALUES (9, 90); -- transaction marker
-- Run exactly one of the following statement forms per fresh seed.
-- Baseline only: the old syntax is the compatibility oracle.
INSERT INTO odku_stateful_v1 VALUES (1, NULL)
    ON DUPLICATE KEY UPDATE v = VALUES(v);
-- Reset the seed and run the implementation form instead; never run both in
-- one transaction.
INSERT INTO odku_stateful_v1 VALUES (1, NULL) AS n(id, v)
    ON DUPLICATE KEY UPDATE v = n.v;
-- Both forms must return the pinned constraint packet and no partial change.
SELECT id, v FROM odku_stateful_v1 ORDER BY id; -- assert id=1 and marker state
SELECT 1; -- inspect the following status-bearing OK/EOF packet
ROLLBACK;
SELECT 1; -- inspect status bits after rollback
SELECT id, v FROM odku_stateful_v1 ORDER BY id;
```

The same connection must show no partial row or value after the failed
statement, no implicit transaction commit, and a successful explicit
`ROLLBACK`. For the expected statement-rollback contract, the post-error
`SELECT 1` status packet retains `SERVER_STATUS_IN_TRANS` and the recorded
autocommit bit; the post-rollback packet clears `SERVER_STATUS_IN_TRANS` while
retaining the session autocommit bit. If an exact baseline control instead
proves whole-transaction abort, freeze the cleared in-transaction result and
match it at the implementation head. A result-set protocol that uses EOF must
inspect its status-bearing EOF packet; with deprecate-EOF it must inspect the
status-bearing OK packet. A second connection must observe the unchanged
committed state. If either server rejects `STRICT_TRANS_TABLES`, the
corresponding control is `NOT_RUN`. The frozen September baseline used
`3819/HY000` with `constraint violation: Column 'v' cannot be null`. After
#33687, both forms reject an invalid offered row before arbitration with
`moerr.ErrBadNullError` (internal code `20353`), MySQL errno `1048`,
SQLSTATE `23000`, and `Column 'v' cannot be null`. Assert the packet for the
tested revision alongside the transaction state.

The implementation's two-batch SQL integration test exercises statement
rollback after real writes. Its embedded test CN observes successful workspace
writes for the target transaction and table only. First, submit an invalid
offered row and assert zero observed writes. Then execute one prepared
row-alias statement with 8193 valid rows. The observer returns an error after
its second write. Assert both writes, the exact retained seed and transaction
marker, and the unchanged committed view from a second connection. After
explicit ROLLBACK, execute the same prepared statement in a fresh transaction,
observe both writes, and verify the committed rows. The test also asserts that
a separate transaction's write to the same table never enters the observer.

Prepared reuse is a separate implementation-head binary-protocol control. One
`COM_STMT_PREPARE` creates this statement and is retained for all three
executions:

```sql
INSERT INTO odku_stateful_v1 VALUES (?, ?) AS n(id, v)
    ON DUPLICATE KEY UPDATE v = n.v
```

The client explicitly negotiates `CLIENT_FOUND_ROWS` (`0x00000002`) for all
three executions, records the session mode, and executes `SET autocommit = 1`
before preparing.
Against a fresh seed and explicit `STRICT_TRANS_TABLES`, it binds both
parameters as signed `MYSQL_TYPE_LONG` (`INT`) values and executes `(1, 10)`,
`(1, NULL)`, and `(1, 12)` without changing the SQL text or preparing again.
With the seed row `(1, 10)`, the first duplicate is a no-op and must return
`affected_rows = 1` under `CLIENT_FOUND_ROWS`; the third changes `v` and must
return `affected_rows = 2`. These values are the pinned MatrixOne baseline
contract in `row_count.sql`, not an unverified generic MySQL assumption. The
middle round returns only the pinned ERR packet, not an OK count. The required
oracle is therefore OK(1) → the same strict `NOT NULL` ERR → OK(2), with the
final row equal to `(1, 12)`. If the exact baseline reports another count or
packet field, stop as a contract mismatch and update the design; do not
substitute a generic “expected fields” rule.

The client records the same statement ID, the two signed `MYSQL_TYPE_LONG`
parameter metadata entries with unsigned flags clear, `new_params_bound = 1`
only on the first execute and `0` on the next two, and NULL bitmaps `0x00`,
`0x02`, `0x00` for the three rounds. It records the exact ERR packet (errno,
SQLSTATE, and message) for the middle round. If the client does not negotiate
`CLIENT_FOUND_ROWS` or cannot bind the stated parameter metadata, the case is
`NOT_RUN` rather than silently accepting different affected-row counts. SQL
`PREPARE`/`EXECUTE` text commands may supplement this case but do not prove
binary statement-ID reuse or absence of an implicit reprepare.

## Rollout, mixed-version, rollback, and diagnosis

Row aliases add SQL syntax without adding catalog state, wire fields, or a
capability bit. Complete the following checks during the post-merge QA
handoff before enabling clients to send row-alias syntax:

1. Record the exact server build, SQL mode, route, parameter/protocol oracle,
   and table/transaction digests for the legacy corpus, transaction envelope,
   and prepared success → failure → success controls.
2. Keep clients on their existing legacy SQL until every SQL-facing route that
   can receive row-alias statements runs the approved implementation and
   passes the same probes. Check legacy target-correlated forms against the
   #30116 support already present on each route.
3. Rehearse route admission and client migration during mixed-version
   deployment. Enable row-alias syntax only after homogeneous admission.
4. For rollback, stop clients from sending row-alias statements and drain
   those requests before downgrading SQL-facing routes. Rerun the legacy
   corpus and the correlated controls on routes that support #30116.

For diagnosis, record the normalized statement shape, server build, SQL-facing
route, `sql_mode`, row-alias or legacy-correlated usage, error code/SQLSTATE/text,
affected-row or ERR packet, and before/after table and transaction digests.
Compare parsing to the route's build and use the row-alias error contract above
to distinguish intended rejection from a regression. Verify the same-connection
follow-up and transaction state before retry or rollback.

## Scope, ownership, and invariants

The parser owns syntax retention and formatting. The planner owns validation,
identity remapping, name resolution, the subquery gate, and the fail-closed
error. The existing dedup, ordered-assignment, row materialization, and
index-maintenance paths remain the execution owners. No new executor or wire
state is introduced.

For every candidate row:

- each legal row-alias reference resolves to one immutable target-column
  identity and the final incoming projection for that identity;
- generated columns remain in the identity mapping until their `DEFAULT`
  projection is materialized, and `row_alias.generated_col` reads that
  materialized value; only `DEFAULT` may write the generated target slot;
- each qualified target reference resolves to the target-column identity, and
  its value visibility follows the existing left-to-right assignment rules;
- legacy nested scopes preserve local shadowing, and row aliases stay local to
  the statement;
- prepared parameter offsets survive parsing, binding, fallback, and repeated
  execution, including rejected statements;
- no row-alias UPDATE-only subquery is evaluated before the rejection gate;
- rejection and runtime errors leave no partial target mutation and permit the
  connection to execute a following statement.

The gate ordering is part of the contract, not an implementation detail. The
no-key route may discard an unreachable UPDATE arm only after direct-expression
validation; it must not be used to justify evaluating a row-alias subquery.

## Alternatives rejected

- Global AST replacement cannot model nested scope, shadowing, correlation, or
  ambiguous bare names.
- A catalog/table binding would pollute shared metadata and let a statement
  alias escape its ODKU scope.
- A new operator or protobuf field would duplicate incoming/old-row images
  without solving the duplicate-arbitration ordering contract.
- Keeping source-array positions after generated/default rewriting can bind a
  value to the wrong target identity or expose hidden columns.
- Allowing eager subquery build and relying on an `ON` predicate is unsound:
  the build side can fail before the predicate or duplicate decision runs.
- Exempting no-key targets from the subquery gate would allow an UPDATE
  expression to be built before conflict arbitration.

## Acceptance evidence required from the implementation PR

Items 1–5 cover implementation validation before Ready and exact-head CI
before merge. Items 6–7 cover the post-merge QA handoff.

1. Parser and formatter tests for `VALUES`/`SET`, optional column aliases,
   prepared parsing, unsupported grammar forms, and connection reuse after
   rejection.
2. Planner tests for identity remapping, explicit and implicit column-list
   widths, generated-column `DEFAULT` slots, reading a materialized generated
   value through the row alias, rejection of non-`DEFAULT` generated writes,
   hidden columns, legacy local shadowing, ambiguous names, direct no-key
   INSERT, the AST and UDF-expansion subquery gates, and complete parameter
   traversal. Run the SQL integration tests for binding and execution
   through the public SQL entry point.
3. BVT controls for an empty keyed target, a duplicate keyed target, a no-key
   direct INSERT, a no-key row-alias subquery rejection, direct aliases,
   explicit and implicit generated-column slots, `VALUES()` all-default input
   with an ordinary default column and with a generated column, reading the
   materialized generated value, `generated_col = DEFAULT`, rejection of
   non-`DEFAULT` generated writes, invalid casts, multi-row and nested
   subqueries, prepared repeated execution of the empty-tuple form, preserved
   legacy correlated and uncorrelated behavior, and every
   rejected grammar shape. The transaction/error envelope compares fresh
   seeds with legacy `VALUES(v)` on the target `main` revision and row-alias
   syntax on the implementation head. Assert errno, SQLSTATE, exact text,
   transaction-visible rows, rollback, and follow-up results. The two-batch SQL integration
   fixture checks for completed writes and statement rollback on the
   implementation head.
4. A defect-control run at the exact implementation head
   `dd2b0b38f056ac56671a5d78c9de33b68b06ef07` showing the eager-build failure
   or premature subquery evaluation for the counterexample above. The current
   `main` baseline cannot parse row-alias syntax, so it must not be reported as
   an executable control for that query. The corrected exact head must show the
   new deterministic rejection and no mutation.
5. Legacy compatibility evidence for direct expressions, `VALUES(column)`,
   scalar/`EXISTS`, target-correlated #30116 forms, no-key fallback, and
   prepared execution. Keep the [frozen corpus and historical defect
   receipts](https://github.com/matrixorigin/matrixone/pull/28439#issuecomment-6127056796)
   tied to their recorded revisions. Validate legacy ODKU on the rebased head
   against the current target `main`, using the result/error/state and
   affected-row or ERR packet with a fixed SQL mode. A prepared control uses
   one binary `COM_STMT_PREPARE` for success → failure → success, with
   terminal state and packet assertions. Record the scope of any fresh
   protocol captures separately from the historical packet-level evidence.
6. During the post-merge QA handoff, record homogeneous SQL-facing admission,
   the mixed-version route rehearsal, client migration and rollback order, and
   any unsupported or unexecuted deployment gate.
7. During the post-merge QA handoff, validate the user-visible SQL
   compatibility boundary on the deployed routes. Maintainer review of this
   revision and exact-head CI gate the implementation merge.

## Approval checklist

- [ ] The maintainer accepts the supported/rejected matrix above, including
      the same pre-binding rejection for keyed and no-key row-alias subqueries.
- [ ] The maintainer accepts the legacy ODKU compatibility rule and fixed
      baseline corpus.
- [ ] The `ErrUnsupportedDML` code, SQLSTATE, exact text, and no-partial-
      mutation terminal are specified.
- [ ] The implementation PR links this revision and records parser, planner,
      integration, and BVT evidence before Ready, plus exact-head CI before merge.
- [ ] The post-merge QA handoff tracks deployment rehearsal and user-visible SQL
      compatibility before enabling row-alias clients.
- [ ] A future lazy UPDATE-only subtree, if desired, will use a new design
      revision rather than silently widening this contract.
