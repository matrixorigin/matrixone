# ODKU FULLTEXT value-change maintenance contract

- Status: Review required
- Tracking issue: [#27933](https://github.com/matrixorigin/matrixone/issues/27933)
- Implementation PR: [#28066](https://github.com/matrixorigin/matrixone/pull/28066)
- Design revision: 3
- Contract revision: R3
- Last updated: 2026-09-06

## Problem and intent

`INSERT ... ON DUPLICATE KEY UPDATE` (ODKU) currently treats every affected
modern irregular index as a delete-and-rebuild operation. For an existing row,
that work is unnecessary when the final row has exactly the same input to the
hidden index as the old row. This change adds an optional plan-layer proof hook
so the ODKU planner can retain the existing conservative path for unsupported
indexes and filter only rows whose hidden state is unchanged.

The optimization is a planner decision only. It does not change the hidden
table schema, fulltext tokenizer, posting format, transaction protocol, or
CDC/cron ownership of asynchronously maintained indexes.

## Scope and non-goals

In scope are existing modern inline-maintained irregular indexes, the ODKU
value-change marker, and the fulltext plan hook. The hook is optional and is
resolved through the index-plugin contract; the SQL planner has no algorithm
switch for this proof.

Out of scope are ordinary INSERT, UPDATE, REPLACE, INSERT ALL, asynchronous
fulltext/fulltext2 maintenance, primary-key mutation support, changes to
fulltext tokenization, and any persisted or wire-format migration.

## R3 contract and invariants

### Hidden-index identity invariant

For classic FULLTEXT, the generated hidden input is not just the indexed text.
`buildPreInsertFullTextIndex` constructs each hidden row from the base table
primary-key value used as `doc_id`, followed by every FULLTEXT part. The
primary-key value is therefore part of hidden-index identity even when the
tokenizer reads only the text parts.

The optional `DMLMaintenanceNoOpHook` returns a complete, conservative set of
stored base-table columns. For hook-supported `VARCHAR` and `TEXT` values and
`CHAR` document IDs, the planner casts both old and final expressions to
binary types that hold the complete payload before using NULL-safe equality (`<=>`). This makes the proof depend on the complete
stored payload, including trailing spaces and embedded NUL bytes, rather than
on a SQL collation's equality relation. The returned set must include row
identity/doc identity whenever that value is an input. A hook must return
`supported=false` if type comparison, external content, generated state, or any
other dependency can invalidate that implication.

The FULLTEXT implementation therefore requires a resolvable
`TableDef.Pkey.PkeyColName`, returns that primary-key column first, and then
returns each distinct resolvable FULLTEXT part. It supports only `VARCHAR` and
`TEXT` parts. CHAR, JSON and DATALINK index parts, missing columns, missing
primary-key metadata, and empty definitions fall back to the rebuild path.
A CHAR primary key remains eligible as a document ID because its proof
compares the original stored bytes, including trailing spaces.

### R4 stored-value identity revision

The R4 implementation keeps the existing ODKU plan shape and transaction
ownership. It changes only the proof expression for hook-supported text: the
old and final values are converted to `VARBINARY`/`BLOB` with their native
maximum widths, then compared with `<=>`. TEXT and VARCHAR at or above
the VARBINARY width limit use BLOB. This covers packed composite keys whose
encoded values can exceed their declared width. Non-text columns retain their typed
comparison. This is deliberately narrower than changing SQL collation
semantics; the latter belongs to the separate #28164 comparison-identity
series. The regression BVT exercises real ODKU updates for VARCHAR and TEXT,
case/space changes, NUL and bounded long values, mixed batches, NULL
transitions, multiple FULLTEXT indexes, and rollback. Its result file must be
generated from the exact service head; until that run is available, the SQL
evidence is recorded as `NOT_RUN`/`BLOCKED_ENVIRONMENT` rather than a product
PASS.

### ODKU row and primary-key preconditions

ODKU rejects unproven primary-key assignments. A runtime-guarded assignment
returns the old key when its check succeeds, preserving the stored row identity
for a conflicting row. The identity remains
in the generic proof contract nonetheless, so a future caller cannot reuse the
hook while silently omitting a hidden input.

For each conflicting row:

1. If every proof column is NULL-safely equal, the old hidden entries remain
   and no delete/rebuild is emitted for that logical index.
2. If any proof column differs, the existing delete-and-rebuild path runs.
3. A new row has no old hidden entries, so it remains on the insert-only path.

All physical definitions belonging to one logical index are grouped together.
The value-change proof is used only when every physical definition in that
group supports it. A missing plugin, missing hook, or `supported=false` result
keeps the complete logical group conservative. A hook error is returned as a
planning error and cannot silently select the optimization.

### State, ownership, and failure semantics

The final base-row image is the sole source for both the marker and subsequent
maintenance branches. The planner materializes one boolean value-change marker
per affected logical group and reuses the final-row source; it does not retain
old or final token streams in planner state.

The existing DML transaction owns deletion and insertion of hidden rows. The
optimization only changes which rows enter those existing branches. If marker
construction, plugin resolution, or source wiring fails, planning fails or
falls back according to the rules above; it never publishes a partial hidden
index update. Transaction commit and rollback semantics remain those of the
existing DML plan.

## Source fan-out and resource bounds

For a statement with `G` affected logical inline-maintained groups, the new
planner state contains at most `G` value-change marker expressions and at most
one value-filtered maintenance source per group, plus the existing shared
new-row source. Physical definitions inside a group are inspected for proof
closure but do not create additional value-change branches. Existing fulltext
tokenizer branches remain bounded by the physical index definitions already
being maintained.

The R4 proof contains column references, binary casts, and NULL-safe
comparisons. Each supported text comparison materializes both the old and
final payload in cast result vectors before comparing them. The cumulative
payload copied therefore scales with the rows reaching the marker and the sum
of old and final text lengths across affected logical groups. A column shared
by several logical groups can occur in several proof expressions. This is not
an estimate of peak memory: live batches, concurrent operators, vector capacity,
and release timing determine the peak and must be measured separately.

The proof does not retain token streams in a process-global cache or allocate
state proportional to posting-list size. Equal-value conflicts avoid the old
hidden-table scan and tokenizer work, but still pay the proof cost. Changed
rows pay that cost in addition to the existing delete-and-rebuild work. New
rows remain eligible for insertion; the marker projection precedes the
new-or-changed filter, so new rows must not be assumed free of proof work.
The A/B validation below must quantify this additional cost, especially for
changed-heavy batches, multiple affected indexes, and long TEXT.

## Alternatives considered

* Always rebuild: preserves behavior but spends hidden-table and tokenizer
  work for equal-value conflicts.
* Compare token streams or hidden postings: more exact at runtime, but couples
  planning to tokenizer/posting internals, adds state ownership, and does not
  provide a bounded generic plugin contract.
* Keep algorithm-specific switches in the SQL planner: duplicates plugin
  knowledge and would require a planner edit for every algorithm.
* Register test-only algorithms in the process-global registry: matches the
  production lookup but has no unregister operation and makes repeated or
  parallel tests order-dependent. Tests inject a scoped resolver instead.

## Rollout and rollback

The hook is additive and optional. An algorithm that has not opted in, whose
metadata is incomplete, or whose proof is uncertain automatically retains the
existing rebuild behavior. The rollout sequence is therefore code-only:

1. land the generic hook and fulltext implementation with the conservative
   fallback;
2. validate exact-head correctness and equal/changed/mixed/multi-index/long-
   TEXT performance on the PR;
3. observe CI and QA before merge.

Rollback is a source revert or disabling/removing the hook. No catalog, hidden
table, persisted metadata, protocol, or mixed-version migration is required.
The exact-head A/B measurements and changed-heavy regression bound are recorded
in the PR description so the implementation and evidence remain tied to the
same published commit.

## Validation contract

The unit and planner tests cover PK/doc identity in the returned proof,
equal-value marker construction, mixed and independent indexes, grouped
physical definitions, unsupported metadata, hook errors, and repeated test
execution without global registry mutation. The PR evidence must additionally
record exact-head A/B results for equal, changed, mixed, multi-index, and
long-TEXT workloads, including a changed-heavy regression bound and correctness
checks for row counts and FULLTEXT search results.

Use the PR merge base as control and the published commit as candidate. A
bounded single-CN run may use identical public SQL fixtures and fresh embedded
services in alternating order. Record allocation deltas and a non-sampled
memory high-water mark over the benchmark window, separately from latency.
State the scope of those metrics and apply the changed-heavy bound to the
measured fixture sizes and index counts.
