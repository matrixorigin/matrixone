# Materialized views: implemented contract (D2)

Status: implementation contract for this PR. The persisted definition is format
1. This document describes
the implemented aggregate and UNION ALL variants; it does not specify a future
operator-graph format.

## Design traceability and approval

- Owning issue: [matrixorigin/matrixone#24553](https://github.com/matrixorigin/matrixone/issues/24553)
- Implementation PR: [matrixorigin/matrixone#27615](https://github.com/matrixorigin/matrixone/pull/27615)
- Independent approval: misuxi, for design revision efa026ea9f500572a60e6904ba18ea8075500013 (manual approval recorded on [PR #27615](https://github.com/matrixorigin/matrixone/pull/27615)). The upgrade section now follows the repository's shutdown-upgrade contract; the other approved decisions are unchanged.
- Approval decision: approved

## SQL and refresh policy

`CREATE MATERIALIZED VIEW ... REFRESH FAST|FORCE|COMPLETE ON CHANGE AS SELECT ...`
creates a physical result maintained by ISCP. `INCREMENTAL` aliases FAST and
`FULL` aliases COMPLETE. The default is FORCE ON CHANGE. COMPLETE ON DEMAND
creates a result refreshed explicitly by `REFRESH MATERIALIZED VIEW` in the
caller's transaction. FAST and FORCE ON DEMAND are rejected.

FAST supports the planner's deterministic direct-source grouped aggregates and
compatible UNION ALL branches. The supported state includes COUNT, SUM, AVG,
MIN/MAX, DISTINCT aggregates and HAVING. Nullable groups and inputs follow SQL
semantics. Unsupported expressions, set operations or incompatible branch state
are rejected for FAST. FORCE selects COMPLETE when the definition is outside the
incremental subset. COMPLETE supports up to 16 direct base sources, including
joins. Temporary, external and view sources are rejected.

`SHOW CREATE TABLE` and `SHOW CREATE VIEW` return the public materialized view
definition with source databases resolved at creation. The definition excludes
internal refresh columns and catalog properties.

Admission checks bound column types, including wildcard and implicit join
expressions. A query that reads a TIMESTAMP column requires a normalized
DATETIME source. Floating-point DISTINCT inputs are ineligible for FAST.
A bare integer in a SELECT DISTINCT list would become a GROUP BY ordinal in
generated SQL, so FAST rejects that shape and FORCE uses COMPLETE.

FAST requires raw-byte equality for every referenced string source column, not
only the visible grouping columns. This also covers DISTINCT inputs, filters and
comparisons inside computed groups. Legacy bytewise and opaque binary identities
are supported for variable-length values; CHAR and utf8mb4_bin have PAD SPACE
equality and are not raw-byte identities.
Other collations fall back to COMPLETE under FORCE or are rejected under FAST.
All refresh modes reject subqueries, CTEs, session variables/parameters and
volatile or time-dependent functions before binding. Their inputs are not
represented by the direct-source scheduling and snapshot contract.

A UNION ALL branch has an explicit branch identity even when two branches read
the same table. Sources are deduplicated for scheduling, while each matching
branch consumes a source change. Output aliases and hidden state layouts are
aligned before admitting incremental maintenance.

## One authoritative definition

`pkg/catalog/mvdefinition` owns the shared codec and identity checks. A target's
catalog-owned `mv_definition` envelope contains:

- Format, tenant, target database/table IDs and names, generation.
- Canonical CREATE and refresh SQL, refresh method/timing and visible columns.
- Deduplicated source database/table IDs, names and present schema versions.
- Optional incremental description and exact auxiliary relation identity.

Generation 1 is immutable. DROP/CREATE allocates a different target ID. There is
no in-place definition alteration or inferred migration by table name. Direct
incremental descriptions use version 2; UNION ALL uses version 3. Unknown,
incomplete and oversized definitions are rejected before execution.

The ISCP job stores only an MV reference (target ID, generation and SHA256 digest)
and the derived scheduling sources. It does not duplicate refresh SQL or state
layout. The consumer loads the authoritative definition in its refresh
transaction and verifies the reference, tenant, sources and auxiliary owner.

Read planning and every cached-plan execution validate source identity and schema
version. DROP/recreate, TRUNCATE, rename and schema-version-changing ALTER
invalidate the dependent generation. Reads and refreshes then fail with a
recreation diagnostic. DROP MV remains available to retire the invalid object.

An unrestricted DELETE remains a row deletion when a source has an MV dependent,
including ON DEMAND views. After acquiring the source catalog lock, compilation
filters the account's catalog rows by the MV property and opens only candidate
relations. The decoded source ID determines whether the truncate shortcut is
safe. The catalog scan still depends on the number of views.

Public writes and ALTER/rename/TRUNCATE on a result or its auxiliary state are
rejected. An ordinary comment has no ownership meaning. Public CREATE TABLE
rejects reserved `mv_*` properties and `__mo_mv_state_` names. Internal refresh
uses a private context capability containing exactly the tenant, target ID,
generation and optional state ID. A general internal-executor flag grants no
write authority.

## Creation, refresh and cleanup

CREATE resolves and locks sources, creates the target and optional auxiliary
relation in the same transaction, then persists their final IDs. The auxiliary
owner records the tenant, target ID/generation and state ID. Creation publishes
an ON CHANGE job only after these identities are complete. Consumers never run
`CREATE TABLE IF NOT EXISTS` to recover state by name.
Finalization replaces the envelope across every property block, leaving one
authoritative definition. A CREATE whose source changes while waiting for a
catalog lock aborts and can be retried against the current definition.

Initial snapshot replacement publishes target and auxiliary data atomically.
Initial watermark finalization can follow this transaction; a crash in that gap
repeats replacement. Tail refresh publishes result, state and watermark CAS in
one transaction. Every generated delta DML advances the statement boundary so
later statements observe preceding workspace writes.

Each ISCP sync interval discovers jobs and schedules one pass over dirty tables.
Insert batches and before-images keep their source types. Exact aggregates add
or subtract the batch totals, so a deletion never negates an unsigned input.
AVG maintains a sum and a non-NULL count. DISTINCT contributions change when
their multiplicity crosses zero. VALUES preserves NULLs across the batch.

Floating-point SUM and AVG depend on grouping order, including on insert.
These views and views with HAVING mark changed group keys and recompute them
from the source snapshot at the iteration boundary. They require no separate
sum or DISTINCT accumulators. MIN/MAX merge inserts and rebuild affected groups
on deletion. UNION ALL shares one boundary query across branches. This query
may scan more source rows than the number of changed groups.

A refresh holds shared locks on the same database/relation catalog keys used by
DDL, in a stable order. Generation CAS fences stale workers. A recoverable delta
error may enter FORCE replacement only after its transaction rolled back
successfully. Cancellation, deadline, invalid identity/format, resource limits,
CAS loss, failed rollback and uncertain commit outcomes do not permit fallback.

Each delete reads the row just before its own commit so inserts and repeated
updates within one interval remain visible in order. Each source has one
reader per refresh transaction, shared by repeated UNION ALL branches. The
reader pins a partition snapshot on the first lookup. On the first disk read
with persisted tombstones it indexes their block ranges once, retaining
ordinals into that snapshot. For each requested block it checks candidate
objects at the delete's own timestamp, including objects since retired and
objects without usable zone maps. Missing history fails the refresh.

DROP retires all active job generations by target ID and removes owned
relations, including secondary index tables, and their index metadata in the
same transaction. Source rename cannot rewrite the target name. In-memory tombstone GC
compares timestamps in the same units. Malformed job payloads are quarantined
individually so unrelated log replay can continue.

## Resource and cancellation bounds

- At most 16 direct sources/branches; catalog decoding is limited to 1 MiB.
- Incremental rows are decoded in chunks before copying, with at most 32,768
  rows and 8 MiB of accounted scratch per chunk. Historical snapshot groups
  share one lookup budget. A single oversized value fails before copying.
  The separate block-range index uses memory proportional to the source's
  persisted tombstone object count and expires with the refresh transaction.
- Generated SQL has an 8 MiB bound. Chunks are released before advancing the
  borrowed batch. Iteration and row scans check cancellation; iterators, batches,
  SQL results and transaction cleanup retain their existing effective owners.
- Async refresh inherits the finite iteration deadline; manual refresh has a
  one-hour timeout. Worker fanout and shared-stream references use ISCP's bounded
  admission, cancellation and drain lifecycle.
- Persistent DISTINCT multiplicities and affected-group state use database
  storage quotas. Zero multiplicities and affected markers are removed. There
  is no arbitrary global row-count limit or full state COUNT scan on each delta.

## Upgrade and rollback

The supported upgrade stops all services before replacing binaries. MV creation
does not use an RPC protocol gate: all services in the running cluster use the
same binary. A persisted job uses the MV consumer type and a reference to its
catalog definition; the definition format, source and target identities, and
job reference are validated when read. Existing backups from supported releases
contain no MV definitions and continue through the established restore path.
An older binary is not supported on data written by a newer one. Pre-envelope
definitions from earlier revisions of this unreleased PR require recreation.

## Validation and performance gates

Focused tests cover codec/version/tenant/generation boundaries, exact authority,
job replay isolation, historical row ownership and snapshot deletion visibility,
chunk limits/cancellation, transaction routing and cleanup timing. SQL BVT
compares physical results with independent source aggregates through snapshot,
append, delete, update, flush, UNION ALL and full replacement. Identity tests
cover ordinary comments, reserved properties, prepared reads, source DDL, manual
transaction rollback and rename/drop cleanup. Restart validates persisted target
and job references. Shared lifecycle changes require targeted race validation.

Reference-host acceptance requires a source control sustaining 6,000 rows/s,
6,000 rows/s steady ingestion with one algebraic MV, p99 freshness at most 5 s,
maximum freshness at most 10 s, source throughput reduction at most 20%, and burst
drain at most twice the burst duration. Logical auxiliary state must stop growing
when the live groups/values stop growing. Record measured data and host/config
with the PR; these are acceptance gates, not guarantees derived from unit tests.

On a Ryzen 9 7900X with GOMAXPROCS=4, three paired 60,000-row runs measured median
source throughput of 55,339 rows/s without a view and 58,100 with one COUNT/SUM
view (no measured reduction in this run). At 6,500 offered rows/s, 170 commit observations measured
p99 freshness 1.166 s and maximum 1.267 s; a 2 s burst drained in 0.205 s.
Six insert/delete cycles with NULL and ordinary groups returned logical auxiliary
row counts to zero every time. These measurements describe this harness, not a
general capacity guarantee.

## Public benchmark mapping

There is no single industry benchmark that covers asynchronous incremental view
maintenance, SQL correctness, and dashboard freshness at the same time. The
validation therefore uses public workloads and records the maintenance mode
separately from ordinary query throughput:

- Materialize's public ingestion benchmark is the primary freshness reference
  for the firehose scenario. It measures snapshot time, sustained ingestion,
  p99 freshness, vertical scaling, and horizontal scaling. Its methodology uses
  ten-minute ingestion runs and marker rows to measure database freshness:
  <https://materialize.com/docs/reference/performance/>.
- ClickBench is the primary scan/query-throughput reference for observability
  shaped data. It compares persisted aggregate queries with source scans, but
  does not define incremental MV maintenance semantics:
  <https://benchmark.clickhouse.com/>.
- TPC-H SF1/SF3 is used for complete-refresh and multi-source JOIN regression.
  It is not an append-tail benchmark and its standard queries do not by
  themselves measure asynchronous freshness.
- The SQL MV BVT is the correctness workload. Each case compares the physical
  result with an independently recomputed source query after snapshot, append,
  delete, update, NULL grouping, DISTINCT, MIN/MAX, HAVING, UNION ALL, and
  multi-source COMPLETE/FORCE refresh. A case is not admitted to the
  performance table unless the independent-result comparison passes.

The feature-to-workload mapping is:

| Feature | Correctness workload | Performance metric |
| --- | --- | --- |
| COUNT/SUM/AVG, NULL groups | single-table firehose | source rows/s, freshness p50/p95/p99/max |
| INSERT/DELETE/UPDATE | mixed tail rounds | freshness by operation and failed-group count |
| DISTINCT, MIN/MAX, HAVING | adversarial group churn | refresh CPU, tail freshness, auxiliary-state rows |
| UNION ALL | two-branch append/update/delete | branch routing cost and freshness |
| multi-source JOIN | TPC-H-shaped complete/force refresh | full refresh duration and result query latency |
| ON DEMAND COMPLETE | explicit refresh after bulk load | refresh duration and result availability |

For every run record host model, vCPU/memory, GOMAXPROCS, source row count,
offered rows/s, MV definition, refresh mode, run duration, correctness result,
source throughput, refresh throughput, and freshness quantiles. Results from a
small shared host must not be compared directly with Materialize's published
cloud-cluster numbers; they are only a reproducible baseline until host
capacity is matched.
