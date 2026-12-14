- Status: in-progress
- Start Date: 2026-12-14
- Owners: statistics, disttae, optimizer maintainers
- Issue: [#33238](https://github.com/matrixorigin/matrixone/issues/33238)
- Design revision: 3
- Design-review decision: PASS for revision 3 (independent GPT-6 medium review, 2026-12-14)

# Bounded exact frequencies for small integer join domains

## Problem and acceptance

Manual ANALYZE currently publishes one-column NDV, null counts, min/max, and
selected string prefixes. Those marginals cannot distinguish two fact-table
populations with identical values in each column but different pairs. In the
reported three-table join, the initial and reshuffled populations produce
different actual row counts, while the optimizer's join estimate is unchanged.

On main `bdb881ef`, a 10,000-row remote reproduction with integer keys
estimated 10,000 rows for both populations. The actual join returned 37,000
before swapping 2,000 customer keys and 36,000 afterward. ANALYZE sampled all
10,000 rows on both runs. A successful first implementation must use the
changed same-row evidence to produce distinct, materially closer estimates
after ANALYZE, while preserving SQL results and reverting to existing estimates
when the evidence is unavailable or invalid.

This design addresses exact, bounded integer-domain joins on small or
explicitly full-scanned tables. It does not claim arbitrary correlated
predicate estimates or a general multivariate histogram.

## State and collection policy

Add an optional versioned exact-frequency summary to `StatsInfo`. The summary
contains table version and population row count, column name/sequence/type,
complete per-key counts, and complete per-pair counts for the collection
snapshot. NULL values are excluded
from every frequency map that includes that column. A `fixed64` key carries
the physical integer value; signedness and width come from the column type.
Only direct equality between identical integer types may consume it.

Manual ANALYZE retains its existing one-column passes. After they succeed, it
may make one additional visible-row scan for all eligible integer columns.
Eligibility requires complete population coverage, at most four eligible
visible non-primary-key integer columns, 100,000 or fewer population rows,
and at least one such column. Tables outside these limits skip this optional
collection without failing ANALYZE. Every row is read from
the same snapshot and tombstone-attached ranges as the existing passes.
One scan builds at most four single-column and six pair maps; the reader owns
at most four data vectors plus Rowid. The collector enforces a table-wide
4,096-distinct-entry budget and reserves 8 MiB of execution transient memory
before the optional scan. If admission is unavailable, it skips collection.
The entry budget bounds map allocations, and serialized protobuf output is
additionally limited to 16 KiB per table. The collector measures encoded
size before attaching it to `StatsInfo`. If either bound is exceeded, it drops the optional
summary and allows ordinary ANALYZE statistics to publish. An incomplete
scan, cancellation, or reader error fails the whole ANALYZE before publication.
All maps are discarded on return. This adds one scan of up to four columns
for eligible complete-sample tables and no extra scan for sampled large tables.
The worst eligible case is 100,000 rows, four fixed-width columns, and six
pair-map updates per row (600,000 pair probes). The extra total fixed-width
column I/O is at most 3.2 MiB before storage encoding and reader overhead.
Peak optional map entries fit the 8 MiB admission reservation; the reader's
existing per-batch memory accounting remains in force. The ordinary ANALYZE
scans are unchanged.

The summary is only published when all eligible columns and pairs fit the
budget. This makes every stored count exact for the ANALYZE snapshot. The absence of
a summary means “unknown”; zero counts mean observed absence in a complete
summary. There is no partial-summary arithmetic or extrapolation.

## Publication, visibility, and compatibility

The explicit ANALYZE owner clones the new summary into the same generation as
the NDV maps. A later partial ANALYZE clears it. Every path that currently
clears `ByteRangeMap` for a patched, partition-aggregated, workspace-mutated,
historical, or remote-delegate view must clear it as well. The concrete owners
are `StatsInfo.Merge`, `GlobalStats.patchStatsCache`,
`composeAnalyzedStatsGeneration`, `transientTableStats`,
`txnTable.Stats`, `txnTableDelegate.Stats`, and the explicit in-transaction
stats update in `txn_table.go`. A planner checks the
summary version, table version, population count, column names/sequence/types,
and the base scan's unfiltered row count before use. A mismatch falls back to
the current estimator. A same-row-count committed update may leave this or
other ANALYZE statistics stale until the next statistics patch or ANALYZE.
The summary is an estimate based on its collection snapshot, not a proof
that the current query snapshot has identical data. This is an accepted
limitation of the existing local statistics model; all claims of exactness
refer to the collection snapshot. With a 16 KiB serialized cap, even the
session planner's 8,192-entry table cache can retain at most 128 MiB of these
optional summaries before map/object overhead; any one stats RPC adds at most
16 KiB. The generation remains local to the CN cache, matching
the existing manual ANALYZE contract; older producers omit the optional proto
field and older consumers ignore it. No catalog or on-disk migration is needed.

The existing generation-checked publication is the commit point. Failure or
cancellation before it preserves the previous generation. Cleanup or table
version changes during collection prevent publication. No new worker, retry,
or external service is introduced.

## Planner contract

The first consumer handles a pure INNER equijoin of two unfiltered base table
scans on one direct, same-type integer column. With complete frequency maps,
its cardinality is the sum of the product of frequencies for matching keys.
The second consumer handles a pure three-table star: one fact table joined on
two distinct integer columns to two dimension tables, each on one integer
column. It calculates the sum, over fact key pairs, of fact-pair frequency
times each matching dimension-key frequency. It recognizes the shape by
binding tags and predicates, independent of child orientation or join order.
The estimate is applied at `ReCalcNodeStats`, which `appendNode` calls while
`appendOrderedJoin` builds a join. Both the two-table and three-table cases
require exactly the stated number of scan leaves and one direct equality on
each edge. An extra ON condition, residual filter, or non-scan leaf rejects
the shape. The planner updates `Outcnt` with the frequency-derived result;
`Cost` and hash-build size keep their existing definitions, and
`Selectivity` continues to represent child filter selectivity rather than
join multiplicity. Thus a duplicate-key join may have `Outcnt` greater than
the fact input while `Selectivity=1` is still consistent. The updated
`Outcnt` is visible to later ordered-join construction; parent choice
before construction continues to use existing marginal heuristics. It never changes cardinality for
outer/semi/anti joins, casts, extra predicates, filtered scans, aggregates,
unions, or more complex trees.

The usual estimator remains the fallback. This deliberately avoids treating a
small exact-frequency map as a general cost model for larger joins. EXPLAIN
displays the resulting cardinality through its existing `outcnt` field.

## Validation and decision log

Remote-only tests on `mo@10.222.1.55` must cover: the reported hot/hot and
reshuffled fact distributions, exact SQL counts and different closer EXPLAIN
estimates; reversed join input order; missing/stale summary fallback; NULL
and nonmatching keys; budget overflow; cancellation/error preserves the
previous published generation; mutation/historical view invalidation; and
unchanged behavior for a noninteger or filtered join. A small plan-level test
should assert the numeric cardinality without pinning an entire EXPLAIN plan.

Rejected alternatives: multiplying existing NDVs cannot distinguish the
metamorphic pair; a planner-only conservative multiplier can reduce one
underestimate but cannot account for changed correlation. Collecting every
pair on wide tables would make memory and scan cost grow quadratically with
width. Sampling a truncated joint map and presenting it as exact would create
unbounded error. The bounded complete-summary policy makes the scope and
fallback explicit.

The extra scan is accepted only for the bounded eligible set above. This
first version does not alter the parent-selection heuristic; measured
cardinality in built joins is the acceptance criterion. A later optimizer
iteration may use the frequency summary directly to choose parent edges if
the conservative order remains poor on a demonstrated workload.
