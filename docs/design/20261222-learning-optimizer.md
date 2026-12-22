# Learning Optimizer: Cardinality Feedback from Executed Queries

Status: design, not implemented.

## 1. Problem

The planner estimates row counts from per-table statistics: row count, column
NDV, min/max, and a histogram built from block zone maps. These statistics
assume uniform, independent columns. Real data is skewed and correlated, and
the errors compound through joins. LDBC BI 11 (SF10) shows all four kinds:

| Error | Estimate | Actual |
|---|---:|---:|
| `Country.name = 'India'`, through `city` to `person` | 619 persons | 10,048 |
| `knows.creationDate` in a 3.5-month range | 5.9% of rows | 26.7% |
| one CTE copy: person ⋈ knows | 313 rows | 143,080 |
| friend-of-friend join of two copies | 310 rows | 5,895,612 |

The planner builds its hash table on the 5.9M-row side, runs the query on one
core, and is 17× slower than DuckDB. Better statistics (most-common values,
sampled histograms) would fix the first two rows, but not the correlation in
the last: friendships cluster within a country, about 20× more than
independence predicts. No static statistic sees that.

Every execution already measures these numbers. `Compile.AnalyzeExecPlan`
runs after every query, not only EXPLAIN ANALYZE, and fills each plan node's
`AnalyzeInfo` with its actual input and output rows, merged across pipelines
and from remote CNs (`fillPlanNodeAnalyzeInfo`, `AppendRemotePhyPlan`). The
planning CN holds, at the end of every statement, the estimate and the actual
count for every node. Today both are dropped.

This design keeps the large disagreements as corrections, and makes later
plans use them.

## 2. Goals and non-goals

Goals:

- A query that ran with a badly wrong estimate gets a better plan the next
  time the same or an overlapping query is planned.
- Corrections cover filters on one table (skew), joins (correlation, fan-out)
  and aggregation group counts.
- No measurable overhead: nothing on the per-row or per-batch path, a bounded
  post-execution walk, nothing on the planning path when there are no
  corrections for the tables involved.
- Shared by all sessions of a CN; optionally persisted per database, so a new
  CN or a restarted one starts with what was learned.

Non-goals:

- Correctness never depends on a correction. A correction only changes `Stats`
  fields (`Outcnt`, `Selectivity`, NDV-derived values) during planning. It is
  a guess, and every plan the planner can produce is already valid for any
  estimate.
- Corrections are never written inside a user transaction, never block a
  statement, and never fail one.
- Not a replacement for better base statistics (MCV, sampled histograms).
  Those are planned separately and reduce how much there is to learn.
- No runtime re-optimization (adaptive joins) in this design.

## 3. What is learned

A correction is keyed by the logical expression a plan node computes, not by
the node. The key must not depend on join order or tree shape, so that a
correction learned under one plan applies to every plan that computes the
same rows.

### 3.1 Expression signature

For a node, the signature is the hash of two sorted lists:

- the multiset of base tables in its subtree, each by table id and table
  version (a DDL that changes the table gives it new signatures). A self-join
  lists its table once per occurrence;
- the set of predicates the subtree applies, in canonical form: columns by
  table occurrence and column seqnum (not position), functions by name and
  overload, literals by value, the arguments of `=`, `AND` and `OR` sorted.
  Scan filters, FILTER nodes and the conditions of INNER joins are all
  predicates on the product of the tables, and are listed the same way. The
  conditions of other joins are tagged with the join type, since moving them
  changes the rows;
- for an aggregation, its group-by expressions and the node kind.

Treating scan filters and inner join conditions alike makes the signature
independent of where the planner put a predicate: a filter still above the
join while statistics are first computed, pushed into the scan later, or
turned into a join condition by equality deduction, names the same rows.
Two plans that join the same tables under the same conditions and filters,
in any order, give the same signature for the same set of rows. A subtree
that join ordering only considers, and never executes, gets a signature too,
and finds a correction if an executed plan computed the same rows.

Literals are part of the signature: `name = 'India'` and `name = 'China'` are
different expressions. Generalizing across literals is phase 4. Parameters of
prepared statements are bound values at planning time and are treated as
literals. A plan built for an unknown parameter value (`?` left unbound) gets
no signature for the filters that use it.

The hash is 128 bits. The stored record keeps the table ids in the clear, for
invalidation. It does not keep literal values, so a correction reveals no
data values to anyone reading the persisted table.

### 3.2 What is recorded

For each node of a completed statement:

- scan: the rows its own filters keep, as a fraction of the table's row count
  at the time;
- join subtree: its output rows, and the actual rows of its inputs;
- aggregation: its output groups, and its input rows.

A correction stores ratios, not only counts, so it still applies after the
table grows: the selectivity of a scan, and for a join the factor
`out / (in_left × in_right)` over the actual inputs. Applied to the current
inputs' estimates, this composes: a corrected scan feeds a corrected join.

### 3.3 Which observations are kept

An observation is kept only if all of these hold:

- the statement completed normally. Errors, cancellations, retries that ran
  only partly, and statement timeouts give no observations;
- the node ran to the end of its input. A node under a LIMIT that stopped
  early, or on a side that a join stopped reading (an empty build side, a
  short-circuited SEMI or ANTI), is skipped. The compile layer already knows
  which pipelines finished; the node is marked when its pipeline is cut;
- for a scan, no runtime filter rejected rows of it. The scan's output is
  then after its runtime filters, not its own filters. Such a scan is
  covered by the join above it, whose output is the same either way;
- the estimate was badly wrong: q-error `max(est/actual, actual/est) >= 4`,
  and the larger of the two is at least 1,000 rows. Small queries and small
  errors change no plan and are not kept;
- SELECT statements only, at first. DML uses its estimates to size index
  maintenance filters (see `fewKeysJoinRows`), and is added later only where
  shown to be safe.

The post-execution walk visits each node once and compares two numbers that
are already in memory. When nothing passes the filter, no signature is
computed and nothing is allocated.

## 4. Where corrections are applied

Corrections enter planning at the three places estimates are made:

- `calcScanStats`: if the scan's signature has a correction, its selectivity
  replaces the estimated one;
- `ReCalcNodeStats` for INNER, SEMI, ANTI and outer joins: if the subtree's
  signature has a correction, the observed join factor times the current
  input estimates replaces the modeled output. For LEFT, SEMI and ANTI joins
  this corrects the fraction of preserved rows that match;
- aggregation: the observed group count, scaled by the input, replaces the
  NDV-based one.

The same lookup serves join ordering, build-side selection, shuffle, runtime
filter admission, TP versus AP, and DOP, since they all read `Stats`.

Lookups cost a hash and a map probe per node per stats pass. They are skipped
entirely unless the cache holds a correction for at least one of the node's
base tables, checked by table id before any signature is computed. A
query on tables with no corrections pays one map probe per table.

A correction is applied with bounds: a corrected selectivity stays in
`[1/tableRows, 1]`, a corrected join factor yields at most the cross product
of its inputs. A correction that would give NaN or Inf is ignored.

## 5. The feedback cache

### 5.1 Per CN, in memory

One cache per CN, shared by all sessions, like `StatsCache`:

- key: (account id, signature); value: kind, table ids and versions,
  observed ratio, estimate at the time, observation count, last observed
  time, last used time;
- bounded by entry count (default 100,000) and evicted least recently used;
  an entry is about 128 bytes;
- writes come from a buffered channel drained by one goroutine; a full
  channel drops the observation. The executing statement never waits;
- reads are a sharded map behind read locks, or a copy-on-write snapshot,
  so planning never contends with recording.

A per-session overlay is not needed: corrections describe data, not sessions,
and every session of an account benefits from them. Accounts never share
entries: the key includes the account id.

### 5.2 Updating an entry

A new observation of an existing entry moves its ratio toward the new one
(exponential moving average, weight 0.5), so a changing workload converges
and one outlier does not flip a plan. If a later execution with the correction
applied measured an estimate within the q-error threshold, the entry is
confirmed and kept. If it is off again, the entry is updated.

An entry is dropped when:

- the table version of any of its tables changes (DDL, truncate);
- a table's row count moved by more than 2× since the observation (the data
  changed enough that the ratio may no longer hold);
- it has not been used for a configurable time (default 7 days);
- it oscillates: three updates in a row that each move it by more than 4×.
  The expression is then unstable, for example a filter on a moving time
  window. It is marked as not learnable for a while.

### 5.3 Prepared statements and cached plans

A cached plan was built with the corrections of its time. The cache keeps a
generation number per (account, table). A prepared statement records the
generations of its tables when it is planned. At execute time, if one of them
advanced because a correction for that table was added or changed by more
than 4×, the statement is replanned once. Executions in between use the old
plan, which is still correct.

## 6. Persistence (optional, phase 3)

### 6.1 Table

One system table per account, in `mo_catalog`, holding the corrections of
every database of that account:

```sql
CREATE TABLE mo_catalog.mo_plan_feedback (
    database_id    BIGINT UNSIGNED NOT NULL,
    signature      BINARY(16)      NOT NULL,
    kind           TINYINT         NOT NULL,  -- scan, join, aggregation
    table_ids      VARCHAR(1024)   NOT NULL,  -- "id:version,..." for invalidation
    ratio          DOUBLE          NOT NULL,
    estimated_rows DOUBLE          NOT NULL,
    observed_rows  DOUBLE          NOT NULL,
    base_rows      VARCHAR(1024)   NOT NULL,  -- each table's row count when observed
    observations   INT UNSIGNED    NOT NULL,
    updated_at     TIMESTAMP       NOT NULL,
    PRIMARY KEY (database_id, signature)
);
```

The database is the unit: it is what a client opens, and dropping it drops its
rows. A join across databases is stored under the database of its first table
in signature order. It is loaded when either database is loaded.

### 6.2 Writing

A background task per CN flushes changed entries in batches, every 60 seconds
or 1,000 entries, through the internal SQL executor in its own transaction.
Flush failures are logged and retried at the next flush. The task never runs
inside a user transaction and never holds locks a user statement waits on.
Concurrent CNs writing the same signature keep the later write (last writer
wins). The values are guesses, so any of them is acceptable.

Only entries observed at least twice, or once with a q-error of 10 or more,
are written, so one-off queries do not fill the table. A database keeps at
most 10,000 rows. The flusher deletes the least recently used rows beyond
that.

### 6.3 Loading

When a session first plans a statement against a database on this CN, the
cache starts an asynchronous load of that database's rows. Planning does not
wait for it. The statement that triggered the load plans without them, and
later statements see them. Rows whose table versions no longer match are
dropped on load.

### 6.4 Other CNs

A CN learns from its own executions and from the table. There is no broadcast.
A periodic reload (default every 5 minutes, only for databases that this CN
loaded) picks up what other CNs flushed.

## 7. Safety

- A correction can only change `Stats` values. Nothing in the planner may
  rely on an estimate for correctness. This is already required, and it is
  why the cache needs no transactional consistency.
- Recording happens after the statement's result is complete, outside its
  transaction, through a non-blocking channel.
- A global and session variable `plan_feedback = off | collect | apply | on`
  turns the feature off, records observations without using them, uses
  corrections without recording new ones, or does both. The default is `off`
  until phase 2 is benchmarked.
- `EXPLAIN` marks every estimate that a correction changed, for example
  `outcnt=143080 (learned)`. EXPLAIN ANALYZE then shows the correction next to
  the actual count. Debugging a plan must never involve guessing whether a
  correction applied.
- `SELECT mo_ctl('cn', 'planfeedback', 'clear[:db]')` empties the cache and,
  for a database, its table rows.
- No literal values are stored or logged.

## 8. Overhead budget

- Execution: none on the row path. Recording adds one walk over the plan's
  nodes after the statement, comparing two numbers per node, plus hashing for
  the few nodes that pass the threshold.
- Planning without corrections for the tables involved: one map probe per
  base table.
- Planning with corrections: one signature per node per stats pass. Signatures
  are memoized per node by the bitset of leaves and conditions under it, and
  recomputed only when join ordering changes that set.
- Memory: bounded entry count per CN.

Acceptance: sysbench point select and TPC-C at most 1% slower, with feedback
on and an empty cache and with a full cache. TPC-H, JOB and graphbench no
slower on the first run of each query.

## 9. Phases

1. **Collection only.** Signatures, the post-execution walk and the in-memory
   cache, under `plan_feedback = collect`. A `mo_plan_feedback()`
   table function lists entries. This measures how many errors real workloads
   have and what recording costs, without changing any plan.
2. **Apply corrections** for scans, joins and aggregations, with EXPLAIN
   marking. Passes the test cases of section 10.
3. **Persistence** in `mo_catalog.mo_plan_feedback`, with loading, periodic
   reload, invalidation and size limits. Upgrade adds the table to existing
   accounts.
4. **Generalization across literals.** Equality filters build a learned
   most-common-values list per column (`'India'` → 14.6%), and range filters
   build learned cumulative-distribution points per column. These then answer
   literals that were never executed. This overlaps with planned base
   statistics; whichever comes first, the other uses it.

## 10. Test cases

Every phase is judged on queries whose bad plan is caused by an estimate the
first execution measures. The first is LDBC BI 11 at SF10, country India,
2012-09-28 to 2013-01-10: a triangle count over three copies of one CTE,
persons of a country joined with their friendships in a date range.

First run, estimates against the rows the execution saw (option 1 and 2 of
the BI 11 planner fixes applied):

- `Country.name = 'India'` through `City` to `Person`: 619 against 10,048
  persons (skew: no most-common-values statistics);
- `Person_knows_Person.creationDate` in range: 5.9% against 26.7% of rows
  (block zone maps overlap, the histogram is uniform);
- one CTE copy, persons ⋈ friendships ⋈ persons: 1,945 against 143,080;
- two CTE copies joined on the middle person: 310 against 2.3 million.

The plan builds the hash table of the top join on the 2.3-million-row input,
and the estimates keep the query on one core (TP).

The test, run in one server process:

1. Run BI 11 once with `plan_feedback = on` and an empty cache. The plan and
   time match `plan_feedback = off`. The four nodes above are recorded:
   each misses by at least 4×.
2. Run it again. EXPLAIN shows those nodes as learned, each within 2× of the
   first run's actual rows; nodes that were already right are unchanged.
3. The second plan builds on the smaller input of the top join and is not
   TP. It is faster than the first run, and its result is the same.
4. Run BI 11 with other parameters (country China). Its scan of `Country` has
   another literal and finds no correction. Its plan is the first run's plan,
   until phase 4.
5. Run a query that joins the same tables with the same predicates in another
   written order. It finds the same corrections: the signatures do not depend
   on join order or on where a predicate is written.

Unit tests cover the signature (join order, predicate placement, equality
deduction, self-joins, other join types), the recording filter (thresholds,
early-terminated nodes, runtime-filtered scans, DML), and the bounds applied
to a correction.

The same check runs over graphbench, JOB and TPC-H, each query twice: no
second run may be slower than the first beyond noise, and its result must be
the same.

### 10.1 Prototype results

A prototype of the signature, the in-memory cache and its use in
`calcScanStats` and `ReCalcNodeStats` (no persistence, no session variable,
always on, 64-bit hash) is on branch `fengttt:proto-plan-feedback`. It ran the
test on SF10, server on 8 cores, with the BI 11 planner fixes (#35703) applied:

- First run: 285 ms, TP, result 12,446. Recorded the three CTE-copy joins
  (619 → 10,048 persons; 1,945 → 143,080 friendships; 310 → 5,895,612
  friend-of-friend pairs), the date-range filter above them (15 → 2,329,237)
  and the closing join (15 → 37,338). All three CTE copies share one
  signature, so one observation corrects all of them.
- Second and later runs: 84–95 ms (3.2× faster; DuckDB 18 ms), dop 8, same
  result. The runtime filters, admitted now on the corrected sizes, cut the
  friendship scan from 982,314 to 145,787 rows and the person scan from
  68,673 to 18,373. Nothing more was recorded: every estimate was then
  within the threshold.
- China, never run: 272 ms on its first run, without corrections (another
  literal), then 76–82 ms once its own were learned.
- The India query rewritten with its CTE joins in reverse order and
  `'India' = Country.name`: 107 ms on its first run. It found the
  corrections learned from the original text.

The prototype also showed three things the implementation must do:

1. **Compute signatures during planning, and carry them to the executed
   plan.** Recomputing one from the executed plan gave a different hash, and
   nothing was ever applied: the planner names a column `id` while it plans,
   and `city.id` after column remapping, and node ids change. The prototype
   strips qualifiers, which a self-join can confuse. The implementation
   resolves each column to (table occurrence, seqnum) while binding tags are
   still known, and stores the signature on the node.
2. **Exclude internal statements and default statistics.** Internal SELECTs
   on small system tables were recorded hundreds of times: a table without
   statistics is estimated at exactly 1,000 rows, against an actual 0–3. Such
   observations change no plan. Statements of the internal executor,
   system databases, and estimates that came from default statistics are not
   recorded.
3. **Memoize the lookup.** Planning BI 11 recomputes a node's statistics
   dozens of times, and each computed a signature again. Section 8 already
   memoizes by the node's set of leaves and conditions; this is required, not
   an optimization.

## 11. Open questions

- Partially executed nodes: which operators can stop early besides LIMIT, a
  join with an empty build side and a short-circuited SEMI/ANTI? The compile
  layer needs one place that marks a node incomplete.
- Shared CTEs and views reused by several consumers: the producer's actual
  rows are recorded once. Consumers should not record it again.
- Runtime filters that report PASS: the scan's output then equals its own
  filters' output and could be recorded. Detecting PASS needs one more flag in
  the operator stats.
- Feedback from statements run by internal executors (system tasks): recorded
  under the account that owns them, or excluded?
