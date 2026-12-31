# One scan for paired EXISTS and NOT EXISTS

For each candidate row, this query looks for a different value under the same
key and rejects the row if any such value passes `x > y`. One scan suffices.

```sql
SELECT a.k, a.v
FROM f AS a
WHERE a.x > a.y
  AND EXISTS (SELECT 1 FROM f AS b
              WHERE b.k = a.k AND b.v <> a.v)
  AND NOT EXISTS (SELECT 1 FROM f AS c
                  WHERE c.k = a.k AND c.v <> a.v AND c.x > c.y);
```

## Which rows survive

Rows with NULL `k` or `v` cannot make both comparisons true. Ignore them.
A group produces rows exactly when it has at least two distinct values
overall and exactly one distinct value among rows where `x > y` is true.
The first condition supplies a witness for `EXISTS`. The second supplies
a candidate and rules out every match for the anti join. Emit one copy of
`(k, v)` per passing row.

Two passing rows with value 7 and one row with value 9 and an unknown
predicate produce two copies of 7. If 9 also passes, neither value survives.
A [runtime filter](20261109-early-runtime-filter-domains.md) from another
join might exclude 9 as a candidate. Dropping it before classification
would lose the only witness for 7 in the first case. The scan reads all
visible rows, copies only surviving keys and values, then applies candidate
runtime filters.

## When the compiler can share the scan

[ChooseWitness](../../pkg/sql/plan/shared_witness.go) requires a single-step
SELECT with one existence-only semi join and one existence-only anti join.
Both must reference the same candidate scan and ordinary, unpartitioned
table version. Other joins must be inner equality joins. Limits within join
inputs, potentially failing input expressions and reliance on a removed
shuffle keep the ordinary plan.

- `k` leads a composite primary key. Only `k` and `v` leave the scan. Both
  are signed or unsigned 16-, 32- or 64-bit integers. Scans `a` and `c` compare
  the same two INT or DATE columns. Scan `b` has no local filter.
- Both inner scans need at least 64 estimated blocks and at most eight rows
  per key on average. Estimated CPU cost for separate scans and probes must
  exceed the shared cost by more than 5%.
- [Compilation](../../pkg/sql/compile/compile.go) rechecks local single-CN
  placement, snapshot, memory budget and session settings. Remote execution
  and prepared physical plans keep the logical joins.
  `SET optimizer_hints='sharedWitness=1'` disables sharing.

## Completing a group across readers

[Storage](../../pkg/vm/engine/disttae/key_runs.go) requires sorted,
non-appendable objects with known key ranges that overlap only at endpoints.
In-memory rows and transaction writes prevent admission. The snapshot needs
at least 64 blocks, at most 2³¹ stored rows and a key span of at least
64 times the block count in each object. Readers still apply deletes.

Only the first and last keys of a certified, ordered block can occur elsewhere.
[Readers](../../pkg/sql/colexec/table_scan/witness.go) finish interior groups
locally and defer both boundary groups, once if identical. They defer an
entire read if certification or the order check fails.

Each summary stores the passing row count and a representative value,
preferring a passing value. Two flags track whether values differ overall
and whether passing values differ. The last reader merges summaries by key,
comparing representatives and adding counts. Other readers can exit.
Restarting after emitting interior rows could duplicate results.
When the shared 16 MiB sort buffer fills,
readers [spill sorted runs](../../pkg/sql/colexec/table_scan/witness_spill.go)
to one temporary file and reuse the buffer for merging.

### Finding group boundaries

The paired scan and the [grouped HAVING scan](../../pkg/sql/colexec/table_scan/group_having.go)
need the row index of each change in an ordered integer key. For inputs of
at least 128 rows, they check eight adjacent pairs at a time while the buffer
has room for eight more boundaries. Each pair writes a candidate row index
into the next unused slot. Only a change of key advances the slot. For eight
equal pairs the loop skips the writes. It checks the interior keys even when
the endpoints match, since a decrease invalidates the order guarantee.

Both scans use the scalar loop for short inputs, tails and the last few
slots in a buffer. The paired scan can append more boundaries. The HAVING
scan stops at the start of group 257 so it can process the first 256 groups
together. [Boundary tests](../../pkg/sql/colexec/table_scan/run_bounds_test.go)
check boundary positions and surviving rows around this limit.

### Checking short groups

For flat columns without NULLs, the [reader](../../pkg/sql/colexec/table_scan/witness_groups.go)
can pack the results of `x > y` into one bit per row. It widens both operands
to 64 bits before taking the sign of `y - x`, so even opposite INT extremes
compare correctly. A single 64-bit load from the byte containing the first
row covers up to 57 rows at any bit offset. The reader masks out neighboring
groups and checks longer groups row by row.

For a complete group, no set bits means no candidates. Two different values
at the first two set bits rule out the entire group. The reader also needs
evidence of a different value somewhere in the group. Unequal endpoints
prove this immediately. When the endpoints match, the reader checks the
interior. For example, in `7, 9, 7` with only the two 7s passing, the middle
row makes both 7s eligible. The reader emits one or two surviving rows
in input order. If more than two rows pass and the group is still undecided,
the reader switches to the scalar loop for that group. A later row may
add a duplicate or disqualify the group.

Packing evaluates every row, so it can cost more when most groups fail
immediately. The reader considers packing only for batches of 512 to 8,192
rows with more than one key change per 16 rows, excluding batches of pure
singletons. It samples four interior groups in each half of the group list.
A group counts as an early rejection if it has one row or if its first two
rows both pass with different values. Seven or eight early rejections select
the scalar loop, six retain the reader's previous choice, and fewer select
packing. The choice affects only how the reader checks complete groups.

## Verification

`EXPLAIN PHYPLAN ANALYZE` reports `WitnessInputRows`, `WitnessInputBytes`,
`WitnessDeferredRows` and `WitnessWinners` on the shared scan.
[Integration tests](../../pkg/tests/sqlintegration/shared_exists_scan_test.go)
check physical selection. [SQL cases](../../test/distributed/cases/subquery/paired_exists.sql)
cover duplicates, NULLs, outer joins and transaction changes.
[Reader tests](../../pkg/sql/colexec/table_scan/witness_groups_test.go) compare
selected row indices with independent checks of both predicates. They cover
split groups, duplicates, the 57-row limit and every tail length.

In [#36641](https://github.com/matrixorigin/matrixone/pull/36641), four mirrored
starts per build on ten cores at TPC-H SF100 reduced Q21 from 1,097.9 ms
(`71874ac896`) to 457.7 ms (`a3902dc70a`). The sum of the 22 query means fell
from 10,605.2 to 9,998.2 ms.

Stale statistics can hide long groups. With 96 keys spaced a million apart
and 8,192 rows per key, an early version deferred every row and took 38.56 ms
against 3.41 ms with ordinary joins. The distinct-count check declined that
case at `a3902dc70a` (3.14 ms with sharing enabled, 3.10 ms disabled).

With the shared boundary loop in [#36899](https://github.com/matrixorigin/matrixone/pull/36899),
Q18 went from 477.6 to 417.1 ms and Q21 from 463.7 to 410.2 ms. The SF100
comparison used four mirrored starts per build and five warm runs per start
on ten ARM64 cores. Only ARM64 was measured.

With packed comparisons in [#37080](https://github.com/matrixorigin/matrixone/pull/37080),
Q21 fell from 413.5 to 369.3 ms (10.7%) under the same SF100 protocol on
ARM64. The paired 95% interval for time saved was 17.7 to 70.7 ms. Only Q21
used the paired scan. The sum of all 22 query means rose by 13.3 ms (0.14%),
within measurement noise. No other architecture was timed.
