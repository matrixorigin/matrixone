# First visits in recursive minimum-depth queries

A recursive `UNION DISTINCT` normally compares complete rows. A self-loop
can therefore produce `(1, 0)`, `(1, 1)`, `(1, 2)` and so on. If the only
reader needs the minimum depth, MatrixOne can keep the first row for each
key and avoid expanding later visits.

```sql
CREATE TABLE links (a BIGINT, b BIGINT);
INSERT INTO links VALUES (1, 1), (1, 2), (1, 2), (2, 1),
                         (2, 3), (2, NULL), (NULL, 4), (3, 3);

WITH RECURSIVE r(v, d) AS (
    SELECT CAST(1 AS BIGINT), 0
    UNION
    SELECT b, d + 1 FROM r JOIN links ON a = v WHERE d < 4
)
SELECT v, MIN(d) AS hops FROM r GROUP BY v ORDER BY v;
```

The seed reaches vertex 1 in zero hops. Vertex 2 takes one hop, and both
vertex 3 and the NULL destination take two. The NULL destination forms a
group, but the equality join cannot follow the edge from NULL to 4.

## Why the first visit suffices

`MergeCTE` consumes the seed before the recursive input and waits for the
end of each round before feeding its rows into the next round. With unit
increments, every row in round *k* has depth *k*. Within a round, arrival
order is immaterial.

The key contains **every column except depth**. From two rows with the same
key, the join can take the same next edges. Any continuation from the later
row also fits within the earlier row's remaining depth budget. Repeating
this argument along the path preserves each minimum, including the seed's
zero. For `(source, vertex, depth)`, retaining the source in the key lets
different sources reach the same vertex independently.

## When the compiler can choose this key

[FindRecursiveFirstVisit](../../pkg/sql/plan/recursive_first_visit.go)
checks the plan after column remapping. The recognized shape has all of
the following properties.

- An uncorrelated SELECT has one recursive `UNION DISTINCT` member, one
  reader of the published rows and no explicit recursive deduplication key.
- The anchor starts depth at BIGINT zero. The recursive input has a single
  filter `depth < N` with a positive integer literal bound. The member adds
  exactly one to depth.
- The member joins the recursive input to a table scan by one inner equality
  on integer columns of the same type. Depth does not participate in the
  join. Other output columns copy integer values directly, allowing identity
  casts, and match the anchor types.
- The first aggregate over visits computes only `MIN(depth)`. Grouping
  columns must come directly from the key. An optional filter before the
  aggregate may use safe equalities on key columns and literals. An outer
  aggregate can count the resulting minima, for example by distance.
- If the key would be a single integer, the rule requires
  `hashtable.Int64BatchHashExact`.

Other plans keep their existing behavior. In the example, adding
`COUNT(*)` alongside `MIN(d)` must count five distinct depths for vertex 1.
Filtering out depth zero before taking the minimum would change the answer
for that vertex to one. Both changes prevent the optimization.

## Execution and EXPLAIN

The [compiler](../../pkg/sql/compile/compile.go) passes the candidate key
and bound separately from any explicit graph key.
[MergeCTE.Prepare](../../pkg/sql/colexec/mergecte/mergecte.go) checks
`cte_max_recursion_depth` on each execution, including reuse of a prepared
plan. If the limit is below the bound, the operator compares whole rows
so that the original recursion check can still fail.

The [regression case](../../test/distributed/cases/recursive_cte/recursive_cte_analyze_rows.sql)
executes the example with limits 4, 2 and 4. The first and last executions
return all four groups. The middle execution raises a recursion error.
Suppressing later visits at limit 2 would hide that error.

For the example, text EXPLAIN shows `First Visit Key: #[0,0]` when the
optimization applies. [JSON EXPLAIN](explain_format_json.md) records
`recursive_first_visit_key=#[0,0]` alongside `recursive_union_mode=DISTINCT`.
[SetFirstVisitKey](../../pkg/sql/plan/explain/explain_expr.go) checks the
execution plan and marks the corresponding node in the display plan.
A parameter shown as a literal for display cannot make a plan eligible.

The change reduces the rows fed back into recursion. A target predicate
above the CTE does not stop the search when the target appears. In the
[SF10 ten-source measurement](https://github.com/matrixorigin/matrixone/pull/36881),
CTE input fell from 256,229,846 to 34,893,298 rows and output fell from
4,586,571 to 561,340 rows. Both executions returned the same distance
histogram.

## When a distance histogram can skip the inner group

A distance histogram counts how many keys first appear at each depth.
For example, the [prepared histogram test](../../test/distributed/cases/recursive_cte/recursive_cte_analyze_rows.sql)
uses this query with duplicate seeds and a graph that ends after two hops.

```sql
CREATE TABLE seeds(src BIGINT, start_id BIGINT);
INSERT INTO seeds VALUES (1, 1), (1, 1);
INSERT INTO seeds VALUES (NULL, 1), (NULL, 1);
CREATE TABLE paths(a BIGINT, b BIGINT);
INSERT INTO paths VALUES (1, 2), (1, 3), (1, NULL), (2, 3),
                         (2, 3), (2, NULL), (NULL, 4);

WITH RECURSIVE r(s, v, d) AS (
    SELECT src, start_id, 0 FROM seeds
    UNION
    SELECT s, b, d + 1 FROM r JOIN paths ON a = v WHERE d < 4
)
SELECT hops, COUNT(*) AS vertices
FROM (SELECT MIN(d) AS hops FROM r GROUP BY s, v) f
GROUP BY hops ORDER BY hops;
```

With first visits enabled, each `(s, v)` group contains exactly one row,
even when a key column is NULL. Its depth is already the minimum. Grouping
by `v` alone would combine sources that can reach the same vertex at
different depths, so that query still needs the inner group.

[RecursiveMinimumBound](../../pkg/sql/plan/recursive_first_visit.go)
requires the inner group to read the CTE directly, group by the complete
key in input order and project only the minimum of the last column.
The input and group result then have the same layout. The compiler can
project the depth directly into the outer `COUNT(*)`, which consumes all
rows before returning any counts. The rule accepts only the literal 1 used by
`COUNT(*)` in the plan. For a computed argument, changing batch boundaries
could change which side effects occur before an error.

The [compiler](../../pkg/sql/compile/compile.go) skips the group only in
a single coordinator scope with no shuffle or partial results. It keeps
the group during preparation and in reusable TP pipelines. Each `EXECUTE`
rebuilds the recursive AP scopes and checks the current limit with the
same [predicate](../../pkg/sql/colexec/mergecte/mergecte.go) as `MergeCTE`.

Prefix the `WITH` query with `EXPLAIN PHYPLAN` to check which groups run.
With `cte_max_recursion_depth = 4`, only the outer count needs a group.
At 2 the graph still fits, but the query bound of 4 exceeds the limit.
Whole-row deduplication retains visits to vertex 3 at depths 1 and 2,
so the inner group must run too. Both plans return two keys at depth 0
and six at depth 1.

## Checking dense pairs in a recursive CTE

When the key is a pair of integers such as `(source, vertex)`,
[MergeCTE](../../pkg/sql/colexec/mergecte/bit_matrix.go) can assign a
number to each distinct value on either axis. A bit at the intersection
records whether the pair has appeared. Late in a search, most candidate
pairs may already have their bit set.

After several large batches with stable numbering and few new pairs,
[two readers](../../pkg/sql/colexec/mergecte/matrix_probe.go) can check
disjoint halves of a batch against the same matrix. Each reader borrows
an existing iterator and its fixed array to record possible first visits.
Neither reader changes the matrix. If the same new pair appears in both
halves, both readers can report it. The caller rechecks the bits in input
order after both readers finish, so only the earlier row survives.

An unknown value, a missing matrix word or a full list discards both
lists. The original serial loop handles the entire batch. It also handles
DOP 1, small batches, dictionary vectors, NULL-bearing keys and competing
queries detected by adaptive admission. Successful probes keep the same
256-row boundaries for conversion to packed keys. This preserves the order
of allocations even when the last new pair in a unit triggers conversion.

In the [SF10 comparison](https://github.com/matrixorigin/matrixone/pull/36637),
reachability from 100 sources took 6,343 ms on the base build and 5,588 ms
with the two readers. Four concurrent searches took 6,404 and 6,403 ms
per wave. Across eight paired starts, the intervals for the four-client
and DOP 1 differences both included zero.
