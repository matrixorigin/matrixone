# Recursive lookup joins

A recursive CTE can [join the previous round's rows](../../pkg/sql/plan/recursive_lookup.go)
to a large table. For a short traversal, building a hash table over
every row can dominate the query. A
[lookup join](../../pkg/sql/colexec/lookupjoin/lookup_join.go)
can filter the build using the current probe keys. A leading key lets
the scan prune blocks by sort order. For other columns, the engine
checks how many blocks might match before opening a reader. Once the
join switches to a full build, all remaining rounds share that hash table.

## Which rows must survive

For a walk along edges keyed by `(src, dst)`, the operator buffers the
probe rows and collects their distinct non-NULL vertex IDs. It uses those
IDs to filter the build with `src IN (...)`. The hash join still probes
with every original row. If two walks reach the same vertex and it has
three outgoing edges, the next round produces six walks. Deduplicating
the probe rows would change the result of `UNION ALL`.

## When to build the full table

For a leading key, the operator tracks the number of rows hashed so
far (`H`) and the sum of the distinct key counts of previous rounds
(`K`). Given `k` distinct keys in the new round, it predicts
`H * k / K` more build rows when `K > 0`.
It normally switches to a full build when the total would reach one
eighth of the estimated table rows. Reaching that limit while buffering
probe rows also forces a full build. The operator switches before the
next lookup if it has completed 1,024 rounds or the cumulative block
count has reached four times the table's block count.

A few high-degree vertices early in a walk can inflate the prediction
for a much larger set of keys. A full build on the last hop has no
later use. The [compiler](../../pkg/sql/compile/recursive_lookup.go)
recognizes a single `UNION ALL` recursive member with a counter that
starts at a nonnegative integer literal, advances by one and has a
strict upper bound such as `depth < 3`. It traces the counter through
the projections. The difference between bound and start predicts the
last round. The recursive predicate still controls termination.

The compiler considers a second estimate for an unfiltered table scan
with a single join equality on its leading integer column. The column
must differ from the complete primary key, as `src` does for a primary
key of `(src, dst)`. The compiler divides estimated join rows by estimated
probe rows to get rows per key. It requires a positive probe estimate
and a ratio of at least one.

Only on the predicted last round can the operator reconsider a full
build triggered by the extrapolation.

- The new round must have more keys than all previous rounds combined
  and at most 10,000 keys. Prior build rows must still be below the
  one-eighth limit. The extra round must leave the round count below
  1,024 and prior lookups must have read fewer than three tables'
  worth of blocks.
- Multiply the planner's rows per key by `k` to get `P`. If `P` is at
  most half the original prediction, use the
  [runtime filter selectivity limit](../../pkg/sql/plan/runtime_filter.go)
  of 30% of the table. Otherwise keep the one-eighth limit.
- Allow one more filtered build only if `H + P` is strictly below
  the chosen limit.

### What bounds the cost of a bad estimate

Hot keys can select almost the entire table. If the runtime `IN` filter
is the scan's only filter, the [scan](../../pkg/sql/colexec/table_scan/lookup_filter.go)
can stop evaluating it during this extra lookup. After testing at least
8,192 rows, it checks whether it has already returned at least 75% of
the rows tested. If so, it finishes filtering the current batch and
skips the check on subsequent batches. The scan continues in place.
The join equality rejects any extra rows that enter the hash table.

The filter owns a copy of the keys, so the operator releases the key
vector before the build. It releases the cached probe batches when the
round ends. If another nonempty round arrives, it immediately switches
to the reusable full build. A wrong estimate can therefore cost one
extra filtered scan, even if many more rounds follow.

In the [three-hop example](https://github.com/matrixorigin/matrixone/pull/36887),
both strategies read 3,967,144 rows across rounds for start vertex
`32985348864506`. Filtering the last build reduced hash input from
3,881,787 to 421,540 rows. Both returned 546,463 walks ending at
54,554 distinct vertices.

## Following replies on a non-leading key

To find replies, the recursive step joins each message ID to the parent
ID of its replies. In a table ordered by message ID, even a single
parent ID can occur in many blocks. The planner considers a lookup for
a single equality when the local scan reads only integer columns and
needs at most two of them. Without a unique covering index, the planner
requires an estimate of at least two matches per probe row. This lets
long chains with few replies start the parallel build immediately.

A covering index on the parent ID can supply both IDs when the primary
key is also an integer. A non-unique index packs the parent ID and the
primary key together. The lookup matches the parent ID prefix, then
the hash join checks the original equality for every probe row.

The operator borrows one probe batch at a time. It can try up to four
filtered builds, each starting with at most 64 probe rows. A preceding
primary key lookup on the same column can supply the distinct IDs for
the entire round. Otherwise, the end of a batch can trigger another
lookup in the same round. Only the input marker or the end of the stream
ends the round. If a lookup is declined, the ordinary parallel build
serves the current batch and all subsequent input.

### Bounding the extra reads

The [storage engine](../../pkg/vm/engine/disttae/lookup_ranges.go)
limits the total decoded input of all lookup attempts to one eighth of
the ordinary build's decoded input. A covering index can have wider
rows than the base scan. For example, a packed key and a BIGINT primary
key take 32 bytes per row even when the base scan needs just one
8-byte column.

Let `R` count visible persisted rows in the table or index being probed.
Let `F` and `L` be the decoded bytes per row of the full and lookup scans
before projection. The cumulative limit in blocks is
`min(512, floor(R × F / (8 × 8192 × L)))`. Each candidate block counts
as 8,192 rows on every visit. With 1,048,576 rows and the widths above,
four index blocks cost 1 MiB against an 8 MiB full build.

The compiler skips the lookup if it estimates that fewer than four
blocks would fit. The engine checks the actual snapshot and declines
the lookup for unflushed rows, tombstones or transaction writes. If the
zone maps select more blocks than the remaining allowance, the engine
discards the entire list before opening a reader.

In the [SF10 reply query](https://github.com/matrixorigin/matrixone/pull/37077),
the recursive step read four blocks and hashed ten rows. The full build
hashed 29,301,171 rows. Both plans returned the same 20 replies.
