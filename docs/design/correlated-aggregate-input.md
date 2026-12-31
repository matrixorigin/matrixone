# Estimating shared inputs for correlated aggregates

In [TPC-H Q2](../../pkg/sql/plan/tpch/q2.sql), each offer is compared with
the minimum supply cost for its part in the same region. Both sides join
`partsupp` to `supplier`, `nation` and `region`. A plan can compute those offers once
and read them twice, once to return matching offers and once to group by part
and compute the minimum.

## When the two readers can share rows

The [correlated input matcher](../../pkg/sql/plan/correlated_aggregate_input.go)
runs on the bound plan. It checks that the two inputs have the same relations
and restrictions, apart from the outer query's extra table and the correlation
conditions. In Q2 the extra table is `part`. Each offer matches at most one part
because the correlation covers a unique key. Restricting the offers to the
selected parts therefore preserves every offer and its multiplicity for each
part that the outer query can return. The comparison with the minimum stays
above the join, so ties survive.

The planner still has to decide whether the two reads justify storing the
shared rows. At this point the join equalities can sit in a filter above a
chain of comma joins. Estimating the chain as a Cartesian product can make
the shared result appear too large to store, as in
[issue #35358](https://github.com/matrixorigin/matrixone/issues/35358).

## Estimating the rows to store

[PR #36927](https://github.com/matrixorigin/matrixone/pull/36927) changes the
row count returned by `estimateDetached` for a registered scalar aggregate
key domain. The planner estimates a temporary copy of the input, then
discards the copy.
The producer cost and the original plan's statistics stay intact.

The planner calls `refineCorrelatedInputRows` before checking profitability
and storage limits. The function applies three checks.

1. Require a semi join against a filtered scan whose correlation columns
   cover a unique key. The other side of each equality must come from the
   first scan of the join chain.
2. Require a filter over at least one inner join. Walk the left-deep chain
   from the first scan outwards. Each right input must be a scan. Direct
   equalities in the filter must cover a unique key of that scan using
   columns already present. Each step can discard rows, but can match
   each incoming row at most once.
3. Estimate the first scan's membership in the selected keys with the
   [semi-join estimator](../../pkg/sql/plan/stats.go). Ignore further
   reductions from the other joins. Use the estimate only if it is finite,
   positive and smaller than the original estimate.

The planner uses this refinement only when it sees exactly one compute node.
The cost of a local reread omits the transfer of wide rows between nodes.
Prepared and bound reusable plans also keep the old estimate since the set
of nodes can change before execution.

## Limits and checks

The [storage checks](../../pkg/sql/plan/cte_reuse.go) still account for row
width, retained memory and estimated spill, including the 8 GiB spill ceiling
and any tighter query limit. Uniqueness bounds the number of matches per row.
It cannot predict which keys own most of the rows. If a few popular keys pass
the filter, the shared result can be larger and slower to store than expected.

[The planner tests](../../pkg/sql/plan/correlated_aggregate_input_test.go)
check for two shared readers on one node and cover missing equalities,
non-unique joins, unknown or multiple nodes and bound execution. The skew
test sets a 1 GiB query memory limit, two million distinct part keys in
`partsupp` and a size predicate selecting an estimated 1% of parts. The planner
chooses two readers for 80 million `partsupp` rows and none for two billion.
