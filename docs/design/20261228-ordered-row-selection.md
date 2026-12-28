# Ordered row selection for MatrixOne #12643

Design revision 1, targeting main at c747249b0568beb9f672ac5fca4dfa36b17d72c3.
[Issue #12643](https://github.com/matrixorigin/matrixone/issues/12643) proposes two SELECT-list expressions using MatrixOne's SAMPLE row-count syntax. On this base, the MySQL parser accepts SAMPLE and fails at ROWS for both proposed expressions. A scalar function cannot expose multiple output columns, and resampling local winners can discard an extreme row.

## SQL contract

```sql
SELECT top_n(a, b, c, 2 ROWS) FROM t;
SELECT g, bottom_n(a, b, c, 2 ROWS) FROM t GROUP BY g;
```

A1 selects the first N rows under `ORDER BY a DESC, b DESC, c DESC`. A2 reverses every direction for bottom_n. Compare the native values from left to right, using the engine's normal ordering and NULL defaults. Keep each row intact, including duplicate occurrences. Ties at the boundary consume ordinary slots. When other projected values differ on a full key tie, any tied row may fill the slot. An outer ORDER BY controls presentation.

A3 expands keys in argument order and applies the bound independently to each GROUP BY partition. Without grouping there is one partition. Each contributes min(N, qualifying rows) before subsequent clauses. Empty input yields zero rows. WHERE restricts candidates. HAVING on selected outputs, DISTINCT, explicit ORDER BY and pagination operate on the selected rows. Expose the input headings and types, including repeated positions, with no synthetic rank column.

Follow SAMPLE's row-count convention of one integer literal in [1, 11000], one selector per query block, a single-column alias only, and star expansion over visible columns. Apply the existing restrictions on selecting grouping keys as sample arguments, mixing aggregates or user windows, recursive queries and locking. Reject unsupported combinations with a SQL error before execution. Percentages, physical sampling units, extra ranks, tuple unpacking and WITH TIES fall outside this feature. The spelling is a MatrixOne extension. Standard SQL window ranking provides the grouped semantics.

## Ownership and decisions

1. Recognize the ROWS suffix in the MySQL grammar and validate the case-insensitive name in this special form. Preserve identifiers and ordinary generic calls. Extend the row selector AST with a direction whose zero value preserves SAMPLE. The formatter, clone, visitor and view expansion must retain direction and columns. Validate counts before narrowing. Use the repository parser generator and check for zero conflicts.
2. The SELECT binder owns expansion, access checks, grouping, output provenance, aliases and restrictions. Carry direction in the query block's sample context. Bind ordered keys against the input. Keep every output position in order, even for a repeated expression. Avoid resolving a later key through an earlier key's unpublished output. Keep existing random SAMPLE plans unchanged.
3. At the sample planning boundary, lower ordered selection to ordinary typed relational nodes. Project grouping and ordering values once under a fresh binding tag, carrying only other input references needed above selection. Map group and selector references, including hidden order and filter dependencies, to those slots. Use native ordering keys where the displayed value differs. Preserve the existing final projection. An optimizer may prune unused outputs while all comparison and partition inputs remain live. Keep independent expression trees where remapping mutates references.
4. For global selection, use an internal SORT with a constant LIMIT N, separate from the user's sort and limit. Existing Top and merge logic can discard local losers because N better or equivalent local rows already exist. For grouped selection, partition by all group keys and compute `ROW_NUMBER() OVER (PARTITION BY ... ORDER BY ...)` using only selector values for the ordering. Filter on row number at most N, then remove the internal rank. Keep post-selection predicates above this boundary. The planner may use an existing proven partition optimization. Correctness must also hold in the full window path. Neither path requests random or block sampling.
5. This avoids a new operator, wire encoding or distributed state. Independent column extrema could manufacture a row. A global LIMIT loses groups. A full unpartitioned window would add unnecessary sorting for small global limits. Textual SQL rewriting would need to reconstruct scope and aliases and could expose hidden columns. Reuse the native binder and plan instead.

## Capacity, failure and deployment

Planning adds query-local state proportional to the bound expressions and carried slots. For R input rows, K keys and width W, normal resident global Top uses O(R K log(N+1)) comparison work and O(N W) candidate bytes per worker, plus merge and batch storage. Variable-width values count by actual bytes. The grouped fallback can sort all R rows, with O(K R log(R+1)) ordering work plus partitioning, and up to O(R W) materialization for a skewed input. N bounds output per partition, not window memory. Preserve the existing sort spill setting, execution budgets and spill file ownership. Spill can increase I/O. Do not assume a fixed memory bound independent of payload or skew.

Use existing input visibility, tenant and privilege checks. Hidden keys must not bypass column authorization. Reject malformed counts and unsupported keys before publishing a plan. Execution allocates through the existing Top, partition, window, projection and filter operators. On errors, resource exhaustion, cancellation or timeout propagate the original failure and rely on normal statement teardown and operator reset/free, including partially initialized execution. No extra worker, retry, cache, lock, timer, persistent write, metric or logging stream is needed. Each execution has fresh candidate state. Existing EXPLAIN and SQL errors remain the diagnostics.

No catalog migration, overload ID, protocol, storage or configuration change is needed. Existing identifiers, ordinary calls and SAMPLE definitions keep their meaning. New view text must round-trip on the supporting binary. Use the normal shutdown upgrade. Older binaries cannot parse new definitions, so retain equivalent ORDER BY or window queries for older deployments. Stop using the syntax and replace dependent definitions before reverting application SQL. Recovery of a deployment follows existing backup and restore procedures.

## Verification

Use parser round trips, malformed and ordinary-call controls, typed plan tests of key order, direction, bound, partition scope and visible columns, and real frontend results. For rows (g,a,b,c) equal to (1,2,0,4), (1,1,9,8), (1,2,0,9), (2,1,8,1), global top two are (2,0,9) and (2,0,4). Global bottom two are (1,8,1) and (1,9,8). With grouping, group 1 keeps both a=2 rows for top and (1,9,8), (2,0,4) for bottom. Group 2 returns its single row for both. Compare multiplicities. N=1 on the same input distinguishes secondary and tertiary comparisons. Check an empty input, a duplicate boundary, a projected subset and an outer sort opposing the selection direction. Keep SAMPLE as a control. Use the existing owning-package fixtures and a small deterministic SQL case.
