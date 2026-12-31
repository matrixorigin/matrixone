- Status: in-progress
- Start Date: 2026-09-01
- Design revision: v11 (2026-09-14)
- Follow-up amendment: integration-v1 (2026-10-06), pending review in [#29646](https://github.com/matrixorigin/matrixone/pull/29646)
- Current amendment: analytic-execution-v1 (2026-10-30), design review pending in [#31761](https://github.com/matrixorigin/matrixone/pull/31761)
- Authors: MatrixOne optimizer team
- Implementation PRs: [#27914](https://github.com/matrixorigin/matrixone/pull/27914), [#27915](https://github.com/matrixorigin/matrixone/pull/27915), [#27934](https://github.com/matrixorigin/matrixone/pull/27934), [#28752](https://github.com/matrixorigin/matrixone/pull/28752)
- Issue for this RFC: [#26768](https://github.com/matrixorigin/matrixone/issues/26768)

# Stats-Independent Analytic Plan Rewrites

## Summary

This RFC is the design record for the original four-PR rewrite series and the
explicitly scoped follow-up amendments below.
It defines the legality, global ordering, resource, compatibility, rollout,
rollback, and validation contracts for:

1. sharing repeated analytic computation: multi-reference CTEs and
   grouping-set inputs;
2. exposing predicates hidden by subquery and Boolean syntax: existential
   `MARK`, filtering OR-of-EXISTS, common cross-relation DNF, and an exact
   scalar-predicate runtime filter;
3. fail-closed outer/anti planning: two guarded outer associations,
   LEFT/NULL-filter to ANTI, conservative ANTI cardinality, and exact
   preserved-side shuffle reuse; and
4. bounded analytic execution: batched projection for unique residual-free
   inner hash joins and exact bounded per-partition `RANK` with boundary ties.

The implementation may use statistics to choose among plans already proved
equivalent. Statistics, benchmark query identity, table names, scale factors,
and constants are never correctness evidence.

The original series is `in-progress`. Its approval does not approve subsequent
amendments. For #31761, review the amendment's design first in that same PR and
record the reviewed revision and decision before implementation approval; a
separate design-only PR is not needed. The original approval record below is
historical, not an exemption from that review order.

## PR #29646 amendment: integration closures

Revision: integration-v1, proposed against implementation
`0a647334ea9e6ab5270cac0fe70e4e8c1596ab09`. The prior series' design/approval
record does not approve this follow-up. Its design decision is **pending in
[#29646](https://github.com/matrixorigin/matrixone/pull/29646)**; the same PR
can review the design and implementation together. Adaptive default memory
policy, participation, physical sampling and recovery/terminal contracts belong
to the [memory-design amendment](../design/query_memory_control_and_attribution_impl.md#pr-29646-amendment-adaptive-execution-policy),
not a duplicate planner ledger or a new RFC.

### Grouping-set output and costing

The existing raw-input expansion/aggregation remains the semantic foundation:
no partial `SUM(SUM(...))`, changed numeric error behavior, or statistics-based
equivalence proof is introduced. This revision adds two guarded choices:

- Direct streaming replaces generated UNION ALL fanout only when every legacy
  branch must drain, no fixed hash-build marker is needed, and all branch
  projects are deterministic, rewritable and identical after typed rebinding.
  Filters/LIMIT/order/branch-specific work keep the materialized path.
  `GROUPING()` may make branch projections different; the public fanout test
  deliberately retains that real two-reader path rather than weakening its
  cleanup assertions to accept direct streaming.
- For eligible prefix ROLLUP, separate the finest level from the coarser levels
  when the general size/cardinality opportunity guard admits it. Coarse levels
  omit the inactive final key, restore its SQL NULL output, and preserve set ID,
  empty-input and NULL-sentinel behavior. This is a cost choice, not a semantic
  use of NDV; a bad estimate can choose a slower equivalent plan.

Producer joins are normalized and predicates pushed down before estimating
sharing cost. Costing an unnormalized comma join as a Cartesian product inflated
admission after rebase. The correct Cartesian cardinality formula is unchanged;
there is no query/table exception or invented NDV fix. Nested grouping/sentinel
ancestors, volatility, missing full-drain witnesses, inherited build-side
contracts, unknown byte bounds and the existing protocol fence remain guarded.
The existing bounded materialized source and spill resource owner are reused.

Revision-pinned [grouping-set tests][integration-grouping-tests] cover protocol
gating, direct-stream admission/refusal, split admission, decimal raw-input
semantics, volatile projects, drain/build markers, inherited sentinels and
output-filter placement. [The public fanout test][integration-fanout-tests]
retains independent readers and early-close assertions.

### Independent execution closures

| Closure | Contract retained | Revision-pinned validation |
| --- | --- | --- |
| UNION ALL consumer parallelism | Pure concatenation may retain parallel input; LIMIT demand stays lazy, scalar branch evaluation stays ordered, and blocking operators/SINGLE build contracts stay intact. | [Compiler topology and lazy-consumption tests][integration-union-tests] |
| Distinct-set work consolidation | One final owner removes duplicates across workers; INTERSECT ALL/MINUS ALL retain one multiplicity owner, not replicated broadcast counters. | [Compiler set-merge tests][integration-set-tests] |
| Set iterators and join/vector projection | Retain duplicate/NULL/membership semantics and immutable allocation provenance. Unsupported types/layouts keep fallback; semantic expression errors keep their public code/message. | [Membership projection tests][integration-join-tests], [public expression-error test][integration-error-tests] |
| Window prefix reuse | Reuse only supported cumulative states/frame shapes; preserve peer, NULL, boundary and checked-error behavior. Unsupported frames keep ordinary evaluation. | [Window tests][integration-window-tests] |
| Pipeline wake-up and terminal cleanup | Bounded hints never reserve channel slots; borrower batches drain after producer quiescence and before recovery owners retire. Cancel/reuse/terminal accounting use the existing attempt. | Memory-design amendment's ownership/lock/evidence map; [real multi-CN SQL][integration-multicn-tests] |

These are separate validation closures, not reasons to add a common execution
framework. They change neither SQL syntax nor the previously assigned grouping
protocol fence. Reverting an executor fast path is separate from disabling
shared-computation planning; do not undo borrower cleanup while retaining the
owner migration that needs it.

### Evidence and review decision

[CI run 37427131266][integration-ci] is successful at the implementation revision
above, including SCA, UT, coverage and multi-CN BVT. The accessible tests below
cover positive and refused paths; full local planner/compile tests and public
fanout/semantic-error/multi-CN tests also passed. The memory amendment records
normal/race repetition counts and remaining contention/spill-cost controls.
Historical TPC-DS improvements remain qualified in the PR body; they are not a
fresh latest-head runtime A/B. TPCH 100G previously preserved 22/22 plans and
results versus the immediate integration control, not latest main. A requested
TPCH 1T-only auto-test run is additional regression evidence, pending completion.

No reviewer design approval is recorded for integration-v1 as of 2026-10-06.
The exact document commit and eventual review decision are linked from #29646;
the existing v11 decision log below remains historical, not automatic acceptance
of this amendment.

[integration-grouping-tests]: https://github.com/matrixorigin/matrixone/blob/0a647334ea9e6ab5270cac0fe70e4e8c1596ab09/pkg/sql/plan/grouping_set_input_test.go
[integration-fanout-tests]: https://github.com/matrixorigin/matrixone/blob/0a647334ea9e6ab5270cac0fe70e4e8c1596ab09/pkg/tests/issues/grouping_set_materialized_fanout_test.go
[integration-union-tests]: https://github.com/matrixorigin/matrixone/blob/0a647334ea9e6ab5270cac0fe70e4e8c1596ab09/pkg/sql/compile/union_all_lazy_test.go
[integration-set-tests]: https://github.com/matrixorigin/matrixone/blob/0a647334ea9e6ab5270cac0fe70e4e8c1596ab09/pkg/sql/compile/distinct_set_merge_test.go
[integration-join-tests]: https://github.com/matrixorigin/matrixone/blob/0a647334ea9e6ab5270cac0fe70e4e8c1596ab09/pkg/sql/colexec/hashjoin/membership_projection_test.go
[integration-error-tests]: https://github.com/matrixorigin/matrixone/blob/0a647334ea9e6ab5270cac0fe70e4e8c1596ab09/pkg/tests/issues/order_expression_error_test.go
[integration-window-tests]: https://github.com/matrixorigin/matrixone/blob/0a647334ea9e6ab5270cac0fe70e4e8c1596ab09/pkg/sql/colexec/window/window_test.go
[integration-multicn-tests]: https://github.com/matrixorigin/matrixone/blob/0a647334ea9e6ab5270cac0fe70e4e8c1596ab09/pkg/tests/issues/shuffle_multicn_test.go
[integration-ci]: https://github.com/matrixorigin/matrixone/actions/runs/37427131266

## PR #31761 amendment: analytic execution

Revision: **analytic-execution-v1**, owned by the optimizer/compiler maintainers
under [#26768](https://github.com/matrixorigin/matrixone/issues/26768), implemented
in [#31761](https://github.com/matrixorigin/matrixone/pull/31761). Design decision:
**pending**. The PR links the exact document commit and review decision. The
size and planner/compiler/executor boundary changes trigger design review; this
amendment supplies that review input, not a claim of prior approval.

### Problem, scope, and composition

The remaining work is avoidable multiplicity, repeated scalar evaluation after
join fanout, late ordinary runtime filters, and serial projection after UNION
fan-in. Increasing DOP or spill thresholds does not remove that work. The
proposal uses SQL bag/set semantics and total pointwise-expression identities;
statistics rank opportunities but never prove equivalence. It extends existing
SEMI, PROJECT, broadcast HashBuild, and bounded vector-selection owners instead
of adding a scheduler, aggregate-state format, or cross-query cache.

The implementation order is part of the contract:

| Boundary | Owner and operation | Composition invariant |
| --- | --- | --- |
| After INNER join ordering, association, initial build/probe selection and aggregate pullup | `QueryBuilder.reduceSetMembershipJoins` changes eligible set-arm INNER joins to SEMI; ordinary stats, SEMI pushdown and orientation then run | Do not freeze an existence boundary before INNER enumeration can remove fact multiplicity. |
| Final physical runtime-filter generation | `generateRuntimeFiltersInTree` adds optional deep pairs | Preserve finalized join conditions, distribution and estimates; an optional filter later removed by compilation must not leave optimistic costs behind. |
| After column remapping and ordinary projection removal | `pushdownGroupingExpressions` inserts a build-side PROJECT | Preserve old build slots, grouping ordinals and all observable references; do not recost or reselect shuffle afterward. |
| Physical scope construction, then topology validation | `Compile` places eligible UNION projections and proves deep-filter publishers | Revalidate actual scope placement/startup/completeness; logical eligibility alone cannot authorize a scan wait. |
| HashJoin probe and finalize | Existing operator batches selections | Preserve match ownership, NULL extension, iteration order and terminal cleanup. |

Every pass proves its own conditions against its current input. Set reduction
can introduce a SEMI boundary that makes the deep-filter tree ineligible;
group-expression motion rejects nodes carrying runtime filters. These are safe
missed opportunities, not reasons to relax either proof. `HashOnPK` is cleared
and recomputed from current inputs, never inherited from a previous rewrite or
trial. New parallel UNION DISTINCT ownership is **not** in this amendment.

### Set-membership reduction

For a non-ALL UNION/INTERSECT/EXCEPT arm, duplicate elimination makes
`distinct(project_A(A INNER JOIN B))` equivalent to
`distinct(project_A(A SEMI JOIN B))`. A preserves its own duplicates until the
original set operator removes them; SQL NULL comparison and set equality remain
owned by the existing join and set operators. No key-uniqueness estimate is
needed. Right-only output is symmetric after logical child exchange.

Admission requires a direct PROJECT over an equality INNER JOIN, output from
exactly one input, and one ownership path across all query steps. The complete
arm must contain only supported scans, projections, filters and INNER joins
with total, side-effect-free expressions. This whole-domain proof matters:
SEMI short-circuiting could otherwise suppress a cast error in the discarded
input even when the output columns are safe. Shared ancestors, correlation,
materialization/message dependencies, runtime filters, barriers, LIMIT/OFFSET,
unknown expression owners and unsupported nodes reject the rewrite. ALL sets,
COUNT, windows and mixed-side outputs are not duplicate-insensitive witnesses.

No node, runtime worker or new retained state is added. The ownership census
visits each reachable node/edge; each candidate then checks its arm rather than
enumerating a rewrite fixpoint. Final global duplicate elimination remains one
owner across worker outputs, retains physical equality keys, and inherits the
set node's `agg_spill_mem`. This is not parallel final DISTINCT.

### Group-expression motion before join fanout

A deterministic total function of build columns may be evaluated before an
INNER join without changing which result value each joined row receives. This
does **not** move aggregation or introduce `SUM(SUM(...))`. The first admitted
domain is the resolved three-argument VARCHAR `SUBSTRING` overload, with
literal INT64 offset/nonnegative length, valid declared width, and unchanged
charset/collation and declaration metadata. Unsafe casts, arbitrary functions,
unknown provenance, and incompatible types retain join-then-evaluate.

The shape is AGG over a non-right, non-shuffle equality INNER join with a plain
build scan. It is SELECT/AP only, without prepared parameters, correlation,
background queries, shared ancestors, inactive grouping keys or extra execution
owners. The candidate input cannot be a join-condition input. Every remaining
aggregate expression, HAVING and hidden declaration reference participates in
the slot-use proof: preserve the old output slot if another consumer needs it;
otherwise replace only that slot. The original group ordinal remains fixed.

Cost admission requires finite positive row/width estimates and at least 4x
estimated join-output/build-row fanout. At most one expression is moved per
join. One extra build value has declared modeled width
`VarlenaSize + 4 * result_character_width`; existing HashBuild accounting and
spill limits still govern its retention. Bad stats can make this tradeoff
slower or wider, but cannot change results or relax a budget. Traversal rejects
depth 64, retains at most 4097 visited nodes, and bounds each reference
proof to 4096 expression visits. Projection errors/allocations retain the
existing child, batch and query cleanup owners.

### Deep ordinary runtime filters

This extends ordinary INNER-join filters, not the scalar `SINGLE` contract.
The candidate is a non-right broadcast INNER join with one bare-column equality
key. Exact SQL-equality encoding, ordinary selectivity/key-count admission and
payload limits are retained. A bounded, single-step SELECT tree must have no
shared nodes, correlation, source steps or unsupported dependencies. Existing
scan-filter edges must point from an ancestor build to its probe subtree,
never into the producing build. Tree depth is below 128, node count at most
4096, and each ordinary-node expression inspection has a 4096-visit budget.
UNION ALL may appear in the tree: its branches are disjoint, so each pair stays
inside one branch. A lazy UNION ALL still loses its pairs at compilation.

Lineage crosses only INNER joins and transparent FILTERs, with total predicates
and no LIMIT/OFFSET. It cannot cross PROJECT, AGG, SORT, outer/SEMI/ANTI/SINGLE
joins or other evaluation barriers. Descending into an inner build additionally
requires its probe sibling to be safe to skip: pruning that build can prevent
the sibling from running. Same-collation bounded text widening may prove
totality, but the cast and original predicates remain; this is not permission
to suppress arbitrary conversion diagnostics.

The wait/completeness proof has a separate physical owner. After all scopes are
built, compilation requires a naturally local AP graph on one message board,
no dependent-source or lazy/remote startup, at least one consumer and exactly
one non-shuffle, Mcpu=1 publisher for each tag. The publisher must be recorded
by the broadcast-build construction path after it has made the input complete;
one arbitrary HashBuild or one partial worker is insufficient. Lower local
shuffle is allowed only when the complete broadcast still meets that proof.
No CN relocation, forced producer launch or additional startup protocol is
introduced to make a filter eligible.

The state sequence is: logical candidate -> physical proof -> retained pair or
pair removal -> existing complete-build publication -> scan consumption ->
existing query cleanup. On rejection both publisher and scan spec are removed
before execution, including a private source-node view so initialization or
serialization cannot resurrect a wait. The reusable logical plan is unchanged.
On admission the original join still decides results: complete empty/no-key
state may publish DROP; a supported bounded key set publishes IN; excess keys,
spill or unavailable/unsupported payload state publish PASS. Build error and
cancellation use existing HashBuild finalization/message-board cancellation,
not a successful empty-build result. Reset/Free retain the existing exactly-once
generation gate and release payload/key storage. There is no new queue,
goroutine, retry, persistent state or independent memory ledger.

### Projection before UNION ALL fan-in

A total pointwise projection commutes with unordered concatenation. Compile
attaches an independent projection to each existing branch/packed worker,
then preserves the one-stream downstream merge. Supported expressions are
type-correct columns/literals, GROUPING over columns and the resolved IF
overload with non-failing numeric/Boolean truth conversion and total branches.
Deferred-conversion literals, text truth conversion, arbitrary functions/casts,
side effects and unknown executable fields reject admission.

Outer streaming demand, LIMIT/OFFSET/order, barriers, ordered scalar UNION
evaluation and TP execution retain the legacy placement. Branch semantics,
grouping sentinels, result types and existing Mcpu are unchanged. A pass-through
UNION marker is not a branch activation owner: only a UNION with more than one
sequential branch installs a starter; missing or multiple real owners still
fail. Existing scope cancellation and partial-compilation cleanup remain the
owners of branch operators and receivers.

There is no new worker pool or higher selected DOP. Expression work stays
linear in input rows, but per-worker expression/result buffers replace one
serial projection's buffers: resident output can scale with existing worker
count times batch width. Existing mpool accounting and bounded receiver queues
remain authoritative; high-core machines are not assumed to gain linearly.
This change does not parallelize final global deduplication.

### RIGHT-join batching and other executor fast paths

The original INNER-only matched-row batching restriction is extended narrowly
to unique, residual-free RIGHT joins. Every successful build ordinal is marked
in the existing bitmap before projection. Worker bitmap union, single-match
checks and unmatched-row ownership are unchanged. Finalize can gather adjacent
iterator rows from the same build batch using the existing ordinal scratch;
this applies to existing finalize consumers, not just unique RIGHT joins.
It never sorts selections or changes which rows the iterator emits. Unmatched
probe columns are NULL-extended as before.

Scratch remains bounded by `hashmap.UnitLimit`, output by `DefaultBatchSize`.
Whole flat varlena vectors use selected-payload copying so dead area bytes are
not retained. Allocation failure returns without publishing an incomplete
batch; existing Reset/Free and mailbox cancellation own all cleanup. Non-unique
or residual matched-probe paths retain their existing loops.

The accompanying hash/selection, COUNT, scalar MIN/MAX, NULL-ELSE CASE, group
and sorted-Partition merge fast paths reuse existing owners and supported-type
fallbacks. They do not change aggregate-state/error contracts or bounded-RANK
admission. Heap merge uses the existing comparator and stable tie ordering;
concatenation cannot preserve a sorted flag without proof. Shuffle must drain
buffered terminal batches before release. These correctness requirements remain
independent of the planner optimizations and their measured speedups.

### Alternatives, operations, and validation

Keeping legacy plans is the fallback and cheapest implementation, but retains
unobservable multiplicity and serial scalar work. Pushing arbitrary expressions
or filters through every operator would expose more opportunities but lacks the
evaluation-domain/startup proof. A general memo, adaptive DOP or distributed
filter coordinator is a much broader ownership/search change; none is needed
for these identities. The selected approach reuses narrow existing operators,
accepting missed opportunities rather than speculative equivalence.

There is no new SQL option, persistent/catalog/wire format, authentication or
tenant boundary. Full-cluster shutdown upgrade and existing formats suffice;
no mixed-version gate is introduced. Existing `runtimeFilter=1` can disable
ordinary filter generation. The other new paths have no new session switches:
targeted implementation reverts restore their legacy paths before new queries
are admitted. Revert a complete planner/compiler pair, and preserve correctness
fixes for uniqueness, spill settings, metadata and terminal cleanup. Already
running queries retain their original process-owned cleanup.

Plain EXPLAIN and physical operator profiles expose the SEMI, build projection,
scan-filter pair and before-merge projection. No new per-row instrumentation is
required. Comparable same-query or same-fixture controls must include terminal
results; time, memory and spill are collected where they support the mechanism.
TPC-H controls check shared hot paths, not unrelated numerical query neighbors.
No fixed 1 TiB rerun is required solely for a documentation amendment.

| Contract | Existing focused validation | Required refusal/terminal oracle |
| --- | --- | --- |
| Set multiplicity and ordering | [set-membership tests](../../pkg/sql/plan/set_membership_reduction_test.go) | ALL/count/window/mixed output, fallible origins, shared ownership/dependencies remain unchanged. |
| Group-expression domain and slots | [group-expression tests](../../pkg/sql/plan/group_expression_pushdown_test.go) | Original column still used, provenance/type mismatch, weak/invalid cost, shared and physical barriers. |
| Deep logical order and physical completeness | [planner tests](../../pkg/sql/plan/deep_runtime_filter_test.go), [compiler tests](../../pkg/sql/compile/deep_runtime_filter_test.go), [topology tests](../../pkg/sql/compile/runtime_filter_topology_test.go) | Cyclic waits, unsafe siblings, remote/lazy/TP/partial/cloned publishers lose both endpoints; logical plan remains reusable. |
| UNION projection and activation | [projection tests](../../pkg/sql/compile/parallel_union_projection_test.go), [lifecycle tests](../../pkg/sql/compile/lazy_branch_completion_test.go), [public CTE case](../../test/distributed/cases/cte/evaluation_identity.sql) | Packed workers and grouping rows preserved; streaming/scalar/fallible controls remain lazy; passive markers never own startup. |
| Matched/finalized join projection | [unique tests](../../pkg/sql/colexec/hashjoin/unique_projection_test.go), [finalize tests](../../pkg/sql/colexec/hashjoin/finalize_projection_test.go) | Ordered NULL/duplicate/varlena results, allocation failure, reset and reuse retain original ownership. |

These links describe coverage, not an approval or a substitute for public SQL
result comparison. Performance evidence and its source revisions remain in
#31761; historical measurements are not relabeled as a fresh rebased run.
Implementation approval follows the explicit design decision on this amendment
and risk-proportional normal/race/public/CI evidence under the acceptance
contract below. New semantic deviations require a further design update.

## Motivation

TPC-DS 1 TiB exposed repeated fact-table work, late filters, unnecessary
outer-join barriers, underestimated ANTI output, and lost distribution. The
same shapes occur in ordinary analytic SQL. Fixing individual query numbers
would hide the underlying defects and make the optimizer brittle; the goal is
to admit only transformations that follow from SQL semantics and explicit
schema facts.

## Scope and non-goals

In scope:

- materializing a deterministic multi-reference CTE once;
- sharing the detailed input of planner-generated grouping sets;
- positive existential MARK-to-SEMI transformations;
- attaching an exact runtime filter for an uncorrelated scalar equality while
  leaving its `SINGLE + FILTER` pair in place;
- extracting a common typed join equality from every DNF arm;
- guarded LEFT-join association and LEFT-to-ANTI conversion;
- conservative ANTI cardinality and exact shuffle-lineage reuse;
- batching output projection for unique residual-free INNER/RIGHT hash joins,
  with the RIGHT match-tracking and finalize contract in the #31761 amendment;
- bounded per-partition `RANK` for a small literal upper bound while retaining
  every row tied at the rank boundary.

Not in scope:

- a general memo or cost-based rewrite search;
- runtime adaptive plans;
- making inaccurate statistics a semantic proof;
- sharing recursive, correlated, volatile producers, or a producer without one
  guaranteed complete legacy evaluation witness;
- moving a `SINGLE` join or its cardinality check across another join;
- computed-key distribution equivalence or inferred uniqueness;
- partial `SUM` below a join until an aggregate-state merge contract can prove
  identical value and error semantics for an explicitly enumerated type set;
- aggregate-prefix reuse for checked fixed-width, approximate, or
  floating-point states without a merge contract that preserves both values
  and error timing;
- bounded `RANK` for prepared/dynamic bounds, unsafe predicates, unsupported
  partition-key equality, or bounds above 1024;
- query-, schema-, table-, benchmark-, or scale-specific branches.

## First-principles invariants

Every rule must preserve all of the following. Failure to prove any item keeps
the pre-existing plan.

1. **Bag semantics:** rows, duplicates, NULLs, and aggregate values are
   unchanged.
2. **Three-valued logic:** NULL extension, marker truth tables, and residual
   predicates are preserved.
3. **Evaluation domain:** a rewrite must not evaluate volatile or potentially
   failing expressions on additional rows or columns.
4. **Correlation and scalar cardinality:** correlated inputs do not cross a
   scope boundary, and a scalar subquery retains its `SINGLE` cardinality
   check.
5. **Lineage:** every moved or reused expression traces to exact binding tags
   and column positions through supported projection shapes.
6. **Uniqueness:** row-preservation or non-multiplication claims require a
   complete declared primary-key equality; estimates never substitute for it.
7. **Consumption:** an eagerly materialized CTE is shared only when at least
   one legacy occurrence is guaranteed to drain the complete producer. A
   witness behind joins is kept on the exact build path of every
   planner-approved full-build join ancestor. Other readers may stop early
   because the source supports independent release. The bounded statement-local
   `mo_current_roles` closure, optionally through direct one-column identity
   projections only, remains the sole no-witness exception.
   Grouping-set output uses the same independently readable bounded source.
8. **Determinism:** recursive, external, side-effecting, volatile, and unknown
   operators remain on the old path.
9. **Bounded resources:** planner work, plan growth, materialized memory, spill,
   and executor ownership remain bounded as specified below.
10. **Fail closed:** missing metadata, unsupported type/operator shape,
    ambiguous ownership, an invalid estimate, or a failed proof returns the
    unchanged plan.
11. **Optional-filter monotonicity:** an optional runtime filter may remove only
    a row that the original predicate cannot accept.  Missing, malformed,
    unsupported, or multi-row scalar state publishes `PASS`.
12. **Stable ordering:** an executor specialization must preserve the legacy
    probe/output order and the SQL peer relation; batching may not regroup rows
    across source batches when that would reorder the stream.

## Rule architecture and ordering

The optimizer does not run these rules to a generic fixpoint. Each rule is a
single deterministic tree/graph pass at a named boundary. A later rule may see
the output of an earlier rule, but must re-prove its own preconditions instead
of treating the earlier rewrite as evidence.

### Bind-to-logical boundary

After binding a SELECT and before ordinary `createQuery` optimization:

1. record all non-recursive CTE occurrences;
2. admit and build a shared CTE producer;
3. rewrite only reachable consumers to `SINK_SCAN`;
4. rewrite compatible planner-generated grouping-set branches to share their
   input, subject to the negotiated protocol gate.

CTE sharing precedes grouping-set sharing because a grouping branch may contain
a nested CTE source. Both passes leave their historical inline/branch plans in
place when rejected.

### Logical rewrite boundary

For each query step, the relevant order is:

1. flatten subqueries and establish `MARK` and `SINGLE` semantics;
2. normalize and push filters, including total cross-relation DNF factoring,
   filtering-marker conversion, and bounded OR-of-EXISTS folding;
3. remove a provably effectless aggregate;
4. convert a guarded LEFT/NULL-filter idiom to ANTI;
5. recalculate statistics only if that conversion changed the tree;
6. perform join ordering and remove redundant join conditions;
7. apply preserved-side and nullable-side outer associations;
8. choose build/probe sides;
9. pull aggregates and recalculate statistics;
10. push SEMI/ANTI joins and optimize DISTINCT aggregation;
11. recalculate statistics and finalize build/probe sides.

LEFT-to-ANTI runs before the first full costing boundary so join enumeration
sees the legal shape.  The scalar rule never moves a logical node and therefore
is not part of this boundary.

At step 6, `removeRedundantJoinCond` keeps equalities inferred from the
`ON` clause of a `MARK` or `ANTI` join local to that join
([#36491](https://github.com/matrixorigin/matrixone/pull/36491)).
`MARK` keeps the probe row even when the marker is false or unknown.
`ANTI` keeps rows without a match. Neither join can establish `x = y` for
a later join from its own `x = k AND y = k` condition.

For example, if `(x, y) = (1, 2)` and the only row in `r` has `k = 1`,
two checks of `(x, y) IN (SELECT k, k FROM r)` must both return false.
Dropping `y = k` from the second check would make it true. When an
earlier `INNER` join proves `x = y`, the planner can use one key for each
check because the input already satisfies that equality.

After filter pushdown has exposed window-result predicates, the planner may
annotate the dedicated `PARTITION` child of one `ROW_NUMBER` or `RANK` window
with a proved literal upper bound. This pass does not move the window or its
filter, and it does not run for prepared plans.

### Physical distribution boundary

After logical rewrites stabilize, the planner swaps physical join children,
recalculates physical stats, determines hash-on-PK state, and chooses shuffle.
Shuffle-lineage reuse is allowed only here, against the final remapped join
keys.  Runtime-filter generation and projection removal then run.  Only after
final child orientation and final column remapping may the scalar rule attach a
build spec to the existing `SINGLE` and a probe spec to a safe descendant scan.
No full `ReCalcNodeStats` pass is allowed after physical shuffle metadata is
fixed, and the scalar annotation does not recost the tree.

At physical operator construction, a unique residual-free INNER hash join may
select the batched projection loop without changing the logical plan. A bounded
`RANK` annotation selects the peer-aware two-stage Partition Top-N only when the
negotiated runtime protocol supports its wire contract; otherwise compilation
uses the historical unbounded partition path.

## Detailed contracts

### Multi-reference CTE reuse

An eligible CTE has at least two reachable, type-compatible occurrences, a
deterministic non-correlated non-recursive producer, and at least one complete
legacy evaluation witness. The ordinary in-memory admission is 32 MiB. A
predicate-aware or proven hash-build source may use the existing spill owner,
with an 8 GiB planner ceiling; statement/CN accounting remains authoritative.
Variable-width spill additionally requires a known declared row capacity well
below the 64 MiB record limit. The source recursively splits a wider multi-row
producer batch into independently readable records; a schema whose one row can
approach the record limit keeps the inline plan. Total storage admission uses
the larger of the statistical row width and this declared-capacity width, so a
narrow average cannot disguise a bounded but much wider materialized result.
Planner-introduced sources reserve their estimated retained memory and their
full estimated bytes against one statement-local spill ledger. Spill is
reserved even below 64 MiB because the source also has a bounded in-memory
batch count, which estimated row counts cannot prove will be respected. The
cumulative reservation must fit `processLimitationSize`, the
explicit `processLimitationSpillSize` when set, and the 8 GiB planner ceiling;
otherwise the corresponding CTE or grouping-set rewrite is skipped.

Consumer predicates remain in place. If every consumer constrains a common
producer column with deterministic total predicates, their remapped
disjunction may also bound the producer. Output expressions are shared only
when their full row-and-column evaluation domain is already required or they
are structurally total. A fallible cast/function or incomplete predicate copy
that expands the producer's evaluation domain rejects sharing. When the exact
union of consumer row domains cannot be proved, every producer expression must
also be structurally total, including filters, joins, projections, grouping
keys, aggregate arguments, HAVING and ordering: inline predicate pushdown may
have avoided evaluating any of them on rows which eager materialization would
visit. A zero/dynamic
`LIMIT`, a limit on a non-blocking operator, `APPLY`, sampling, or a consumer
join that can skip this exact input cannot establish the required witness;
sharing remains possible only when another occurrence supplies one. A positive
literal limit is a witness only on hash aggregation or sort, which must consume
their complete input before producing the first row; `OFFSET` alone does not
shorten a fully consumed stream. A consumer predicate hidden above a projection
or other tag-remapping boundary makes the row-domain proof inexact unless that
boundary is explicitly inverted; it is never treated as an unfiltered consumer.

A witness admitted as an equality INNER/SEMI hash input, or as the logical
right build of a non-right LEFT hash/loop join, receives a physical build
marker. Every join ancestor is checked even after an aggregate or sort
established a local drain, because an empty hash build can skip its probe
subtree entirely. CROSS, full outer, probe-side, conflicting build
dependencies, and unknown join shapes cannot establish a witness. Later join
ordering and costing must keep the marked subtree on each physical build path;
otherwise the complete-evaluation proof is invalid. Non-witness readers may
stop early only because their independent source release cannot block the
producer or another reader. A predeclared runtime-filter dependency, fixed join
order, or direct function-scan build that pins the opposite child rejects that
witness path.

### Grouping-set input sharing

Only the internal `UNION ALL` created by one `ROLLUP`, `CUBE`, or `GROUPING
SETS` binding is eligible. User-written `UNION ALL` is excluded. Branches must
have identical typed group expressions and aggregate state shapes,
deterministic expressions, and positive cost. Determinism and CTE totality
checks cover expressions stored outside the ordinary node expression lists as
well, including `VALUES` expressions carried by `RowsetData`.

The selected form evaluates input expressions once, emits one derived batch
per grouping set, uses NULL vectors for inactive keys, and adds a hidden set id
to keep equal values from different sets distinct. The expansion operator
retains at most one input batch plus the current derived batch. The reduced
aggregate output is then written once to the bounded materialized source and
read independently by every branch. A lazy `UNION ALL`, `LIMIT`, `OFFSET`, or
cancellation may stop any branch without backpressuring the producer or other
readers; last-owner release reclaims memory and spill state.

Admission accounts for the actual fanout shape: one output write plus one full
output scan per grouping branch. The comparison uses the number of branches,
estimated producer work, declared input/output row widths (including Varlena
cells and variable-width payload capacity), and a twofold safety margin.
Unknown, invalid, overflowing, or marginal estimates keep the legacy plan.
Estimated materialized output above 8 GiB is rejected before execution; the
statement/CN resource owner remains authoritative below that planner ceiling.
The declared width of one output row must also stay well below the shared
source's 64 MiB spill-record bound; larger or unknown rows retain the legacy
branches, while wider multi-row batches are split by the source.
Grouping-set sources share the same cumulative planner reservation with CTE
sources, so several individually bounded rewrites cannot silently exceed an
explicit statement memory or spill cap. Spill admission includes record,
vector, nullable-bitmap, and transient-provenance framing at the legal worst
case of one record per estimated row; a payload-only estimate is not a valid
upper bound when operators emit small batches. The source contract accepts
only finalized positional batches: SQL-invisible `Attrs` are dropped before
retention or spill, and aggregate-state `ExtraBuf` is rejected rather than
silently lost on the in-memory clone path. Transient spill encode/decode
buffers use the statement/CN execution-memory ledger; the recursive-only
`cte_max_memory_bytes` quota is not reused by non-recursive shared sources.
Retained clones and spill-decoded vector storage use the same execution
allocation account until their owner releases them. Oversized batches are
encoded directly from bounded row ranges, without first compacting a second
copy of the whole producer batch.

A finite top-level `sql_select_limit` can prevent lazy `UNION ALL` branches
from starting. Ordinary finite caps and all dynamic prepared caps therefore
keep both shared-source rewrites disabled: the cap is materialized only after
optimization and cannot participate in the logical drain proof.

Grouping-set sharing requires a legacy full-drain witness. If any legacy branch
may not start or may stop early, every grouping and aggregate expression must
also be structurally total. This prevents the eager producer from evaluating a
previously inactive fallible expression on rows that an outer `LIMIT` or a
conditionally skipped input would never reach. There is one proof-based
exception: if every legacy grouping branch is independently proved to drain its
complete input, the rewrite may accept deterministic expressions without a
structural-totality proof. In that case the old plan already evaluates every
branch's active grouping expressions and every aggregate over the same complete
row domain. The exception changes evaluation placement, not its row/column
domain. Expression-removal safety, deterministic subtree, aggregate
configuration, type, and branch-rewrite checks still apply; an unknown or
partial drain proof keeps the totality requirement.

Grouping expansion never feeds finalized aggregate values into a second SQL
aggregate. Every grouping set consumes the same raw input stream in its
original order. This is required even for fixed-precision decimal `SUM`:
checked fixed-width addition is not associative in error semantics, so
`SUM(SUM(v))` can overflow on finer partial groups when the corresponding raw
coarser `SUM(v)` succeeds through cancellation. Type/scale equality and
statistics do not prove otherwise.

Runtime-empty input is not equivalent to the absence of grouping sets.  If and
only if an all-rolled grouping set exists, projection emits one key-only
synthetic row carrying a hidden marker.  `Group` publishes the grouping key but
passes `GroupNotMatched` to every aggregate, and `MergeGroup` merges multiple
empty CN partials into one logical row.  Thus `COUNT(*)` is zero, `SUM` is NULL,
and `GROUPING()` bits remain correct.  An empty input with no all-rolled set
emits no row.  The rollup sentinel is separate from SQL NULL and duplicate
grouping sets retain their duplicate output rows.

Grouping provenance is scoped to the grouping extension that created it.
Dynamic grouping distinguishes its own rollup sentinel from an ordinary SQL
NULL; it therefore cannot consume a sentinel inherited from an inner
ROLLUP/CUBE/GROUPING SETS relation without splitting one outer SQL NULL group
into two. Until relational boundaries explicitly normalize inherited grouping
provenance, an input subtree that can expose a grouping sentinel keeps the
legacy outer plan. A grouping-set candidate whose output feeds another grouping
extension also keeps its legacy shape, because materializing the inner sentinel
can change how that outer legacy branch hashes it. The proof follows both child
edges and materialized source steps, and captures consumer ancestry before any
candidate rewrite, so rewrite order cannot bypass either guard.

The vector grouping representation is gated by cumulative MORPC v49. Peers on
v48 or older get the historical branch-per-grouping-set plan. The protobuf
fields are append-only, and mixed-version tests use the real v48/v49 boundary.
Sender and receiver recursively reject v49 grouping metadata when the
negotiated runtime version has rolled back below v49, so a prepared or cached
plan cannot bypass the planning-time gate.

### Existential MARK and OR-of-EXISTS

A marker may become hashable/SEMI only when it is consumed solely as a positive
Boolean filter.  For `EXISTS` and `NOT EXISTS`, a raw equality remains on
`MARK` only when the resolved comparison and both operands are structurally
total and side-effect-free; the marker is totalized with `IS TRUE` at its
Boolean consumer, and `NOT` is applied only afterward.  `IN`, `ANY`, and `ALL`
retain their historical three-valued predicate handling.  Projected markers,
mixed marker expressions, non-equality correlation, and unsafe build subtrees
are rejected.

Compatible OR arms may share one `UNION ALL` build only when every arm has the
same structurally identical typed outer equality keys, every projected inner
key and comparison is total and side-effect-free, inner types agree, the MARK
prefix is consecutive, and no marker escapes.  Duplicate inner keys are
harmless because SEMI observes existence.  Different outer keys, duplicate or
missing key positions, `NOT EXISTS`, value-comparison markers, fallible keys,
and volatile branches retain the original MARK chain and filter.

### Uncorrelated scalar filters

The `FILTER + SINGLE` pair never moves.  After final physical orientation and
column remapping, an exact runtime filter may be attached only for a typed
equality between one existing `SINGLE` outer output and its uncorrelated scalar
output. The outer expression must trace as an exact bare-column lineage to a
table scan through only INNER or preserved-side non-right SEMI/ANTI joins with
deterministic total join/filter predicates. A logical shuffle flag does not
change that value or row-domain proof, so it is not itself a rejection reason;
physical delivery is proved separately after scopes are built.

For INNER joins, lineage may follow either child. Following child 1 (the
physical build side) is admitted only when child 0 is independently proved safe
to skip: the complete subtree must be deterministic and total, with a narrow
fallback for a plain raw-column table scan with total scan predicates. This is
required because an empty/NULL/nonmatching scalar filter can empty HashBuild
before the sibling probe runs. Without that proof, build-side lineage is
rejected. SEMI/ANTI lineage may follow only logical child 0 of a non-right join.
The lineage may not cross an outer join, aggregate, window, projection, nested
`SINGLE`, limit, offset, or another evaluation barrier.

The runtime filter is optional: actual scalar cardinality publishes `DROP` for
zero rows or one NULL, one exact `IN` value for one supported non-NULL row, and
`PASS` for multiple rows, malformed/unsupported encoding, or missing state.
The original `SINGLE` and filter still execute and remain the sole owners of
cardinality error 1242 and final predicate semantics. After physical scopes are
built, every consumer must have exactly one producer on the same execution CN,
and every producer must have a colocated consumer. A distributed scalar may
therefore have one complete producer per execution CN. If this topology cannot
be proved, compilation removes both optional endpoints before any pipeline
starts and executes the unchanged logical plan.

### Batched unique INNER hash-join projection

The original path batches result projection for an INNER join whose build map
is proved unique and which has no residual predicate or unmatched-row contract.
The #31761 amendment above adds RIGHT matched-row batching while retaining its
bitmap/finalize owner; it also defines the independent finalize gather path.
`Find` still determines one build ordinal for each probe row. The
operator records at most one hashmap chunk of matching probe/build ordinals in
fixed operator-owned scratch, appends probe vectors in one selection, and
appends build vectors in consecutive source-batch runs. It never sorts or
groups non-consecutive build batches, so probe order, repeated references to the
same build row, NULLs, and result-column order are identical to the row-at-a-
time path. Other matched-probe paths retain their existing loops; the RIGHT and
finalize extensions do not remove their unmatched-output contract.

The scratch arrays are statically bounded by `hashmap.UnitLimit` and reused for
the operator lifetime; the result remains bounded by `DefaultBatchSize` and is
charged through the existing result allocation account. A partial vector append
failure returns the allocation error through the existing terminal cleanup; no
row is published from the incomplete result batch. Reset/reuse overwrites all
selected slots and retains no source batch beyond the existing hash-join owner.

### Exact bounded per-partition RANK

A single `ROW_NUMBER` or `RANK` window with non-empty PARTITION/ORDER keys may
use Partition Top-N when a conjunction proves a non-negative literal upper
bound at most 1024. `OR`, a wrapped/ambiguous rank reference, unsafe expression,
prepared parameter, incompatible partition-key equality (floating NaN, JSON,
or array forms), multiple windows, missing order/partition keys, and larger or
dynamic bounds keep the ordinary partition/window plan. The original window
and filter remain, so the annotation only reduces their input.

`ROW_NUMBER` retains at most N rows per partition. `RANK` retains an N-row core
heap plus every row equal under the complete SQL ORDER BY comparator to the
current worst core row. When a better row changes the boundary, obsolete ties
are recycled; boundary peers may legitimately make retained rows grow to the
full partition because exact `RANK <= N` can output that many rows. Output is
sorted by the same comparator and emitted in `DefaultBatchSize` chunks. The
two-stage distributed path pre-reduces on each input and then applies the same
peer-aware reduction after merge; a with-ties operator is invalid without
`PreReduce`. Partition equality normalizes the rollup sentinel to SQL NULL on
private key copies, and rank offsets are relative to each reduced partition.

The heap/core bound, peer-growth exception, vector ownership, varlen compaction,
cancel checks, error propagation, reset, and free paths are executor invariants.
The tie-link slice is charged to the process memory pool, obsolete slots are
reused, and all retained batches, keys, links, and output are released by the
existing Partition owner. This is an exact output-sensitive bound, not a claim
that ties are capped or spillable.

### Common DNF equality

For `(K AND A) OR (K AND B)`, `K` may be copied to the join condition only when
every disjunct contains the same typed structural equality, lineage places its
operands on opposite inputs, and the resolved predicate and operands are total
and side-effect-free. The original DNF remains as a residual. Computed unsafe
keys, partial arm coverage, incompatible types/casts, volatile expressions,
and ambiguous lineage are rejected.  The single-table guard recursively
collects all relation tags; a known single-relation DNF remains intact for
range folding, while unknown lineage cannot prove single-relation ownership.
The walk does not distribute expressions or enumerate a Cartesian expansion of
terms.

### LEFT and ANTI transformations

- `(A LEFT JOIN B) INNER JOIN C` may become `(A INNER JOIN C) LEFT JOIN B`
  only when the upper predicate references only A/C and complete equality to a
  declared key of C proves the moved join cannot multiply an A row.
- `LEFT JOIN ... WHERE nullable_side_not_null_key IS NULL` may become ANTI only
  when the marker traces through pure projections to a declared NOT NULL scan
  column on the nullable side, no remaining consumer observes a nullable-side
  binding, and the marker test is the pure filter idiom.
- `(A LEFT JOIN B) INNER JOIN C` may become
  `A INNER JOIN (B INNER JOIN C)` only when every upper predicate references
  B/C and at least one bare B equality is null-rejecting.

Both moved predicates must be deterministic and structurally total. RIGHT/FULL
joins, computed/nullable markers, partial keys, non-equality predicates, and
unknown lineage stay unchanged.

ANTI output uses 50% of the finite non-negative logical-left estimate when key
overlap is unknown. A
lower bound involving right-row count is allowed only for a complete PK
equality proving that each right row excludes at most one left key. This is a
cost estimate only and is clamped to `[0, left_rows]`; a partial PK, a PK found
only on the right, a computed key, or propagated uniqueness does not qualify.

### Shuffle lineage

An exact left distribution may survive a left-preserving join only when the
next consumer uses the same bare left key. The proof follows explicit column
lineage after final remapping. Right/build lineage, changed or computed keys,
ambiguous projections, and RIGHT/FULL joins force the existing reshuffle.

Distribution scope is part of that proof. A simple multi-CN shuffle gives one
cluster-global owner for each key and may be reused by an aggregate on the same
key. A hybrid join keeps probe rows partitioned only within their originating
CN; another hybrid join may reuse that local partition because its build side
is delivered to every CN's matching bucket, but an aggregate must reshuffle to
establish cluster-global key ownership. Exact key lineage alone never upgrades
local ownership to global ownership.

## Compatibility and security

CTE and outer/anti rewrites use existing plan node and expression types.  They
change no catalog, storage, backup, client, authentication, authorization, or
tenant boundary.

Grouping-set sharing adds append-only pipeline fields and is never planned
below MORPC v49; a v48 or older deployment receives the complete legacy branch
plan. Send and receive boundaries also fail closed if a plan containing those
fields is transmitted after a runtime protocol rollback. Scalar filtering adds
the optional `RuntimeFilterSpec.scalar_predicate` plan field.  A new executor
receiving an old plan sees false.  An old executor ignores the unknown field;
non-empty unsupported state cannot synthesize the exact one-value payload and
therefore fails open with `PASS`.  Zero-row `DROP` remains a necessary condition.  The
field must survive deep-copy and remote serialization when both peers support
it.  Plans and messages are ephemeral, so restart, downgrade, and
backup/restore require no migration.

Runtime-filter tags and payloads remain inside the existing query-scoped
message path.  The payload cardinality is at most one, so the design adds no
tenant-crossing state or denial-of-service multiplier. Scalar-predicate
messages use the existing current-CN address. A logical lineage may cross a
shuffle only because compilation later proves the concrete delivery topology:
each scan consumer must have exactly one colocated scalar producer, and every
producer must serve a colocated consumer. If placement or parallel expansion
violates that relation, both optional endpoints are removed before execution.

Exact bounded `RANK` adds append-only `partition_top_n_with_ties` fields to the
plan node and pipeline instruction. Planning and physical compilation require
MORPC v68. A v67 or older negotiated runtime compiles the annotated node through
the historical full partition sort/window path with its limit and with-ties
state removed; a remotely received pipeline that nevertheless contains the v68
field is rejected before execution. Encode/decode and recursive child-pipeline
validation use the same v67/v68 boundary, so plan caching or a live protocol
rollback cannot silently discard boundary peers. The unique hash-join batching
path uses no new plan or wire field.

## Resource and failure model

- Planner graph walks keep visited state and are linear in reachable plan nodes
  plus inspected expression nodes. DNF extraction visits the existing tree and
  never expands it distributively.
- OR-of-EXISTS plan growth is linear in the number of admitted branches and
  equality keys. Rejected rules add no reachable nodes.
- CTE materialization uses the existing materialized-source memory account,
  spill files, FD accounting, cancellation, reset, and cleanup paths.
- Grouping expansion owns only vectors for the retained input batch and current
  grouping set. Projection, Group, and MergeGroup release them on reset, free,
  and error. The reduced aggregate output uses the shared materialized source:
  up to 64 MiB or 4096 batches remain resident, overflow requires statement-
  admitted query-scoped spill bytes and one admitted file descriptor, and the
  8 GiB dynamic-expansion planner ceiling prevents
  obviously uneconomic plans. Reader release, cancellation, reset, and the last
  owner close both memory and spill state; retained and decoded vector
  allocations remain charged to the execution account for their complete
  ownership interval.
- The scalar runtime filter adds at most one fixed-cardinality value payload per
  eligible filter.  It reuses the existing query-scoped message owner and adds
  no goroutine, queue, retry, or persistent cache.
- Unique hash-join batching adds two fixed `hashmap.UnitLimit` ordinal arrays to
  the operator and no input retention, queue, file, or goroutine. Result vectors
  remain under the existing allocation account and batch-size limit.
- Bounded `ROW_NUMBER` retains at most N rows per observed partition. Bounded
  `RANK` additionally retains exactly the live peers of the Nth ordering key;
  this can equal the full partition because the SQL result itself can equal the
  full partition. Retained rows, private ordering keys, and the mpool-accounted
  tie links have one Partition owner and are released on reset, free, cancel,
  and error. There is no new file, FD, goroutine, queue, or persistent state.
- No rule adds a goroutine, channel, lock, RPC wait, or persistent format other
  than the append-only optional plan-wire fields described above.
- Allocation, expression, codec, child, and cancellation errors propagate
  through existing owners; no fallback converts an execution error into a
  different result.

## Implementation acceptance

Acceptance evidence is selected from the affected contract and its material
risk, rather than from a fixed benchmark checklist. Correctness, compatibility,
and hard resource bounds remain mandatory. Performance evidence is required for
a changed hot path, but it may be a focused benchmark, profile, representative
SQL comparison, or scale run, whichever most directly exercises that path.

Comparative measurements use the same host, toolchain, fixture, and settings.
They record the tested base and candidate revisions, terminal result, and enough
raw output to reproduce the conclusion. Evidence from an earlier revision may
be reused when the production path, fixture, configuration, and relevant base
contract are shown unchanged; commit metadata or unrelated edits do not force a
rerun.

- rejected shapes must retain the legacy path and result/error semantics in
  focused tests; they need runtime measurement only if their execution path
  changed;
- an admitted hot path needs one direct comparison against its own legacy path:
  either the same SQL on base/candidate revisions or old/new methods over the
  same focused benchmark fixture. Unrelated queries are not acceptance controls;
- no accepted CTE may exceed the 32 MiB resident or 8 GiB spill-planner bound;
- no accepted grouping-set materialization may exceed its 64 MiB/4096-batch
  resident bounds, its 8 GiB planner ceiling, or the lower statement/CN spill
  budget; modeled saved producer
  byte-work must exceed output write/read traffic by the twofold margin;
- grouping-set sharing must reduce repeated detailed inputs and must not create
  more aggregate states than the legacy branches;
- the unique hash-join path must allocate no per-row/per-match scratch and must
  preserve byte-identical ordered results for matched, NULL, repeated-build,
  allocation-failure, reset, and reuse cases;
- Partition Top-N may be admitted only for N <= 1024; `RANK` must emit every
  boundary peer in bounded output batches, and a large peer set must terminate
  without unaccounted memory or a lost/duplicated row;
- outer/existential rewrites must not increase fact-scan count;
- shuffle reuse must preserve the exact key and must not increase planned
  repartitions outside its admitted shape.

TPC-DS 1 TiB runtime is supporting performance evidence, not a correctness
oracle. A faster target query does not offset a semantic failure. Scale
validation records at least the terminal result and wall time. Plan shape and
resource counters are retained when they are needed to prove the claimed scan,
memory, or spill effect; they are not mandatory fields for an unrelated
mechanism.

No-regression evidence is mechanism-local. For an executor change, compare the
legacy and new methods on the same fixture or the same SQL on base and candidate.
For a planner rewrite, compare the same SQL's legacy/current plan and result.
Numerically adjacent or otherwise unrelated benchmark queries prove neither and
are not required. A broader corpus or repeated 1 TiB run is required only when
the affected surface cannot be bounded or an observed regression needs
attribution. An unavailable scale run may remain explicit and must not be
described as a measured performance pass.

## Validation matrix

| Rule | White-box/typed proof | Black-box acceptance | Mandatory unchanged controls |
|---|---|---|---|
| CTE reuse | reachability, complete-evaluation witness, type, determinism, row-domain, memory/spill and build-role tests | public SQL duplicate/NULL/result checks; spill/reset/error/partial-reader paths | no-witness empty-build probe, recursive/correlated/volatile/fallible/unreachable/incompatible producers |
| grouping sets | internal-origin marker, typed branch compatibility, every-branch drain/conditional totality, inherited-sentinel exclusion, byte-aware fanout/storage gate, raw-input aggregate order, MORPC v48/v49 plan and send/receive boundaries, codec round trips | distributed ROLLUP/CUBE/GROUPING SETS results with SQL NULL, rollup sentinel, duplicates, nested grouping extensions, runtime-empty input, decimal cancellation/NULL/empty multi-prefix cases, early-stop readers, and spill | user UNION ALL, aggregate-over-aggregate prefix reuse, partial drain with fallible expression, incompatible state/type, inherited grouping provenance, old protocol, unknown/wide variable row, high-cardinality output, no all-rolled set |
| Redundant join conditions | [Planner tests](../../pkg/sql/plan/remove_redundant_join_cond_test.go) require both comparisons in the next tuple check after MARK or ANTI | [Repeated tuple IN](../../test/distributed/cases/subquery/repeated_tuple_in.sql) checks false, true, NULL, NOT IN and a NOT EXISTS filter | INNER and SEMI matches can establish equality. An input equality survives MARK and ANTI. |
| MARK/OR EXISTS | positive marker ownership, totality, typed keys, and reachable `UNION ALL + SEMI` tests | independent EXISTS/OR results with duplicates, NULLs, multiple/composite arms | NOT/IN/ANY/projected/mixed/volatile/fallible/non-equality/correlated/different-key markers |
| scalar filter | retained `SINGLE`, actual-cardinality state machine, exact join lineage, safe-to-skip build sibling, one-producer-per-CN topology | scalar 0/1/>1-row results/errors; local/shuffled delivery; empty/NULL/one-value sibling error and volatile controls | correlated, unsafe build sibling, right SEMI/ANTI, outer/nested-single/project/window/barrier/limit/unsafe predicate, missing/duplicate/non-colocated endpoint |
| unique hash projection | unique residual-free INNER/RIGHT admission, fixed scratch, ordered consecutive-build-batch selections and RIGHT bitmap tracking | byte-identical matched/NULL/repeated-build and finalized results; allocation error and reset/reuse cleanup | non-unique/residual matched-probe paths and other join modes; unmatched ownership unchanged |
| RANK Partition Top-N | literal-bound recognition, complete peer comparator, obsolete-tie recycle, two-stage exactness, mpool ownership, MORPC v67/v68 boundary and codec round trip | differential ROW_NUMBER/RANK results with NULL/order ties, >batch peer output, grouping sentinel, reset/cancel/error | prepared/dynamic/>1024/OR/wrapped/unsafe bounds, unsupported partition equality, multi-window, old protocol |
| DNF key | exact total common-key, complete relation walk, residual retention | differential DNF results/errors with NULLs and duplicates | single-table range DNF, missing-arm key, computed/fallible/incompatible/volatile/ambiguous key |
| LEFT/ANTI | null-rejection, pure marker lineage, complete uniqueness and rule-order tests | public outer/anti result checks with duplicates and NULLs | nullable/computed marker, partial PK, non-total predicate, RIGHT/FULL/non-equi join |
| ANTI estimate | bounded estimate and complete-key tests | plan-only cost comparison; SQL result unchanged | missing/partial/computed/nullable/non-equality key |
| shuffle lineage | exact post-remap key and preserved-side tests | multi-owner plan plus exact result | build/right lineage, key change/expression, ambiguous projection, RIGHT/FULL join |

Relevant planner, compiler, executor, and public issue packages must pass unit
tests and `go vet`; repository SCA and distributed BVT must pass on the exact
rebased implementation heads.

Cross-rule tests cover the declared composition boundaries: CTE to grouping,
DNF to shuffle, MARK to build-side selection,
and LEFT-to-ANTI to costing/shuffle.  CTE producer error/cancel while another
consumer drains, and materialization spill disk/FD failure, require terminal
error plus cleanup oracles rather than plan snapshots.

## Alternatives

### Query-specific rules

Rejected. They do not generalize and conceal missing semantic proofs.

### Trust estimates to prove legality

Rejected. Stats may be stale or internally inconsistent; they can rank only
already legal alternatives.

### General memo/fixpoint optimizer now

Deferred. It would improve global search, but is a much larger architecture
change. These rules define local equivalence contracts that remain useful in a
future memo.

### Runtime adaptive materialization and join choice

Deferred. It needs observation, topology-switch, ownership, and rollback
protocols. The current proposal uses existing bounded spill and deterministic
fallbacks.

### Aggregate-prefix reuse and partial SUM through a unique dimension join

Deferred. Reusing finalized finer-group `SUM` values is not legal merely
because the rebound SQL function has the same decimal type and scale. For
`M = 9e37`, raw input ordered as `M, 0, -M, M` succeeds, while the finer
partial sequence `M, M, -M` overflows before cancellation. A future design
must define an explicit wider or unbounded merge-state contract and decide
whether changing existing intermediate-overflow timing is a compatible SQL
semantic change; statistics cannot supply that proof.

Likewise, declared dimension uniqueness proves only that the join does not
multiply a matched fact row.  It does not prove that `SUM(SUM(x))` preserves
floating rounding, integer/decimal overflow and error timing, or the evaluation
domain of a fallible fact expression on orphan keys.  The current series must
retain join-then-aggregate and remove the prototype rule.  A future RFC may
admit an explicit type set only after defining an aggregate-state merge (not a
second SQL `SUM`), orphan-row totality, overflow, NULL/empty, and exact
black-box contracts.

### Split every rule into a separate PR

Deferred for this series. It would produce many cross-dependent PRs and force
reviewers to reconstruct ordering and interaction across them. The selected
alternative is one approved versioned design plus four integration PRs:
#27914 for shared-computation execution/planning, #27915 for subquery/Boolean
predicate exposure, #27934 for outer/anti/shuffle planning, and #28752 for the
bounded shared-computation, scalar-lineage, hash-projection, and Partition
Top-N follow-up. Within each PR, mechanisms remain isolated in named
helpers and typed positive/negative test closures, so review and targeted
rollback do not depend on query-specific switches. If the integration review
cannot establish one mechanism independently, that mechanism must be split
before approval.

## Observability, rollout, and rollback

Named optimizer-history entries, where available, complement plan inspection.
Plain `EXPLAIN` and statement/operator profiles expose the resulting producer,
grouping domain, join tree/type, ANTI estimate, runtime-filter tag/type, shuffle
key/reuse method, Partition Top-N keys/limit, memory, spill, and terminal
status. No per-row or high-cardinality metric is added.

Three global `optimizer_hints` rollback cohorts are owned by `QueryBuilder` and
default to `0` (enabled): `sharedComputation=1` restores all #27914 legacy
paths, `subqueryPredicatePlanning=1` restores all #27915 legacy paths, and
`outerAntiPlanning=1` restores all #27934 legacy paths.  Each switch is parsed
once at planning entry and must be covered by positive and rollback plan tests.
The #28752 grouping-set full-drain changes remain inside
`sharedComputation`, and its scalar/DNF changes remain inside
`subqueryPredicatePlanning`; those switches restore the corresponding legacy
plans. Grouping-set execution also has a deterministic compatibility fallback:
protocol versions below v49 always receive the legacy plan. The optional
scalar runtime filter keeps its runtime `PASS` fallback for
non-selective scalar results; an unproved current-CN topology instead removes
the physical filter before execution, independently of the planner switch.

Bounded `RANK` is additionally contained by MORPC v68: lowering the negotiated
version to v67 selects the legacy full-partition path, and a stray v68 pipeline
is rejected. Unique hash projection and the v68 executor loop have no durable
state or cross-query switch; after an incident their bounded implementation
commits are independently revertible without changing plan, catalog, or stored
data. They are not folded into an unrelated optimizer hint merely to create a
per-row hot-path branch. A protocol rollback, cohort switch, or targeted revert
is applied before admitting new statements; already-running statements retain
their original process-owned cleanup path.

Rollout is deterministic UT/public SQL and wire/error-path tests, focused
plan/result controls, risk-selected performance evidence, then normal CI. A
wrong result/error, unexplained control-plan change, hard resource-bound breach,
leak/deadlock, OOM, or timeout stops rollout and enables the owning
cohort switch.  Once isolated, one mechanism is removed by targeted revert;
query, table, benchmark, and literal exceptions are forbidden.  Reverting one
cohort does not require reverting unrelated stats or executor memory work.

## Approval record

For the original v11 series, the RFC and its owning implementation were one
review unit. Its recorded convention was: review comments may
iterate on design or code in any order, but the decisive GitHub `APPROVE` applies
to the complete exact head: RFC, production code, tests, and attached evidence.
Any later semantic or implementation commit changes that head and requires
re-review under normal GitHub rules. All four implementation PR bodies link
the same RFC revision so reviewers can assess the global order while approving
each PR's final implementation diff. This historical convention does not approve
the #31761 amendment: its design decision must be recorded first in the same PR
before implementation approval, as specified above.

## Decision log

- v11 makes performance acceptance mechanism-local: one direct same-query or
  same-fixture old/new comparison is sufficient for a bounded hot-path change.
  Unrelated or merely adjacent benchmark queries are explicitly not controls.
  It also moves bounded `RANK` to MORPC v68 after v67 was allocated on `main`.
- v10 replaces blanket exact-head scale reruns, fixed p50/p95 thresholds, and
  mandatory per-query telemetry fields with contract-driven validation. It
  keeps correctness, compatibility, hard resource bounds, comparable A/B
  conditions, evidence provenance, and focused no-regression controls as gates;
  semantically valid evidence may be reused when its relevant inputs are
  unchanged.
- v9 removes finalized decimal `SUM` prefix reuse. Checked fixed-width
  addition is not associative in error semantics: a finer partial sequence can
  overflow where the raw coarser input succeeds through cancellation. Dynamic
  grouping expansion remains legal because every grouping set consumes raw
  rows in their original order; type equality, scale equality, and statistics
  are explicitly rejected as substitutes for that semantic proof.
- v8 identifies follow-up #28752 and closes its design delta. It specifies the
  all-branches-drain evaluation-domain proof, the now-superseded 32 GiB/4x
  decimal prefix proposal, safe build-side and shuffled
  scalar lineage with one-producer-per-CN compile validation, fixed-scratch
  unique hash projection, and exact peer-aware RANK Partition Top-N behind the
  then-unallocated MORPC v67 (now v68). It also records output-sensitive tie growth, compatibility
  fallback, rollback ownership, and deterministic positive/negative evidence.
- v7 aligns the accepted contract with independently released bounded
  materialization: one guaranteed CTE legacy drain preserves eager producer
  evaluation while other readers may stop safely. For grouping output,
  readers may stop independently, admission prices one write plus every full
  branch scan with declared row widths and a twofold margin, and an 8 GiB
  planner ceiling bounds spill exposure. It also checks every CTE join ancestor
  for an exact preserved hash-build path, adds v48 send/receive rollback fences,
  and restores the independent Parquet fanout capability to its v45 owner.
- v6 advances the aligned series to `in-progress`.  Branch-local numeric
  placeholders are integration metadata assigned against the merge base; the
  reviewed compatibility contract is the predecessor fallback and its boundary
  test.
- v5 distinguishes unchanged-path overhead from bounded work performed only
  after a rule is admitted.  This keeps the 5% control-path gate while giving
  semantic rewrites a fixed, workload-independent 15% wall/25% allocation
  budget; measured exact-head maxima are 12.1% and 20.2%.
- v4 supersedes the closed v1 design and the two PR-local draft RFCs; reviewers
  need one global order and counterexample matrix for all three PRs.
- Allocate grouping-set expansion at final rebase to the next contiguous
  unowned MORPC version and test its real predecessor; open-branch numbering is
  not a design invariant.
- Synthesize runtime-empty all-rolled grouping rows explicitly; statistics do
  not prove non-empty execution.
- Keep `SINGLE + FILTER` in place. Build-side scalar lineage is legal only when
  the skipped sibling is proved deterministic and total; shuffled lineage is
  legal only when compilation proves one complete colocated producer per CN.
- Defer partial SUM rather than use statistics or an unspecified numeric state
  as a semantic proof.
- Treat corpus and 1 TiB measurements as supporting implementation evidence,
  selected according to the affected performance and resource contract, not as
  semantic design prerequisites.
- Use three operational rollback cohorts plus targeted code reverts; do not add
  query or table exceptions.

## Ready gate

Before requesting decisive approval, the final candidate closes the global
non-fixpoint order; conditional totality and build-side skip proofs; scalar
physical topology; checked aggregate raw-input order; unique projection order;
RANK peer, resource, and MORPC v67/v68 contracts; resource ownership; the three
rollback cohorts plus targeted executor rollback; hard resource bounds and
risk-selected performance evidence; and the positive/counterexample/cross-rule
matrix. No blocking semantic question is intentionally deferred.
