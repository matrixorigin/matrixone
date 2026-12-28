# Distributed physical planning: delivered properties and exchange choices

Revision 9 · [#26768](https://github.com/matrixorigin/matrixone/issues/26768) ·
implementation series `lab/distributed-physical-planning` (no PR assigned).
This revision narrows the production scope. The earlier resource-floor and
counterfactual studies are archived at `bfd7bcb537` in this series; they do not
define the production decision. No global optimizer or cluster sizing claim.

## Decision and evidence

The same logical plans produced 1,997 and 13,619 scopes respectively in a
103-statement one-/two-CN inventory. Neither scope count nor eligible CN count
is a cost. Historical two-CN experiments on shared storage showed a window
speedup despite *more* dispatch bytes (61.3 to 28.6–30.8 s), and a one-sided
range-key change with fewer bytes but no elapsed gain. Full-resource model
inputs (link rates, stage CPU, independent vs shared IO, remote grants) are
not available at this point. The offline selector cannot choose the very
alternatives being executed. Meanwhile three compile paths infer placement
independently; counting the observed streams to infer expected buckets cannot
detect losing a lane on every CN.

Require proof before ranking, rank only alternatives the compiler can lower,
and make the chosen output the sole input to lowering. Match delivered and
required properties as in Cascades, keeping exchange work separate from
legality as in [StarRocks](https://github.com/StarRocks/starrocks/blob/main/fe/fe-core/src/main/java/com/starrocks/sql/optimizer/cost/CostModel.java)
and [Doris](https://github.com/apache/doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/nereids/cost/CostModel.java).
These are precedents, not protocols. MO already has a worker snapshot and
compiles bottom up; introducing a memo or a second scheduler is unnecessary.

## Edge contract

1. The scheduler supplies the admissible ordered worker set. The compiler
   owns evidence about the **actual** scopes. A distribution is an edge fact,
   not a mutable annotation on a reusable logical node. No cross-query table,
   retained scopes, or new wire fields. A normal distributed producer has
   one eager, final lane for each bucket in worker-major order. The expected
   count comes from its layout, never from dividing the observed count.
   Repeated, wrong-owner, missing, ended, partial or packed lanes do not
   establish this property. The existing one-CN packed implementation is a
   distinct capability. A scan assignment or a matching NDV is not a proof.
2. A window needs both a complete delivery and a key proof. A final ordinary
   shuffled group owns its routing key. Only direct, type-preserving aliases
   carry that key. For FULL OUTER hash join require the proven coalesced
   equality pair (including the equivalent CASE), not just a nullable side.
   Use remapped partition slots, not the binder tag or an ordering suffix.
   A partial aggregate, grouping sentinel, unsupported projection, missing
   key or lost placement invalidates the proof. Retain local sort, Partition,
   frame evaluation and explicit spill division across actual owners. Use
   the existing gather if unproved. Automatic spill stays automatic on each CN.
3. A normal JOIN repartition needs transportable streams; it does **not**
   require matching keys or identical producer DOPs. It must not elide
   repartition based on stream count. Reuse instead requires both planned
   key compatibility and the exact target layout. A pinned source,
   coordinator diagnostic, sequence publication or recursive dependency
   cannot be moved by a lower estimate. A coordinator operator can produce
   a complete transferable build without moving its state. Explicit local
   stream demand applies only to the immediate unordered consumer.
4. Candidate selection is synchronous, before receiver creation, plan
   mutation or admission. Lower exactly once. Static metadata may be
   copied; never transport live filters, hash tables, vectors or grants.
   The runtime retains its existing send/credit/end/abort, retry and cleanup
   responsibilities. A changed plan does not fall back mid-execution.
   Invalid or unavailable estimates retain the legal reference; mandatory
   gathers are still mandatory. Compilation cancellation discards local
   facts; recompilation uses fresh inputs and no memo of the old selection.

## Work comparison used in production

The compiler establishes semantics, placement, lineage, projected types and
stage constraints. The pure physical policy compares estimated exchange
bytes in two width scenarios with a capacity veto. A quantity has a separate
known bit; unknown, non-finite and negative values never count as savings.
Check feasible alternatives against one local headroom policy (query cap,
and remaining generation when active). An exhausted or closed generation
allows no expansion. This is neither remote admission nor a promised peak.
Use the existing declared-retention and hash-cell sizing, not a new multiplier.

| Decision | Legal candidates and cost |
| --- | --- |
| Completed build vs gather | For ordinary colocated equi INNER/SEMI with a unique eager probe per owner, no RF/pinned dependency, and the complete build on an attaching probe owner: compare one declared copy per other owner with gathering the corresponding equal-share dense probe bytes. Whole-build resident component must fit strictly. |
| Equivalent range shuffle | Only normal simple INNER, bare same-type integer equalities, independent shuffle-ready dependency and no downstream reuse. Keep algorithm, owners, DOP and all predicates. Compare both projected widths using typed interval intersections. A uniform reference is a scenario, not evidence; the alternative needs actual two-sided scan affinity, nondegenerate buckets and both peak and all-rows-in-one-bucket build components within budget. Preserve the original on ties, disagreement or unavailable information. |
| Independent local streams / DISTINCT | Reuse the same materialized width and budget inputs. Keep the separate fanout formulas: routing and handoff buffers for local stream retention; TWO feeders, parent aggregation and recovery reserve for whole-row DISTINCT. These are not remote traffic savings. |

No scalar conversion of bytes to elapsed time. Locality is uncertain under
skew and object midpoint assignment. The policy does not promote an ordinary
shuffle into broadcast, retarget scans, change global CN count, or infer that
storage bandwidth scales with workers. Leave raw exchange observations at
their existing owners. Keep resource replay and its dedicated tests in the
archived revision rather than maintaining a second selector in the binary.

## Boundaries and rollout

Work stays within a join's available alternatives: two delivery choices or
one candidate per equality, bounded by existing predicates, lineage, owner
and routing-bucket counts. Placement work is linear in lanes for ordered
layouts; identifying unordered owners can take scopes × workers. No per-row
work, IO, locks, worker, queue, metric labels or additional runtime buffers.
No new privileges, exposed data, configuration, catalog or storage. Same
shutdown-upgrade contract; no protocol generation change. Remote Window
continues to serialize only its static instructions and rebuild on receipt.
Scalar publication and domain bindings remain fragment-local and require
complete builds. Scheduler admission, spill and cancellation are unchanged.

Reject leaving the duplicated special cases: they disagree on unknowns and
ownership. Reject forcing the resource floor into live ranking: no calibrated
comparison exists. Reject global DAG search for this change: it also requires
replanning RF, downstream reuse and admission. Reconsider that only with real
stage-rate evidence, owned by the physical-planning workstream.

Acceptance: positive and negative owner/layout and slot controls, typed
selection and lowered scopes, unknown/overflow/cap/equal-cost controls,
one-/two-CN SQL results including duplicates/NULL and forced placement,
unmodified source metadata during selection, normal package and incremental
static checks. Inspect physical plans against the existing inventory where
available. No change to rule eligibility without an explicit counterexample
or proof. Before performance rollout, measure changed plans on the same
data, topology and budget, retaining the one-CN control. Revert this
compile-only decision increment if validation fails; no persisted migration.

## Design review record

Local design review, 2026-12-24, r9 body `8be63da7311371b816efd69146ad707121c5ea39`.
Scope: the placement and costing refactor in this series; design required
for the size and distributed planning boundary. Decision: **PASS for this
increment**, not external PR approval. Resolved: use producer-certified
layout, distinguish repartition from reuse, compare only deliverable work,
and retire disconnected selection. No open decisions for this scope.
Cluster sizing, calibration and new wire capabilities require separate designs.
