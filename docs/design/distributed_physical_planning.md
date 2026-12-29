# Distributed physical planning: delivered properties and exchange choices

Revision 10 · [#26768](https://github.com/matrixorigin/matrixone/issues/26768) ·
implementation series `lab/distributed-physical-planning` (no PR assigned).
This revision unifies costing for a single join. The earlier resource-floor and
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

## Join distribution: one search, not a second scheduler

The logical shuffle flag selects a **capability**, not necessarily the
cheapest delivery. Compare plans for the same keyed operation after its
inputs have been compiled. Keep the existing legal placement as incumbent;
only the winner builds pipelines. Do not turn a shuffle into a classic
non-spilling hash build, or synthesize shuffle metadata for a broadcast:
either could invalidate memory recovery or the build-ready dependency.

| Alternative | Delivery and execution contract |
| --- | --- |
| Shuffle | Repartition both inputs to one global owner per key. Price the reference key and eligible equivalent range keys. |
| Broadcast | On a partitioned join, keep each probe on its CN; send each build row to the matching lane on **every** CN (existing Hybrid dispatch). No coordinator relay. Preserve bucket count, PASS and spill. A nonpartitioned completed build instead uses the existing direct broadcast, one JoinMap per probe owner. |
| Gather | Deliver remote inputs to the coordinator **before** local partitioning. Keep local lanes for a partitioned join. Do not leave a remote probe waiting for a local-only PASS. A pinned gather is never a cost decision. |

The compiler indexes shuffle consumers and runtime filter references once
per physical generation. It checks owner identities, complete streams, a
scheduled coordinator, an isolated pair of readiness tags on a partitioned
join and absence of downstream reuse. The exchange decision covers ordinary
INNER joins and completed nonpartitioned INNER/SEMI builds. It preserves
existing string partition functions; only integral ranges can justify
switching keys. Consumers requiring the original partitioning, mandated
runtime filters or unverified dependencies block changes. Hybrid's keys
are local to each CN, not a global grouping guarantee. Keep the existing
prepared, single-CN, recursive and coordinator-only boundaries.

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
| Join delivery | For N owners, broadcast transfers N−1 copies of the build, gather the non-coordinator shares of both inputs, shuffle the estimated remote fractions. Also compare delivered **rows** plus additional hash insertions (N−1 copies) or rows funneled through new serial merges. Require strict byte savings and no increase in this work, not just a narrower input. When changing strategy require declared cost below even dense reference traffic. Veto added copies if their combined resident estimate cannot fit strictly within local headroom; charge at least the whole-build risk scenario. No implicit presumption of spare peer capacity. |
| Equivalent range shuffle | For the global shuffle offer, compare bare same-type integer equalities using typed interval intersections, without changing owners, DOP or predicates. A uniform reference is a scenario, not evidence; the alternative needs actual two-sided scan affinity, nondegenerate buckets and both peak and all-rows-in-one-bucket build components within budget. A better global key does not automatically displace Hybrid: it must beat the actual replication cost. |
| Independent local streams / DISTINCT | Reuse the same materialized width and budget inputs. Keep the separate fanout formulas: routing and handoff buffers for local stream retention; TWO feeders, parent aggregation and recovery reserve for whole-row DISTINCT. These are not remote traffic savings. |

No scalar conversion of bytes to elapsed time. Locality is uncertain under
skew and object midpoint assignment. On a prior two-CN counterexample,
assuming uniform routing priced 32.21 GiB instead of 0.00351 GiB actually
submitted; replication slowed 25.224 s to 30.724 s. Do not sell unknown
probe locality as savings. Use matching range evidence, object-ID hashing
independent of row keys, or a single source rather than assuming every
multi-owner source is independent. Equally distributed rows are a scenario
for those latter routes, not a partition guarantee. In particular, losing
lineage through a projection is not evidence of random placement. When
comparing distributions with unknown build locality, charge the global
shuffle zero build transfers as incumbent, one full transfer as challenger.
If two alternatives improve on the incumbent but neither dominates the
other across the same dimensions, keep the incumbent.
The policy does not retarget scans, change global CN count, or infer that
storage bandwidth scales with workers. Leave raw exchange observations at
their existing owners. Keep resource replay and its dedicated tests in the
archived revision rather than maintaining a second selector in the binary.

## Boundaries and rollout

Work stays within a join's available alternatives: a constant set of
deliveries plus one candidate per equality, bounded by predicates, lineage, owner
and routing-bucket counts. The per-compilation requirement index is linear
in plan edges and filter references. Placement work is linear in lanes for ordered
layouts; identifying unordered owners can take scopes × workers. No per-row
planning work, IO, locks, workers, queues or metric labels. The winning
plan alone owns its standard receivers, merge buffers and hash tables;
reject layout changes that would also affect reused output. Require all
targets to host probes before replicating to the whole worker set.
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

Acceptance: exercise each delivery, flip the decision by changing only
input size or ownership, reject lost locality or required distribution.
Check positive and negative owner/layout and slot controls, typed
selection and lowered scopes, unknown/overflow/cap/equal-cost controls,
one-/two-CN SQL results including duplicates/NULL and forced placement,
unmodified source metadata during selection, normal package and incremental
static checks. Inspect physical plans against the existing inventory where
available. No change to rule eligibility without an explicit counterexample
or proof. Before performance rollout, measure changed plans on the same
data, topology and budget, retaining the one-CN control. Revert this
compile-only decision increment if validation fails; no persisted migration.

## Design review record

Local design review, 2026-12-29, r10 body `ee2a17e4c1f20accb39fd0b7a0b8dfb332d41f4d`
(Git blob of all lines before the design review heading).
Decision: **PASS for this increment**, not external PR approval. Distributed
execution is the design trigger. Rejected receiver-only gather (could strand
PASS readers), direct shuffle-to-classic conversion (loses spill), and
uncertified locality or idle build copies. Rechecked the generation-local
index, asymmetric locality bounds and unchanged string routing function.
The physical-planning workstream
owns performance calibration before broader rollout. No design blockers.

Local design review, 2026-12-24, r9 body `8be63da7311371b816efd69146ad707121c5ea39`.
Scope: the placement and costing refactor in this series; design required
for the size and distributed planning boundary. Decision: **PASS for this
increment**, not external PR approval. Resolved: use producer-certified
layout, distinguish repartition from reuse, compare only deliverable work,
and retire disconnected selection. No open decisions for this scope.
Cluster sizing, calibration and new wire capabilities require separate designs.

## Execution contracts in the same series

The review above covers the join decision itself. The following records the
execution designs it builds on. These contracts also apply when the logical
planner's original join choice wins.

### Operator delivery

A complete window partition is a correctness requirement, not a cost hint.
Use one ordinary Window per proven owner, with local ordering and partition
boundaries; a missing owner or ambiguous key requires the original exchange.
On the internal pipeline, send static window specifications and aggregates,
order and spill limit, not a running operator. Partition Top-N is not this
encoding. A malformed or incomplete window must fail decoding. Group carries
a membership threshold and key position; zero threshold means full counting.

A message board belongs to an execution generation, but live filter storage
belongs to a fragment. Require a complete broadcast publisher on each
consuming board. Never suppress a required predicate. For a join domain,
send only build and scan identities, column, type and sizing hints. Check
both ends of the binding, account the peak per CN before dispatch and
reconstruct locally. Missing, ambiguous or unsupported bindings skip the
optional optimization. Do not treat two RPCs to the same CN as one owner.

These are transient instructions between same-binary peers after a shutdown
upgrade. No change to framing, handshake, catalog, persisted data, SQL, or
privileges. Test round trips and invalid input as well as result multisets
with NULLs and duplicates, cancellation and a subsequent successful query.

### Pipeline startup

An exclusive stream needs an available connection. With a locked pool,
one slow dial can strand unrelated receivers behind a single pending
creation. Large cold scans compete with the same startup burst. A permanent
[global read limit](https://github.com/matrixorigin/mo-auto-test/actions/runs/52232955978)
allowed the failing query to start but nearly tripled elapsed time for
the four controls. Extending deadlines does not remove contention. A
barrier waiting for all data producers would introduce dependency cycles.

* **Pipeline client.** On competing misses in a locked, nonempty pool,
  allow one companion to the pending creation if two ordinary slots remain.
  Keep the existing worker queue, breaker, pool and absolute wait bounds.
  Only a fast, successfully published handshake in the same generation
  permits an early probe and retry within the original first-dial window.
  The client lock protects publication, promotion and invalidation. Waiters
  reselect; no new backend implicitly owns a stream. Cancel both claims on
  reset or close, and close stale results. The tradeoff is at most one
  extra concurrent creation per peer and a possible spare idle connection.
* **Execution.** One startup allowance per execution generation per CN.
  Publication adds one claim for a receiver that runs here, not every UUID
  mentioned by a remote subtree. First attach or retirement consumes that
  claim exactly once. Neither deferred branches nor stale cleanup hold up
  a later generation. This is not a stream-count limit.
* **File service.** While claims remain, admit up to the server's minimum
  room (eight) for this generation's new SHARED reads, before taking server
  slots. Never increase the server limit. Last retirement or a single
  non-renewable five-second deadline lifts the limit. Cache hits, writes,
  ETL and unrelated queries do not spend that allowance. Release on pause,
  end and failure. Detached prefetch retains the budget, not the statement.
  Group queued fills by budget and order only eligible group heads; a
  blocked group holds no background slot. A foreground reader can fund a
  joined fill with its own permit. Wakeups run outside the budget lock.
  Priority updates cost logarithmic work in group size and ready groups.

Verify both publication orders, cancellation, promotion, retries, shutdown,
expiry and competing queries with barriers or virtual time. For the original
[cold failure](https://github.com/matrixorigin/mo-auto-test/actions/runs/51596531693),
check first-attach events, successful results and control queries on a fresh
two-CN deployment. This does not guarantee connectivity under an outage.
Disable the client opt-in or remove the generation budget independently to
roll back startup behavior; no data migration is needed.

Design decisions for this series: pipeline expansion v4
(`0a2ab920abec`, local design review passed for controlled validation)
and read admission v1 (`405a9ab80184`, confirmed 2026-12-28).
These are design decisions, not external code-review approvals.
