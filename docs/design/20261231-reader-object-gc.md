# Reclaiming objects while transactions remain open

Review revision 4. Scope is main, #37109, #37125 and the protection added in #36125.
The targeted failure modes are whole-window deferral for a confirmed reader
and avoidable loss of the final drain during an orderly termination.
We keep the original rule for an unconfirmed process.

## Contract

A reader at S may still need any physical object whose recorded lifetime
contains S, including data and tombstones, for any database. Keep both
endpoints to cover the exclusive transaction read boundary. A single idle
BEGIN can retain its view but cannot require versions born and retired
strictly after that view. A statement can run for days. We impose no
wall-clock limit and do not infer safety from BEGIN, CPU activity or the
absence of SQL traffic. Idle and busy SI transactions can both read again
at S. Existing snapshot admission and lifetime rules still apply. A remote
fragment relies on its coordinator holding the statement snapshot through
completion. Historical reads still require their existing snapshot/PITR
guards. This change does not allow arbitrary backdated admission.

## One probe per CN per eligible automatic pass

* Use the exact global checkpoint end E chosen for deletion. Extend the
  existing MinTimestamp request with an optional upper bound. A capable
  CN returns its usual minimum and the complete set of distinct assigned
  snapshots through E, from the same scan. No new transaction RPC, lease,
  timer, wall clock, session tracking or per-object pin registry.
* Scan live statement admissions, then assigned admission waiters, then
  active shards, pinning each generation during the snapshot read. Make
  queued-to-active publication continuous for this scan.
  Ignore unassigned snapshots as in the existing minimum calculation.
* Bound each CN report at 4096 distinct old timestamps and the TN collection
  at 65536 before deduplication. Any incomplete report, including overflow
  or a minimum-only peer, defers the pass even if its minimum is empty
  or newer than E. Validate identity, generation,
  timestamps, bound and minimum agreement before accepting a report. Copy
  values before returning pooled RPC storage. Old TNs and manual GC still
  use the minimum. Upgrade CNs before the TN to avoid unnecessary deferrals.
* Check all current, draining and retained generations. Empty membership,
  legacy fences, failed probes or invalid reports prevent deletion and
  watermark advancement. Include the expected identity in probe errors.
  No new HAKeeper state, command, durable format or settings.

## Statement admissions and publication

An authorization statement can hold A between independent reads while its
data transaction stays at T. With T=10 and A=15, a version created at 11
and removed at 19 needs protection even if no transaction currently uses
15. Register each statement admission on its CN before returning it. Keep
it through data claim, retries and intermediate reader completion. The
statement owner calls End on all terminal paths. An admission grants no
new read after cancellation. Keep it protected until End. An already
published transaction then protects itself through close. Scan admissions
first so transfer to a queue or active operator cannot leave a gap.

Use a sharded local registry with independent ownership for equal times.
The scan reads only immutable timestamps under one shard lock at a time.
It never takes the token lock. No waiting for logtail or rate limiting
under a shard lock. The cost is local insert and removal per admission,
and a scan of live admissions during GC. No renewals or extra RPCs.

The native waiter advances monotonically. Require proof of applied logtail
through E before sampling. Recheck the native applied timestamp under the
publication lock for each newly selected admission or ordinary transaction
view. If a probe passed that lock first, the exclusive view must be after E.
If publication won, the probe observes the view or its successor owner.
Never refresh an already-issued A, an explicit historical view or a remote
coordinator's snapshot. Protocols without progress proof must defer.

Verify first publication, claim and reuse, duplicate times, cancellation,
concurrent End and handoff, overflow and mixed deployments. Compare the
same two-CN object lifetimes before and after the change. Measure statement
admission and ordinary transaction costs separately.

## GC and lifetime

TN sorts and deduplicates the points once. Attach them to the current GC
pass only. Before selecting a candidate for deletion, check all candidate
aliases of its physical name across tables. Keep the entire file if any
lifetime contains a protected point. Treat an unknown drop as open ended
and ambiguous metadata conservatively. Avoid a per-row linear walk over
snapshots or quadratic work over aliases. Keep protected entries in the
surviving GC window, hence in the merge bloom filter. Preserve dropped
table metadata required by a protected view. Keep snapshot accounting,
PITR, backup and sync protection independent. Existing checkpoint merge,
window persistence, retry and delete ordering still apply. A subsequent
eligible global checkpoint can reclaim the retained files after the last
reader ends. Manual force GC keeps its conservative watermark check.

## Process exit and recovery

Give the shutdown waiter exclusive ownership of the termination signal.
Stop periodic profiling on a separate channel. On SIGTERM, start service
shutdown without blocking on final profile collection. Preserve interactive
SIGINT diagnostics. Publish the final drain only after existing shutdown
checks succeed. This reduces avoidable missed drains. It cannot guarantee
exit before SIGKILL or prove historical signal delivery. For a crash or
network partition use the existing generation-specific fenced retirement
procedure after independent confirmation. Expiring an old process by age,
IP reuse or a replacement heartbeat could delete files under a live reader.

## Verification and limits

Test queue handoff and release, old/minimum-only peers, exact boundaries,
multiple distinct snapshots, caps, mixed generations, cancellation, dropped
tables, physical aliases, and repeated passes. Exercise termination with
profiling enabled. Use the actual binary with short retention, merges and
readers on another CN to verify contents and physical reclamation. Compare
with the starting revision. Run targeted race checks. Inspect GC watermarks,
errors and file deletion counts during rollout. A high count of genuinely
old snapshots may defer a pass, and a reader may retain unrelated objects
visible at its snapshot. No table access prediction or hard crash recovery
by timeout is attempted.

## Decision for this implementation PR

The current minimum safely defers the whole pass. Protecting just that
point would miss versions needed by other readers. A continuous PITR range
from the oldest point would retain all subsequent versions. Per-transaction
lease renewal incurs work during ordinary traffic and risks expiry on a
temporary partition. The selected design reuses the object interval test
used by MO snapshots, with separate inclusive bounds and no durable snapshot
records. It retains the existing coordinator and generation assumptions.

## RC advancement within a statement

A lock conflict can advance the operator while a child still reads batches
at the previous timestamp. The automatic probe must include those old
points even if the latest timestamp moved past E. Under the existing snapshot
write lock, keep the first superseded point inline. Retain up to 16 prior
points per operator. For further moves track the smallest omitted timestamp
and fall back to deferral if it overlaps the checkpoint. The first assignment
needs no allocation. The existing next-statement callback boundary can
forget earlier points once the prior statement is quiescent. Without this
boundary keep them until operator removal. Clear history on generation reuse.
Only the automatic point report needs the history. Legacy minimum-only
callers keep the existing current-snapshot contract. A native CN with
applied logtail behind E must reject a point probe before collection since
it may still admit new readers at or before E. The existing contract for
snapshot admission in flight and externally supplied snapshots still applies.
Check intermediate points, lag, overflow, reset and concurrent updates.
