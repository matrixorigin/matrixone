# Bounded work in grouped analytical pipelines

Revision 1 · [#26768](https://github.com/matrixorigin/matrixone/issues/26768)
· implementation series: `perf/bounded-analytics`.

## Problem and decision

A small per-lane estimate can force an otherwise affordable aggregate through
a write/reload cycle. Once over budget, an optional writer buffer can be
denied and turn a contiguous record into thousands of small writes. Early
dimension lookups, wide hash keys and gathering independent streams increase
the work competing for that same budget. In one 48 GiB run, a grouped
query spent 965 s in this regime. Neither a configured memory limit nor
column statistics prove how much work a particular input requires.

Reduce rows before lookup, bytes per retained row and serial boundaries.
Keep the existing SQL, memory admission, spill and termination contracts.
A larger fixed threshold cannot react to competing operators. Lowering
parallelism everywhere reduces scratch but strands CPU even on streaming
inputs. A shared cache of partial results needs new lifetime, cancellation
and visibility rules. Instead make bounded, local decisions inside the
existing [aggregation](20261028-hash-aggregation-throughput.md) and
[spill](20261214-local-dedup-spill.md) owners. No benchmark identifiers,
per-query hints or learned state.

## Legality before cost

- An unfiltered unique integer lookup can follow complete aggregation by
  that same key. Preserve the inner join: it must still reject orphans and
  NULL keys. Reject measures that could fail or lose precision when evaluated
  on an orphan. Require total arguments, exact declared arithmetic domains
  including casts and products, and room for the accumulator. Charge the
  carried aggregate bytes, including a possible NULL group.
- Conditional sums may share exact subtotals over concatenated inputs.
  Preserve every arm's multiplicity, column domain and original final
  aggregation. Add proved non-null integer primary-key domain bounds without
  overflow; reject unknown or excessive totals. NDVs can veto the choice,
  never establish legality. A grouped outer-domain reduction may inform
  build orientation only through complete keys that cannot fan out.
  This is neither a broadcast authorization nor a reservation.
- Retain ordinary plans at barriers, unsupported shapes or missing proofs.
  Estimates affect runtime cost, not which rows survive or which expressions
  can produce diagnostics.

## Execution and ownership

1. The final aggregate can use its live share before its first automatic
   spill. Explicit targets, partial output, reload and the post-spill final
   flush retain their checks. Every allocation still goes through admission.
   Capture all routes before freeing an index; wait for writer buffer
   decisions so optional memory cannot displace required retry space.
   When a private buffer is denied, borrow only the consumed hash prefix
   for one synchronous record, bounded by the writer's normal limit.
   Flush and detach before reuse; detach on error. No extra recovery loan.
2. A private final hash table may pack up to eight bytes of integer fields
   with a separate eight-bit NULL mask. Compare both; zero is not NULL.
   Expose only untagged one-based IDs, bounded to 56 bits. Preview cannot
   publish. Preserve equality and routing across resize, retry and spill.
   Keep partial, wire and serialized values unchanged. Narrow decimal SUM
   may borrow up to 64 typed chunk views per call; on overflow resume at
   the first unconsumed row. Use the existing charged fixed DISTINCT index
   only before first publication. Copy inline text only if the whole batch
   preserves conversion, trimming, collation, nulls and warnings.
3. During build, row-to-group identity costs no selection array. The first
   skipped or repeated key requires charged reconstruction of the preceding
   prefix, with cancellation checks, before normal insertion continues.
   Build remains the sole owner until publication. Only identical matched
   integer operands are interchangeable. For adjacent inner lookups, lend
   the parent's ready index only during its synchronous child call. Skip
   payload only for proven misses; recheck every survivor in the parent.
   Compare observed discarded bytes with extra key work and retained bytes.
   Reject unsupported, spilled or ambiguous states; a bad sample can waste
   a probe, never change results.
4. Preserve independent local append sources only where a fresh shuffle
   assigns each key one final owner. Do not substitute branch-local
   deduplication. For parallel DISTINCT, budget two routing/handoff batches
   per source and destination plus the owner floor; cap fanout by available
   parallelism and fall back to two feeders. Keep the existing dispatch
   protocol, common teardown owner, cancellation and terminal signaling.
   No new worker type, wait dependency or cross-CN protocol.

Temporary references expire before returning to the caller; reset and retry
cannot see prior borrowers. On failed allocation, I/O failure or cancellation
propagate the original error through the existing owner and release charged
capacity on its normal cleanup path. No persistent data, privileges, session
variables, catalog, backup or upgrade changes.

## Validation and rollback

Check typed positive and rejection cases plus ordinary SQL with duplicates,
missing keys, NULL, overflow and mixed branches. Exercise denied allocation,
growth, spill/reload, early exit and reuse. Compare exact results, unordered
multisets where allowed and documented floating-point tolerance. Measure
client time, CPU, peak non-reclaimable memory and I/O separately at fixed
limits. Require the complete low-memory suite to finish without incorrect
results or memory failures; investigate regressions against matched settings.
Check high-hit probes and low-reduction keys, where additional work can lose.
Roll back a failing optimization independently; no data migration or special
configuration is needed.
