# Executable probes

Use this method for R2/R3 closures (shared validation scope) that change the behavior
of concurrency, scheduling, caching, admission or budgets, or a read path, and when a
bot review keeps finding new transition bugs. R0 changes, such as comments or
mechanical renames in those files, don't need it.

**Proof rule.** A transition claim, finding or cleared cell, needs the cheapest proof
that settles it under the shared evidence rules: a source trace under the
first-principles proof, a qualifying existing test or result, or a focused probe at the
owning boundary. Escalate to a probe through a public entry point when reachability or
caller behavior is still uncertain. Severity is calibrated as in the review contract.

## 1. Transition inventory (from the diff, not from memory)

Use the [change map](../../mo-dev/references/validation-evidence.md#1-build-one-change-map)
for the full diff. For each affected transition, follow its producers,
consumers and shared resources, including unchanged callers. Reuse
[valid evidence](../../mo-dev/references/validation-evidence.md#4-reuse-evidence-by-semantic-validity)
on follow-up. Reopen a transition if a relevant input changed, evidence
conflicts or the earlier review missed a path.

| Item | Question |
|---|---|
| **Producers** | Which units of work complete independently (runs, downloads, parts, workers, callbacks)? |
| **Consumers** | Who waits for them, and in what order? Is the consumer **ordered** while the producers are not? |
| **Holds and charges** | What does each unit hold (buffer charge, ref, conn, slot, goroutine, queue bytes)? **When is it released, and is that tied to the unit's own end or to the consumer reaching it?** |
| **Signals** | Which channel or flag does a waiter wait on: its own unit's, or an aggregate one ("all admitted", "started")? |
| **Exits** | Every `return` of the touched functions. Which postconditions should every successful exit share (cache updates, publication, release, metrics)? |
| **Policies** | Every policy flag the path must honor (cache skips, exact reads, per-object modes …). Does each **new** exit or join point check them? |
| **Lifecycle events** | Delete, close, cancel, scan end, idle timeout. Can each one reach work in **every** state (created, waiting-slot, waiting-conn, waiting-buffer, registered, reading, ended)? |
| **Check-then-act pairs** | Two lookups in different structures (cache, then registry) that a concurrent actor moves an item between. |
| **Cache tiers as sources** | Every tier a read can be served from (memory, disk, index-file, remote). What does the read do when the tier's bytes are short, missing or unreadable? Does a read whose contract promises the data fall through to the source and drop the bad entry, while still returning the caller's and the decoder's errors? |
| **Waits before registration** | Every wait (slot, conn, budget, path) a unit enters **before** it is registered where a lifecycle event can find it. Which signal wakes it on delete or close? |
| **Reentrancy** | Every callback, hook or observer the code runs. Can it call back into the same subsystem (submit, flush, close) while holding a slot, a lock or a turn that the nested call waits for? |
| **Scale inputs** | The supported maxima (for example the most columns or ranges one request can carry, the largest object, zero memory headroom). |

## 2. Probe matrix (derive it; do not reuse a remembered case list)

Choose the variations that can change the result, ownership, progress or
resource bound. Combine them where they interact. For example, cancellation
before admission and cancellation while holding a slot require different
cleanup. Independent flags that never affect either path need no cross product.

- **Completion order:** every permutation of 2 producers ("first ends first", "second
  ends first"); with 3 or more, at least first, last and middle stalled.
- **Resource state:** free; connection pool at max; budget scaled to N units;
  measured headroom 0; queue at its byte limit.
- **Policy:** each flag from §1 on every entry point, including each point where a
  request joins work already queued or under way.
- **Lifecycle event × state:** fire each event while the unit is in each state,
  including every wait entered before registration (§1).
- **Tier fault:** for each cache tier, a truncated file, a missing file and a read
  error. Derive the expected result from the entry point's contract: a read that
  promises the data returns the source's bytes; a cache-only read reports a miss.
  Control: an error from the decoder or the caller is still returned.
- **Reentrancy:** each callback submits, flushes or closes while its own resources
  are held, with the capacity scaled to 1.
- **Scale:** the supported max input. Count goroutines, opens and charged bytes
  against the bound.

Account for every distinct reachable outcome. Group equivalent cases by
their common control flow and observable effects. Explain consequential
exclusions and run a probe when the remaining evidence cannot settle the claim.

## 3. Probe construction

Every probe:

1. **Drives the boundary the proof rule picks**: the owning one, or a public entry
   point (for example read, prefetch, delete, close, submit, shutdown), in the mode its oracle needs (§7): `-race` for a data-race or
   ownership oracle; normal mode for a timing, allocation or other
   instrumentation-sensitive oracle, such as a deadline.
2. **Synchronizes at the affected transition** so the test, not the scheduler, decides
   the order: one gate per unit, at the seam the change uses, such as a storage fake
   gated per offset, a completion callback, a worker hook or an allocator callback.
   Reuse the package's existing fakes and helpers.
3. **Asserts the affected invariants after every transition**, not only the final
   result. For example: charged bytes equal the units still running; holders per unit;
   backend opens (current, peak and total) with each byte read once; goroutines and
   workers against their bound; updates of the caller's cache tiers; queues back to 0
   once the work ends.
4. **Adds a bystander when the change shares a budget, pool or worker with other
   requests:** an unrelated request while the probe holds its stall, with the capacity
   sized so the bystander fits once the ended units are released. Its expected wait
   follows the admission contract: it must not wait when only ended units hold the
   capacity, and may wait while live units hold it all. The same request without the
   stall is its control. This is what catches pinning: "a completed unit stays charged
   and starves someone else".
5. **Pairs every failing probe with a control** in the same run that must succeed,
   such as a direct read that skips the cache, an exact read, or a live variant. If
   the control also fails, the comparison is inconclusive: the fixture or a path both
   share is broken. Check the shared path, or compare both on the base.
6. **Runs on the revisions the claim needs** (§7). For a failing probe, verify
   the failure on the reviewed revision with a passing control. To attribute
   it to the change, compare the same operation on the merge base, or show
   that the diff introduced the entire path. A finding does not require a fix.
   To verify a fix, trace the correction and check the invariant on the fixed
   revision. When the claim depends on the comparison, retain the failing
   result from before the fix and the passing result after it.

## 4. Check-then-act windows

For each pair from §1, hold the request between its two lookups with a gate or a test
hook, not a sleep ([concurrency lifecycle](concurrency-lifecycle.md)). While it is
held, let the producer move the item (for example publish to the cache, then
unregister), confirm that the move happened, and release the request.

- The window is real when the specific wrong outcome follows, such as a second backend
  open for the same bytes. A deadline or cancellation error is not that outcome.
- In self mode, close it with a lookup order that cannot miss both structures (when
  the producer publishes before it unregisters, look in the registry first and the
  cache second), not with retries; the same gated probe must then pass.

A sleep may help locate a window. Establish the actual ordering with an
observable barrier before using the result as evidence.

## 5. Exit and policy audit

Trace the success and error exits identified in §1. Check required publication,
cleanup and policy enforcement at each affected join or exit, including early
returns and deferred work.

## 6. Defect classes

Use [defect-classes.md](defect-classes.md) to challenge matching transitions
in the same inventory. Reuse their proof. Add a case only for a distinct
failure path or a gap in the evidence.

## 7. Validation and report

- **Revisions.** Identify the actual snapshots in §3.6, including in-scope
  local edits for self-review. Do not assume the previous commit is the base.
- **Isolation.** Run each revision other than the working tree in its own disposable
  checkout. Before testing, verify that the checkout holds exactly that revision or
  change: the in-scope paths, their contents and their deletions, and nothing else.
  Never alter the developer's checkout, branch, index or stash, and never build or
  test in a checkout another session is using. Parallel agents each get their own.
- Run each probe on the revisions of §3.6, in each completion order of its matrix cell.
  Choose the mode, the repetition budget and the package scope by the
  [race protocol](../../mo-dev/references/race-validation.md) and the
  [validation scope](../../mo-dev/references/validation-evidence.md#2-assign-risk-per-closure-not-per-pr).
- Save the **full output** to a file. Never filter failure output down to `ok`, `FAIL`
  or `---` lines: the error message, the line number and `WARNING: DATA RACE` are the
  evidence.
- In self mode, keep a probe as a regression test only when it proves a distinct behavior, and fold
  it into the existing table-driven test where it fits.
- Record proof and material exclusions in the existing change map. For each
  finding, identify the trigger, expected and observed outcome, and the
  control and revisions used when probed.

This method adds executable evidence to the change map, closure tracing and
`unhappy-path-audit` (Q1–Q3); it does not replace them.
