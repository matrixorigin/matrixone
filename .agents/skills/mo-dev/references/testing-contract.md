# MatrixOne UT And BVT Contract

Use a focused unit test for an internal invariant, ownership or state
transition. Use BVT for observable SQL or protocol behavior on a real
service. Keep both small. Put load, soak, scale and performance claims
in the appropriate dedicated suite.

## 1. Start With A Validation Map

Before writing a test, map each changed behavior to the cheapest layer that can
prove it:

| Behavior | Focused UT | BVT | Additional layer |
|---|---|---|---|
| Internal algorithm/helper with no public behavioral change | required | normally no; record why | benchmark/race when applicable |
| SQL-visible result, error, metadata, DDL/DML, privilege, or transaction behavior | required where the owning code has a usable seam | required public-path proof | topology/restart only when part of the contract |
| Protocol or client-visible behavior | required for encoding/state logic | required through the real frontend/client | compatibility test when applicable |
| Multi-CN routing, persistence, restart, upgrade, or distributed lifecycle | focused component tests | required on the relevant topology | restart/upgrade/chaos suite when BVT cannot prove it |

For a production bug, keep the smallest practical pre-fix reproduction
and derive controls from the violated invariant. Record why BVT does
not apply when omitting it. Avoid repeating internal permutations in BVT.

Follow the [BVT guide](bvt.md) when the table requires BVT or the
change affects a BVT case, result, fixture or runner. Otherwise skip it.
Skip the unit-test section for BVT-only work.

## 2. Cost And Controllability Gate

Before adding a test, state its fixture cost, data cardinality, expected runtime,
and which condition makes it terminate. Use the cheapest controllable mechanism
that still proves the contract, in this order:

1. pure helper/model with explicit inputs;
2. injected dependency, fake clock, failpoint, callback, channel/barrier, or
   deterministic scheduler hook;
3. scoped dynamic configuration applied at fixture construction or test entry
   and restored with immediate cleanup;
4. real cluster, wall clock, external service, or larger data only when those are
   themselves part of the behavior being proved.

Use minimum boundary data: normally zero, one, two/competing rows, plus the
smallest cardinality that crosses the relevant threshold. Do not create a large
table, long transaction history, many accounts/databases, or repeated workload
to probabilistically reach a state that can be injected or configured directly.

Any new embedded cluster/service process, external dependency, or material
increase in owning-package/BVT-group time requires a measured before/after delta
and a written reason why reuse, injection, dynamic configuration, or a smaller
dataset cannot prove the same contract. A performance assertion belongs in a
benchmark/performance suite, not in ordinary UT/BVT wall-clock thresholds.
Prefer existing injection seams. A new production-side test hook must have an
explicit owner, be inert outside the test, add no material hot-path cost, and be
reviewed as production code rather than hidden as testing convenience.

### Test determinism

Work backward from an assertion to the event or state that makes it valid.
Include unchanged tests directly affected by a dependency, fixture or
cleanup change. Challenge the assumption in both directions.

- **Can correct code fail?** Consider a slower healthy reply, a different
  completion order or residue from a previous case. Vary only what the
  contract leaves open, such as a seed, an unordered result or a clock
  boundary. Preserve required ordering and multiplicity.
- **Can broken code pass?** Check that the intended path ran. A caller deadline
  can satisfy a generic error check before dispatch. An empty result can skip
  every callback assertion. Check the error source and the identities and
  counts of affected results or side effects where they distinguish the paths.

**Deadlines.** Trace which operations each deadline can cancel. A short
deadline intended to fail one peer can also cancel a healthy RPC, even
after warm-up. To test aggregation, provide per-peer outcomes through
the existing client interface. Retain real RPCs when testing transport.
When testing an internal timeout, keep any caller deadline later so it
cannot preempt the timer under test. Verify the operation reached the
intended phase and which timer fired. Allow extra time for the outer
hang guard and fail if it fires.

**Synchronization.** A worker can signal readiness and pause before the
call. If the test frees capacity then, every request can succeed without
ever encountering contention. When testing contention, confirm the worker
reached the busy path at the resource owner before releasing capacity.

Receiving bytes can precede a background fill releasing its slot.
For eventual cleanup, wait for the owner's completion signal or, if
unavailable, poll a specific condition with a deadline. A sleep cannot
establish readiness. Check release immediately when required by return.

**Fail-fast behavior.** Check the rejection reason and any forbidden work,
such as backend creation. To prove independent progress, hold the dependency
blocked and verify the operation returns before releasing it.

If the source leaves a concrete question open, vary only the suspected
condition and compare with a passing control. For a flaky-test
fix, explain why the old failure is no longer possible and how the test
still catches the regression. More time, retries and green `-race` runs
alone cannot establish either claim.

## 3. Unit-Test Requirements

### Coverage and oracles

- Test the invariant, its negation, and the nearest non-equivalent controls.
  Select applicable axes: success, empty/zero, boundary, invalid input,
  downstream error, cancel/timeout, retry, reset/reuse, restart, and concurrent
  competitor.
- Prefer a public or package contract oracle. Use white-box assertions only when
  they prove a distinct ownership, plan-shape, or state-transition claim.
- Assert durable output, error class, committed state, or exact side-effect
  count. Do not assert a transient map entry, goroutine winner, log ordering, or
  incidental implementation detail as the only oracle.
- Never make a case pass with scheduler sleeps, retries, skipped cases, weaker
  assertions, or broad `require.NotPanics` checks unless that behavior is itself
  the product contract.

### Orthogonality and fixture economy

Logical scenarios must remain independently identifiable, but expensive setup
does not have to be repeated:

1. Judge a focused case against its own claim. Before reporting missing
   coverage or adding a test, check neighboring cases by symbol, invariant,
   error and public surface. Extend a table or subtest when it shares the
   contract and fixture. A different issue number alone adds no coverage.
2. Before starting a cluster, engine, account, catalog, file service, or large
   data fixture, search the owning package for an equivalent fixture/helper.
3. Share setup only when topology, configuration, lifecycle generation, and
   initial state are compatible. Keep failures attributable to a specific
   scenario. Use stable, descriptive names for cases targeted individually.
4. Reset every mutable boundary between scenarios: database/catalog rows,
   accounts, sessions, globals, runtime hooks, clocks, failpoints, caches, and
   object providers. Register cleanup immediately so `FailNow` and panic paths
   restore state too.
5. Use a fresh lightweight session/context per scenario when session state can
   persist. Run a permanently mutating scenario last only when restoration is
   impossible and the enclosing fixture owns final destruction; document that
   ordering constraint.
6. Do not use `t.Parallel` on a shared fixture until disjoint state and runtime
   hooks are proven. Serialization is preferable to a faster flaky suite.
7. Keep separate fixtures when memory limits, failpoints, topology, transaction
   settings, restart generation, or destructive global state differ. Merging
   by test name or package alone is not a valid optimization.

When optimizing CI, separate stage wall time, package elapsed, test-body time,
and queue/admission-lock time. Compare before/after in the same mode; a test can
look slow only because it waited for another cluster. Optimize repeated setup or
unnecessary work before increasing parallelism, and retain a coverage map for
every merged or removed scenario.

### Test isolation

A parent's `defer` can run before a child resumes from `t.Parallel()`.
For fixtures shared with parallel children, use the owning parent's
`t.Cleanup` to release them after all descendants finish. Keep cleanup
local to the case for resources it owns alone.

Go cancels `t.Context()` before that test's cleanup callbacks run. This
can signal workers to stop. Adding a timeout to a canceled context cannot
revive it. If teardown needs a live context, create one at cleanup time
with an independent deadline, preserve required values such as tenant
identity and verify completion.

When cases may share state, compare the affected test alone with the
smallest suspect sequence, starting each run clean in the same mode.
Run cases that share globals in the same process. For external state,
preserve the shared resource and process boundaries. Verify the actual
order and state change. After the fix, check cleanup and replay the sequence.

`-run` filters tests without ordering them. For top-level Go tests,
`-shuffle=on` can help find a dependency. Record the seed and observed
order. Replay with `-shuffle=<seed>` on the same test inventory and check
the order again. For subtests or concurrent work, control the relevant
transition directly. A seed cannot reproduce goroutine scheduling.

### UT execution evidence

Derive owning packages from the final diff and
[scope checks by risk](validation-evidence.md#2-assign-risk-per-closure-not-per-pr).
Verify the [actual cases and mode](validation-evidence.md#go-test-execution)
with a timeout appropriate to the work. Apply [race validation](race-validation.md)
for concurrency or timing risks. Use the [`mo-cgo-test` wrapper](cgo-build-test.md)
for direct or transitive CGo dependencies. A build alone cannot prove execution.

## Required Handoff Record

Report, using the compact evidence format from
[validation-evidence.md](validation-evidence.md):

- behavior-to-UT/BVT validation map, including explicit no-BVT rationale;
- reused versus new fixture/case decision and the isolation boundary;
- fixture/data/runtime cost and the injection/configuration choice;
- exact selected tests/cases and proof they were selected;
- normal/race/topology/repetition commands with exit status;
- any generated result review, clean-instance preconditions, and relevant logs;
- before/after duration when test performance or consolidation changed.
