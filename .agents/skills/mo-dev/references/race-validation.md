# Proportional Race And Timing Validation

Use this protocol for a credible shared-state, lifecycle, synchronization,
background-work, or timing failure mode. For normal test scope, use
[validation-evidence.md](validation-evidence.md#2-assign-risk-per-closure-not-per-pr).

## Focused adaptive stress

1. Focus on each new, changed or directly affected concurrency test,
   including the exact case named by CI or the issue. Check the
   [execution mode](validation-evidence.md#go-test-execution) before stress.
2. Measure a successful focused run with `-race -json -count=1`. Verify
   [the target result](validation-evidence.md#go-test-execution) first.
   Use the top-level test's elapsed time T for that filter so setup and
   teardown count, excluding build time.
3. With budget B (default 30s), use `N = clamp(floor(B/T), 1, 100)`.
   Use 100 for a verified pass below timer resolution. Missing results
   require diagnosis. Override the budget only for a known pre-fix
   occurrence window and record why.
4. The measurement suffices for N=1. Otherwise use the same filter with
   `-race -json -count=N` in one process so leaked state remains observable.
   Verify all N results. Reuse equivalent evidence under the rules below.

For production shared state/lifecycle code, then run each affected owning
package once under `-race`. For test-only local synchronization, the focused
stress is sufficient unless a shared fixture/helper/global or package-level
interaction creates a credible broader race; then run the owning package once.
Use `.agents/skills/mo-dev/scripts/mo-cgo-test` for CGo-direct/transitive
packages.

Keep adaptive stress scoped to one test. For suspected cross-test effects,
use the [isolation comparison](testing-contract.md#test-isolation) instead
of increasing the repetition count. Do not repeat a whole package or
repository. Race results alone cannot establish behavior under different
instrumentation.

Measurement-only allocation/performance tests may use `//go:build !race` only
when race bookkeeping invalidates the measurement and a functionally equivalent
race-tested case remains. Never hide ordinary behavior or timing assertions
behind `!race`.

Tests must use observable phase barriers, durable oracles, immediate cleanup,
deterministic IDs/order/topology, and an outer deadline as a hang guard rather
than a scheduler. Sleeps, tiny deadlines, retries, or scheduler luck do not
become acceptable because repetition passes.

Reuse race evidence only when it satisfies the identity, selection, mode,
result, scope, and semantic-validity rules in
[validation-evidence.md](validation-evidence.md).
