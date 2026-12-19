---
name: mo-dev
description: Develop and validate MatrixOne kernel, Python SDK and test changes. Use for features, refactors, bug fixes, UT/BVT, flaky tests, CI failures or hangs, CGo and GPU builds, pipeline, planner and index-plugin work.
---

Compatibility: designed for Codex CLI and compatible agents on supported
MatrixOne development platforms. Use the Go version in `go.mod`. CGo work also
requires the repository-supported compiler and matching native artifacts.

## Workflow

1. Identify the user-visible contract, the state or resource owner and the
   affected callers. For diagnosis alone, report the evidence and cause
   without implementing a fix. Keep read-only reviews and external actions
   within the user's authorization.
2. Build the [shared change map](references/validation-evidence.md#1-build-one-change-map)
   and follow the [applicable guides](references/validation-evidence.md#applicable-guides)
   before changing code or drawing conclusions.
3. Classify the complete feature or refactor before implementation. When
   the design gate applies, require approval of the exact design revision.
   Ordinary fixes and maintenance are exempt from a design document.
4. Fix the invariant at its owner. Update affected consumers, reverse paths,
   tests and documentation together. Remove superseded logic. Check ordinary
   inputs beyond the original SQL, plan, data size or schedule.
5. Validate each contract at its [risk level](references/validation-evidence.md#2-assign-risk-per-closure-not-per-pr).
   Start with the cheapest decisive check. Reuse valid CI or local evidence.
6. Before push or PR updates, run [mo-self-review](../mo-self-review/SKILL.md)
   on the final diff and delivery artifacts with the same map. Resolve
   blockers and use the [shared record](references/validation-evidence.md#5-review-and-delivery-record).
   Follow [GitHub delivery](references/github-delivery.md) when publishing.

## Ownership and cost

- Trace reachable success, error, cancel, timeout, partial initialization,
  retry, reset, restart and cleanup paths. Explain material exclusions.
- Prefer a direct change at the current owner. Justify each new worker,
  retry, cache, state or abstraction against that option. Define one owner,
  admission and publication points, bounds, terminal cleanup and reuse
  across generations. Count costs in steady state and on failure.
- Treat per-row, batch, message, transaction and query paths as hot.
  Account for allocations, copies, scans, synchronization, goroutines,
  I/O, logs and metric cardinality. Measure material changes. On asymmetric
  CPUs, pin benchmarks and profiles to the same fastest cores across engines,
  set thread counts for engines that ignore affinity, keep load generators
  on slower cores and report placement. On Linux use `lscpu -e=CPU,MAXMHZ`
  and `taskset -c`.

## Validation and CI

For Go changes or SCA failures, use the [static checks](references/validation-evidence.md#go-static-checks)
with the verified base. For focused Go tests, verify [which cases ran](references/validation-evidence.md#go-test-execution).

In tests and probes, check each acquisition before proceeding. Register
cleanup immediately in a scope that covers the resource's
[last use](references/testing-contract.md#test-isolation).
For rows or statements local to a loop iteration, use a helper or closure
so `defer` releases them before the next iteration, even on assertion failure.

**G-CI-TRIAGE.** For a failed, hung, canceled or unexpectedly skipped
job, identify the step, checked SHA, platform, toolchain and terminal
result when available. Inspect the causal log before editing or rerunning.
Classify the failure even when the check name suggests a cause.

- **Code/static/test:** reproduce the smallest affected case that preserves
  the [job's execution mode](references/validation-evidence.md#go-test-execution)
  and any required setup. Fix the violated contract. Run static checks
  before an expensive cluster or end-to-end test.
- **Infrastructure:** network/API fetch failures, rate limits, unavailable
  caches, runner/toolchain setup, disk exhaustion, or a cancelled/evicted job
  do not by themselves prove a product failure. Preserve the log and classify
  the cancellation/eviction reason; rerun only a clearly transient job when
  authorized, and do not add sleeps, retries, skips, or product workarounds to
  hide it.
- **Ambiguous/hung:** keep the existing run as the source of truth; poll for a
  terminal result, inspect the process/stack and resource state, and avoid
  launching a duplicate service or test that can contend for ports, native
  artifacts, or global state. Identify which deadline fired and what was
  waiting. Check the [test assumptions](references/testing-contract.md#test-determinism)
  before attributing a timeout to production code.

For local native/integration work, preflight the selected toolchain, disk and
temporary directory, active test-owned processes/ports, and CGo artifact
provenance. Use the repository wrapper and an explicit temporary directory;
clean only artifacts owned by the test. Report environment failures separately
from code evidence, and never claim CI green from a pending, skipped, cancelled,
or unrelated check.
