---
name: mo-dev
description: Develop and validate MatrixOne kernel changes with design-first gates, first-principles invariants, risk-proportional evidence, deterministic UT/BVT, and repository-specific CGo, operator/pipeline, planner, and index-plugin workflows. Use for MatrixOne production or test changes, bug fixes, feature/refactor design, flaky tests, kernel CI failures/hangs, and implementation review.
---

Compatibility: designed for Codex CLI and compatible agents on supported
MatrixOne development platforms. Use the Go version in `go.mod`. CGo work also
requires the repository-supported compiler and matching native artifacts.

## Python SDK server contract

For `clients/python` work, use the contract in `clients/python/docs/design/release-quality.md`:
official MatrixOne 4.2.9 and later releases are the supported baseline. Report the
actual server version; branch on it only for a demonstrated API difference. Older
and development servers remain connectable and use the same baseline behavior,
with native errors preserved. Do not add old-version compatibility profiles or
silent fallbacks. Validate public behavior and failure paths against real release
servers; offline tests or skipped online jobs do not certify compatibility.

## Outcome and core workflow

Produce the smallest general change that restores or introduces an explicit
contract, then prove every affected boundary with the cheapest valid evidence.
Rigor is coverage of contracts and unhappy paths, not diff size, command count,
or repeated full-suite runs.

1. **Resolve scope once.** Record base, head, merge-base, committed plus local
   changes, and untracked/delivery artifacts. Build the change map and per-closure
   R0-R3 classification from
   [validation-evidence.md](references/validation-evidence.md).
2. **Classify design work.** Apply the feature/major-refactor gate before
   implementation. Ordinary focused bug fixes are exempt from a design record,
   but never from invariant, ownership, cost, or validation reasoning.
3. **State the contract.** Identify the user-visible failure or need, invariant,
   current owner and affected consumers before choosing the patch. When adding
   a mechanism, compare it with a direct change at the current owner. Trace
   reachable failure paths and material runtime costs.
4. **Load only applicable domain references.** Use the resource map below; do
   not load or restate every specialized workflow.
5. **Implement the narrowest complete closure.** Change the common ownership or
   protocol boundary, not one observed trace. Update consumers/reverse arcs and
   tests in the same functional unit.
6. **Validate by information value.** Reuse semantically valid evidence, run the
   cheapest discriminating checks first, and escalate only along mapped risk
   dimensions. Do not rerun equivalent author/CI work.
7. **Review and deliver.** Bring the existing map and valid evidence to
   `mo-self-review`. Audit the final diff and update changed closures. Resolve
   blockers and use the same compact record for delivery.

For tests and diagnostic probes, acquire each resource only after its preceding
step succeeds and schedule its cleanup immediately in the same lexical scope.
When a loop performs repeated queries or opens rows/statements, use a small
helper or per-iteration closure so `defer` releases the resource before the
next iteration; a cleanup call at the bottom of a test is not equivalent on an
early assertion failure.

For diagnosis-only requests, stop after proving and explaining the cause; do not
turn diagnosis into an implementation without authorization.

## Resource map

Read a reference when its trigger applies:

| Need | Read |
|---|---|
| Change/risk map, efficient validation order, CI/local evidence reuse | [references/validation-evidence.md](references/validation-evidence.md) |
| Create/update a GitHub PR or issue, or diagnose a PR-description/commit-message check | [references/github-delivery.md](references/github-delivery.md) |
| Credible shared-state/lifecycle/synchronization/timing failure mode | [references/race-validation.md](references/race-validation.md) |
| Large/complex feature or major refactor; design review (RFC optional) | [references/feature-design-review.md](references/feature-design-review.md) |
| UT/BVT purpose, orthogonality, fixture reuse, cost/flakiness, result and execution evidence | [references/testing-contract.md](references/testing-contract.md) |
| CGo compile/link/load/module errors, local wrapper, hang attribution, clean-baseline proof, GPU/cuVS/CUDA | [references/cgo-build-test.md](references/cgo-build-test.md) |
| `colexec`/`process`/pipeline lifecycle, typed terminal signals, distributed dispatch/receiver hangs | [references/operator-pipeline.md](references/operator-pipeline.md) |
| Creating, holding, copying, or freeing a `bitmap.Bitmap` / `nulls.Nulls` outside a Vector; bitmap/nulls leaks; Gobra verification of bitmap/nulls | [references/bitmap-memory.md](references/bitmap-memory.md) |
| Creating, holding, copying, encoding, decoding, or freeing a `batch.Batch`; views, windows, borrowed batches; batch leaks or use-after-free; any change to the `Batch` struct or the batch encoding | [references/batch-memory.md](references/batch-memory.md) |
| Writing or changing code that behaves differently per data type: a `switch`/`if` on `types.T`, a per-type helper, a loop over vector rows that depends on type or constness | [references/type-dispatch.md](references/type-dispatch.md) |
| Creating, holding, passing through, modifying, windowing, or freeing a `vector.Vector`; vector pools, read-only vectors; vector leaks or pool mismatches; any change to the `Vector` struct | [references/vector-memory.md](references/vector-memory.md) |
| Planner/explain/rewrite correctness or a credible overfit in product behavior | [references/counterexample-testing.md](references/counterexample-testing.md) |
| Vector/fulltext algorithm registry, build-tag registration, ISCP/CDC and index-plugin review | [references/index-plugin.md](references/index-plugin.md) |
| Release cut or changes to cross-release IDs/overloads, catalog schema or migrations, persistent formats or their selection, released contracts (data, SQL, configuration, restore, external protocols), RPC framing or old-peer gates | [references/upgrade-compatibility.md](references/upgrade-compatibility.md) |

## Enforcement gates

| Gate | Trigger | Required action |
|---|---|---|
| **G-FEATURE-DESIGN** | Feature/major refactor reaches the size threshold or any complexity trigger | Follow the design contract for the reviewed revision and approval before implementation. A failed/missing design makes the review decision `REQUEST_CHANGES`; submit that GitHub review only when the task authorizes the mutation. |
| **G-CHANGE-MAP** | Before non-trivial implementation, validation, or review | Build one complete change map. Every changed hunk and contract must be covered; deep work is routed per closure rather than repeated over the whole diff. |
| **G-TEST-CONTRACT** | Changes to production behavior, UT/BVT or their fixtures, or intermittent failures | Use the [testing contract](references/testing-contract.md) to map behavior to existing cases and fixtures. Identify what makes each affected assertion valid. Minimize setup and preserve distinct checks when merging or removing cases. |
| **G-CGO** | A selected package is CGo-direct/transitive, native/module/link/load errors occur, or GPU mode is involved | Read the CGo reference and use the controlled wrapper/appropriate GPU workflow. Diagnose the failing layer; do not change product code to mask environment failure. |
| **G-OPERATOR** | Editing/reviewing `colexec`, process signals, pipeline spool/protocol, or a distributed pipeline hang | Read the operator/pipeline reference before editing or concluding. Trace sender and receiver plus reset/cleanup terminal paths. |
| **G-BITMAP** | Code creates or holds a `Bitmap`/`Nulls` not owned by a Vector, or changes `pkg/common/bitmap` / `pkg/container/nulls` | Read the bitmap memory reference. Every bitmap is vector-owned, read-only (`mp == nil`), or owned by a named component that `Free`s it on every exit path. |
| **G-BATCH** | Any change to the `batch.Batch` struct or the batch encoding; code that creates, holds, views, encodes or frees a `Batch` beyond one operator `Call` | Read [batch-memory.md](references/batch-memory.md). **Never add a field to `Batch`, or give an existing field a new meaning, unless a human developer directly asked for it or reviewed and approved the design; otherwise stop and ask.** Every batch is owned (cleaned with its vectors' pool), a view (dropped, never cleaned), or borrowed until its producer's next `Call`. |
| **G-VECTOR** | Any change to the `vector.Vector` struct; code that creates, modifies, windows or frees a `Vector`, or passes one through an operator | Read [vector-memory.md](references/vector-memory.md). **Never add a field to `Vector` on your own decision: stop and get a human developer's careful review and confirmation first.** One owner per vector, one exact pool (nil = read-only), free only what you created, never modify an input in place. |
| **G-COUNTEREXAMPLE** | Planner/explain/rewrite correctness or a credible overfit in product behavior | Read the counterexample reference. Define invariant/negation/reachability and use independent public and typed oracles where each proves a distinct claim. Use the shared evidence checks for test or CI selection, assertions, and execution mode. |
| **G-INDEXPLUGIN** | Index algorithm dispatch/plugin/registry/ISCP paths change | Read the index-plugin reference and its review section. New SQL/catalog per-algorithm dispatch is forbidden. |
| **G-TYPESWITCH** | Adding a `types.T` constant, writing or editing a `switch` over `types.T`, or a `TestTypeSwitchFamilies` failure | Read [references/type-dispatch.md](references/type-dispatch.md) and `pkg/container/types/testdata/README.md`. A switch that must handle all or almost all types belongs only in `types`/`vector` (traits table, type-ops table); elsewhere use the function they supply, and when one misses a type, remove the switch instead of adding the case. Outside those packages switch on type ids only to pick among a few related ids (an overload). Resolve type and constant decisions once, before any vector loop. Handle every member of the family (or of one subfamily) in an overload switch, or tag it `// typeswitch:partial <reason>`; never add a switch to `typeswitch_baseline.txt`. Regenerate the baseline only to remove fixed/tagged entries, and check its diff only removes lines. |
| **G-STATIC-INCREMENTAL** | Any Go source/test edit or SCA failure | Derive the changed package closure from the merge base (including local staged/unstaged files), run gofmt/vet/lint only for that closure first, and escalate to the full repository scan only under the rules below. |
| **G-CI-TRIAGE** | A CI job fails, hangs, is cancelled, or is unexpectedly skipped | Capture the exact job step, SHA, platform/toolchain, and terminal result; classify code/static/test failure separately from network/cache/quota/disk/runner failure before changing code or deciding to rerun. |
| **G-EVIDENCE** | Before claiming pass/done or attributing a failure | Apply semantic evidence validity. Pending/empty selection/partial output is not a pass; a “pre-existing” claim requires the same failure at the verified clean baseline. |

## First-principles change rules

1. Start from the violated/missing invariant and the first owner of state or
   resources, not the proposed patch, issue spelling, or last stack frame.
2. Close success, error, cancellation, timeout, retry, partial initialization,
   reset/reuse, restart, and cleanup only where the mapped contract can reach
   them. Prove unreachable dimensions instead of testing them ritualistically.
3. Prefer deleting duplicated state/transitions/cleanup. Every new stateful
   component needs one effective owner, an explicit bound, admission/publication
   point, all terminal paths, and a generation/restart rule.
4. Justify new state, caches, retries, workers and abstractions with the
   concrete requirement the existing owner cannot meet. Count steady-state
   and failure costs, including the old paths that still have to be maintained.
5. Treat per-row/batch/message/transaction/query paths as hot until bounded.
   Account for allocations, copies, scans, synchronization, goroutines, I/O,
   logs, and metric cardinality; benchmark/profile only when cost can be
   material.
   On a machine with cores of different speeds (big.LITTLE, P/E cores; find
   them with `lscpu -e=CPU,MAXMHZ`), run every benchmark and profile on the
   fastest set of cores only: pin the binary with `taskset -c <fast set>`, set
   the thread count explicitly for engines that ignore the affinity mask
   (DuckDB), put clients and load generators on the slow cores, give every
   engine compared the same set, and report the set used.
6. Fix the contract shared by the reproducer and equivalent real inputs.
   Challenge any new branch keyed to the example's SQL, plan shape, data size
   or timing. Use the discriminating checks in the shared evidence reference.
7. Preserve user scope and permissions. Read-only review/diagnosis does not
   authorize production changes, GitHub review submission, or other external
   mutations.
8. Dispatch per type in one place. A switch that must handle all or almost all
   types lives only in `pkg/container/types` or `pkg/container/vector`; callers
   use the function it supplies. When it misses a type, remove the site switch
   instead of adding the case. Elsewhere, switch on type ids only to pick among
   a few related ids (an overload). Make type, scale and constness decisions
   once, before a vector loop, never per row. See
   [type-dispatch.md](references/type-dispatch.md).

## Efficient validation and completion

Use [validation-evidence.md](references/validation-evidence.md) for test
selection, escalation, evidence reuse and the final delivery record.

### Incremental static checks (default)

Do not run a repository-wide SCA for every edit. Resolve the merge base once,
include committed and local tracked/untracked Go files, inspect the resulting
package list, and run the configured checks only on that list:

```bash
set -euo pipefail
base_ref=${REVIEW_BASE:-origin/main}
merge_base=$(git merge-base HEAD "$base_ref")
tracked_go=$(git diff --name-only "$merge_base" -- '*.go')
untracked_go=$(git ls-files --others --exclude-standard -- '*.go')
changed_go=$(printf '%s\n%s\n' "$tracked_go" "$untracked_go" |
  sort -u | sed '/^$/d')
existing_go=$(printf '%s\n' "$changed_go" | while IFS= read -r file; do
  if [ -n "$file" ] && [ -f "$file" ]; then printf '%s\n' "$file"; fi
done)

if [ -n "$existing_go" ]; then
  format_files=$(printf '%s\n' "$existing_go" | xargs -r gofmt -l)
  if [ -n "$format_files" ]; then
    printf 'gofmt required for:\n%s\n' "$format_files" >&2
    exit 1
  fi
fi

changed_dirs=$(printf '%s\n' "$changed_go" | while IFS= read -r file; do
  if [ -n "$file" ]; then dirname -- "$file"; fi
done | sort -u)
changed_pkgs=$(printf '%s\n' "$changed_dirs" | while IFS= read -r dir; do
  if [ -z "$dir" ]; then continue; fi
  if [ ! -d "$dir" ]; then
    printf 'changed Go directory was removed; select affected consumers explicitly: %s\n' "$dir" >&2
    exit 1
  fi
  if ! find "$dir" -maxdepth 1 -type f -name '*.go' -print -quit | grep -q .; then
    printf 'changed Go directory has no current Go files; select affected consumers explicitly: %s\n' "$dir" >&2
    exit 1
  fi
  GOWORK=off go list -mod=readonly "./${dir#./}" || exit 1
done | sort -u)
if [ -n "$changed_go" ] && [ -z "$changed_pkgs" ]; then
  printf 'changed Go files exist, but no package was discovered\n' >&2
  exit 1
fi

if [ -n "$changed_pkgs" ]; then
  GOWORK=off go vet -mod=readonly $changed_pkgs
  GOWORK=off golangci-lint run -c .golangci.yml --new-from-rev "$merge_base" $changed_pkgs
fi
```

Use the CGo setup and wrapper from
[cgo-build-test.md](references/cgo-build-test.md) when the selected closure is
CGo-direct/transitive. Add directly affected consumers when an exported/API,
protocol, generated-code, or shared lifecycle contract changed; the package
list must not be a guessed single leaf. A deleted-only package directory must
stop this helper and be handled by explicitly selecting its existing consumers;
do not replace that decision with `./...`. If no Go file changed, run the
smallest checker for the changed artifact.

`make static-check-analysis`, `make static-check`, `golangci-lint run ./...`,
and equivalent whole-repository commands are the CI/full-scan path, not the
default edit loop. Escalate to one only when SCA configuration/toolchain or
workflow files changed, the affected consumer closure cannot be bounded, a
release/pre-push gate explicitly requires it, or a CI failure must be
reproduced. Record incremental and full results separately; a focused pass is
not evidence that full CI SCA is green. Never suppress a finding or delete
cleanup merely to make a static check pass.

### CI and environment diagnosis

When a CI check is red or silent, do not infer the cause from the check name or
partial output. Inspect the failing step and terminal log at the exact checked
SHA, then classify it before editing:

- **Code/static/test:** reproduce the smallest affected package/test locally
  with the same mode (race, coverage, tags, CGo, platform where possible), and
  fix the violated contract. Run static checks before an expensive cluster or
  end-to-end test.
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

Ordinary pure-Go examples:

```bash
GOWORK=off go test -mod=readonly -list 'TestXxx' ./pkg/target
GOWORK=off go test -mod=readonly -v -count=1 -timeout 120s -run '^TestXxx$' ./pkg/target
GOWORK=off go test -mod=readonly -v -count=1 -timeout 120s ./pkg/target/...
GOWORK=off go vet -mod=readonly ./pkg/target/...
```

For CGo-direct/transitive packages, replace `go test` with:

```bash
.agents/skills/mo-dev/scripts/mo-cgo-test -count=1 -timeout=120s ./pkg/target/...
```

Before delivery, confirm `mo-self-review` has closed the blockers, inspect the
final diff for unintended or generated artifacts, and follow the GitHub delivery
reference for the PR template and body readback when publishing.
