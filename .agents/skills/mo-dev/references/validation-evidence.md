# Risk-Proportional Validation And Review Evidence

The merge bar is complete proof for every affected contract, not a fixed number
of commands, repeated readings of the same diff, or locally reproduced CI work.
Use this contract to keep development and review rigorous without duplicating
work.

## 1. Build one change map

Resolve and record the base, head, merge-base, committed diff, staged/unstaged
diff, and untracked files once. Then read every changed hunk and build one map:

| Artifact/closure | Behavioral contract | Owner and consumers | Risk triggers | Required proof | Existing evidence |
|---|---|---|---|---|---|
| changed files/symbols | invariant or non-behavioral purpose | first owner plus dependent boundary | concurrency, persistence, public behavior, etc. | focused test, package, BVT, benchmark, parser, etc. | exact run/check and revision |

Group files that participate in one contract; do not review each file as an
independent island. Include generated/delivery artifacts and the consumer or
reverse arc of every changed protocol: reader for writer, restore for backup,
receiver for sender, reset/cleanup for create/call, and public path for a public
claim.

The map is the index for the rest of the work:

- read the complete diff once to populate it;
- record applicable risks and material exclusions. Group mechanical edits
  under one reason when they share the same contract;
- revisit only the hunks/callers needed to close an applicable question or
  verify a candidate finding;
- never substitute a path grep, diff stat, or random spot check for reading all
  changed hunks.

Carry this map from design through delivery review. Confirm the final range
and artifacts, then update changed closures and affected consumers. Reuse
previously inspected closures when their relevant inputs are unchanged. A
reviewer who receives it checks it against the PR diff.

## 2. Assign risk per closure, not per PR

A PR may contain several levels. Apply the deepest work only to the closure that
earns it; one high-risk file must not make unrelated documentation or mechanical
changes pay the same cost.

| Level | Shape | Required review/validation depth |
|---|---|---|
| **R0: non-behavioral** | explanatory docs, comments, formatting, mechanical rename, or generated output whose source contract is unchanged | inspect diff/delivery, links/schema/parser/lint as applicable; no unrelated Go tests |
| **R1: local** | deterministic test-only work or local sequential internal behavior with no public, persistent, shared-state, or cross-owner contract | exact focused validation of the invariant and affected callers; run the owning package when shared fixtures, test selection, or behavior outside the focused checks can change |
| **R2: contract** | public result/error/metadata, cross-package ownership, protocol-facing code, or a changed dependent contract | real consumer and negative/control proof at the changed boundary; include normal owning-package evidence when package behavior changes, plus applicable public-path checks |
| **R3: systemic** | concurrency/lifecycle/global state, persisted format or interpretation, distributed protocol, restart/upgrade, security/tenant boundary, material hot path, background resource, or large/complex feature/refactor | applicable R2 evidence plus the ownership, state, waits, or bounds and unhappy-path evidence required by the affected risks |

Risk is evidence-driven. A large diff can be R0 if it is proven mechanical; a
small state-machine change can be R3. Record why each elevated dimension applies.
The feature-design gate is separate: ordinary fixes do not require a design
document, even when their implementation needs R2/R3 code and validation depth.

## 3. Execute the cheapest discriminating proof first

Order validation by information gained per unit cost:

1. syntax, selection, compile/type, and focused invariant checks;
2. focused regression and nearest negative/control case;
3. owning-package or owning-group checks when the affected scope calls for them;
4. dependent consumer and public-path validation;
5. race, topology, restart, upgrade, fault, GPU, benchmark, scale, or full-suite
   work only when the mapped contract requires that dimension.

Do not run `go list`, `go build`, `go vet`, and `go test` mechanically as four
checkboxes when valid evidence already proves the same claim. Preserve every
distinct proof:

- distinguish discovering a package or test from executing it (see
  [Go test execution](#go-test-execution)).
- `go test` compiles the package and linked test binary, but a command/binary,
  build tag, generated artifact, or non-test delivery path may still require a
  separate build;
- `go vet`/lint supplies distinct static evidence when applicable;
- a dependent consumer is required when the change crosses an ownership/API
  boundary;
- BVT, topology, restart, upgrade, GPU, and performance evidence are never
  replaced by an unrelated package pass.

Run independent checks concurrently only when they cannot contend for the same
cluster, ports, package/global state, CGo/GPU artifact build, or constrained CI
resource. Never start a duplicate command while an equivalent run is still
active; poll the existing run and capture its terminal status.

An upstream gate may short-circuit downstream work only when it makes that work
unstable or irrelevant: wrong/unresolved review range, missing mandatory design,
failed design review, or missing generated/delivery input. Otherwise complete
all applicable mapped closures in the same pass so the next review does not
rediscover a different blocker.

### Go test execution

For CI reproduction, trace the job at the tested revision to the actual
command. For `make ut`, follow the selected stage in `optools/run_ut.sh`.
Match build tags, instrumentation (race or coverage), flags and process
grouping relevant to the failure. For prebuilt tests, check both compile
flags and runtime arguments. For example, `-short` or `-test.short` can
change fixture timeouts, topology or assertions through `testing.Short()`.
Report mismatches and limit conclusions to the mode exercised.

Match the **package and full test name**, including the requested subtest.
In registration order, Go normally assigns `#00`, `#01` to unnamed siblings
and `x`, `x#01` to two siblings named `x`. Verify which input actually ran,
especially when rows move, names collide or registration order varies.
Neither `go test -list` nor a passing parent proves that the child ran.

```bash
GOWORK=off go test -mod=readonly -json -count=1 -timeout=120s \
  -run '^TestParent$/^case$' ./pkg/target
```

Use the [CGo wrapper](cgo-build-test.md) where applicable. Require a successful
command and a terminal `pass` for the intended `Package` and `Test` in the
same run, or equivalent named evidence. For `-count=N`, verify N passes for
each target and no skips or failures. Preserve the test exit status when
capturing output.

A package marked `(cached)` can replay `run` and `pass` events with new
timestamps. Apply the [reuse rules](#4-reuse-evidence-by-semantic-validity)
to the original result. A replay adds no execution or timing sample.
When fresh evidence is needed, use `-count=1` or the requested repetition
count and preserve the required setup and [case order](testing-contract.md#test-isolation).

### Go static checks

For Go changes, check formatting of surviving changed Go files with
`gofmt -l` (any output needs attention) and run `GOWORK=off go vet -mod=readonly`
on affected packages in the mapped build environment. Include new files and
the consumers of removed or moved code. For documentation-only changes,
validate the documents and links directly.

For incremental static analysis, set `REVIEW_BASE` to the verified target
ref or commit. Run from the repository root with Node and the tools pinned
by the Makefile.

```bash
GOWORK=off make static-check-changed STATIC_CHECK_BASE="${REVIEW_BASE:?set the verified target ref or commit}"
```

The Make target uses the CI selector with committed, staged, unstaged and
untracked inputs. It follows production and test imports and runs both
`molint check` and `golangci-lint` on the selected packages. Keep its full
graph fallback and report the selection and any failure. A discovery failure
leaves the check incomplete. Do not trim the result to changed directories
or new lines. Use `make static-check` for the full gate when required.
Keep formatting and vet separate from those two analyzers.

### Challenge the claim with one discriminating check

- **Suspected overfit or a bypass.** Vary the reproducer along the closest
  dimension that should preserve the behavior, such as direct versus prepared
  execution, or two plans for equivalent SQL. Include a neighboring control
  where the new behavior should not apply. For timing failures, perturb
  scheduling along an existing reachable path and assert the terminal outcome.
  A forced impossible state can prove a defensive invariant only.
- **Test or CI changes.** Verify the required cases, assertions, instrumentation
  and cleanup at the workflow entry point. For selection changes, compare the
  actual selected set and execution mode on a representative diff. A focused
  selector run and existing job evidence can establish selection and wiring.
  Inspect filters, skips, retries, timeouts, exits or expected results that
  could hide a failure. Account for each distinct prior oracle when merging
  cases. Use product counterexamples when the change also affects product behavior.
- **Performance claims.** Check equivalent results and completed work, including
  work deferred to another phase, process, or background task. Compare the
  affected phase and end-to-end metric under comparable data and setup. Where
  noise could explain the claim, alternate base and candidate and report the
  spread. State what the measurement covers.

## 4. Reuse evidence by semantic validity

Local output and CI are equally valid when all of these hold:

1. **Identity:** exact head, or proof that every input relevant to the validator
   is unchanged. Record base/head when base-sensitive behavior is involved.
2. **Selection:** package/test/case/artifact selection is visible and non-empty.
3. **Mode:** flags, build tags, race/coverage/GPU/topology, platform, toolchain,
   configuration, and native artifacts match the claim.
4. **Result:** terminal status and causal output are available; pending, yielded,
   cancelled, skipped, or log-only output is not a pass.
5. **Scope:** the evidence proves the mapped invariant/consumer, not merely a
   neighboring package or a weaker layer.

An external reviewer should verify and reuse qualifying author/CI evidence. Run
only missing, stale, ambiguous, or contradiction-resolving checks. Self-review
and implementation work must ensure the evidence exists, but need not reproduce
an identical green CI command locally.

Invalidate evidence when a relevant input changes, including production code,
the test/oracle, fixture/state reset, generated source, build configuration or
tag, dependency behavior, topology, or the base-side contract it validates. Do
not invalidate it merely because of a PR-body/comment edit, unrelated docs,
commit metadata, or an unrelated package change. After a rebase, compare the
old/new base and dependency closure; rerun only affected evidence. When that
comparison is unavailable or ambiguous, treat the evidence as stale.

Record evidence alongside the applicable closure with its selection,
revision/mode, terminal result and any reason for reuse or invalidation.

## 5. Review and delivery record

Keep the handoff small and decision-oriented:

```text
Range/mode: <base, head, merge-base; self-delivery or external review>
Change map: <closures, owners/consumers, R0-R3 reasons>
Design gate: <not applicable/exempt, or reviewed revision and decision>
Risks: <applicable dimensions and material exclusions>
Evidence: <reused, newly run, stale/missing>
Findings/decisions: <concrete failure paths and accepted tradeoffs>
Result: PASS | BLOCKED | REQUEST_CHANGES
```

The record demonstrates coverage; review duration, number of commands, and
number of comments do not.
