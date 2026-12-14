# Risk-Proportional Validation And Review Evidence

## 1. Build one change map

**G-CHANGE-MAP.** Record base, head, merge-base and the committed range. Include staged,
unstaged, untracked, generated and delivery artifacts in scope. Read every
changed hunk. Group changes by the contract they affect.

| Change | Contract | Owner and consumers | Risk | Required proof | Existing evidence |
|---|---|---|---|---|---|
| files or symbols | invariant or purpose | responsible code and dependent paths | R0–R3 and exclusions | smallest decisive check | run and revision |

Follow each changed boundary in both directions, including reader and
writer, backup and restore, sender and receiver, creation and reset,
and public entry points. Reuse this map through delivery. Verify it against
the final diff and update affected callers when the base or head changes.

### Applicable guides

For development and review, apply every matching rule before editing or
reaching a verdict. Match affected behavior and callers as well as paths.
Open only the guides that apply.

| Trigger | Required check |
|---|---|
| **G-FEATURE-DESIGN** · Feature, major refactor or design review | [Design gate](feature-design-review.md) across the full series. Check size and complexity before implementation. |
| **G-TEST-CONTRACT** · Production behavior, UT/BVT, fixtures or flaky tests | [Test selection and determinism](testing-contract.md). Preserve distinct assertions and check the execution mode. |
| Go shared state, background work, lifecycle, synchronization or timing risk | [Focused race validation](race-validation.md) and its package-scope rules. |
| **G-CGO** · Direct or transitive CGo, GPU, build, link, module or load failures, hangs or clean baseline checks | [Build and diagnosis](cgo-build-test.md). Use the wrapper for CGo packages and the GPU workflow where applicable. |
| **G-OPERATOR** · `colexec`, process signals, pipeline or distributed dispatch | [Operator lifecycle](operator-pipeline.md) from sender to receiver through reset, cancellation and cleanup. |
| **G-BATCH** · Batch creation, ownership, views, copies, codecs, release or layout | [Batch rules](batch-memory.md). Require human authorization for new or repurposed fields. |
| **G-VECTOR** · Vector creation, storage, transfer, mutation, windows, release, pools or layout | [Vector rules](vector-memory.md). New fields require human design review and confirmation. |
| **G-BITMAP** · Changes to `pkg/common/bitmap` or `pkg/container/nulls`, bitmap ownership or Gobra checks | [Bitmap rules](bitmap-memory.md) including the pool responsible for each release. |
| **G-TYPESWITCH** · Type, scale or constness decisions, new `types.T` values or `TestTypeSwitchFamilies` | [Type dispatch](type-dispatch.md). Check general dispatch, overload families and loop invariants. |
| **G-COUNTEREXAMPLE** · Planner, `EXPLAIN`, rewrite or suspected overfit | [Counterexamples](counterexample-testing.md) with independent public and typed checks where they prove distinct claims. |
| **G-INDEXPLUGIN** · Index algorithms, registration, plugins or ISCP/CDC integration | [Index plugin rules](index-plugin.md). Run the [review searches](index-plugin.md#9-reviewing-an-index-plugin-change) and verify matches. No new per-algorithm SQL/catalog dispatch. |
| **G-INDEXBENCH** · Results, ranking or cost of a vector (`ivfflat`, `ivfpq`, `cagra`, `hnsw`) or fulltext (`fulltext`, `fulltext2`, `bm25`) index build or search | [Acceptance benchmarks](index-acceptance-bench.md): base-versus-head QPS with recall on `wiki_all`, or QPS with result agreement on `pmc`, at the scale that reproduces the issue. |
| Release cut, cross-release IDs/overloads, catalog schema or migration, stored formats or their selection, released data, SQL, config, restore or external protocol contracts, RPC framing or old-peer gates | [Upgrade checks](upgrade-compatibility.md). Skip release lookup for same-binary RPC alone. |
| `clients/python` | Apply the SDK [server baseline](../../../../clients/python/docs/design/release-quality.md#supported-baseline) and [qualification requirements](../../../../clients/python/docs/design/release-quality.md#qualification). |
| PR or issue delivery, body review or merge-message failures | [GitHub template, checks and readback](github-delivery.md). |

## 2. Assign risk per closure, not per PR

Choose the level separately for each contract. Record the reason for
elevated risk and any material exclusion.

| Level | Shape | Required review/validation depth |
|---|---|---|
| **R0: non-behavioral** | explanatory docs, comments, formatting, mechanical rename, or generated output whose source contract is unchanged | inspect diff/delivery, links/schema/parser/lint as applicable; no unrelated Go tests |
| **R1: local** | deterministic test-only work or local sequential internal behavior with no public, persistent, shared-state, or cross-owner contract | exact focused validation of the invariant and affected callers; run the owning package when shared fixtures, test selection, or behavior outside the focused checks can change |
| **R2: contract** | public result/error/metadata, cross-package ownership, protocol-facing code, or a changed dependent contract | real consumer and negative/control proof at the changed boundary; include normal owning-package evidence when package behavior changes, plus applicable public-path checks |
| **R3: systemic** | concurrency/lifecycle/global state, persisted format or interpretation, distributed protocol, restart/upgrade, security/tenant boundary, material hot path, background resource, or large/complex feature/refactor | applicable R2 evidence plus the ownership, state, waits, or bounds and unhappy-path evidence required by the affected risks |

A mechanical change can be R0 regardless of size. A small state change
can be R3. Ordinary fixes remain exempt from the design document gate.

## 3. Execute the cheapest discriminating proof first

Start with syntax and selection. For behavior changes, exercise the
affected case and a nearby control.
Expand to the owning package, dependent consumers and public paths as the
risk table requires. Reserve expensive race, topology, upgrade, GPU,
performance and full-suite runs for the risks they address.

Reuse proof across commands. A test build can cover compilation of the
linked packages. Check distinct binaries, tags, generated artifacts and
non-test builds separately when affected. Preserve independent vet, lint
and public-path evidence.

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

**G-STATIC-INCREMENTAL.** For Go changes, check formatting of surviving changed Go files with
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

**G-EVIDENCE.** Local output and CI are equally valid when all of these hold:

1. **Identity:** exact head, or proof that every input relevant to the validator
   is unchanged. Record base/head when base-sensitive behavior is involved.
2. **Selection:** package/test/case/artifact selection is visible and non-empty.
3. **Mode:** flags, build tags, race/coverage/GPU/topology, platform, toolchain,
   configuration, and native artifacts match the claim.
4. **Result:** terminal status and causal output are available; pending, yielded,
   cancelled, skipped, or log-only output is not a pass.
5. **Scope:** the evidence proves the mapped invariant/consumer, not merely a
   neighboring package or a weaker layer.

Reuse qualifying local, author or CI results. Check missing, stale,
ambiguous or conflicting evidence. Invalidate only results affected by
changes to code, assertions, fixture reset, dependencies, build inputs,
artifacts, topology or base contracts. Unrelated docs, PR metadata and
commit IDs alone do not require reruns. After a rebase compare old and
new dependencies and base changes. Treat unverified equivalence as stale.

Record selection, revision, mode, terminal result and the reason for reuse
or invalidation with the affected contract. A pre-existing failure claim
requires evidence of the same failure at the verified clean baseline.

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
