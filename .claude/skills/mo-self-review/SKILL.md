---
name: mo-self-review
description: Review MatrixOne changes before push or PR updates. Check the full diff, unhappy paths, ownership, concurrency, test quality and flakiness. Use for self-review and follow-up reviews of fixes.
metadata:
  project: matrixone
  repository: matrixorigin/matrixone
  language: go
---

Compatibility: designed for Codex CLI and compatible agents. Requires a git working tree with a diff vs the base branch and the unhappy-path-audit skill (for Q1-Q3 depth).

## Python SDK server contract

For `clients/python` work, use the contract in `clients/python/docs/design/release-quality.md`:
official MatrixOne 4.2.9 and later releases are the supported baseline. Report the
actual server version; branch on it only for a demonstrated API difference. Older
and development servers remain connectable and use the same baseline behavior,
with native errors preserved. Do not add old-version compatibility profiles or
silent fallbacks. Validate public behavior and failure paths against real release
servers; offline tests or skipped online jobs do not certify compatibility.

## Developer authority and blocker calibration

These rules apply to Codex, Claude, and every other compatible reviewing agent.

- A developer's explicit, recorded decision is authoritative for the reviewed
  change: accept it, capture its rationale in the decision log, and do not
  re-raise it as a finding. Revisit it only when the developer asks, or when
  materially new evidence proves that the stated assumptions no longer hold;
  present that evidence as a question, not as an override.
- **Blocking** is exceptional. Mark a finding blocking only when it has a
  concrete, demonstrated path to a merge-bar failure: correctness breakage,
  data loss/corruption, security exposure, hang/deadlock, resource leak with
  material impact, incompatibility, or required validation that is genuinely
  missing. State the failing inputs/state and consequence.
- A plausible concern, preference, maintainability improvement, micro-nit,
  unproven risk, or item already accepted by the developer is **non-blocking**
  (or omitted). Do not turn every observation into a blocker: if everything is
  blocking, the label has lost its meaning.
- Without a trigger in the change map, skip the upgrade reference, release
  lookup and report. Same-binary RPC needs no mixed-version check.
- When uncertain, classify non-blocking and ask for the developer's decision;
  never use a blocking label merely to force attention or another review round.

## Design quality and delivery scope

- Start from user behavior, real callers and existing responsibility owners.
  Reuse authoritative state machines, validation, storage and execution paths.
  An unused capability may be missing integration; establish intent before deletion.
- Trace how new and existing logic fit together. Justify new branches, recheck
  old assumptions, and remove superseded logic and compatibility paths when
  their supported use ends, including configuration, state, wiring and docs.
- Remove unreachable branches, unused fields, redundant computation and
  abstractions without useful callers. Added complexity must earn its runtime
  and maintenance cost through concrete functionality, correctness, robustness
  or performance; avoid speculative generality and over-engineering.
- Type dispatch: a switch or `if` chain over (almost) all type ids outside
  `pkg/container/types`/`pkg/container/vector` is a finding; route it through
  the shared operation. So is any type, scale or constness branch inside a
  per-row vector loop; it must be resolved once before the loop.
- Test real entry points, boundaries and reachable unhappy paths with independent
  oracles and minimal fixtures. Reject duplicated setup, implementation-mirroring
  assertions and test volume that adds no distinct behavioral proof.
- Evaluate implementation, tests and documentation separately, then assess the
  total maintained diff. Net growth is a negative that needs justified benefit;
  genuine net reduction is a positive when behavior and coverage are preserved.
  Moving files or externalizing logs is not product simplification. Never remove
  necessary behavior, coverage or explanation merely to improve line counts.
- Before delivery, exclude temporary files, raw logs/profiles/benchmark results,
  per-run manifests, agent transcripts, review attestations and one-off proof
  narratives. Retain maintained design docs, regression fixtures and reproduction
  tools only where they have continuing value to the repository.

Keep raw evidence outside tracked source. When reviewers need it, use CI
artifacts, PR attachments or durable external links; do not require a raw-evidence
commit to satisfy review. Keep the PR body concise: problem, resulting behavior,
key validation/results and material limits. Link bulky details instead of pasting
logs, repeated summaries or the experiment/review chronology.

## Resource Map

| Change shape | Read |
|---|---|
| Production behavior, new or affected UT/BVT, or intermittent test failures | [Shared testing contract](../../../.agents/skills/mo-dev/references/testing-contract.md) |
| Shared state, cancellation, close/terminal paths, callbacks, retry/restart, pooling/reuse, async cleanup | [shared concurrency and lifecycle guide](../../../.agents/skills/mo-self-review/references/concurrency-lifecycle.md) |
| R2/R3 behavior change in concurrency, scheduling, caching, admission/budget or a read path; a bot review that keeps finding transition bugs | [executable probes](../../../.agents/skills/mo-self-review/references/executable-probes.md) |
| Release cut or changes to cross-release IDs/overloads, catalog schema or migrations, persistent formats or their selection, released contracts (data, SQL, configuration, restore, external protocols), RPC framing or old-peer gates | [Shared upgrade compatibility contract](../../../.agents/skills/mo-dev/references/upgrade-compatibility.md) |

## Running this skill IS the review (don't retype the long prompt)

Invoking this skill — `/mo-self-review [target]` or the Skill tool — **runs the
whole gate for you**. First resolve the **target** from the args:

| Args | Target to review |
|------|------------------|
| *(empty)* | current branch vs its verified PR base when one exists; otherwise vs a verified remote default branch (normally `origin/main`) |
| a git ref / branch / tag / commit (e.g. `develop`, `origin/release-2.0`, `abc123`) | current branch **vs that ref** |
| `vs <ref>` / `base=<ref>` | current branch **vs `<ref>`** |
| all-digits (e.g. `25199`) | that **GitHub PR** |
| anything else (e.g. `pkg/vectorindex focus on quantizer`) | scope/focus, using the same verified default-base resolution |
| `<ref> <scope…>` | **vs `<ref>`**, restricted to the trailing scope |
| `docs` / `help` | just show §1–§8, run nothing |

Resolve an explicit user base first, then a GitHub PR base for PR review, then a
fresh/verified remote-tracking default. Never silently substitute a stale local
`main`. If network access is unavailable, report the remote ref's object ID and
known freshness limitation. Always report the base ref, resolved commit, and
merge-base; do not guess `main` for a release-branch change.

Then execute (do not shortcut):

1. If a callable **code-review** workflow exists, launch it at **high** on the
   resolved target and state the base ("this branch compared to `<base>`"), appending:
   `多角度评审，第一性原则，系统性思考问题，涉及到的修改需要调研完整的功能闭环，unhappy path cover.`
   Pass scope/skip instructions through. If that capability is absent, execute
   §1–§5 directly with the available repository and review tools; capability
   absence must not block the gate.
2. On results, apply **§3** (trace each finding's functional closure to its terminal
   node; personally spot-check any *cluster of refutations* — a verifier can repeat
   one wrong call) and **§5** (developer decisions are authoritative; severity LAST,
   calibrated to the merge bar; decision-log every won't-fix/known-gap with its
   reason; no finding without a concrete failure).
   When **G-PROBE** applies, also run the
   [executable probes](../../../.agents/skills/mo-self-review/references/executable-probes.md)
   method §1–§7 over the whole PR delta; findings are proven by its proof rule.
3. Present a converged, ranked findings list, each with a **fix-or-decision-log
   recommendation** — not another review round.

§1–§8 below are the methodology this executes; consult them when applying the
discipline or running the gate manually. When this skill is surfaced only as
background reference (not explicitly invoked), treat §1–§8 as guidance — do **not**
auto-launch a workflow.

---

## Purpose — break the review → modify loop

The review→modify→review loop repeats because each review pass is *incremental*:
a new pass finds something the last one didn't (a fresh angle, a missed branch),
and re-flags items already decided "won't fix." This gate front-loads **one
exhaustive, calibrated self-review of your own diff** so the eventual PR review
(human or bot) has **nothing new to add** → the loop ends.

Run it on your working diff BEFORE `git push` / opening / updating a PR. It is a
*gate*: it either passes (§7) or produces a fix/decision list — not an endless
stream of nitpicks.

---

## Enforcement gate

| Gate | When | Action |
|------|------|--------|
| **G-SELF-REVIEW** | Before `git push`, before opening/updating a PR, or before declaring a change "done" | Run §1–§4 over the full diff, apply §5 convergence discipline, then check the §7 exit gate. Do not push until it passes. |
| **G-PROBE** | An R2/R3 closure changes the behavior of concurrency, scheduling, caching, admission/budgets or a read path, or a bot review keeps finding transition bugs | Run the [executable probes](../../../.agents/skills/mo-self-review/references/executable-probes.md) method over the whole PR delta. Each transition claim is proven by that method's proof rule; a fix is proven by the same rule. |
| **G-RACE-STRESS** | The diff changes concurrency, lifecycle, shared/global state, background work, synchronization, or behavior with a credible race/timing failure mode | Apply the shared race protocol linked in §6. |

Scope = committed changes vs merge-base, staged changes, unstaged changes, and
untracked files in scope—not just the last file touched. Inspect `git status
--short` and `git ls-files --others --exclude-standard`; also verify that any
required generated/delivery artifact is not silently excluded by ignore rules.

---

## 1. Multi-angle (多角度) — review from one change map

Read every changed hunk once to build the
[shared change map](../../../.agents/skills/mo-dev/references/validation-evidence.md#1-build-one-change-map).
For each changed responsibility, apply the relevant lenses below and revisit
only the code and callers needed to verify the affected contracts.

| Lens | Ask |
|------|-----|
| **Correctness** | Does each changed function produce the right output for ordinary AND boundary inputs (0, 1, max, empty, nil, overflow)? |
| **Test determinism** | Could a valid execution fail or a regression pass? Identify the assertion, the execution that changes its verdict and how the diff enables it. Separate unrelated CI failures. |
| **Concurrency** | Shared state touched by >1 goroutine? Races, lost wakeups, double-close, ordering assumptions? Apply the mandatory race-stress gate in §6. |
| **Control path** | Can cancel/close/reject/timeout make progress independently of the blocked operation, or does it wait on the same lock/channel/RPC? |
| **State / generation** | Is every transition and failed transition defined? Can old work affect a restarted/reused generation or observe it before admission completes? |
| **Resource lifecycle** | Every fd/goroutine/lock/alloc created on the change's paths — closed/released on **every** branch incl. error/panic? (→ §4 Q1) |
| **Compatibility / boundary** | Which released operation, stored artifact or independently versioned consumer does the change affect? |
| **Failure modes** | Every error return handled; partial failure leaves consistent state; no silent fallback that hides corruption. |
| **Contract / API** | Callers updated on both ends of a protocol change; interface impls complete (compile-time `var _` checks intact). |
| **Performance / scale** | On frequency-sensitive paths, did allocations, copies, scans, locks/atomics, goroutines, I/O, logs, or metric cardinality materially change? Benchmark/profile only when the cost can be material; otherwise record a bounded cost analysis. |
| **Platform / build** | Are Darwin/Linux, amd64/arm64, build tags, CGo/native loading, container users, and runtime-vs-build platform assumptions explicit and fail-closed where applicable? |

---

## 2. First principles (第一性原则)

**Prove it breaks — don't report "looks like it might."** For each candidate
defect, state a concrete failure: *inputs/state → wrong output / crash / hang*.
If you can't, exhaust every bypass path (defer, cancel watcher, timer, retry,
guard) before ruling — then drop it. This is the single biggest source of
review-loop noise: unproven "might" findings that get fixed, re-reviewed, and
spawn more "might" findings.

---

## 3. Complete functional closure (功能闭环)

For every change, trace the **entire loop it participates in**, not just the
edited line — most missed-in-review defects live one hop away, in the *other
half* of the closure. Trace to the terminal node.

| Change kind | Closure to walk end-to-end |
|-------------|----------------------------|
| storage / on-disk format | follow the changed writer or reader to its consumer, including restore, upgrade or restart when the changed contract reaches it |
| operator (colexec) | Prepare → Call → **Reset** → Cleanup (+ the error branch) |
| index / CDC | CREATE (+ InitSQL) → sync → query → reindex → DROP |
| resource handle | create → hand-off → … → **Destroy/Free/Close** (all holders) |
| config / flag | parse → default-fill → consume → the *other* backend/mode that shares it |
| state machine | states → events → ownership/linearization point → side effects → failed transition → retry/restart |
| control path | blocked work → cancel/close/reject → every lock/channel/RPC dependency → guaranteed local termination |
| reused object | old work stops → cleanup completes → sealed initialization → admission/publish → new generation |

Rule: if you changed one arc of a closure, open and read the arcs that *consume*
or *reverse* it (the reader for a writer, the restore for a backup, the Reset for
a Call). A change is not reviewed until its closure is closed.

---

## 4. Unhappy-path coverage

Run the **unhappy-path-audit** skill's Q1–Q3 over the resources/waits/growth the
diff touches:
- **Q1 leak/double cleanup** — every creation reaches one effective destruction owner (incl. transfers and error paths).
- **Q2 hung** — every explicit or implicit wait dependency has a guaranteed release; fail-fast/control paths must not queue behind the work they stop.
- **Q3 OOM** — every accumulation has a bound / recycle.

Apply its 5-gate false-positive filter (G1 full-graph, G2 can-fail/block,
G3 bound/release, G4 line-reread, G5 calibrate-last) before keeping any finding.

---

## 5. Convergence discipline — this is what actually breaks the loop

1. **Calibrate to the merge bar.** Blocking means a concrete, demonstrated
   merge-bar failure—not merely a concern. Flag only real defects
   (correctness, data loss, material leak, hang, incompatibility, security) or
   genuinely required missing validation; state the failure path. Style /
   micro-nits: fix silently or skip — never loop on them. When unsure, use
   non-blocking. (Assign severity LAST, per unhappy-path-audit G5.)
2. **Keep a decision log and respect it.** Record every intentional design
   choice and every "won't fix / acceptable" item (with the why). A developer's
   explicit decision closes that item for this review: do not re-raise or relabel
   it blocking unless materially new evidence invalidates its stated assumption.
   Re-reviews and PR reviewers re-surface these constantly; a written decision
   lets you dismiss them in one line instead of re-litigating.
3. **Verify before flagging.** No finding survives without a concrete failure
   (§2) that passed the 5 gates (§4).
4. **One thorough pass beats many incremental.** The whole point: exhaust §1–§4
   now so the next reviewer finds nothing. If you're tempted to "just fix this
   one and re-run," finish reviewing the affected paths first.

---

## 6. How to run

**On your own working diff (the default — this is a *self* gate):**
- If a callable review workflow exists, use it for parallel discovery and then
  apply §3 closure + §5 discipline yourself.
- Use the §1 change map to trace §3 closure, apply §4 Q1–Q3 where relevant, and
  reach a verdict using §5.

For concurrency/lifecycle changes, build the invariant, transition table,
ownership graph, wait-for graph, and generation boundary from
the [shared concurrency and lifecycle guide](../../../.agents/skills/mo-self-review/references/concurrency-lifecycle.md).
Derive the test matrix from the affected transitions.

### Proportional Go unit-test validation and race stress

Use the [shared validation scope](../../../.agents/skills/mo-dev/references/validation-evidence.md#2-assign-risk-per-closure-not-per-pr)
to select focused and owning-package tests. When **G-RACE-STRESS** applies,
use the [shared race protocol](../../../.agents/skills/mo-dev/references/race-validation.md)
for the adaptive budget, package scope, and execution mode. Include any
failing test named in the issue, CI, or review feedback. Record platform or
build constraints that prevent required validation.

Use the [shared evidence rules](../../../.agents/skills/mo-dev/references/validation-evidence.md#4-reuse-evidence-by-semantic-validity)
to verify the result and its applicability to the final change.

On a PR, use the same methodology against the verified PR base. A callable
review workflow may accelerate discovery, but it does not replace personal
closure and severity verification.

Depth delegation: for the leak/hung/OOM analysis, drive the **unhappy-path-audit**
skill; for CGo build/test env and MO operator/format specifics, see **mo-dev**.

---

## 7. Exit gate — the diff is self-review-clean when ALL hold

```
□ the change map covers the full diff and each affected contract's applicable §1 lenses
□ every changed arc's functional closure (§3) traced to its terminal node
□ Q1–Q3 unhappy paths (§4) checked on touched resources/waits/growth
□ state ownership, wait-for dependencies, and generation transitions modeled where applicable
□ every finding either FIXED or written to the decision log (§5.2)
□ severity calibrated to the merge bar (§5.1) — zero open blockers
□ every new/modified and directly affected Go behavioral unit test passed a proven non-empty focused run
□ when G-PROBE applies, the probe matrix is derived, pruned cells are justified, every finding and cell has the proof the method requires
□ when G-RACE-STRESS applies, the required scope and adaptive budget follow the shared race protocol
□ every !race measurement-only test retains a race-tested functional counterpart when race validation applies
□ evidence covers the changed behavior and satisfies the shared validity rules
□ applicable domain guards passed (index-plugin → §8) alongside the §1–§4 checks
```

Only then push / open the PR. If a subsequent PR review still finds a real
blocker, that's a gap in §1/§3 coverage — add the missed lens/closure arc here so
the gate catches it next time (the gate improves; the loop still ends).

---

## 8. Domain guard — index-plugin changes

> Apply §1–§5 to every review. When index-plugin files are touched, add the
> algorithm-specific checks below to the affected contracts in the change map.

Apply when the diff touches index-algorithm dispatch, any
`pkg/vectorindex/<algo>/plugin/`, `pkg/fulltext/plugin`, or `pkg/indexplugin`.
Run [mo-dev index-plugin reference §9](../mo-dev/references/index-plugin.md#9-reviewing-an-index-plugin-change)
as the single source of current algorithm-specific checks. Its greps are
candidate discovery only: inspect matched production code, exclude
comments/tests, and prove registration, hooks, applicable ISCP/CDC wiring,
build-tag behavior, and public-path coverage before passing or blocking. Do not
copy the detailed guard here; duplicated rules drift.
