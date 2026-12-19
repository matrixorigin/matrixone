---
name: mo-self-review
description: Review MatrixOne kernel, Python SDK and test changes before push or as an external PR reviewer. Use for deep or follow-up reviews of design, correctness, lifecycle, performance, flaky tests and validation evidence.
---

Compatibility: designed for Codex CLI and compatible agents with a MatrixOne
git working tree. Use `unhappy-path-audit` for deep Q1-Q3 ownership, wait, and
growth analysis.

## Review contract

- **Self-review** may fix in-scope code. Close blockers and obtain required
  evidence before a push or PR update.
- **External review** is read-only by default. Reuse valid evidence and
  investigate gaps or contradictions. Submit a GitHub review only when
  authorized.

An explicit developer decision closes a subjective tradeoff when its assumptions
and rationale are recorded. Do not repeatedly relitigate it without materially
new evidence. It does not erase a demonstrated correctness/security/data/hang/
leak/compatibility failure or a mandatory user/repository gate. The PR author or
reviewer cannot self-waive such a gate; only its policy owner can explicitly
change an allowed exception, with owner/scope/rationale recorded. User/system
permission boundaries cannot be waived.

A blocker needs a reachable failure, a material design cost without a
supporting requirement, or missing mandatory validation. For a design blocker,
name the added or duplicated responsibility, its concrete cost or failure mode,
and the simpler viable ownership or mechanism. Preferences and micro-nits are
non-blocking or omitted. Assign severity only after verification.

## Design quality and delivery scope

- Trace user entry points to the current owner. Compare new state, validation,
  storage and execution paths with a direct change there. Check old assumptions
  and remove superseded branches across wiring, state, and documentation.
- Check authority during failure and recovery when two paths coexist. Count
  steady-state and failure costs, including background work, compatibility
  branches and operator burden. Tie each material cost to a concrete benefit.
- Check implementation, tests and docs independently. Count maintained
  responsibilities and distinct oracles. A line-count change helps locate work
  for review. It cannot establish improvement or bloat by itself.
- Keep generated run reports, temporary files, raw logs, profiles,
  transcripts and attestations out of commits. Retain maintained designs,
  regression fixtures and useful reproduction tools. Link durable evidence
  or CI artifacts from a concise PR description covering problem, behavior,
  validation and limits.

## Resolve target and scope

| Args | Target |
|---|---|
| *(empty)* | current branch vs verified PR base when one exists; otherwise a freshly verified remote default branch |
| git ref / `vs <ref>` / `base=<ref>` | current branch vs the explicit ref |
| all digits | that GitHub PR vs its declared base |
| `<ref> <scope...>` | explicit base with trailing focus |
| anything else | focus text with verified default base |
| `docs` / `help` | show the workflow only |

Resolve explicit user base, then PR base, then fresh remote default. Never
silently use stale local `main`. Record base ref/object, head object, merge-base,
committed range, staged/unstaged changes, and untracked files. Report freshness
limits when the remote cannot be verified. A focus narrows presentation and
deep tracing, not awareness of in-scope changes that can interact with it.

## Single-pass execution

1. Build or verify the author's [change map](../mo-dev/references/validation-evidence.md#1-build-one-change-map)
   against the complete diff. Apply the [shared domain rules](../mo-dev/references/validation-evidence.md#applicable-guides)
   directly, including for standalone review. Open only matching guides.
2. Classify the complete feature or refactor, including split PRs. Ordinary
   fixes and maintenance are exempt. A missing, failed or unapproved
   required design blocks implementation review. Cite the exact trigger,
   revision and decision.
3. Trace each affected contract from its entry point to the owner and
   consumers. Apply the lenses below at the [appropriate depth](../mo-dev/references/validation-evidence.md#2-assign-risk-per-closure-not-per-pr).
   For shared state, cancellation, callbacks, retry, pooling, restart or
   async cleanup, use [concurrency and lifecycle](references/concurrency-lifecycle.md).
4. Verify the evidence for each claim. For R2/R3 behavior changes to
   concurrency, scheduling, caching, admission, budgets or reads, or repeated
   bot findings about transitions, apply the [probe proof rule](references/executable-probes.md).
   An optional review workflow can suggest candidates on the same range.
   Verify them against source.
5. Report one ranked set of findings and a decision. On follow-up compare
   old and new base and head, local changes and affected callers. Check
   unresolved findings and missed paths. Reuse [valid evidence](../mo-dev/references/validation-evidence.md#4-reuse-evidence-by-semantic-validity).
   Rebuild an unknown scope. Record fixed, accepted and open items.

## Review lenses

Use the lenses as prompts for applicable closures. Record the risks and
exclusions that affect the verdict in the shared map.

| Lens | Question |
|---|---|
| Correctness/boundaries | Does the invariant hold for ordinary and reachable zero/empty/nil/boundary/invalid inputs? |
| Contract/consumers | Are callers, readers, receivers, interfaces, generated artifacts, and public error/result semantics aligned? |
| State/concurrency | Are transitions, linearization, shared ownership, stale generations, races, and exactly-once side effects defined? |
| Control/liveness | Can cancel/close/reject/timeout terminate independently of the work it controls? |
| Resource lifecycle | Does each resource have one effective cleanup owner on success, partial failure, cancel, panic, reset, and reuse? |
| Boundedness/scale | Are queues, retries, caches, retained state, logs/metrics, memory/disk/FDs, and work admission bounded? |
| Compatibility/security | Does the change preserve the affected upgrade or external contract and the applicable authorization, tenant and trust boundaries? |
| Performance/operations | Did hot-path work, allocations, I/O, synchronization, startup, capacity, rollout, observability, or blast radius change materially? |
| Platform/delivery | Are build tags, OS/arch, CGo/native loading, generated files, packaging, and final committed artifacts correct? |
| Test architecture | Do tests prove distinct contracts with minimum deterministic data/setup, correct UT/BVT layer, isolation, cleanup, and real selection? |

## First-principles finding proof

Do not report “might.” For each candidate:

1. State the invariant and concrete reachable input/state.
2. Follow all guards, ownership transfers, defer/cancel/timer/retry/release paths.
3. Identify the user or operational impact, avoidable design cost, or missing
   required proof.
4. Re-read the cited source after forming the hypothesis.
5. Keep it only if no existing path closes the failure; calibrate severity last.

The design-first gate is an artifact/decision proof rather than a runtime
counterexample: cite the exact trigger and missing/unresolved design requirement.

## Functional and unhappy-path closure

Trace only applicable arcs, but trace them to terminal nodes:

| Change | Minimum closure |
|---|---|
| persistence/format | follow the changed writer or reader to its consumer, including restore, upgrade or restart when the changed contract reaches it |
| operator/pipeline | prepare -> call/send -> receive -> reset/cleanup -> error/cancel |
| index/CDC | create and initialize -> sync -> query -> rebuild -> drop |
| resource/state machine | create/admit -> transfer/transitions -> fail/retry -> close/reuse generation |
| config/API/protocol | parse/default -> producer -> every consumer -> compatibility with persisted/external data (no in-cluster old-peer fallback) |
| shared test fixture | create -> scenario admission -> cleanup after `FailNow` -> reset -> next scenario -> destroy |
| BVT | clean/readiness -> public action -> positive/negative oracle -> restore/teardown -> same-instance rerun |

For touched resources, waits, or accumulating state, use `unhappy-path-audit`:

- **Q1:** every creation reaches exactly one effective destruction owner;
- **Q2:** every wait-for chain reaches guaranteed release/cancel/bound;
- **Q3:** every accumulation has a capacity/admission/recycle/terminal bound.

Apply its full-graph, can-fail/block, bound/release, line-reread, and
calibrate-last filters. Do not load or run the deep audit for a closure that has
no resource, wait, asynchronous generation, or growth dimension.

## Test and evidence gate

Apply the [test determinism checks](../mo-dev/references/testing-contract.md#test-determinism)
to affected cases alongside fixture reuse, UT/BVT coverage and teardown.
Show how the change affects the assertion and which reachable execution
rejects a valid result or accepts a regression. Report unrelated CI failures
separately.

For a named Go case, verify [the mode, result and freshness](../mo-dev/references/validation-evidence.md#go-test-execution).
For [shared state](../mo-dev/references/testing-contract.md#test-isolation),
verify that cleanup follows the last use, including parallel subtests.
Check whether isolating the case removed the trigger.
Check [static analysis scope](../mo-dev/references/validation-evidence.md#go-static-checks)
when confirming SCA. Challenge suspected overfit and lost coverage.
For performance claims, compare work and results at the real entry point.
For a vector or fulltext index change, require the
[acceptance benchmarks](../mo-dev/references/index-acceptance-bench.md):
QPS reported without recall or result agreement is not evidence.

## Convergence and decision

- Record accepted tradeoffs and every won't-fix/known gap with owner/rationale.
  Reopen only with materially new evidence that invalidates its assumptions.
- Fix harmless local nits silently in self mode or omit them in external mode.
  Do not spend reviewer cycles on style that automation can decide.
- An upstream design/range/artifact blocker may stop downstream review. For code
  findings, complete the other applicable mapped closures so one review returns
  the converged blocker set rather than serial surprises.
- Final external decision is `REQUEST_CHANGES` when any blocker remains,
  otherwise `APPROVE`/no-blocker recommendation. Perform the GitHub mutation only
  when authorized.

Use the shared delivery record for the final decision and its evidence.
In self mode, verify the final diff and generated artifacts. For PR
publication, use the GitHub delivery reference for the template and readback.
