# Incremental SCA contract

Owner: [CI/test cleanup #29249](https://github.com/matrixorigin/matrixone/issues/29249).
Implementation: `Makefile`'s `static-check-analysis` target and
`static-analysis.cjs`; coarse job scheduling stays in `change-scope.cjs`.

## Selection and failure behavior

PR CI compares immutable event base/head trees, after checking the checkout and
working tree. A shallow checkout may fetch the exact base object once, bounded
by 30 seconds. Missing history, fetch failure, unsupported events, dirty source,
or uncertain paths retain full analysis. Renames are additions plus deletions.
Go-reported source files must also be tracked regular files: Git ignores do not
prevent Go from compiling a file. Generated source and source symlinks retain full
analysis. No mutable branch tip, persisted plan, or changed-line filter is used.

Go supplies the complete production/test package graph under the same CGo and
read-only module environment used by the analyzers. A production Go edit selects
its whole owning package and transitive reverse importers, including test-only
importers. A test-only edit selects the whole owning package, whose tests both
analyzers already include. Removing a whole package or reaching half the graph
selects `./...`. Native, dependency, build, generator, fixture, and analyzer
configuration changes also retain the full scan.

The selector also checks production imports from the storage reader, catalog
cache and row shuffle operator. Reaching `pkg/sql/plan` from any of them fails
SCA and prints the import chain.

Edits to the race runner and its shell helpers select their Go test package,
`./optools`. Changes to top-level `optools/*_test.go` also select that package.
Adding, deleting or changing the file type of a runner script retains full
analysis. These rules affect analyzer arguments only.

Both pinned analyzers receive the identical selection. Graph verification or an
analyzer failure fails the target. An empty inventory/selection cannot pass.
`err-check` still runs over the complete source tree. Platform flags, concurrency
settings, and coverage instrumentation are unchanged by package selection.

`molint check` loads the selected packages and their dependencies through Go's
package graph. It checks authored imports and their module owners against that
fresh graph, then runs typed checks through Go vet. A module or analyzer change
retains the full scan. The configured golangci analyzers use package/import
analysis; Go and golangci continue to resolve dependency facts. Changes to
analyzer versions or rules require reviewing this package-local contract.

## Full checks and rollout

- `make static-check` remains the complete local/release gate.
- `make static-check-analysis` remains full outside GitHub Actions. CI without
  Node on PATH also runs complete graph validation and both analyzers, with an
  explicit fallback reason. This supports older CI during rollout.
- The SCA job can expose its existing runner-provided Node 24 runtime on PATH
  without downloading another SDK, enabling incremental analysis. Once Node is
  available, selector errors remain fatal.
- Selection and conservative fallback reasons are printed on stderr; stdout
  from the selector contains only package arguments.
- `SCA_FULL=1 make static-check-analysis` forces complete PR analysis.
- `make static-check-changed` is a local fast path, not a gate. It applies the
  same selection to the working tree (committed, staged, unstaged and untracked
  changes) against its merge base with `STATIC_CHECK_BASE` (default
  `upstream/main` if present, else `origin/main`). Ignored Go inputs, a missing
  base, or broad changes fall back to the full graph.
- `make static-check-golangci` still populates the complete trusted analysis cache.
- License exemptions require the frozen checkout and PR head/base to match
  before and after file pagination, plus the validated configuration/tool recipe.
  Unavailable or changed inputs retain complete checks. The final required-check
  gate remains unchanged.

The first optimization keeps complete complementary BVT groups. General SQL
selection is deliberately deferred: existing logging verifiers consume other
cases' statements, and a directory alone is not a dependency/isolation proof.
The fulltext freshness case instead uses the existing periodic-sweep timing
control, checks successful fan-out, and restores the default before proceeding.
Its warm-cache, durable CDC, and exact-result oracles remain intact; no explicit
cache eviction substitutes for freshness.

## Validation boundaries

`node --test .github/ci/*.test.cjs` includes a real Go module/import graph and
executes the actual Make recipes with recording analyzers to prove argument and
failure propagation. Pinned real analyzers, full-scan fallback, and narrow package
closures must also be exercised before delivery. The freshness case requires
normal mo-tester comparison on a test-owned multi-CN cluster, a same-instance
rerun, and teardown checks. Report local and CI timings separately, including
cache state and planning overhead; selected-package counts alone are not a
wall-time measurement.

## Fork CI on main

When revision approval is enabled, opening or pushing your own writer branch
starts MatrixOne ALL CI automatically. For an outside contribution, review
the exact head and post one new PR comment containing only
`/ok-to-test <full lowercase commit SHA>`. Copy the 40-character SHA from
the commit page. This permits CI only. The contributor can keep using the
same branch.

- Direct submissions and approval checks use the configured control runner,
  falling back to `ubuntu-latest` if no label is set. A writer's own tests
  can start without waiting for the receipt. For Mergify syncs and updates
  to someone else's fork, preflight and admission both use GitHub-hosted
  runners. Admission needs a bounded filesystem for the merge proof.
  Reopening a PR or marking it ready for review also uses a GitHub-hosted
  preflight because the same commit may still be waiting for that proof.
  Runner selection grants no permission to test PR code.
- A writer who submitted a PR before activation need not push again
  when GitHub can still confirm the original submission and successful CI.
  The next Mergify update verifies the entire chain of up to eight clean
  merges. If the evidence is missing, push a fresh commit as the writer.
- A second writer can use GitHub's **Update branch** to merge main into
  a writer's own fork. A verified clean merge of an admitted writer revision
  runs automatically. After updating a helper's push or an outside fork,
  review and authorize the new SHA even if the previous SHA was never approved.
- For other pushes by someone else to a writer's personal fork, review the new
  commit and use the same approval command. GitHub must confirm the push
  came from someone other than the owner. If that record is unavailable,
  the owner can push a new commit to resume automatic CI. If Mergify
  merges main after approval expires or reaches the update limit, a
  verified merge can still establish who submitted the change. Review
  the new head and approve that SHA. The source record alone runs no tests.
- `External CI request` asks Mergify to deliver a label event. The
  `ci:run-approved` label carries no authorization. Do not add it by hand.
- `External CI admission` records the verified revision. For the first
  approved run, follow `Approved PR CI`. Subsequent verified updates run
  under `MatrixOne ALL CI`. Both use the same tests and `CI Required`.
  Ordinary labels on main can leave a skipped approval run. They never
  start ALL CI, cancel another revision or reserve a cleanup runner.
- A verified clean Mergify merge of main reruns the same jobs. External
  approval lasts 24 hours from the original comment and covers up to eight
  such updates. A contributor push, rebase, manual merge or change to the
  original approval requires a new review and comment.
- If two updates overlap, the newer one can wait up to two minutes for
  the previous receipt. Only the current head can start tests. A sync
  waiting for approval does not prevent a writer from approving that head.
  If Mergify syncs while an approval is being recorded, CI waits for the
  receipt for that PR and commit. An ordinary outside push with no approval
  request or receipt skips the wait.
- If preflight reports that admission is still queued or running after
  a sync, follow the linked run. No tests start and `CI Required` stays
  outstanding. After the receipt succeeds, choose **Re-run all jobs** on
  the original **MatrixOne ALL CI** run for the current head. A new push
  or approval is unnecessary. If admission failed, inspect that run first.
- On main, separate submissions by PR and commit. Before cancelling
  obsolete tests, check the live head even if the new run already finished.
  Keep the selected run for the same commit and leave other PRs alone.
  Closing a PR releases its identified main runs even after a target
  branch change. Ambiguous runs on a shared branch are left alone.
- On a failed handoff, check the admission summary and Mergify delivery.
  Wait for the request label to clear and any admitted tests to finish
  before posting a fresh approval.
- For a writer's PR, use **Re-run failed jobs** as usual. For an approved
  outside revision, select **Re-run all jobs** on the original run. This
  rechecks the same approval before testing. No new comment is needed
  while it is valid. A verified fast-forward of main keeps the original
  event range. An incomplete diff runs full CI including the SDK.
  Rerunning admission cannot issue a new receipt.

Mergify plans to retire its [label](https://docs.mergify.com/workflow/actions/label/)
and [update](https://docs.mergify.com/workflow/actions/update/) actions on
31 December 2027. Before activation, CI owners should verify availability
in the target repository and plan the migration of both triggers. Keep
admission disabled if label delivery cannot be verified.

See the [admission and rollout contract](../../docs/design/external-pr-ci.md)
for activation requirements and recovery.
