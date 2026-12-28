# Run approved fork revisions through MatrixOne ALL CI

[MatrixOne #36339](https://github.com/matrixorigin/matrixone/pull/36339) ·
[Tracking issue #25917](https://github.com/matrixorigin/matrixone/issues/25917)

## Contract

A writer opens or updates their own PR as today. For an outside contribution,
a writer reviews the exact revision and posts one new PR conversation comment
containing only `/ok-to-test <40 lowercase hex digits>`. This authorizes CI for
that commit. It has no merge or queue effect. A verified Mergify merge of main
preserves the decision and runs CI again. Other changes need another review.

There is one test workflow, one scope decision and one required result.
The repository's existing jobs run on their configured pools. The CI team
owns admission, job selection, cancellation and publication. The matrixorigin/CI
owners retain control over runner eligibility, credentials and Coverage.
Changes to admission, company runner access and required checks are R3.

| Event on main | Decision |
| --- | --- |
| Writer submits their own fork or a trusted repository branch | Run automatically, including on subsequent writer pushes. |
| Another writer merges main into a writer's own fork using GitHub | Verify the signed clean merge and writer lineage, then run automatically. |
| Contributor opens or pushes, or a maintainer updates an outside fork or pushes other changes to a writer's fork | Wait for approval of the new head. Start no test jobs. |
| Writer authorizes the current outside revision | Start the normal workflow even if the contributor's original event never ran. |
| Mergify merges main into an admitted head | Verify the update and rerun on the new head. |
| Evidence is missing, expired, revoked or does not match | Stop before accessing company test resources. Show the reason and recovery. |

## Why keep the original entry point

On [#35917](https://github.com/matrixorigin/matrixone/pull/35917) the
[contributor run](https://github.com/matrixorigin/matrixone/actions/runs/52032389539)
stopped before preflight. [A maintainer update](https://github.com/matrixorigin/matrixone/actions/runs/52040310907)
worked. Approval must cause a new event without updating the contributor's branch.

The shared jobs consume the native PR event, including the repository, base
and head. The [Coverage entry](https://github.com/matrixorigin/CI/blob/e50494f4d9970dbaed9a0374955564e684a626f8/scripts/coverage_pr_entry.py#L105-L154)
checks the workflow, event and action. Direct dispatch or comment execution
would require a new calling convention across those jobs. Rerunning the
original job depends on it having started. A separate test pipeline would
duplicate runner selection, tests, artifact management and result publication.

Keep `.github/workflows/entrypoint.yaml` on the four submission events of
[`pull_request_target`](https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows#pull_request_target).
GitHub filters by activity type, branch and path. A job condition on
`labeled` still creates an ALL CI run and a cancellation request for every
ordinary label. Isolate `labeled` in `approved-pr-ci.yml` on main. Only
an enabled Mergify approval signal can call the local `entrypoint.yaml`
via `workflow_call`. Check the original caller again before preflight.
A label alone never grants access.
Use the installed Mergify app to deliver the event. [GitHub limits further runs
from labels applied with GITHUB_TOKEN](https://docs.github.com/en/actions/how-tos/write-workflows/choose-when-workflows-run/trigger-a-workflow).
Do not add a personal token, a new app, a service or a queue of test runs.

## One approval, one run

1. A short, trusted `issue_comment.created` job on protected main verifies
   the human writer's current permission and identity, unedited command,
   open non-draft PR, repository and fork IDs, author, refs and exact head.
   Read the current PR before recording approval. No PR checkout, inherited
   secrets or company test pool is needed. Reject stale requests and requests
   for a writer's own automatic route.
2. The existing admission controller records the request on that SHA as an
   in-progress GitHub Actions check named `External CI request`. Only an
   explicit external command creates this signal. A main-only Mergify rule
   uses [app-scoped check-pending](https://docs.mergify.com/configuration/conditions/checks/)
   for this exact check and [toggles](https://docs.mergify.com/workflow/actions/label/)
   the dedicated `ci:run-approved` label. This check is advisory and is never
   required by branch protection. Leave `safe-to-test` alone.
3. The controller reads native submission history from ALL CI and watches
   only the approval workflow for a new run. Give real wake-ups a fixed run-name
   format containing the PR number and full event head. Match the repository,
   workflow, app actor, event, PR, head and a new run ID after the request.
   Require one unambiguous first attempt. Bind that run ID to the receipt.
   Wait for creation only, never for a job to execute. Poll at most twelve
   times in two minutes inside a five-minute job. Read up to ten pages of
   100 runs per workflow and head, including ignored labels. Reject truncated,
   overlapping, changing or oversized histories. Complete the request and
   controller receipt on success, or fail with recovery instructions. The toggle
   clears when the request ends. The controller confirms the grant in its
   own job, named `Admission receipt`, so confirmation never queues for a
   second runner. Require a successful `Confirm <digest>` step matching the
   exact grant. Serialize decisions for the same PR and head through job
   completion. Before rearming, require the prior signal to clear. Reconcile
   an orphan only after its originating run has stopped.
4. The app's `pull_request_target.labeled` run validates its event label,
   installed app, PR and head. It can wait up to four minutes for the
   successful receipt naming its own run ID. Recheck the live PR, approval
   and permission after waiting. No other run can consume that request.
   Neither the title nor the label is proof. The controller can finish
   before preflight starts, so there is no circular dependency.
5. Run normal preflight and the existing jobs. Recheck admission before
   the required result. Writers retain **Re-run failed jobs**. For an
   external revision, use **Re-run all jobs** on that same run while
   approval is valid. No new comment is needed. A fresh comment can
   reauthorize an expired or failed handoff. Decline a second request
   while the first owns the head.

   [GitHub reuses prior outputs on partial retries](https://docs.github.com/en/actions/how-tos/manage-workflow-runs/re-run-workflows-and-jobs).
   A successful preflight will not rerun automatically with a failed test.
   Bind every external test job to its preflight attempt, including on
   Mergify updates. If preflight belongs to an older attempt, run no new
   tests or Coverage jobs and tell the operator to rerun all jobs.
   On a direct approval the retry must include Verify approval. Reject
   a reused check ID before accessing the previous attempt's check.
   On a native sync the retry can start at preflight. Verify every scope.

Only adding the label is an entry event. Removal does not schedule CI.
Mergify delivery is an integration dependency to prove before rollout.
If it fails in a real fork, stop rollout and revisit the trigger.

## Admission and recovery

Keep the existing proof code only where it supports the following decisions.

- For a writer's personal fork, the original submitter, PR author and fork
  owner must be the same current writer. Keep the trusted repository branch
  case. Verify the original submission for ready, reopen and bot events.
  Rerunning a workflow cannot change the source identity.
- For a second writer's update, require a synchronize event and a GitHub
  web-flow signature matching the human updater. Verify both writers' access,
  the original writer submission and the clean merge of the exact previous
  head and event main, in that order. Record the updater separately from the
  owner and check the issuing actor. A helper push needs fresh approval
  after a manual update. Stop waiting when the previous external receipt
  or the original helper submission establishes this. A signed merge by
  another writer may still be awaiting its own receipt. If GitHub skipped
  the previous controller, receipt job or confirmation step, request
  approval for the new SHA immediately. Missing job details can be
  temporary. Only a verified receipt permits inheritance.
- Bind the receipt to repository, PR, source and target, immutable head and
  base, original approver, command identity and admission run. Verify the
  successful controller run and its receipt before consumption. If job
  details lag behind run success, retry twice at three-second intervals.
  Require the same check, unchanged contents and exact successful confirmation.
  Reject mismatched digests or failed steps immediately. Accept
  only a proven fast-forward of main across issuance, ready/reopen, scope,
  retries and final publication. Preserve each event's original base and
  reject any change to the tested head, PR identity or target. When the
  live diff can no longer establish the event scope, compare the frozen
  base and head or select full CI including the SDK. Never narrow scope
  with incomplete evidence. Keep inactive and release behavior unchanged. For outside code, re-read the original command and
  writer permission and enforce the original 24-hour deadline. An edit,
  deletion, close, retarget, draft conversion or force push invalidates it.
- When the predecessor has no receipt and the source belongs to a writer,
  recover a pre-activation submission from matching GitHub runs.
  The skipped main admission workflow identifies an open or push. The
  successful legacy ALL CI run corroborates it. Require one first attempt
  of each on the same PR, repository, source branch, head and human actor.
  If the owner's legacy suite was cancelled, require a skipped admission
  and successful legacy suite on the first signed Mergify merge instead.
  Both runs must be unique first attempts by Mergify on that same source.
  A commit author, a green check alone or a ready event cannot prove submission.
  Verify current writer permission and source ownership. Trace at most eight
  signed Mergify updates including the current one. Verify the ordered parents,
  advancing main ancestry and clean tree at every hop in one bounded Git proof.
  Preserve any receipts found on intermediate merges and recheck them after
  the Git proof. Whether published before or during recovery, each receipt
  must confirm the same writer and verified merge chain. Allow up to two
  minutes total for confirmation.
  Reject changed or conflicting evidence. Link the current receipt to the
  latest confirmed hop or, if none appeared, the original submission run.
  Keep the existing wait for concurrent controllers when recovery is unavailable.
- For Mergify, require the verified app event, prior receipt, two parents in
  order, advancement of the protected base and the exact clean merge tree.
  Preserve the original route and expiry, up to eight updates. Use the bounded
  two-minute Git proof on a disposable host. Old heads can prove lineage
  only. The current `synchronize` event starts the same workflow directly,
  without another label. Conflicts, rebase or contributor changes require a
  fresh decision. Never infer approval from a bot name alone.
- [GitHub can schedule events out of order](https://docs.github.com/en/actions/reference/workflows-and-actions/workflow-syntax#concurrency).
  A newer merge can wait up to two minutes for its immediate predecessor
  on a different head. Poll only for the exact receipt. Stop on failed or
  invalid evidence. Skip the long wait for an ordinary outside push with
  no eligible predecessor. Never wait for a controller behind the same
  lock. Retain the existing signed merge, tree and successful receipt
  checks at every hop. A timeout grants nothing.
- A waiting sync without a receipt owns no tests. Accept the writer's
  fresh command for that head and let only its selected label run proceed.
  A late sync cannot replace a direct decision. Protect active admitted
  tests from duplicate requests.
- Only native ALL CI requests may supersede earlier runs. When admission
  is active, discover both workflows by ID and check the path, PR, source
  and head before cancelling obsolete work. A PR close also covers an
  approved run following a retarget. Preserve the current head, other PRs
  sharing the source branch and newer attempts. A label request cannot
  supersede another run. Failed and cancelled native runs still trigger
  Coverage worker discovery. Approved labels only use Shanghai Coverage.
  Publish only after the current head and generation are verified. A denied
  or skipped run must never produce a skipped check called `CI Required`.

## Required result

Native submissions and verified updates keep the original `CI Required`
job. GitHub prefixes called job names with the caller and can display
unevaluated names on skipped jobs. For direct approvals, give the relay
jobs fixed names. Only the publisher's two phases have `checks: write`.
They run on GitHub-hosted runners and check out only the trusted helpers.

After verifying the receipt, create an in-progress `CI Required` check
for the approved SHA, run and attempt. Start the shared tests only with
that attempt's check ID. The same gate decides the required result on
both paths. Only a successful gate and verification step return the
attempt. A failed size label or shared build can leave the overall call
red even when all required jobs pass, including BVT rebuilt from source.
The publisher rejects cancelled or skipped calls and requires the exact
verified attempt and current authorization. It checks the original app,
ID, name, SHA, run and attempt before updating the check. A failed
required job or revoked grant fails the owned check. On ordinary workflow
cancellation the publisher closes its check as cancelled, even if the
gate passed before cancellation. A forced stop or a lost API response
can still leave a pending check. Rerun all jobs while approval remains
valid, or authorize the current head again.
Never mark a pending check successful manually.

## Execution and the Coverage companion

Put the decision before the existing template check, repository data access
with internal credentials and test selection. Let `entrypoint.yaml` retain
the existing PR content helper, file classifier, shared build, UT, ARM64 SCA,
two BVT groups, SDK, upgrade and utility jobs, Coverage and `verifyResults`.
Keep existing permissions, runner selectors, time limits, artifacts and
writer retry semantics. Approval permits these CI jobs only. Do not grant repository
write access, organization membership or new secrets to PR code. Review
actual runner and credential restrictions with the pool owners before rollout.

The [Coverage workflow](https://github.com/matrixorigin/CI/pull/543) accepts
an optional admission from the protected main preflight. It checks the caller,
PR, source, action and event head against the live PR. A `labeled` event
requires the protected `approved-pr-ci.yml` caller on main, a verified
external approval and the expected Mergify sender. Native submissions must
come from `entrypoint.yaml`. Check these identities again at Shanghai
eligibility. The approval workflow cannot dispatch standby workers.

Approved external revisions and nonmember writers use the existing Shanghai
pool without a standing `safe-to-test` label. The Shanghai job verifies the
caller and approved head again. Member cache eligibility, fixture checks,
CS/IDC selection, coverage thresholds and publication stay unchanged.
Release callers and calls without an admission keep their existing behavior.

Pin the entrypoint, standby workers and Coverage identity contract to the
same reviewed matrixorigin/CI commit. The shared workflow owns test execution
and verification on both paths.

## Acceptance and rollout

1. Diff the actual job plan against main for docs, SDK, UT, BVT and full
   PRs. Compare runner selectors, job names, checkout SHAs, complementary
   groups, coverage artifacts, retries and required outcomes. Test a writer
   and an approved external PR with the same change. Include a nonmember
   writer. Differences are limited to existing pool eligibility and the external retry guard.
2. Replay the two #35917 actors, a missing original run, a writer fork,
   unapproved pushes and overlapping verified merges in both arrival orders.
   Race a valid command with a waiting sync. Advance main during delivery,
   ready/reopen, classification and full retries. Reject a base rewrite. Exercise stale
   comments, missing evidence, ordinary labels, duplicate signals, lost
   permission, delayed events, queueing, cancellation and job failures.
   Require zero test jobs for denied heads, no double scheduling and no
   missing, stale or partial success. Run the companion's positive and
   negative tests and the cross-repository contract at its exact pin.
3. Before enabling, use a protected staging environment to verify real
   cross-account delivery, Mergify installation, label lifecycle, trigger
   timing, receipt step names and required check association. Confirm that
   branch protection sees the current attempt's pending check during a
   full retry and rejects a failed or cancelled suite. Separately prove the production
   caller contract and configured company pools with an approved controlled
   trial. Never relax the production caller allowlist to run a pilot.
4. Leave `FORK_CI_REPOSITORY` unset by default. Match only this repository's
   numeric ID on main. Inactive and release paths retain their current
   behavior. No protection, credential, runner or rollout changes accompany
   this proposal. Before switching modes, stop new requests, drain or cancel
   active jobs and reconcile pending checks. Roll back the selector and
   relay rule as a unit. Do not reuse a previous deployment's receipts.
