// Copyright 2026 Matrix Origin
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software distributed
// under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR
// CONDITIONS OF ANY KIND, either express or implied. See the License for the
// specific language governing permissions and limitations under the License.
'use strict';

const { mainEvent, approvalWorkflow } = require('./pr-run.cjs');
const active = new Set(['queued', 'in_progress', 'pending', 'waiting', 'requested']);
const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
const identityRetryDelayMs = 5_000;
const cleanupRetryBudgetMs = 2 * identityRetryDelayMs;

function globalThrottle(error) {
  const headers = error?.response?.headers ?? {};
  return error?.status === 429 || headers['x-ratelimit-remaining'] === '0' ||
    (error?.status === 403 && (headers['retry-after'] !== undefined ||
      /^api rate limit exceeded|secondary rate limit/i.test(error.message ?? '')));
}

function retryAfterMs(error) {
  const value = error?.response?.headers?.['retry-after'];
  if (value === undefined) return undefined;
  const hint = String(value).trim();
  if (/^\d+$/.test(hint)) return Number(hint) * 1000;
  const retryAt = /GMT$/i.test(hint) ? Date.parse(hint) : NaN;
  return Number.isFinite(retryAt) ? Math.max(0, retryAt - Date.now()) : Infinity;
}

function readRecovery(wait) {
  let remaining = cleanupRetryBudgetMs;
  async function pause(delay) {
    if (!Number.isFinite(delay) || delay > remaining) return false;
    remaining -= delay;
    await wait(delay);
    return true;
  }
  async function cooldown(error, backoff = 0) {
    const headers = error.response?.headers ?? {};
    let delay = retryAfterMs(error);
    if (headers['x-ratelimit-remaining'] === '0') {
      const reset = headers['x-ratelimit-reset'];
      if (!/^\d+$/.test(String(reset))) throw error;
      delay = Math.max(delay ?? 0, Number(reset) * 1000 - Date.now());
    } else if (delay === undefined) {
      delay = 60_000;
    }
    backoff = Math.max(identityRetryDelayMs, delay, backoff * 2);
    if (!await pause(backoff)) throw error;
    return backoff;
  }
  return {
    get remaining() { return remaining; },
    pause,
    cooldown,
    async read(operation) {
      let backoff = 0;
      for (;;) {
        try { return await operation(); } catch (error) {
          if (!globalThrottle(error)) throw error;
          backoff = await cooldown(error, backoff);
        }
      }
    },
  };
}

// First match the source repository and branch across forks. A newer retry
// of an old run ID is protected by its start time and attempt number.
function isSuperseded(candidate, successor, approvalId) {
  return active.has(candidate.status) && candidate.event === 'pull_request_target' &&
    ownsWorkflow(candidate, successor.workflow_id, approvalId) &&
    Number.isSafeInteger(candidate.id) && candidate.id < successor.id &&
    !!successor.head_repository?.id &&
    candidate.head_repository?.id === successor.head_repository.id &&
    !!successor.head_branch && candidate.head_branch === successor.head_branch &&
    Date.parse(candidate.run_started_at) <= Date.parse(successor.created_at);
}

function ownsWorkflow(run, nativeId, approvalId) {
  return mainEvent(run)?.action === 'labeled'
    ? Number.isSafeInteger(approvalId) && run.workflow_id === approvalId
    : run.workflow_id === nativeId;
}

async function approvalWorkflowId(github, repo, recovery) {
  const { data } = await recovery.read(() => github.rest.actions.getWorkflow({
    ...repo, workflow_id: approvalWorkflow,
  }));
  if (!Number.isSafeInteger(data.id) || data.id < 1) throw Error('Missing approval workflow ID');
  return data.id;
}

function legacyRun(run) {
  return !run.display_title?.startsWith('CI label ') && !run.display_title?.startsWith('PR #');
}

async function releaseSupersededRuns({ github, context, core, runId, wait = sleep }) {
  if (!/^[1-9][0-9]*$/.test(String(runId)) || !Number.isSafeInteger(Number(runId))) {
    throw new Error('Invalid successor run ID');
  }
  const recovery = readRecovery(wait);
  const repo = context.repo;
  const get = async id => (await github.rest.actions.getWorkflowRun({ ...repo, run_id: id })).data;
  const successor = await recovery.read(() => get(Number(runId)));
  const workflow = (await recovery.read(() => github.rest.actions.getWorkflow({ ...repo, workflow_id: 'entrypoint.yaml' }))).data;
  if (successor.workflow_id !== workflow.id || successor.event !== 'pull_request_target' ||
      !successor.head_repository?.id || !successor.head_branch) {
    throw new Error('Successor must be a MatrixOne ALL CI pull_request_target run');
  }
  // A label is only a wake-up. A release or inactive workflow must not
  // retire a run belonging to the separately managed main PR.
  if (successor.display_title?.startsWith('CI label ')) return;
  const event = mainEvent(successor);
  if (!event && (successor.display_title?.startsWith('PR #') || !active.has(successor.status))) return;
  const approvalId = event && await approvalWorkflowId(github, repo, recovery);
  const matches = run => {
    if (!isSuperseded(run, successor, approvalId)) return false;
    if (!event) return legacyRun(run);
    return mainEvent(run)?.number === event.number && run.repository?.id === successor.repository?.id &&
      run.head_sha !== successor.head_sha;
  };
  const candidates = await findActiveRuns(github, repo, workflow.id, successor.head_branch, matches, recovery, approvalId);
  const stillCurrent = async () => {
    const current = await get(successor.id);
    if (current.run_attempt !== successor.run_attempt) return false;
    if (!event) return active.has(current.status);
    // An unapproved push can finish before this controller starts. Its
    // live head still supersedes stale work, including during the grace period.
    if (current.head_sha !== successor.head_sha || current.workflow_id !== workflow.id ||
        current.head_repository?.id !== successor.head_repository.id ||
        current.head_branch !== successor.head_branch) return false;
    const { data: pr } = await github.rest.pulls.get({ ...repo, pull_number: event.number });
    return pr.state === 'open' && pr.number === event.number && pr.base.ref === 'main' &&
      pr.base.repo.id === successor.repository?.id && pr.head.repo?.id === successor.head_repository.id &&
      pr.head.ref === successor.head_branch && pr.head.sha === successor.head_sha;
  };
  await cancelMatchingRuns({ github, repo, core, get, candidates, matches, stillCurrent, wait, recovery });
}

async function listActiveRuns(github, recovery, params) {
  for (;;) {
    const { data } = await recovery.read(() => github.rest.actions.listWorkflowRuns(params));
    if (data.total_count > params.per_page) throw new Error('Too many active runs; inspect cancellation manually');
    if (data.total_count === data.workflow_runs.length) return data.workflow_runs;
    // Discard partial results and share the cleanup retry budget across all statuses.
    if (!await recovery.pause(identityRetryDelayMs)) throw new Error('Incomplete active run history');
  }
}

// Both policies use the same bounded discovery, teardown grace and escalation.
async function findActiveRuns(github, repo, nativeId, branch, matches, recovery, approvalId) {
  const candidates = new Map();
  // Bound discovery to active runs of this workflow and branch. Reject an
  // unexpectedly incomplete response rather than silently claiming recovery.
  for (const workflowId of approvalId ? [nativeId, approvalId] : [nativeId]) {
    for (const status of active) {
      const runs = await listActiveRuns(github, recovery, {
        ...repo, workflow_id: workflowId, branch, event: 'pull_request_target', status, per_page: 100,
      });
      for (const run of runs) {
        if (run.workflow_id === workflowId && matches(run)) candidates.set(run.id, run);
      }
    }
  }
  return candidates;
}

async function releaseClosedPullRequestRuns({ github, context, core, wait = sleep, includeApprovals = false }) {
  const closed = context.payload.pull_request;
  if (context.payload.action !== 'closed' || !closed?.number || !closed.closed_at) {
    throw new Error('Expected a closed pull request event');
  }
  const recovery = readRecovery(wait);
  const repo = context.repo;
  const closedAt = Date.parse(closed.closed_at);
  let exclusiveBranch = false;
  const stillCurrent = async () => {
    const { data: pr } = await github.rest.pulls.get({ ...repo, pull_number: closed.number });
    if (pr.number !== closed.number || pr.state !== 'closed' || pr.closed_at !== closed.closed_at ||
        pr.base?.repo?.id !== closed.base?.repo?.id || pr.base?.ref !== closed.base?.ref ||
        !closed.head.repo?.id || pr.head.repo?.id !== closed.head.repo.id ||
        pr.head.ref !== closed.head.ref) return false;
    // Only legacy runs rely on branch ownership. Identified main runs
    // belong to one PR even if its source also targets a release branch.
    const { data: open } = await github.rest.pulls.list({
      ...repo, state: 'open', head: `${closed.head.repo.owner.login}:${closed.head.ref}`, per_page: 1,
    });
    exclusiveBranch = open.length === 0;
    return true;
  };
  if (!await recovery.read(stillCurrent)) return;
  const workflow = (await recovery.read(() => github.rest.actions.getWorkflow({ ...repo, workflow_id: 'entrypoint.yaml' }))).data;
  const approvalId = includeApprovals && await approvalWorkflowId(github, repo, recovery);
  const belongsToPR = run => {
    if (legacyRun(run)) return exclusiveBranch;
    // The PR may have changed its target since this main run started.
    return !!closed.base?.repo?.id && run.repository?.id === closed.base.repo.id &&
      mainEvent(run)?.number === closed.number;
  };
  const matches = run => active.has(run.status) && run.event === 'pull_request_target' &&
    ownsWorkflow(run, workflow.id, approvalId) && run.head_repository?.id === closed.head.repo.id &&
    run.head_branch === closed.head.ref && Date.parse(run.created_at) <= closedAt &&
    Date.parse(run.run_started_at) <= closedAt && belongsToPR(run);
  const candidates = await findActiveRuns(github, repo, workflow.id, closed.head.ref, matches, recovery, approvalId);
  const get = async id => (await github.rest.actions.getWorkflowRun({ ...repo, run_id: id })).data;
  await cancelMatchingRuns({ github, repo, core, get, candidates, matches, stillCurrent, wait, recovery });
}

class CoverageMetadataPending extends Error {
  constructor(message, retryDelayMs = 0) {
    super(message);
    this.retryDelayMs = retryDelayMs;
  }
}

function workerMetadataError(error, resource) {
  const delay = retryAfterMs(error);
  const retryable = error.status === 404 || (delay !== undefined &&
    (error.status === 408 || (error.status >= 500 && error.status < 600)));
  if (!globalThrottle(error) && retryable && (delay === undefined || delay <= cleanupRetryBudgetMs)) {
    const detail = delay === undefined ? '' : ' with Retry-After';
    return new CoverageMetadataPending(`${resource} returned HTTP ${error.status}${detail}`, delay);
  }
  return error;
}

class CleanupAuthorityError extends Error {
  constructor(cause) {
    super('Cannot verify cleanup authority', { cause });
  }
}

// workflow_dispatch children do not inherit entrypoint's concurrency group.
// A separate default-branch controller is needed because the parent collector
// is itself cancelled when its parent terminates. Bind cleanup to the exact
// completed parent attempt and the child workflow identity; never cancel by
// PR branch name or a title substring alone.
async function releaseCompletedCoverageWorkers({ github, context, core, wait = sleep }) {
  const event = context.payload.workflow_run;
  if (context.eventName !== 'workflow_run' || context.payload.action !== 'completed' ||
      !Number.isSafeInteger(event?.id) || !Number.isSafeInteger(event?.run_attempt) ||
      event.run_attempt < 1) throw new Error('Expected a completed workflow run attempt');
  // A successful selector observed its worker finish. Failed and cancelled
  // attempts still need discovery because they can lose a dispatch response.
  if (event.status === 'completed' && event.conclusion === 'success') return;
  const recovery = readRecovery(wait);
  const repo = context.repo;
  const entry = (await recovery.read(() => github.rest.actions.getWorkflow({ ...repo, workflow_id: 'entrypoint.yaml' }))).data;
  const parent = (await recovery.read(() => github.rest.actions.getWorkflowRunAttempt({
    ...repo, run_id: event.id, attempt_number: event.run_attempt,
  }))).data;
  if (parent.id !== event.id || parent.run_attempt !== event.run_attempt ||
      parent.workflow_id !== entry.id || parent.event !== 'pull_request_target' ||
      parent.path !== '.github/workflows/entrypoint.yaml' ||
      parent.repository?.full_name !== 'matrixorigin/matrixone' ||
      !/^[a-f0-9]{40}$/.test(parent.head_sha || '') ||
      parent.status !== 'completed' || !parent.conclusion ||
      event.head_sha !== parent.head_sha) {
    throw new Error('Completed parent attempt identity mismatch');
  }
  const worker = (await recovery.read(() => github.rest.actions.getWorkflow({
    ...repo, workflow_id: 'coverage-standby-worker.yaml',
  }))).data;
  const title = new RegExp(`^Coverage standby / ${parent.id}/${parent.run_attempt}/[01]/` +
    `${parent.head_sha}/(?:cs|idc)/[a-f0-9]{64}$`);
  const isShortTitle = run => /^GROUP[01]$/.test(run.display_title || '');
  const hasWorkerIdentity = run => active.has(run.status) && run.event === 'workflow_dispatch' &&
    run.workflow_id === worker.id && run.path === '.github/workflows/coverage-standby-worker.yaml' &&
    run.repository?.full_name === 'matrixorigin/matrixone' &&
    run.head_branch === 'main' && run.run_attempt === 1;
  const matches = run => hasWorkerIdentity(run) && (
    title.test(run.display_title || '') || (isShortTitle(run) && title.test(run.canonicalTitle || '')));
  const candidates = new Map();
  // A 204 dispatch response can become visible shortly after the parent ends.
  // Rescan briefly so a late-indexed, still-queued child is not left behind.
  const first = Math.floor(Date.parse(parent.run_started_at || parent.created_at) / 1000);
  const last = Math.floor(Date.parse(parent.updated_at) / 1000) + 60;
  if (!Number.isSafeInteger(first) || !Number.isSafeInteger(last) || last < first) {
    throw new Error('Invalid completed parent time window');
  }
  const stamp = sec => new Date(sec * 1000).toISOString().replace('.000Z', 'Z');
  async function scan(lo, hi) {
    for (let page = 1; ; page++) {
      const { data } = await recovery.read(() => github.rest.actions.listWorkflowRuns({
        ...repo, workflow_id: worker.id, branch: 'main', event: 'workflow_dispatch',
        created: `${stamp(lo)}..${stamp(hi)}`, per_page: 100, page,
      }));
      // GitHub caps filtered searches at 1000 results, even with pagination.
      if (data.total_count > 1000) {
        if (lo === hi) throw new Error('Coverage worker search saturated within one second');
        const mid = Math.floor((lo + hi) / 2);
        await scan(lo, mid);
        await scan(mid + 1, hi);
        return;
      }
      // Short titles are just discovery hints. Check the same full identity
      // from the live worker's skipped job before any cancellation.
      for (const run of data.workflow_runs) {
        if (hasWorkerIdentity(run) && (title.test(run.display_title || '') || isShortTitle(run))) {
          candidates.set(run.id, run);
        }
      }
      if (data.workflow_runs.length < 100 || page * 100 >= data.total_count) return;
    }
  }
  async function scanReservations() {
    for (let round = 0; round < 3; round++) {
      await scan(first, last);
      if (round < 2) await wait(5_000);
    }
  }
  async function scanGrants() {
    // The parent publishes coverage-admit-<child ID> before that child runs UT.
    // A receipt is a lookup hint, not cancellation authority. Do not download
    // grant.json. Artifacts can span attempts; matches() checks the live run.
    for (let page = 1; ; page++) {
      const { data } = await recovery.read(() => github.rest.actions.listWorkflowRunArtifacts({
        ...repo, run_id: parent.id, per_page: 100, page,
      }));
      for (const { name } of data.artifacts) {
        const match = /^coverage-admit-([1-9][0-9]*)$/.exec(name);
        if (!match) continue;
        const id = Number(match[1]);
        if (Number.isSafeInteger(id) && name === `coverage-admit-${id}` && !candidates.has(id)) {
          candidates.set(id, { id, run_attempt: 1 });
        }
      }
      if (data.artifacts.length < 100) return;
    }
  }
  // Query receipts last, after the late-index grace period. If one discovery
  // API fails, clean up verified candidates from the other, then surface it.
  const failures = new Map();
  for (const discover of [scanReservations, scanGrants]) {
    try { await discover(); } catch (err) {
      if (globalThrottle(err)) throw err;
      failures.set(discover.name, err);
    }
  }
  const get = async id => {
    let run;
    try {
      const { data } = await github.rest.actions.getWorkflowRun({ ...repo, run_id: id });
      if (data.id !== id) throw new Error('Coverage worker lookup ID mismatch');
      run = { ...data, canonicalTitle: null };
    } catch (err) {
      if (err.status === 404 && !globalThrottle(err) && err.response?.headers?.['retry-after'] === undefined) {
        return { id, status: 'missing' };
      }
      throw workerMetadataError(err, 'Coverage worker run lookup');
    }
    if (!hasWorkerIdentity(run) || !isShortTitle(run)) return run;
    const { data } = await github.rest.actions.listJobsForWorkflowRunAttempt({
      ...repo, run_id: id, attempt_number: 1, per_page: 100,
    }).catch(err => {
      // A run can be visible before its jobs, or metadata can be temporarily unavailable.
      throw workerMetadataError(err, 'Coverage worker attempt jobs');
    });
    if (!Array.isArray(data.jobs) || !Number.isSafeInteger(data.total_count) ||
        data.total_count < 0 || data.total_count > 100 || data.jobs.length > 100) {
      throw new Error('Invalid or oversized coverage worker identity response');
    }
    if (data.jobs.length !== data.total_count) {
      throw new CoverageMetadataPending(`Incomplete coverage worker identity (${data.jobs.length}/${data.total_count})`);
    }
    const suffix = ' / Run identity';
    const markers = data.jobs.filter(job => job.name.endsWith(suffix));
    if (!markers.length) throw new CoverageMetadataPending('Coverage worker identity is not visible');
    if (markers.length !== 1) throw new Error('Ambiguous coverage worker identity');
    const [marker] = markers;
    if (marker.run_id !== id || marker.run_attempt !== 1) throw new Error('Coverage worker identity run/attempt mismatch');
    if (marker.status !== 'completed') throw new CoverageMetadataPending('Coverage worker identity has not completed');
    if (marker.conclusion !== 'skipped') throw new Error('Coverage worker identity job was not skipped');
    const canonicalTitle = marker.name.slice(0, -suffix.length);
    const identity = /^Coverage standby \/ [1-9]\d*\/[1-9]\d*\/([01])\/[a-f0-9]{40}\/(?:cs|idc)\/[a-f0-9]{64}$/.exec(canonicalTitle);
    if (!identity || run.display_title !== `GROUP${identity[1]}`) throw new Error('Invalid coverage worker identity title');
    return { ...run, canonicalTitle };
  };
  const stillCurrent = async () => {
    const { data: current } = await github.rest.actions.getWorkflowRunAttempt({
      ...repo, run_id: parent.id, attempt_number: parent.run_attempt,
    });
    return current.id === parent.id && current.run_attempt === parent.run_attempt &&
      current.status === 'completed' && current.head_sha === parent.head_sha;
  };
  await cancelMatchingRuns({ github, repo, core, get, candidates, matches, stillCurrent, wait, recovery,
    onRunError(id, err) {
      if (!failures.has(id)) failures.set(id, err);
    } });
  if (failures.size) {
    throw new Error('Incomplete coverage cleanup: ' +
      [...failures].map(([source, err]) => `${source}: ${err.message}`).join('; '));
  }
}

async function cancelMatchingRuns({ github, repo, core, get, candidates, matches, stillCurrent, wait, recovery, onRunError }) {
  const pending = new Map();
  const readOwned = id => recovery.read(async () => {
    let current;
    try {
      current = await stillCurrent();
    } catch (error) {
      // Shared throttling is retried by readRecovery; other authority errors
      // must not be isolated as failures of an individual worker.
      if (globalThrottle(error)) throw error;
      throw new CleanupAuthorityError(error);
    }
    if (!current) return null;
    return get(id);
  });
  // Coverage receipts can span attempts. Isolate only per-run operations;
  // errors checking the shared parent must still stop the entire cleanup.
  const forRun = async (id, operation) => {
    try { await operation(); } catch (err) {
      if (err instanceof CleanupAuthorityError) throw err.cause;
      if (globalThrottle(err)) throw err;
      if (!onRunError) throw err;
      const delay = retryAfterMs(err);
      if (delay !== undefined) {
        // This error cannot be retried here. Do not re-read this worker before
        // its hint expires; unrelated workers can still be cleaned up.
        pending.delete(id);
        onRunError(id, delay > cleanupRetryBudgetMs ?
          new Error('GitHub requested Retry-After beyond the cleanup retry window') : err);
        return;
      }
      onRunError(id, err);
    }
  };
  const requestCancel = async (run, force) => {
    try {
      if (force) {
        await github.request('POST /repos/{owner}/{repo}/actions/runs/{run_id}/force-cancel', { ...repo, run_id: run.id });
      } else {
        await github.rest.actions.cancelWorkflowRun({ ...repo, run_id: run.id });
      }
    } catch (error) {
      // Completion can race either cancellation request. Do not hide real API
      // failures or retry against an attempt that has since been rerun.
      if (error.status !== 409) throw error;
      if (globalThrottle(error)) await recovery.cooldown(error);
      let current;
      try {
        current = await readOwned(run.id);
      } catch (err) {
        // A 409 may mean that cancellation was already requested. Keep the
        // verified candidate in the grace loop without repeating the request;
        // escalation still requires a fresh, complete identity.
        if (force || !(err instanceof CoverageMetadataPending)) throw err;
        core.info(`Run ${run.id} metadata is temporarily unavailable after cancellation conflict; waiting before escalation`);
        return;
      }
      if (!current || current.status === 'completed') return;
      if (force) throw error;
      // Normal cancellation may already have been requested by concurrency.
      // Revalidate before allowing the ordinary grace/escalation path; a 409
      // alone is never evidence that the run has finished or is safe to kill.
      if (!matches(current) || current.run_attempt !== run.run_attempt) return;
      core.info(`Run ${run.id} is still active after cancellation conflict; waiting before escalation`);
    }
    core.info(`${force ? 'Force cancellation' : 'Cancellation'} requested for run ${run.id}, attempt ${run.run_attempt}`);
  };
  // Worker metadata can be temporarily unavailable or not yet indexed.
  // Retry only unresolved lookups, with one shared wait per round. Never
  // retry a cancellation request or infer identity from a short title.
  let lookups = candidates.values();
  for (let round = 0; ; round++) {
    const deferred = [];
    for (const candidate of lookups) {
      let parentActive = true;
      await forRun(candidate.id, async () => {
        let run;
        try { run = await readOwned(candidate.id); } catch (err) {
          if (!(err instanceof CoverageMetadataPending) || round >= 2) throw err;
          const delay = Math.max(identityRetryDelayMs, err.retryDelayMs);
          if (delay > recovery.remaining) throw new Error(`${err.message}; retry budget exhausted`);
          deferred.push({ candidate, delay, remaining: recovery.remaining });
          return;
        }
        if (!run) { parentActive = false; return; }
        if (!matches(run) || run.run_attempt !== candidate.run_attempt) return;
        await requestCancel(run, false);
        pending.set(run.id, run);
      });
      if (!parentActive) return;
    }
    if (!deferred.length) break;
    const eligible = [];
    for (const item of deferred) {
      // Time spent recovering a later global throttle also satisfies this hint.
      item.delay = Math.max(0, item.delay - (item.remaining - recovery.remaining));
      if (item.delay <= recovery.remaining) {
        eligible.push(item);
      } else {
        if (!onRunError) throw new Error('Coverage worker identity retry budget exhausted');
        onRunError(item.candidate.id, new Error('Coverage worker identity retry budget exhausted'));
      }
    }
    if (!eligible.length) break;
    const retryDelay = eligible.reduce((longest, item) => Math.max(longest, item.delay), 0);
    await recovery.pause(retryDelay);
    lookups = eligible.map(item => item.candidate);
  }
  // Give ordinary cancellation two minutes for process teardown and bounded
  // diagnostics. Poll all candidates together, so cost is not N grace periods.
  const lastCooldowns = new Map();
  for (let round = 0; pending.size && round < 12; round++) {
    await wait(10_000);
    if (!await recovery.read(stillCurrent)) return;
    for (const [id, initial] of pending) {
      await forRun(id, async () => {
        let run;
        try { run = await recovery.read(() => get(id)); } catch (err) {
          // The grace poll takes no action. Defer transient metadata failures;
          // escalation below still requires fresh positive evidence.
          if (err instanceof CoverageMetadataPending) {
            if (round === 11 && err.retryDelayMs > 0) {
              lastCooldowns.set(id, { delay: err.retryDelayMs, remaining: recovery.remaining });
            }
            return;
          }
          throw err;
        }
        if (!matches(run) || run.run_attempt !== initial.run_attempt) pending.delete(id);
      });
    }
  }
  const forceVerified = async (id, initial) => {
    let parentActive = true;
    await forRun(id, async () => {
      const run = await readOwned(id);
      if (!run) { parentActive = false; return; }
      if (!matches(run) || run.run_attempt !== initial.run_attempt) return;
      await requestCancel(run, true);
    });
    return parentActive;
  };
  for (const [id, initial] of pending) {
    if (lastCooldowns.has(id)) continue;
    if (!await forceVerified(id, initial)) return;
  }
  const delayed = [];
  for (const [id, cooldown] of lastCooldowns) {
    if (!pending.has(id)) continue;
    const delay = Math.max(0, cooldown.delay - (cooldown.remaining - recovery.remaining));
    if (delay > recovery.remaining) {
      if (!onRunError) throw new Error('Coverage worker Retry-After exceeds the cleanup retry budget');
      onRunError(id, new Error('Coverage worker Retry-After exceeds the cleanup retry budget'));
    } else {
      delayed.push([id, pending.get(id), delay]);
    }
  }
  if (delayed.length) {
    await recovery.pause(delayed.reduce((longest, [, , delay]) => Math.max(longest, delay), 0));
    for (const [id, initial] of delayed) {
      if (!await forceVerified(id, initial)) return;
    }
  }
  await core.summary.addHeading('CI cancellation')
    .addRaw(`Matched obsolete runs: ${candidates.size}; escalation candidates after grace: ${pending.size}. Cancellation acceptance is not proof that runner cleanup has finished.`)
    .write();
}

module.exports = { isSuperseded, releaseSupersededRuns, releaseClosedPullRequestRuns,
  releaseCompletedCoverageWorkers };
