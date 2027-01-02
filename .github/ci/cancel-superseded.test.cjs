// Copyright 2026 Matrix Origin
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software distributed
// under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR
// CONDITIONS OF ANY KIND, either express or implied. See the License for the
// specific language governing permissions and limitations under the License.
'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const { join } = require('node:path');
const { runInNewContext } = require('node:vm');
const { releaseSupersededRuns, releaseClosedPullRequestRuns, releaseCompletedCoverageWorkers,
  isSuperseded } = require('./cancel-superseded.cjs');

const newer = () => ({ id: 200, workflow_id: 42, event: 'pull_request_target',
  head_branch: 'fix/test', head_repository: { id: 7 }, run_attempt: 1,
  created_at: '2026-09-11T08:13:51Z', run_started_at: '2026-09-11T08:13:51Z', status: 'pending' });
const older = (overrides = {}) => ({ ...newer(), id: 100, status: 'queued',
  created_at: '2026-09-11T07:46:44Z', run_started_at: '2026-09-11T07:46:44Z', ...overrides });

function harness({ candidates = [older()], cancel, force, tick, get, pr, prGet, openPRs = [] } = {}) {
  const runs = new Map([newer(), ...candidates].map(run => [run.id, { ...run }]));
  const calls = [];
  let elapsed = 0;
  const actions = {
    getWorkflow: async args => {
      if (args.workflow_id === 'approved-pr-ci.yml') return { data: { id: 44 } };
      assert.equal(args.workflow_id, 'entrypoint.yaml');
      return { data: { id: 42 } };
    },
    getWorkflowRun: async args => {
      if (get) get(runs, args.run_id, calls);
      return { data: { ...runs.get(args.run_id) } };
    },
    listWorkflowRuns: async args => {
      assert.ok([42, 44].includes(args.workflow_id));
      assert.equal(args.branch, 'fix/test');
      assert.equal(args.event, 'pull_request_target');
      const rows = candidates.filter(run => run.status === args.status && run.workflow_id === args.workflow_id);
      return { data: { total_count: rows.length, workflow_runs: rows } };
    },
    cancelWorkflowRun: async args => {
      calls.push(['cancel', args.run_id, elapsed]);
      if (cancel) await cancel(runs, args.run_id);
    },
  };
  const core = { info: () => {}, summary: {
    addHeading() { return this; }, addRaw() { return this; }, async write() {},
  } };
  const options = { github: { rest: { actions, pulls: { list: async args => {
    assert.equal(args.head, 'author:fix/test');
    assert.equal(args.state, 'open');
    return { data: openPRs };
  }, get: async () => {
    if (prGet) prGet(pr, calls);
    return { data: structuredClone(pr) };
  } } }, request: async (route, args) => {
    assert.equal(route, 'POST /repos/{owner}/{repo}/actions/runs/{run_id}/force-cancel');
    calls.push(['force', args.run_id, elapsed]);
    if (force) await force(runs, args.run_id);
  } }, core, context: { repo: { owner: 'matrixorigin', repo: 'matrixone' } }, runId: '200',
  wait: async ms => { elapsed += ms; if (tick) tick(runs, elapsed); } };
  return { runs, calls, options, run: () => releaseSupersededRuns(options) };
}

test('queued always gate is force-cancelled only after ordinary cancellation and shared grace', async () => {
  const h = harness({ candidates: [older(), older({ id: 101 })] });
  await h.run();
  assert.deepEqual(h.calls, [['cancel', 100, 0], ['cancel', 101, 0],
    ['force', 100, 120000], ['force', 101, 120000]]);
});

test('label delivery cannot replace native CI, or be replaced by an unrelated legacy run', async () => {
  const h = harness();
  h.runs.get(200).display_title = 'CI label 123 ' + 'a'.repeat(40);
  await h.run();
  assert.deepEqual(h.calls, []);
  const legacy = harness({ candidates: [older({ display_title: 'CI label 123 ' + 'a'.repeat(40) })] });
  await legacy.run();
  assert.deepEqual(legacy.calls, []);
});

const originalHead = 'a'.repeat(40);
const newHead = 'b'.repeat(40);
const entrypoint = { path: '.github/workflows/entrypoint.yaml', repository: { id: 8 } };
const approval = { path: '.github/workflows/approved-pr-ci.yml', workflow_id: 44 };

function mainUpdate({ target, ...options } = {}) {
  const pr = { number: 123, state: 'open', base: { ref: 'main', repo: { id: 8 } },
    head: { ref: 'fix/test', repo: { id: 7 }, sha: newHead } };
  const candidate = older({ ...entrypoint, ...approval, status: 'in_progress', head_sha: originalHead,
    display_title: 'CI label 123 ' + originalHead, ...target });
  const h = harness({ ...options, pr, candidates: [candidate] });
  Object.assign(h.runs.get(200), entrypoint, { display_title: 'PR #123 synchronize · title', head_sha: newHead });
  return { ...h, pr };
}

for (const phase of ['running', 'before discovery', 'before first cancellation', 'during grace']) {
  test('the current main head retires stale label tests, successor completion timing = ' + phase, async () => {
    const complete = runs => Object.assign(runs.get(200), { status: 'completed', conclusion: 'success' });
    let reads = 0;
    const h = mainUpdate({
      get(runs, id) { if (id === 200 && ++reads === 2 && phase === 'before first cancellation') complete(runs); },
      tick(runs) { if (phase === 'during grace') complete(runs); },
    });
    if (phase === 'before discovery') complete(h.runs);
    await h.run();
    assert.deepEqual(h.calls, [['cancel', 100, 0], ['force', 100, 120000]]);
  });
}

test('a late sync cannot displace approved tests for the same head or a different PR', async () => {
  for (const target of [
    { head_sha: newHead, display_title: 'CI label 123 ' + newHead },
    { head_sha: newHead, display_title: 'PR #123 synchronize · title' },
    { display_title: 'CI label 124 ' + originalHead },
    { display_title: 'PR #124 opened · other' },
    { display_title: 'CI label 123 ' + newHead },
    { display_title: 'CI label ignored' },
    { display_title: 'PR 123 release branch' },
    { repository: { id: 9 } },
    { head_sha: undefined },
    { path: '.github/workflows/other.yaml' },
    { workflow_id: 42 },
    { ...entrypoint },
    { ...approval, display_title: 'PR #123 opened · change' },
    { run_attempt: 2, run_started_at: '2026-09-11T08:20:00Z' },
  ]) {
    const h = mainUpdate({ target });
    await h.run();
    assert.deepEqual(h.calls, [], JSON.stringify(target));
  }
});

test('obsolete native CI also uses the current PR revision as cancellation authority', async () => {
  const h = mainUpdate({ target: { ...entrypoint, workflow_id: 42, display_title: 'PR #123 opened · old title' },
    tick(runs) { runs.get(100).status = 'completed'; } });
  await h.run();
  assert.deepEqual(h.calls, [['cancel', 100, 0]]);
});

test('the live PR and both attempts remain authoritative until escalation', async () => {
  for (const change of [
    h => { h.pr.number++; }, h => { h.pr.state = 'closed'; },
    h => { h.pr.base.repo.id++; }, h => { h.pr.base.ref = '4.2-dev'; },
    h => { h.pr.head.sha = originalHead; }, h => { h.pr.head.sha = 'c'.repeat(40); },
    h => { h.pr.head.repo = null; }, h => { h.pr.head.repo.id++; }, h => { h.pr.head.ref = 'moved'; },
    h => { h.runs.get(200).head_sha = originalHead; },
    h => { h.runs.get(200).run_attempt++; }, h => { h.runs.get(100).run_attempt++; },
  ]) {
    const h = mainUpdate({ tick(runs, ms) { if (ms === 10000) change(h); } });
    await h.run();
    assert.deepEqual(h.calls, [['cancel', 100, 0]], String(change));
  }
  const h = mainUpdate();
  h.pr.head.sha = originalHead;
  await h.run();
  assert.deepEqual(h.calls, []);
  h.pr.head.sha = newHead;
  h.options.github.rest.pulls.get = async () => { throw Error('PR read unavailable'); };
  await assert.rejects(h.run(), /authority|unavailable/);
  assert.deepEqual(h.calls, []);
});

test('normal teardown completes without escalation', async () => {
  const h = harness({ tick(runs) { runs.get(100).status = 'completed'; } });
  await h.run();
  assert.deepEqual(h.calls, [['cancel', 100, 0]]);
});

test('different forks, branches, workflows, events, newer IDs and reruns are excluded', async () => {
  for (const override of [
    { head_repository: { id: 8 } }, { head_branch: 'another' }, { workflow_id: 43 },
    { event: 'push' }, { id: 200 }, { id: 201 }, { status: 'completed' },
    { run_started_at: '2026-09-11T08:20:00Z', run_attempt: 2 },
    { run_started_at: undefined }, { head_repository: null },
  ]) {
    assert.equal(isSuperseded(older(override), newer()), false, JSON.stringify(override));
    const h = harness({ candidates: [older(override)] });
    await h.run();
    assert.deepEqual(h.calls, [], JSON.stringify(override));
  }
});

test('a delayed controller does nothing after its successor is cancelled', async () => {
  const h = harness();
  h.runs.get(200).status = 'completed';
  await h.run();
  assert.deepEqual(h.calls, []);
});

test('successor cancellation during grace prevents escalation', async () => {
  const h = harness({ tick(runs) { runs.get(200).status = 'completed'; } });
  await h.run();
  assert.deepEqual(h.calls, [['cancel', 100, 0]]);
});

test('rerunning either successor or target during grace prevents stale escalation', async () => {
  for (const id of [100, 200]) {
    const h = harness({ tick(runs) { runs.get(id).run_attempt = 2; } });
    await h.run();
    assert.deepEqual(h.calls, [['cancel', 100, 0]]);
  }
});

test('target state is refreshed before initial cancellation', async () => {
  const h = harness({ get(runs, id) { if (id === 100) runs.get(id).status = 'completed'; } });
  await h.run();
  assert.deepEqual(h.calls, []);
});

test('completion racing cancellation is harmless and already-cancelling runs still receive grace', async () => {
  const completed = harness({ cancel(runs, id) {
    runs.get(id).status = 'completed';
    throw Object.assign(new Error('conflict'), { status: 409 });
  } });
  await completed.run();
  assert.deepEqual(completed.calls, [['cancel', 100, 0]]);
  const active = harness({ cancel() { throw Object.assign(new Error('conflict'), { status: 409 }); } });
  await active.run();
  assert.deepEqual(active.calls, [['cancel', 100, 0], ['force', 100, 120000]]);
});

test('permission and transport errors do not turn into successful cancellation', async () => {
  for (const status of [403, 500]) {
    const h = harness({ cancel() { throw Object.assign(new Error('API failure'), { status }); } });
    await assert.rejects(h.run(), /API failure/);
    assert.deepEqual(h.calls, [['cancel', 100, 0]]);
  }
});

test('force-cancel errors propagate, while a completion race is accepted', async () => {
  const failed = harness({ force() { throw Object.assign(new Error('force failed'), { status: 403 }); } });
  await assert.rejects(failed.run(), /force failed/);
  const conflict = harness({ force() { throw Object.assign(new Error('force conflict'), { status: 409 }); } });
  await assert.rejects(conflict.run(), /force conflict/);
  const completed = harness({ force(runs, id) {
    runs.get(id).status = 'completed';
    throw Object.assign(new Error('completed'), { status: 409 });
  } });
  await completed.run();
});

test('manual recovery rejects arbitrary workflows and invalid IDs', async () => {
  for (const runId of ['', '-1', '1e2', '200; exit 0', '9007199254740992']) {
    const h = harness();
    h.options.runId = runId;
    await assert.rejects(h.run(), /Invalid successor/);
    assert.deepEqual(h.calls, []);
  }
  const h = harness();
  h.runs.get(200).workflow_id = 99;
  await assert.rejects(h.run(), /must be a MatrixOne ALL CI/);
});

test('unusually large discovery fails rather than claiming all runs were inspected', async () => {
  const h = harness({ candidates: Array.from({ length: 101 }, (_, id) => older({ id: id + 1 })) });
  await assert.rejects(h.run(), /Too many active/);
  assert.deepEqual(h.calls, []);
});

const workflow = readFileSync(join(__dirname, '../workflows/ci-cancellation.yml'), 'utf8');

test('only completions that can leave Coverage workers behind allocate a cleanup runner', () => {
  const condition = workflow.match(/    if: >-\n([\s\S]*?)\n    runs-on:/)[1];
  const release = (conclusion, display_title) => runInNewContext(condition, {
    github: { event_name: 'workflow_run', ref: 'refs/heads/main', event: {
      repository: { default_branch: 'main' }, action: 'completed', workflow_run: { conclusion, display_title },
    } },
    format: (s, branch) => s.replace('{0}', branch),
  });
  for (const title of ['PR 123 title', 'PR #123 synchronize · title', undefined]) {
    for (const result of ['success', 'skipped']) assert.equal(release(result, title), false);
    for (const result of ['failure', 'cancelled', 'timed_out']) assert.equal(release(result, title), true);
  }
});

test('controller stays outside producer concurrency and uses only trusted code with bounded execution', () => {
  assert.match(workflow, /workflow_run:\n    workflows: \['MatrixOne ALL CI'\]\n    types: \[requested, completed\]/);
  assert.match(workflow, /releaseCompletedCoverageWorkers/);
  assert.match(workflow, /workflow_dispatch:/);
  assert.match(workflow, /pull_request_target:\n    types: \[closed\]/);
  assert.match(workflow, /pull-requests: read/);
  assert.doesNotMatch(workflow, /^\s*concurrency:/m);
  assert.match(workflow, /actions: write/);
  assert.doesNotMatch(workflow, /checks: write|secrets: inherit|download-artifact/);
  assert.match(workflow, /ref: \$\{\{ github.event_name == 'pull_request_target' && github.event.repository.default_branch \|\| github.workflow_sha \}\}/);
  assert.match(workflow, /github.ref == format\('refs\/heads\/\{0\}', github.event.repository.default_branch\)/);
  assert.match(workflow, /persist-credentials: false/);
  assert.match(workflow, /timeout-minutes: 6/);
  assert.doesNotMatch(workflow, /ref:.*head|ref:.*inputs/);
  const entrypoint = readFileSync(join(__dirname, '../workflows/entrypoint.yaml'), 'utf8');
  assert.match(entrypoint, /cancel-in-progress: true/);
  const gate = entrypoint.split('  ci-required:')[1].split('  matrixone-ci-30:')[0];
  assert.match(gate, /if: \$\{\{ always\(\)/);
  assert.match(gate, /timeout-minutes: 5/);
});


function closedHarness(options = {}) {
  const pr = { number: 123, state: 'closed', closed_at: '2026-09-11T08:30:00Z',
    head: { ref: 'fix/test', repo: { id: 7, owner: { login: 'author' } } }, ...options.pr };
  const h = harness({ ...options, pr });
  h.options.context.payload = { action: 'closed', pull_request: structuredClone(pr) };
  h.options.includeApprovals = options.includeApprovals ?? true;
  h.run = () => releaseClosedPullRequestRuns(h.options);
  return h;
}

test('closing a PR cancels all active matching runs, then escalates with the shared grace', async () => {
  const h = closedHarness({ candidates: [older(), older({ id: 101, status: 'in_progress' })] });
  await h.run();
  assert.deepEqual(h.calls, [['cancel', 100, 0], ['cancel', 101, 0],
    ['force', 100, 120000], ['force', 101, 120000]]);
});

test('a shared branch only releases the closed main PR’s identified native and label runs', async () => {
  const main = { ...entrypoint, head_sha: originalHead, status: 'in_progress' };
  const label = older({ ...main, ...approval, display_title: 'CI label 123 ' + originalHead });
  const native = older({ ...main, id: 101, display_title: 'PR #123 synchronize · change' });
  const candidates = [label, native,
    older({ ...main, id: 102, display_title: 'PR #124 opened · other PR' }),
    older({ ...main, id: 103, display_title: 'PR 124 release' }),
    older({ ...label, id: 104, repository: { id: 9 } }),
    older({ ...label, id: 105, head_sha: newHead }),
    older({ ...native, id: 106, path: '.github/workflows/other.yml' })];
  const pr = { base: { ref: 'main', repo: { id: 8 } } };
  const openPRs = [{ number: 124, base: { ref: '4.2-dev' } }];
  const h = closedHarness({ candidates, pr, openPRs });
  await h.run();
  assert.deepEqual(h.calls, [['cancel', 101, 0], ['cancel', 100, 0],
    ['force', 101, 120000], ['force', 100, 120000]]);
  const reopened = closedHarness({ candidates: [label], pr, openPRs,
    prGet(live, calls) { if (calls.length) live.state = 'open'; } });
  await reopened.run();
  assert.deepEqual(reopened.calls, [['cancel', 100, 0]]);
});

test('inactive and release runs never look up the approval workflow', async () => {
  for (const h of [harness(), closedHarness({ includeApprovals: false })]) {
    const actions = h.options.github.rest.actions;
    const get = actions.getWorkflow;
    actions.getWorkflow = args => {
      assert.equal(args.workflow_id, 'entrypoint.yaml');
      return get(args);
    };
    await h.run();
    assert.deepEqual(h.calls, [['cancel', 100, 0], ['force', 100, 120000]]);
  }
});

test('retry an incomplete active listing without using its partial candidates', async () => {
  const h = harness();
  const actions = h.options.github.rest.actions;
  const list = actions.listWorkflowRuns;
  h.runs.set(101, older({ id: 101 }));
  let reads = 0;
  actions.listWorkflowRuns = args => {
    if (args.status === 'queued' && ++reads === 1) {
      return { data: { total_count: 2, workflow_runs: [older({ id: 101 })] } };
    }
    return list(args);
  };
  await h.run();
  assert.equal(reads, 2);
  assert.deepEqual(h.calls, [['cancel', 100, 5000], ['force', 100, 125000]]);
});

test('incomplete approval discovery cannot authorize cancellation', async () => {
  const h = mainUpdate();
  const actions = h.options.github.rest.actions;
  const list = actions.listWorkflowRuns;
  let reads = 0;
  actions.listWorkflowRuns = args => {
    if (args.workflow_id !== 44) return list(args);
    reads++;
    return { data: { total_count: 1, workflow_runs: [] } };
  };
  await assert.rejects(h.run(), /Incomplete active run history/);
  assert.equal(reads, 3);
  assert.deepEqual(h.calls, []);
});

test('closing after a base change releases the same PR’s original main runs', async () => {
  const pr = { base: { ref: '4.2-dev', repo: { id: 8 } } };
  const run = { ...entrypoint, head_sha: originalHead, status: 'in_progress' };
  const candidates = [
    older({ ...run, display_title: 'PR #123 synchronize · change' }),
    older({ ...run, ...approval, id: 101, display_title: 'CI label 123 ' + originalHead }),
    older({ ...run, id: 102, display_title: 'PR #124 synchronize · other' }),
  ];
  const h = closedHarness({ pr, candidates, cancel(runs, id) { runs.get(id).status = 'completed'; } });
  await h.run();
  assert.deepEqual(h.calls, [['cancel', 100, 0], ['cancel', 101, 0]]);
});

test('a branch shared during teardown still protects ambiguous runs from escalation', async () => {
  const openPRs = [];
  const main = older({ ...entrypoint, id: 101, head_sha: originalHead,
    display_title: 'PR #123 opened · change' });
  const h = closedHarness({ pr: { base: { ref: 'main', repo: { id: 8 } } }, openPRs,
    candidates: [older(), main], tick() { openPRs[0] = { number: 124 }; } });
  await h.run();
  assert.deepEqual(h.calls, [['cancel', 100, 0], ['cancel', 101, 0], ['force', 101, 120000]]);
});

test('closed PR discovery excludes other identities, completed runs and post-close reruns', async () => {
  for (const override of [
    { head_repository: { id: 8 } }, { head_branch: 'another' }, { workflow_id: 43 },
    { event: 'push' }, { status: 'completed' }, { head_repository: null },
    { created_at: '2026-09-11T08:31:00Z' }, { run_started_at: '2026-09-11T08:31:00Z' },
    { run_started_at: undefined },
  ]) {
    const h = closedHarness({ candidates: [older(override)] });
    await h.run();
    assert.deepEqual(h.calls, [], JSON.stringify(override));
  }
});

test('reopened PRs, missing forks and stale close events never cancel runs', async () => {
  for (const update of [
    pr => { pr.state = 'open'; },
    pr => { pr.closed_at = '2026-09-11T08:32:00Z'; },
    pr => { pr.head.repo = null; },
    pr => { pr.head.ref = 'other'; },
  ]) {
    const h = closedHarness({ prGet: update });
    await h.run();
    assert.deepEqual(h.calls, []);
  }
});

test('reopening during grace or rerunning a target prevents stale force cancellation', async () => {
  for (const reopen of [true, false]) {
    const h = closedHarness({ tick(runs) { runs.get(100).run_attempt = 2; },
      prGet(pr, calls) { if (reopen && calls.length) pr.state = 'open'; } });
    await h.run();
    assert.deepEqual(h.calls, [['cancel', 100, 0]]);
  }
});

test('closed PR cancellation handles normal completion, API errors and malformed events', async () => {
  const completed = closedHarness({ cancel(runs, id) { runs.get(id).status = 'completed'; } });
  await completed.run();
  assert.deepEqual(completed.calls, [['cancel', 100, 0]]);
  const failed = closedHarness({ cancel() { throw Object.assign(new Error('denied'), { status: 403 }); } });
  await assert.rejects(failed.run(), /denied/);
  const shared = closedHarness({ openPRs: [{ number: 124 }] });
  await shared.run();
  assert.deepEqual(shared.calls, [], 'another open PR still needs the same branch CI');
  const invalid = closedHarness();
  invalid.options.context.payload.action = 'opened';
  await assert.rejects(invalid.run(), /Expected a closed/);
  assert.deepEqual(invalid.calls, []);
});

function coverageHarness({ children, parentOverride = {}, tick, receipts = [], listed = () => true, jobsError } = {}) {
  const sha = 'a'.repeat(40);
  const parent = { id: 600, run_attempt: 2, workflow_id: 42, event: 'pull_request_target',
    path: '.github/workflows/entrypoint.yaml', repository: { full_name: 'matrixorigin/matrixone' },
    run_started_at: '2026-11-20T10:00:00Z', updated_at: '2026-11-20T11:00:00Z',
    head_sha: sha, status: 'completed', conclusion: 'cancelled', ...parentOverride };
  const child = (id, group, pool, overrides = {}) => ({ id, run_attempt: 1, workflow_id: 43,
    event: 'workflow_dispatch', path: '.github/workflows/coverage-standby-worker.yaml',
    repository: { full_name: 'matrixorigin/matrixone' }, head_branch: 'main', status: 'queued',
    display_title: `Coverage standby / 600/2/${group}/${sha}/${pool}/${'b'.repeat(64)}`,
    ...overrides });
  const rows = new Map((children || [child(700, 0, 'cs'), child(701, 1, 'idc', { status: 'in_progress' })])
    .map(run => [run.id, run]));
  const calls = [];
  let elapsed = 0;
  const actions = {
    getWorkflow: async ({ workflow_id }) => ({ data: { id: workflow_id === 'entrypoint.yaml' ? 42 : 43 } }),
    getWorkflowRunAttempt: async () => ({ data: { ...parent } }),
    listWorkflowRunArtifacts: async ({ run_id, page, per_page }) => {
      assert.equal(run_id, parent.id);
      assert.equal(per_page, 100);
      return { data: { total_count: receipts.length,
        artifacts: receipts.slice((page - 1) * per_page, page * per_page).map(name => ({ name })) } };
    },
    listWorkflowRuns: async ({ workflow_id, branch, event, status, created, page, per_page }) => {
      assert.equal(workflow_id, 43);
      assert.equal(branch, 'main');
      assert.equal(event, 'workflow_dispatch');
      assert.equal(per_page, 100);
      assert.equal(status, undefined);
      const [lo, hi] = created.split('..').map(Date.parse);
      assert.ok(lo >= Date.parse(parent.run_started_at) && hi <= Date.parse(parent.updated_at) + 60000);
      const found = [...rows.values()].filter(run => {
        const when = Date.parse(run.created_at || parent.run_started_at);
        return listed(run, elapsed) && lo <= when && when <= hi;
      });
      return { data: { total_count: found.length, workflow_runs: found.slice((page-1)*100, page*100) } };
    },
    getWorkflowRun: async ({ run_id }) => {
      if (!rows.has(run_id)) throw Object.assign(new Error('missing'), { status: 404 });
      return { data: { ...rows.get(run_id) } };
    },
    listJobsForWorkflowRunAttempt: async ({ run_id, attempt_number }) => {
      assert.equal(attempt_number, 1);
      const status = jobsError?.(run_id, elapsed);
      if (status) throw Object.assign(new Error(`jobs HTTP ${status}`), { status });
      const jobs = rows.get(run_id)?.fixtureJobs || [];
      return { data: { total_count: jobs.length, jobs } };
    },
    cancelWorkflowRun: async ({ run_id }) => { calls.push(['cancel', run_id, elapsed]); },
  };
  const core = { info() {}, summary: {
    addHeading() { return this; }, addRaw() { return this; }, async write() {},
  } };
  const context = { eventName: 'workflow_run', repo: { owner: 'matrixorigin', repo: 'matrixone' },
    payload: { action: 'completed', workflow_run: { id: parent.id, run_attempt: parent.run_attempt,
      head_sha: parent.head_sha } } };
  const options = { github: { rest: { actions }, request: async (route, { run_id }) => {
    assert.equal(route, 'POST /repos/{owner}/{repo}/actions/runs/{run_id}/force-cancel');
    calls.push(['force', run_id, elapsed]);
  } }, context, core, wait: async ms => { elapsed += ms; if (tick) tick(rows, parent, elapsed); } };
  return { rows, parent, child, calls, options, run: () => releaseCompletedCoverageWorkers(options) };
}


function addShortCoverageWorker(h, id) {
  const run = h.child(id, 0, 'cs');
  h.rows.set(id, { ...run, display_title: 'GROUP0', fixtureJobs: [{
    name: run.display_title + ' / Run identity', run_id: id, run_attempt: 1,
    status: 'completed', conclusion: 'skipped',
  }] });
}

test('congested standby discovery paginates and only cancels the owned child', async () => {
  for (const n of [101, 1001]) {
    const h = coverageHarness({ children: [] });
    for (let i = 0; i < n; i++) {
      h.rows.set(i+1, h.child(i+1, 0, 'cs', { display_title: 'another parent',
        created_at: new Date(Date.parse(h.parent.run_started_at) + i*1000).toISOString() }));
    }
    h.rows.set(9900, h.child(9900, 1, 'idc'));
    h.rows.set(9901, h.child(9901, 1, 'cs', {created_at: '2020-01-01T00:00:00Z'}));
    await h.run();
    assert.deepEqual(h.calls.map(([kind,id]) => [kind,id]), [['cancel',9900],['force',9900]]);
  }
});

test('completed parent attempt releases only its queued and running standby children', async () => {
  const h = coverageHarness();
  const actions = h.options.github.rest.actions;
  const list = actions.listWorkflowRuns;
  let pages = 0;
  actions.listWorkflowRuns = async params => {
    pages++;
    return list(params);
  };
  await h.run();
  assert.equal(pages, 3);
  assert.deepEqual(h.calls, [['cancel', 700, 10000], ['cancel', 701, 10000],
    ['force', 700, 130000], ['force', 701, 130000]]);
});

test('successful parent completion needs no standby discovery', async () => {
  const h = coverageHarness({ children: [],
    parentOverride: { conclusion: 'success' } });
  Object.assign(h.options.context.payload.workflow_run, { status: 'completed', conclusion: 'success' });
  h.options.github.rest.actions = {};
  await h.run();
  assert.deepEqual(h.calls, []);
});

test('short worker names never authorize cleanup without the original exact identity', async () => {
  const h = coverageHarness({ children: [] });
  const title = h.child(700, 0, 'cs').display_title;
  for (const [id, pipeline, overrides] of [
    [700, title, {}],
    [701, title.replace(' / 600/', ' / 601/'), {}],
    [702, title, { run_id: 700 }],
    [703, title, { conclusion: 'success' }],
    [704, null, {}],
    [705, title.replace('/2/0/', '/1/0/'), {}],
    [706, title.replace('/2/0/', '/2/1/'), {}],
    [708, 'unexpanded marker', {}],
    [709, title, { run_attempt: 2 }],
  ]) {
    const run = h.child(id, 0, 'cs', { display_title: 'GROUP0' });
    run.fixtureJobs = pipeline ? [{ name: pipeline + ' / Run identity', run_id: id,
      run_attempt: 1, status: 'completed', conclusion: 'skipped', ...overrides }] : [];
    h.rows.set(id, run);
  }
  const group1 = h.child(707, 1, 'idc');
  h.rows.set(707, { ...group1, display_title: 'GROUP1', fixtureJobs: [{
    name: group1.display_title + ' / Run identity', run_id: 707,
    run_attempt: 1, status: 'completed', conclusion: 'skipped',
  }] });
  await assert.rejects(h.run(), err => {
    for (const id of [702, 703, 704, 706, 708, 709]) assert.match(err.message, new RegExp(id + ':'));
    for (const id of [700, 701, 705, 707]) assert.doesNotMatch(err.message, new RegExp(id + ':'));
    return true;
  });
  assert.deepEqual(h.calls.map(([kind, id]) => [kind, id]),
    [['cancel', 700], ['cancel', 707], ['force', 700], ['force', 707]]);
});

test('short workers retry 404, incomplete jobs and empty markers without delaying proven siblings', async () => {
  let elapsed = 0;
  const h = coverageHarness({
    children: [],
    jobsError: (_id, elapsed) => elapsed === 10000 ? 404 : null,
    tick(rows, _parent, now) {
      elapsed = now;
      if (now === 15000) {
        rows.get(710).fixtureJobs = [{ name: h.child(710, 0, 'cs').display_title + ' / Run identity',
          run_id: 710, run_attempt: 1, status: 'completed', conclusion: 'skipped' }];
      }
      if (now !== 20000) return;
      for (const [id, group, pool] of [[710, 0, 'cs'], [711, 1, 'idc'], [712, 0, 'cs']]) {
        const title = h.child(id, group, pool).display_title;
        rows.get(id).fixtureJobs = [{ name: (id === 712 ? title.replace('600/2/', '601/2/') : title) +
          ' / Run identity', run_id: id, run_attempt: 1, status: 'completed', conclusion: 'skipped' }];
      }
    },
  });
  for (const [id, group, pool] of [[710, 0, 'cs'], [711, 1, 'idc'], [712, 0, 'cs']]) {
    h.rows.set(id, h.child(id, group, pool, { display_title: 'GROUP' + group,
      status: group ? 'in_progress' : 'queued' }));
  }
  h.rows.set(713, h.child(713, 1, 'cs'));
  const actions = h.options.github.rest.actions, list = actions.listJobsForWorkflowRunAttempt;
  actions.listJobsForWorkflowRunAttempt = async args => {
    const response = await list(args);
    if (args.run_id === 710 && elapsed === 15000) response.data.total_count++;
    return response;
  };
  await h.run();
  assert.deepEqual(h.calls.filter(([op]) => op === 'cancel'),
    [['cancel', 713, 10000], ['cancel', 710, 20000], ['cancel', 711, 20000]]);
  assert.deepEqual(h.calls.filter(([op]) => op === 'force').map(([, id]) => id), [713, 710, 711]);
});

test('permanently missing and ambiguous identities fail visibly without cancellation', async () => {
  const h = coverageHarness({ children: [] });
  const run = h.child(720, 0, 'cs');
  const marker = { name: run.display_title + ' / Run identity', run_id: 721, run_attempt: 1,
    status: 'completed', conclusion: 'skipped' };
  h.rows.set(720, { ...run, display_title: 'GROUP0' });
  h.rows.set(721, { ...run, id: 721, display_title: 'GROUP0', fixtureJobs: [marker, marker] });
  const actions = h.options.github.rest.actions, list = actions.listJobsForWorkflowRunAttempt;
  const reads = [];
  actions.listJobsForWorkflowRunAttempt = args => { reads.push(args.run_id); return list(args); };
  await assert.rejects(h.run(), err => {
    assert.match(err.message, /720:.*identity/i);
    assert.match(err.message, /721:.*identity/i);
    return true;
  });
  assert.deepEqual(reads, [720, 721, 720, 720]);
  assert.deepEqual(h.calls, []);
});

test('persistent missing or incomplete jobs exhaust the budget; permission and invalid errors do not retry', async () => {
  const reads = [];
  const h = coverageHarness({ children: [], jobsError: id => id === 730 ? 404 : id === 731 ? 403 : null });
  for (const id of [730, 731, 732, 733, 734]) h.rows.set(id, h.child(id, 0, 'cs', { display_title: 'GROUP0' }));
  const actions = h.options.github.rest.actions, list = actions.listJobsForWorkflowRunAttempt;
  actions.listJobsForWorkflowRunAttempt = async args => {
    reads.push(args.run_id);
    if (args.run_id === 732) return { data: { jobs: [], total_count: 1 } };
    if (args.run_id === 733) return { data: { jobs: [], total_count: 101 } };
    if (args.run_id === 734) return { data: { jobs: [], total_count: '1' } };
    return list(args);
  };
  await assert.rejects(h.run(), err => {
    assert.match(err.message, /730: [^;]*404/);
    assert.match(err.message, /731: jobs HTTP 403/);
    assert.match(err.message, /732: Incomplete coverage worker identity/);
    assert.match(err.message, /733: Invalid or oversized/);
    assert.match(err.message, /734: Invalid or oversized/);
    return true;
  });
  assert.deepEqual(reads, [730, 731, 732, 733, 734, 730, 732, 730, 732]);
  assert.deepEqual(h.calls, []);
});

test('a previously verified short worker cannot be force-cancelled with a missing marker', async () => {
  const h = coverageHarness({ children: [], tick(rows) {
    if (h.calls.length) rows.get(722).fixtureJobs = [];
  } });
  const run = h.child(722, 1, 'idc');
  h.rows.set(722, { ...run, display_title: 'GROUP1', fixtureJobs: [{
    name: run.display_title + ' / Run identity', run_id: 722, run_attempt: 1,
    status: 'completed', conclusion: 'skipped',
  }] });
  await assert.rejects(h.run(), /722:.*identity/i);
  assert.deepEqual(h.calls, [['cancel', 722, 10000]]);
});

test('worker identity Retry-After does not cause early retries or block unrelated cleanup', async () => {
  const later = new Date(Date.now() + 86_400_000).toUTCString();
  for (const [phase, status, hint] of [['lookup', 404, '900'], ['lookup', 404, later], ['lookup', 404, 'invalid'],
    ['conflict', 404, '900'], ['grace', 404, '900'], ['grace', 503, '900']]) {
    let elapsed = 0;
    const h = coverageHarness({ children: [], tick(_rows, _parent, now) { elapsed = now; } });
    const owned = h.child(700, 0, 'cs');
    h.rows.set(700, { ...owned, display_title: 'GROUP0', fixtureJobs: [{
      name: owned.display_title + ' / Run identity', run_id: 700, run_attempt: 1,
      status: 'completed', conclusion: 'skipped',
    }] });
    h.rows.set(701, h.child(701, 1, 'idc'));
    const actions = h.options.github.rest.actions, list = actions.listJobsForWorkflowRunAttempt;
    const reads = [];
    actions.listJobsForWorkflowRunAttempt = async args => {
      reads.push(elapsed);
      if (phase === 'lookup' || (phase === 'conflict' && reads.length > 1) ||
          (phase === 'grace' && elapsed >= 20000)) {
        throw Object.assign(new Error('not indexed'), { status, response: { headers: { 'retry-after': hint } } });
      }
      return list(args);
    };
    actions.cancelWorkflowRun = async ({ run_id }) => {
      h.calls.push(['cancel', run_id, elapsed]);
      if (run_id === 700 && phase === 'conflict') throw Object.assign(new Error('conflict'), { status: 409 });
      if (run_id === 701) h.rows.get(701).status = 'completed';
    };
    await assert.rejects(h.run(), /700:.*Retry-After/);
    assert.deepEqual(reads, phase === 'lookup' ? [10000] : phase === 'conflict' ? [10000, 10000] : [10000, 20000]);
    assert.ok(h.calls.some(([op, id]) => op === 'cancel' && id === 701));
    assert.ok(!h.calls.some(([op, id]) => op === 'force' && id === 700));
  }
});

test('confirmed global throttling stops cleanup without making further API calls', async () => {
  for (const phase of ['jobs', 'run']) {
    const h = coverageHarness({ children: [] });
    const owned = h.child(703, 0, 'cs');
    h.rows.set(703, { ...owned, display_title: 'GROUP0' });
    h.rows.set(704, h.child(704, 1, 'idc'));
    let reads = 0;
    const actions = h.options.github.rest.actions;
    if (phase === 'jobs') {
      actions.listJobsForWorkflowRunAttempt = async () => {
        reads++;
        throw Object.assign(new Error('rate limited'), { status: 429, response: { headers: { 'retry-after': '120' } } });
      };
    } else {
      actions.getWorkflowRun = async () => {
        reads++;
        throw Object.assign(new Error('rate limited'), { status: 404, response: { headers: { 'x-ratelimit-remaining': '0' } } });
      };
    }
    await assert.rejects(h.run(), /rate limited/);
    assert.equal(reads, 1);
    assert.deepEqual(h.calls, []);
  }
});

test('global throttling during discovery does not trigger the other discovery path', async () => {
  for (const phase of ['reservations', 'grants']) {
    const h = coverageHarness();
    const actions = h.options.github.rest.actions;
    let grantReads = 0, workerReads = 0;
    const artifacts = actions.listWorkflowRunArtifacts, get = actions.getWorkflowRun;
    actions.listWorkflowRunArtifacts = async args => {
      grantReads++;
      if (phase === 'grants') {
        throw Object.assign(new Error('rate limited'), { status: 429, response: { headers: { 'retry-after': '120' } } });
      }
      return artifacts(args);
    };
    actions.getWorkflowRun = async args => { workerReads++; return get(args); };
    if (phase === 'reservations') {
      actions.listWorkflowRuns = async () => {
        throw Object.assign(new Error('rate limited'), { status: 429, response: { headers: { 'retry-after': '120' } } });
      };
    }
    await assert.rejects(h.run(), /rate limited/);
    assert.equal(grantReads, phase === 'reservations' ? 0 : 1);
    assert.equal(workerReads, 0);
    assert.deepEqual(h.calls, []);
  }
});

test('a worker run lookup with Retry-After is not mistaken for a deleted worker', async () => {
  const h = coverageHarness({ children: [] });
  h.rows.set(705, h.child(705, 0, 'cs', { display_title: 'GROUP0' }));
  h.rows.set(706, h.child(706, 1, 'idc'));
  const actions = h.options.github.rest.actions, get = actions.getWorkflowRun;
  let reads = 0;
  actions.getWorkflowRun = async args => {
    if (args.run_id !== 705) return get(args);
    reads++;
    throw Object.assign(new Error('not indexed'), { status: 404, response: { headers: { 'retry-after': '900' } } });
  };
  actions.cancelWorkflowRun = async ({ run_id }) => {
    h.calls.push(['cancel', run_id]);
    h.rows.get(run_id).status = 'completed';
  };
  await assert.rejects(h.run(), /705:.*Retry-After/);
  assert.equal(reads, 1);
  assert.deepEqual(h.calls, [['cancel', 706]]);
});

test('short worker read Retry-After can recover within the existing retry cadence', async () => {
  for (const [method, status] of [['getWorkflowRun', 404], ['listJobsForWorkflowRunAttempt', 404],
    ['getWorkflowRun', 503], ['listJobsForWorkflowRunAttempt', 503], ['listJobsForWorkflowRunAttempt', 408]]) {
    for (const [hint, delay] of [['5', 5000], ['6', 6000], ['10', 10000],
      [new Date(Date.now() + 2_000).toUTCString(), 5000]]) {
      let elapsed = 0;
      const h = coverageHarness({ children: [], tick(_rows, _parent, now) { elapsed = now; } });
      addShortCoverageWorker(h, 702);
      const actions = h.options.github.rest.actions, original = actions[method];
      const reads = [];
      actions[method] = async args => {
        reads.push(elapsed);
        if (reads.length === 1) {
          throw Object.assign(new Error('not ready'), { status, response: { headers: { 'retry-after': hint } } });
        }
        return original(args);
      };
      actions.cancelWorkflowRun = async ({ run_id }) => {
        h.calls.push(['cancel', run_id, elapsed]);
        h.rows.get(run_id).status = 'completed';
      };
      await h.run();
      const expectedReads = [10000, 10000 + delay, ...(method === 'getWorkflowRun' ? [20000 + delay] : [])];
      assert.deepEqual(reads, expectedReads, `${method} HTTP ${status}`);
      assert.deepEqual(h.calls, [['cancel', 702, 10000 + delay]], `${method} HTTP ${status}`);
    }
  }
});

test('unhinted or nonretryable worker read failures do not block a sibling', async () => {
  for (const [status, headers] of [[503, {}], [422, { 'retry-after': '5' }]]) {
    const h = coverageHarness({ children: [] });
    addShortCoverageWorker(h, 702);
    h.rows.set(703, h.child(703, 1, 'idc'));
    const actions = h.options.github.rest.actions;
    let reads = 0;
    actions.listJobsForWorkflowRunAttempt = async () => {
      reads++;
      throw Object.assign(new Error('worker metadata failed'), { status, response: { headers } });
    };
    actions.cancelWorkflowRun = async ({ run_id }) => {
      h.calls.push(['cancel', run_id]);
      h.rows.get(run_id).status = 'completed';
    };
    await assert.rejects(h.run(), /702: worker metadata failed/, `HTTP ${status}`);
    assert.equal(reads, 1, `HTTP ${status}`);
    assert.deepEqual(h.calls, [['cancel', 703]], `HTTP ${status}`);
  }
});

test('repeated identity Retry-After stays within the shared recovery budget', async () => {
  let elapsed = 0;
  const h = coverageHarness({ children: [], tick(_rows, _parent, now) { elapsed = now; } });
  h.rows.set(707, h.child(707, 0, 'cs', { display_title: 'GROUP0' }));
  const reads = [];
  h.options.github.rest.actions.listJobsForWorkflowRunAttempt = async () => {
    reads.push(elapsed);
    throw Object.assign(new Error('not indexed'), { status: 404, response: { headers: { 'retry-after': '6' } } });
  };
  await assert.rejects(h.run(), /707:.*404/);
  assert.deepEqual(reads, [10000, 16000]);
  assert.deepEqual(h.calls, []);
});

test('last grace cooldown is honored without delaying other workers or acting on a stale parent', async () => {
  for (const [method, status] of [['getWorkflowRun', 404], ['listJobsForWorkflowRunAttempt', 404],
    ['getWorkflowRun', 503], ['listJobsForWorkflowRunAttempt', 503], ['listJobsForWorkflowRunAttempt', 408]]) {
    for (const outcome of ['recover', 'still pending', 'parent changed']) {
      let elapsed = 0;
      const h = coverageHarness({ children: [], tick(_rows, parent, now) {
        elapsed = now;
        if (outcome === 'parent changed' && now === 140000) parent.status = 'in_progress';
      } });
      addShortCoverageWorker(h, 708);
      h.rows.set(709, h.child(709, 1, 'idc'));
      const actions = h.options.github.rest.actions, original = actions[method];
      const reads = [];
      actions[method] = async args => {
        if (args.run_id !== 708) return original(args);
        reads.push(elapsed);
        if (elapsed === 130000 || (outcome === 'still pending' && elapsed === 140000)) {
          throw Object.assign(new Error('not ready'), { status, response: { headers: { 'retry-after': '10' } } });
        }
        return original(args);
      };
      if (outcome === 'still pending') await assert.rejects(h.run(), /708:.*Retry-After/);
      else await h.run();
      assert.deepEqual(reads.filter(time => time >= 130000), outcome === 'parent changed' ? [130000] : [130000, 140000],
        `${method} HTTP ${status} ${outcome}`);
      assert.deepEqual(h.calls, [['cancel', 708, 10000], ['cancel', 709, 10000], ['force', 709, 130000],
        ...(outcome === 'recover' ? [['force', 708, 140000]] : [])], `${method} HTTP ${status} ${outcome}`);
    }
  }
});

test('nonretryable worker errors with a cooldown stop only that worker', async () => {
  for (const status of [401, 409, 422]) {
    let elapsed = 0;
    const h = coverageHarness({ children: [], tick(_rows, _parent, now) { elapsed = now; } });
    addShortCoverageWorker(h, 708);
    h.rows.set(709, h.child(709, 1, 'idc'));
    const actions = h.options.github.rest.actions, original = actions.listJobsForWorkflowRunAttempt;
    const reads = [];
    actions.listJobsForWorkflowRunAttempt = async args => {
      reads.push(elapsed);
      if (elapsed === 130000) {
        throw Object.assign(new Error('worker metadata rejected'), {
          status, response: { headers: { 'retry-after': '5' } },
        });
      }
      return original(args);
    };
    await assert.rejects(h.run(), /708: worker metadata rejected/, `HTTP ${status}`);
    assert.deepEqual(reads.filter(time => time >= 130000), [130000], `HTTP ${status}`);
    assert.deepEqual(h.calls, [['cancel', 708, 10000], ['cancel', 709, 10000], ['force', 709, 130000]],
      `HTTP ${status}`);
  }
});

test('short global read throttles recover without repeating cancellation writes', async () => {
  for (const phase of ['reservations', 'grants', 'run', 'jobs', 'grace', 'force']) {
    let elapsed = 0, injected = false, finalReads = 0;
    const h = coverageHarness({ children: [], tick(_rows, _parent, now) { elapsed = now; } });
    addShortCoverageWorker(h, 710);
    const actions = h.options.github.rest.actions;
    const method = phase === 'reservations' ? 'listWorkflowRuns' : phase === 'grants' ? 'listWorkflowRunArtifacts' :
      phase === 'run' ? 'getWorkflowRun' : 'listJobsForWorkflowRunAttempt';
    const original = actions[method], reads = [];
    actions[method] = async args => {
      const shouldInject = !injected && (phase === 'grace' ? elapsed === 20000 :
        phase === 'force' ? elapsed === 130000 && ++finalReads === 2 : true);
      if (shouldInject) {
        injected = true;
        reads.push(elapsed);
        throw Object.assign(new Error('rate limited'), { status: 429, response: { headers: { 'retry-after': '5' } } });
      }
      if (injected) reads.push(elapsed);
      return original(args);
    };
    await h.run();
    assert.equal(injected, true, phase);
    assert.equal(reads[1] - reads[0], 5000, phase);
    assert.deepEqual(h.calls.filter(([op]) => op === 'cancel').map(([, id]) => id), [710], phase);
    assert.deepEqual(h.calls.filter(([op]) => op === 'force').map(([, id]) => id), [710], phase);
  }
});

test('a throttle recovery rechecks the parent and never retries an uncertain cancellation', async () => {
  for (const phase of ['identity', 'force', 'post']) {
    let elapsed = 0, injected = false, finalReads = 0;
    const h = coverageHarness({ children: [], tick(_rows, parent, now) {
      elapsed = now;
      if (phase !== 'post' && now === (phase === 'force' ? 135000 : 15000)) parent.status = 'in_progress';
    } });
    addShortCoverageWorker(h, 711);
    const actions = h.options.github.rest.actions, list = actions.listJobsForWorkflowRunAttempt;
    actions.listJobsForWorkflowRunAttempt = async args => {
      if (!injected && (phase === 'identity' ? elapsed === 10000 :
        phase === 'force' && elapsed === 130000 && ++finalReads === 2)) {
        injected = true;
        throw Object.assign(new Error('rate limited'), { status: 429, response: { headers: { 'retry-after': '5' } } });
      }
      return list(args);
    };
    if (phase === 'post') actions.cancelWorkflowRun = async ({ run_id }) => {
      h.calls.push(['cancel', run_id, elapsed]);
      throw Object.assign(new Error('rate limited'), { status: 429, response: { headers: { 'retry-after': '5' } } });
    };
    if (phase === 'post') await assert.rejects(h.run(), /rate limited/);
    else await h.run();
    assert.deepEqual(h.calls, phase === 'identity' ? [] : [['cancel', 711, 10000]], phase);
  }
});

test('a depleted retry budget does not block another candidate whose cooldown fits', async () => {
  let elapsed = 0, throttled = false, shortFailed = false;
  const h = coverageHarness({ children: [], tick(_rows, _parent, now) { elapsed = now; } });
  for (const id of [715, 716, 717]) {
    addShortCoverageWorker(h, id);
  }
  const actions = h.options.github.rest.actions, list = actions.listJobsForWorkflowRunAttempt;
  actions.listJobsForWorkflowRunAttempt = async args => {
    if (args.run_id === 715) throw Object.assign(new Error('not indexed'), {
      status: 404, response: { headers: { 'retry-after': '10' } },
    });
    if (args.run_id === 716 && !throttled) {
      throttled = true;
      throw Object.assign(new Error('rate limited'), { status: 429, response: { headers: { 'retry-after': '5' } } });
    }
    if (args.run_id === 717 && !shortFailed) {
      shortFailed = true;
      throw Object.assign(new Error('not indexed'), { status: 404, response: { headers: { 'retry-after': '5' } } });
    }
    return list(args);
  };
  actions.cancelWorkflowRun = async ({ run_id }) => {
    h.calls.push(['cancel', run_id, elapsed]);
    h.rows.get(run_id).status = 'completed';
  };
  await assert.rejects(h.run(), /715:.*budget/);
  assert.deepEqual(h.calls, [['cancel', 716, 15000], ['cancel', 717, 20000]]);
});

test('time spent on global cooldown also advances each worker cooldown', async () => {
  for (const phase of ['lookup', 'grace']) {
    let elapsed = 0, workerPending = false, throttled = false;
    const h = coverageHarness({ children: [], tick(_rows, _parent, now) { elapsed = now; } });
    for (const id of [720, 721]) {
      addShortCoverageWorker(h, id);
    }
    const at = phase === 'lookup' ? 10000 : 130000;
    const actions = h.options.github.rest.actions, list = actions.listJobsForWorkflowRunAttempt;
    const reads = [];
    actions.listJobsForWorkflowRunAttempt = async args => {
      reads.push([args.run_id, elapsed]);
      if (args.run_id === 720 && !workerPending && elapsed === at) {
        workerPending = true;
        throw Object.assign(new Error('not indexed'), { status: 404, response: { headers: { 'retry-after': '10' } } });
      }
      if (args.run_id === 721 && !throttled && elapsed === at) {
        throttled = true;
        throw Object.assign(new Error('rate limited'), { status: 429, response: { headers: { 'retry-after': '5' } } });
      }
      return list(args);
    };
    if (phase === 'lookup') actions.cancelWorkflowRun = async ({ run_id }) => {
      h.calls.push(['cancel', run_id, elapsed]);
      h.rows.get(run_id).status = 'completed';
    };
    await h.run();
    assert.deepEqual(reads.filter(([id, time]) => id === 720 && time >= at), [[720, at], [720, at + 10000]]);
    assert.deepEqual(h.calls, phase === 'lookup' ? [['cancel', 721, 15000], ['cancel', 720, 20000]] :
      [['cancel', 720, 10000], ['cancel', 721, 10000], ['force', 721, 135000], ['force', 720, 140000]]);
  }
});

test('global read recovery shares its budget with final identity cooldown', async () => {
  for (const status of [404, 503]) {
    let elapsed = 0, injected = false;
    const h = coverageHarness({ children: [], tick(_rows, _parent, now) { elapsed = now; } });
    addShortCoverageWorker(h, 712);
    h.rows.set(713, h.child(713, 1, 'idc'));
    const actions = h.options.github.rest.actions, list = actions.listJobsForWorkflowRunAttempt;
    const reads = [];
    actions.listJobsForWorkflowRunAttempt = async args => {
      reads.push(elapsed);
      if (!injected) {
        injected = true;
        throw Object.assign(new Error('rate limited'), { status: 429, response: { headers: { 'retry-after': '5' } } });
      }
      if (elapsed === 135000) {
        throw Object.assign(new Error('not ready'), { status, response: { headers: { 'retry-after': '10' } } });
      }
      return list(args);
    };
    await assert.rejects(h.run(), /712:.*Retry-After.*budget/, `HTTP ${status}`);
    assert.deepEqual(reads.slice(-2), [125000, 135000], `HTTP ${status}`);
    assert.deepEqual(h.calls, [['cancel', 712, 15000], ['cancel', 713, 15000], ['force', 713, 135000]],
      `HTTP ${status}`);
  }
});

test('primary rate reset and Retry-After both constrain global read recovery', async () => {
  for (const resetAfter of [6, 60]) {
    let elapsed = 0, reads = 0;
    const h = coverageHarness({ children: [], tick(_rows, _parent, now) { elapsed = now; } });
    h.rows.set(714, h.child(714, 0, 'cs'));
    const actions = h.options.github.rest.actions, original = actions.listWorkflowRuns;
    const realNow = Date.now;
    Date.now = () => 1_000_000 + elapsed;
    actions.listWorkflowRuns = async args => {
      reads++;
      if (reads === 1) throw Object.assign(new Error('rate limited'), {
        status: 429, response: { headers: { 'retry-after': '5', 'x-ratelimit-remaining': '0',
          'x-ratelimit-reset': String(1000 + resetAfter) } },
      });
      return original(args);
    };
    try {
      if (resetAfter > 10) await assert.rejects(h.run(), /rate limited/);
      else await h.run();
    } finally {
      Date.now = realNow;
    }
    assert.equal(reads, resetAfter > 10 ? 1 : 4);
    assert.deepEqual(h.calls.filter(([op]) => op === 'cancel'), resetAfter > 10 ? [] : [['cancel', 714, 16000]]);
  }
});

test('persistent global throttling backs off without exhausting the API', async () => {
  let elapsed = 0;
  const h = coverageHarness({ children: [], tick(_rows, _parent, now) { elapsed = now; } });
  h.rows.set(722, h.child(722, 0, 'cs', { display_title: 'GROUP0' }));
  const reads = [];
  h.options.github.rest.actions.listJobsForWorkflowRunAttempt = async () => {
    reads.push(elapsed);
    throw Object.assign(new Error('rate limited'), { status: 429, response: { headers: { 'retry-after': '5' } } });
  };
  await assert.rejects(h.run(), /rate limited/);
  assert.deepEqual(reads, [10000, 15000]);
  assert.deepEqual(h.calls, []);
});

test('a cancellation conflict that exhausts quota waits before confirming the worker', async () => {
  let elapsed = 0;
  const h = coverageHarness({ children: [], tick(_rows, _parent, now) { elapsed = now; } });
  h.rows.set(723, h.child(723, 0, 'cs'));
  const actions = h.options.github.rest.actions, get = actions.getWorkflowRun;
  const reads = [], realNow = Date.now;
  Date.now = () => 1_000_000 + elapsed;
  actions.getWorkflowRun = async args => {
    if (h.calls.length) {
      reads.push(elapsed);
      h.rows.get(723).status = 'completed';
    }
    return get(args);
  };
  actions.cancelWorkflowRun = async ({ run_id }) => {
    h.calls.push(['cancel', run_id, elapsed]);
    throw Object.assign(new Error('conflict'), { status: 409, response: { headers: {
      'retry-after': '5', 'x-ratelimit-remaining': '0', 'x-ratelimit-reset': '1016',
    } } });
  };
  try { await h.run(); } finally { Date.now = realNow; }
  assert.deepEqual(reads, [16000, 26000]);
  assert.deepEqual(h.calls, [['cancel', 723, 10000]]);
});

test('superseded and closed-run discovery recover from a bounded global throttle', async () => {
  for (const h of [harness(), closedHarness()]) {
    const actions = h.options.github.rest.actions, original = actions.listWorkflowRuns;
    let reads = 0;
    actions.listWorkflowRuns = async args => {
      if (reads++ === 0) throw Object.assign(new Error('rate limited'), {
        status: 429, response: { headers: { 'retry-after': '5' } },
      });
      return original(args);
    };
    await h.run();
    assert.ok(reads > 1);
    assert.deepEqual(h.calls, [['cancel', 100, 5000], ['force', 100, 125000]]);
  }
});

test('temporarily missing or incomplete identity during grace does not fail a completed teardown', async () => {
  for (const issue of ['missing', 'incomplete']) {
    let elapsed = 0;
    const h = coverageHarness({ children: [], tick(rows, _parent, now) {
      elapsed = now;
      if (now === 20000 && issue === 'missing') rows.get(724).fixtureJobs = [];
      if (now === 30000) rows.get(724).status = 'completed';
    } });
    const run = h.child(724, 1, 'idc');
    h.rows.set(724, { ...run, display_title: 'GROUP1', fixtureJobs: [{
      name: run.display_title + ' / Run identity', run_id: 724, run_attempt: 1,
      status: 'completed', conclusion: 'skipped',
    }] });
    const actions = h.options.github.rest.actions, list = actions.listJobsForWorkflowRunAttempt;
    actions.listJobsForWorkflowRunAttempt = async args => {
      const response = await list(args);
      if (issue === 'incomplete' && elapsed === 20000) response.data.total_count++;
      return response;
    };
    await h.run();
    assert.deepEqual(h.calls, [['cancel', 724, 10000]]);
  }
});

test('cancellation conflict with incomplete identity enters grace without repeating or forcing blindly', async () => {
  for (const persistent of [false, true]) {
    const h = coverageHarness({ children: [], tick(rows, _parent, elapsed) {
      if (!persistent && elapsed === 20000) rows.get(725).status = 'completed';
    } });
    const run = h.child(725, 0, 'cs');
    h.rows.set(725, { ...run, display_title: 'GROUP0', fixtureJobs: [{
      name: run.display_title + ' / Run identity', run_id: 725, run_attempt: 1,
      status: 'completed', conclusion: 'skipped',
    }] });
    const actions = h.options.github.rest.actions, list = actions.listJobsForWorkflowRunAttempt;
    let reads = 0;
    actions.listJobsForWorkflowRunAttempt = async args => {
      const response = await list(args);
      if (++reads > 1) response.data.total_count++;
      return response;
    };
    actions.cancelWorkflowRun = async ({ run_id }) => {
      h.calls.push(['cancel', run_id, 10000]);
      throw Object.assign(new Error('cancellation already requested'), { status: 409 });
    };
    if (persistent) {
      await assert.rejects(h.run(), /725: Incomplete coverage worker identity/);
    } else {
      await h.run();
    }
    assert.deepEqual(h.calls, [['cancel', 725, 10000]]);
  }
});

test('metadata cooldown after a cancellation conflict retains the worker in grace', async () => {
  for (const method of ['getWorkflowRun', 'listJobsForWorkflowRunAttempt']) {
    let elapsed = 0;
    const h = coverageHarness({ children: [], tick(rows, _parent, now) {
      elapsed = now;
      if (now === 20000) rows.get(725).status = 'completed';
    } });
    addShortCoverageWorker(h, 725);
    const actions = h.options.github.rest.actions, original = actions[method];
    const reads = [];
    actions[method] = async args => {
      reads.push(elapsed);
      if (reads.length === 2) {
        throw Object.assign(new Error('metadata temporarily unavailable'), {
          status: 503, response: { headers: { 'retry-after': '5' } },
        });
      }
      return original(args);
    };
    actions.cancelWorkflowRun = async ({ run_id }) => {
      h.calls.push(['cancel', run_id, elapsed]);
      throw Object.assign(new Error('cancellation already requested'), { status: 409 });
    };
    await h.run();
    assert.deepEqual(reads, method === 'getWorkflowRun' ? [10000, 10000, 20000] : [10000, 10000], method);
    assert.deepEqual(h.calls, [['cancel', 725, 10000]], method);
  }
});

test('a deferred short worker is not cancelled if the parent no longer matches', async () => {
  const h = coverageHarness({ children: [], tick(rows, parent, elapsed) {
    if (elapsed !== 15000) return;
    parent.head_sha = 'f'.repeat(40);
    rows.get(723).fixtureJobs[0].status = 'completed';
    rows.get(723).fixtureJobs[0].conclusion = 'skipped';
  } });
  const run = h.child(723, 0, 'cs');
  h.rows.set(723, { ...run, display_title: 'GROUP0', fixtureJobs: [{
    name: run.display_title + ' / Run identity', run_id: 723, run_attempt: 1,
    status: 'queued', conclusion: null,
  }] });
  await h.run();
  assert.deepEqual(h.calls, []);
});

test('admitted worker absent from all list scans is cancelled by its paginated receipt', async () => {
  const h = coverageHarness({ listed: (_run, elapsed) => elapsed >= 15000,
    receipts: [...Array(100).fill('irrelevant'), 'coverage-admit-701', 'coverage-admit-701'],
    tick(rows, _p, elapsed) { if (elapsed === 20000) rows.get(701).status = 'completed'; } });
  await h.run();
  assert.deepEqual(h.calls, [['cancel', 701, 10000]]);
});

test('receipt names cannot authorize cancellation of unrelated runs', async () => {
  const receipts = ['coverage-admit-404', 'coverage-admit-801', 'coverage-admit-802',
    'coverage-admit-803', 'coverage-admit-804', 'coverage-admit-0700', 'coverage-admit-700-extra',
    'coverage-admit-9007199254740992'];
  const h = coverageHarness({ receipts, listed: () => false });
  const base = h.child(700, 0, 'cs');
  for (const [id, change] of [[801, { display_title: base.display_title.replace('600/2/', '600/1/') }],
    [802, { workflow_id: 99 }], [803, { status: 'completed' }],
    [804, { display_title: base.display_title.replace('600/2/', '602/2/') }]]) {
    h.rows.set(id, { ...base, id, ...change });
  }
  await h.run();
  assert.deepEqual(h.calls, []);
});

test('receipt and listing identify the same child only once', async () => {
  const h = coverageHarness({ receipts: ['coverage-admit-701'] });
  await h.run();
  assert.equal(h.calls.filter(([action, id]) => action === 'cancel' && id === 701).length, 1);
});

test('an unreadable old receipt does not strand an admitted current worker', async () => {
  const h = coverageHarness({ listed: () => false,
    receipts: ['coverage-admit-800', 'coverage-admit-701'] });
  const actions = h.options.github.rest.actions;
  const get = actions.getWorkflowRun;
  actions.getWorkflowRun = async args => {
    if (args.run_id === 800) throw Object.assign(new Error('old receipt unavailable'), { status: 502 });
    return get(args);
  };
  await assert.rejects(h.run(), /800: old receipt unavailable/);
  assert.deepEqual(h.calls, [['cancel', 701, 10000], ['force', 701, 130000]]);
});

test('a worker API failure during cancellation, grace or escalation does not block its sibling', async () => {
  for (const stage of ['cancel', 'poll', 'force']) {
    const h = coverageHarness();
    const actions = h.options.github.rest.actions;
    const api = stage === 'force' ? h.options.github : actions;
    const method = { cancel: 'cancelWorkflowRun', poll: 'getWorkflowRun', force: 'request' }[stage];
    const original = api[method];
    api[method] = async (...args) => {
      if (args.at(-1).run_id === 700 && (stage !== 'poll' || h.calls.length > 0)) {
        throw new Error('worker API unavailable');
      }
      return original(...args);
    };
    await assert.rejects(h.run(), /worker API unavailable/);
    assert.deepEqual(h.calls.filter(([, id]) => id === 701),
      [['cancel', 701, 10000], ['force', 701, 130000]], stage);
    assert.ok(!h.calls.some(([kind, id]) => kind === 'force' && id === 700), stage);
  }
});

test('a common parent failure stops cleanup without repeating the shared read', async () => {
  for (const phase of ['initial', 'next worker', 'conflict', 'grace', 'force', 'force conflict']) {
    for (const status of [403, 503]) {
      let elapsed = 0, failures = 0;
      const h = coverageHarness({ tick(_rows, _parent, now) { elapsed = now; } });
      const actions = h.options.github.rest.actions, parent = actions.getWorkflowRunAttempt;
      const expectedError = Object.assign(new Error('cannot verify parent'), {
        status, response: { headers: status === 503 ? { 'retry-after': '120' } : {} },
      });
      if (phase === 'conflict') actions.cancelWorkflowRun = async ({ run_id }) => {
        h.calls.push(['cancel', run_id, elapsed]);
        throw Object.assign(new Error('already cancelling'), { status: 409 });
      };
      if (phase === 'force conflict') h.options.github.request = async (_route, { run_id }) => {
        h.calls.push(['force', run_id, elapsed]);
        throw Object.assign(new Error('already cancelling'), { status: 409 });
      };
      actions.getWorkflowRunAttempt = async args => {
        const shouldFail = phase === 'initial' ? elapsed >= 10000 :
          phase === 'grace' ? elapsed >= 20000 :
          phase.startsWith('force') ? h.calls.some(([op]) => op === 'force') : h.calls.length > 0;
        if (shouldFail) { failures++; throw expectedError; }
        return parent(args);
      };
      await assert.rejects(h.run(), error => error === expectedError, `${phase} HTTP ${status}`);
      assert.equal(failures, 1, `${phase} HTTP ${status}`);
      const expected = phase === 'initial' ? [] : phase === 'next worker' || phase === 'conflict' ?
        [['cancel', 700, 10000]] : [['cancel', 700, 10000], ['cancel', 701, 10000],
          ...(phase.startsWith('force') ? [['force', 700, 130000]] : [])];
      assert.deepEqual(h.calls, expected, `${phase} HTTP ${status}`);
    }
  }
});

test('a throttled common parent is rechecked before cleanup resumes', async () => {
  for (const phase of ['initial', 'conflict', 'grace', 'force', 'force conflict']) {
    for (const outcome of ['recover', 'parent changed', 'budget exhausted']) {
      let elapsed = 0, injected = false;
      const h = coverageHarness({ tick(_rows, parent, now) {
        elapsed = now;
        if (injected && outcome === 'parent changed') parent.status = 'in_progress';
      } });
      const actions = h.options.github.rest.actions, parent = actions.getWorkflowRunAttempt;
      const reads = [];
      if (phase === 'conflict') actions.cancelWorkflowRun = async ({ run_id }) => {
        h.calls.push(['cancel', run_id, elapsed]);
        if (run_id === 700) throw Object.assign(new Error('already cancelling'), { status: 409 });
      };
      if (phase === 'force conflict') {
        const request = h.options.github.request;
        h.options.github.request = async (...args) => {
          await request(...args);
          if (args[1].run_id === 700) {
            h.rows.get(700).status = 'completed';
            throw Object.assign(new Error('already completed'), { status: 409 });
          }
        };
      }
      actions.getWorkflowRunAttempt = async args => {
        const shouldThrottle = phase === 'initial' ? elapsed >= 10000 :
          phase === 'conflict' ? h.calls.length > 0 : phase === 'grace' ? elapsed >= 20000 :
            h.calls.some(([op]) => op === 'force');
        if (!injected && shouldThrottle) {
          injected = true;
          reads.push(elapsed);
          throw Object.assign(new Error('parent rate limited'), { status: 429,
            response: { headers: { 'retry-after': outcome === 'budget exhausted' ? '120' : '5' } } });
        }
        if (injected) reads.push(elapsed);
        return parent(args);
      };
      if (outcome === 'budget exhausted') await assert.rejects(h.run(), /parent rate limited/);
      else await h.run();
      assert.ok(injected, `${phase} ${outcome}`);
      if (outcome === 'budget exhausted') assert.equal(reads.length, 1, phase);
      else assert.equal(reads[1] - reads[0], 5000, phase);
      const before = phase === 'initial' ? [] : phase === 'conflict' ? [['cancel', 700, 10000]] :
        [['cancel', 700, 10000], ['cancel', 701, 10000],
          ...(phase.startsWith('force') ? [['force', 700, 130000]] : [])];
      if (outcome !== 'recover') assert.deepEqual(h.calls, before, `${phase} ${outcome}`);
      else {
        assert.deepEqual(h.calls.filter(([op]) => op === 'cancel').map(([, id]) => id), [700, 701], phase);
        assert.deepEqual(h.calls.filter(([op]) => op === 'force').map(([, id]) => id), [700, 701], phase);
      }
    }
  }
});

test('failed discovery does not strand a verified child, or report successful cleanup', async () => {
  for (const api of ['listWorkflowRuns', 'listWorkflowRunArtifacts']) {
    const h = coverageHarness({ receipts: ['coverage-admit-701'] });
    h.options.github.rest.actions[api] = async () => { throw new Error('discovery unavailable'); };
    await assert.rejects(h.run(), /discovery unavailable/);
    assert.equal(h.calls.filter(([action, id]) => action === 'cancel' && id === 701).length, 1);
  }
});

test('standby cleanup excludes other parent attempts, heads, workflows and reruns', async () => {
  const h = coverageHarness({ children: [] });
  const base = h.child(700, 0, 'cs');
  const others = [
    { display_title: base.display_title.replace('/2/0/', '/1/0/') },
    { display_title: base.display_title.replace(' / 600/', ' / 601/') },
    { display_title: base.display_title.replace('a'.repeat(40), 'c'.repeat(40)) },
    { workflow_id: 99 }, { path: '.github/workflows/other.yaml' },
    { event: 'push' }, { head_branch: 'weilu-runner-test' }, { run_attempt: 2 },
    { status: 'completed' },
  ];
  others.forEach((override, index) => h.rows.set(800 + index, { ...base, id: 800 + index, ...override }));
  await h.run();
  assert.deepEqual(h.calls, []);
});

test('standby cleanup catches late-indexed child and avoids escalating finished child', async () => {
  const h = coverageHarness({ children: [], tick(rows, _parent, elapsed) {
    if (elapsed === 5000) rows.set(700, h.child(700, 0, 'cs'));
    if (elapsed === 20000) rows.get(700).status = 'completed';
  } });
  await h.run();
  assert.deepEqual(h.calls, [['cancel', 700, 10000]]);
});

test('standby cleanup fails closed for active or mismatched parent attempt', async () => {
  for (const override of [{ status: 'in_progress', conclusion: null },
    { event: 'push' }, { path: '.github/workflows/other.yaml' }]) {
    const h = coverageHarness({ parentOverride: override });
    await assert.rejects(h.run(), /identity mismatch/);
    assert.deepEqual(h.calls, []);
  }
  const stale = coverageHarness();
  stale.options.context.payload.workflow_run.run_attempt = 1;
  await assert.rejects(stale.run(), /identity mismatch/);
  assert.deepEqual(stale.calls, []);
});
