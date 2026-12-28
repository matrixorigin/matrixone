// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
'use strict';

const assert = require('node:assert/strict');
const { test } = require('node:test');
const { execFileSync } = require('node:child_process');
const fs = require('node:fs');
const path = require('node:path');
const { tmpdir } = require('node:os');
const { runInNewContext } = require('node:vm');
const { controller, admit, publish } = require('./external-ci.cjs');
const { verifyResults } = require('./change-scope.cjs');
const { proveSync } = require('./sync-proof.cjs');

const base = 'a'.repeat(40), head = 'b'.repeat(40), after = 'c'.repeat(40);
const user = { type: 'User', id: 7, login: 'reviewer' };
const bot = { type: 'Bot', id: 37929162, login: 'mergify[bot]' };
const contributor = { id: 22, login: 'fork', type: 'User' };
const created = '2026-12-26T10:01:01Z';

function fixture() {
  const repository = { id: 8, default_branch: 'main', full_name: 'pilot/test', private: false };
  const pr = { number: 2, user: contributor, state: 'open', draft: false, base: { ref: 'main', sha: base, repo: repository },
    head: { sha: head, ref: 'topic', repo: { id: 22, owner: contributor, name: 'test' } } };
  const issue = { number: 2, url: 'https://api.github.com/repos/pilot/test/issues/2', pull_request: {} };
  const comment = { id: 'IC_11', body: '/ok-to-test ' + head, author: { databaseId: user.id },
    issue: { number: 2, repository: { databaseId: 8 } }, createdAt: created, updatedAt: created, lastEditedAt: null };
  const payload = { repository, action: 'created', sender: user, issue, comment: {
    node_id: comment.id, body: comment.body, user, created_at: created, updated_at: created, issue_url: issue.url } };
  const context = { eventName: 'issue_comment', payload, repo: { owner: 'pilot', repo: 'test' }, runId: 31 };
  const checks = [], signals = [], receipts = new Map();
  const access = { permission: 'write', user };
  const timeline = { pageInfo: { hasNextPage: false }, nodes: [] };
  const api = {
    pulls: { get: () => ({ data: structuredClone(pr) }) },
    repos: {
      compareCommitsWithBasehead: () => ({ data: { status: 'diverged' } }),
      getCollaboratorPermissionLevel: ({ username }) => ({ data: username === contributor.login ?
        { user: contributor, permission: 'read' } : access }),
      getCommit: ({ ref }) => ({ data: { sha: ref, author: bot, committer: { id: 19864447 },
        commit: { verification: { verified: true, reason: 'valid' } } } }),
    },
    checks: {
      create: args => {
        if (args.name === 'External CI request') {
          const data = { ...args, app: { id: 15368 }, id: 101 + signals.length };
          signals.push(data);
          return { data };
        }
        checks.push({ ...args, app: { id: 15368 }, id: checks.length + 1 });
      },
      update: args => Object.assign(signals.find(s => s.id === args.check_run_id), args),
      listForRef: ({ ref, page, per_page, check_name }) => {
        const rows = [...signals, ...checks].filter(c => c.head_sha === ref && c.name === check_name);
        return { data: { total_count: rows.length, check_runs: rows.slice((page - 1) * per_page, page * per_page) } };
      },
    },
    actions: {
      listWorkflowRuns: ({ workflow_id, event, head_sha }) => {
        assert.equal(event, 'pull_request_target');
        if (workflow_id === 'entrypoint.yaml' || workflow_id === 'external-ci-admission.yml')
          return { data: { total_count: 0, workflow_runs: [] } };
        assert.equal(workflow_id, 'approved-pr-ci.yml');
        const runs = signals.filter(s => s.head_sha === head_sha).map(s => ({
          event, head_sha, id: s.id - 11, run_attempt: 1, status: s.status,
          display_title: 'CI label 2 ' + head_sha, created_at: s.started_at,
          path: '.github/workflows/approved-pr-ci.yml', repository,
          actor: bot, head_repository: pr.head.repo, head_branch: pr.head.ref,
        }));
        return { data: { total_count: runs.length, workflow_runs: runs } };
      },
      getWorkflowRun: ({ run_id }) => ({ data: { id: run_id, status: 'completed', repository,
        created_at: created, actor: run_id === 31 ? user : bot, path: '.github/workflows/external-ci-admission.yml',
        head_branch: 'main', run_attempt: 1, event: run_id === 31 ? 'issue_comment' : 'pull_request_target',
        conclusion: 'success' } }),
      listJobsForWorkflowRun: ({ run_id }) => ({ data: { jobs: [{ name: 'Admission receipt', conclusion: 'success',
        steps: [{ name: 'Confirm ' + receipts.get(run_id), conclusion: 'success' }] }] } }),
    },
  };
  const github = { rest: api, graphql(query, args) {
    if (query.includes('query Command')) {
      assert.equal(args.id, comment.id);
      return { node: comment };
    }
    assert.match(query, /timelineItems.*since: .since.*itemTypes/);
    assert.equal(args.number, 2);
    assert.equal(Date.parse(args.since), Date.parse(comment.createdAt) - 1000);
    return { repository: { pullRequest: { timelineItems: timeline } } };
  } };
  const options = { github, context,
    env: { GITHUB_RUN_ATTEMPT: '1', GITHUB_REF: 'refs/heads/main', FORK_CI_REPOSITORY: '8', GITHUB_ACTOR_ID: String(user.id) },
    core: { notice() {}, setOutput(key, value) { assert.equal(key, 'receipt'); receipts.set(context.runId, value); } },
    now: () => Date.parse(created) + 1000, wait: async () => {}, proof: () => 'merge' };
  function sync(next = after) {
    const before = pr.head.sha;
    pr.head.sha = next;
    context.runId++;
    options.env.GITHUB_ACTOR_ID = String(bot.id);
    context.eventName = 'pull_request_target';
    context.payload = { repository, action: 'synchronize', pull_request: structuredClone(pr),
      before, after: next, sender: bot };
  }
  function label(runId = 90, event = {}) {
    const payload = { repository, action: 'labeled', pull_request: structuredClone(pr),
      sender: bot, label: { name: 'ci:run-approved' }, ...event };
    return admit({ ...options, env: { ...options.env, GITHUB_ACTOR_ID: String(payload.sender.id) },
      context: { ...context, eventName: 'pull_request_target', payload, runId } });
  }
  return { run: () => controller(options), sync, label, signals, options, context, api, checks, receipts, pr,
    timeline, access, comment, event: payload.comment };
}

function writerPR({ action = 'opened', internal = false, owner = user, author = user, sender = user } = {}) {
  const f = fixture();
  const repository = f.pr.base.repo;
  repository.full_name = 'matrixorigin/matrixone';
  f.pr.user = author;
  f.pr.head.repo = internal ? repository : { ...f.pr.head.repo, owner };
  f.context.eventName = 'pull_request_target';
  f.context.payload = { repository, action, sender, pull_request: structuredClone(f.pr),
    ...(action === 'synchronize' ? { before: '1'.repeat(40), after: head } : {}) };
  f.options.env.GITHUB_ACTOR_ID = String(sender.id);
  f.options.wait = async () => assert.fail('unexpected receipt wait');
  const get = f.api.actions.getWorkflowRun;
  f.api.actions.getWorkflowRun = args => {
    const { data } = get(args);
    data.event = 'pull_request_target';
    return { data };
  };
  return { ...f, route: () => admit(f.options) };
}

for (const internal of [true, false]) {
  for (const action of ['opened', 'synchronize']) {
    test('writer ' + action + (internal ? ' on a base branch' : ' from a personal fork') + ' uses native CI', async () => {
      const f = writerPR({ internal, action });
      assert.equal(await f.route(), 'writer:' + f.pr.head.sha);
      await f.run();
      const grant = JSON.parse(f.checks[0].output.summary);
      assert.equal(grant.route, 'writer');
      assert.equal(grant.head, head);
      assert.equal(grant.user, user.id);
      f.options.env.GITHUB_RUN_ATTEMPT = '2';
      assert.equal(await f.route(), 'writer:' + f.pr.head.sha);
      f.access.permission = 'read';
      assert.equal(await f.route(), '');
    });
  }
}

for (const [name, change] of Object.entries({
  'external author with a safe label': { author: contributor, owner: contributor, sender: contributor },
  'maintainer updating an external fork': { author: contributor, owner: contributor, action: 'synchronize' },
  'third-party push to a writer fork': { sender: contributor, action: 'synchronize' },
  'writer opening another user’s branch': { owner: contributor },
  'unprivileged user on the base repository': { internal: true, sender: contributor },
})) test(name + ' cannot start privileged jobs', async () => {
  const f = writerPR(change);
  f.pr.labels = [{ name: 'safe-to-test' }];
  assert.equal(await f.route(), '');
  await f.run();
  assert.equal(f.checks.length, 0);
});

test('a read-only collaborator cannot authorize their own fork on the control runner', async () => {
  const f = writerPR({ action: 'synchronize' });
  f.context.payload.pull_request.author_association = 'COLLABORATOR';
  f.access.permission = 'read';
  assert.equal(await f.route(), '');
  await f.run();
  assert.equal(f.checks.length, 0);
  assert.equal(f.receipts.size, 0);
});

test('admission confirms the receipt on the deciding runner', () => {
  const workflow = fs.readFileSync(path.join(__dirname, '../workflows/external-ci-admission.yml'), 'utf8');
  assert.deepEqual(workflow.split('\njobs:\n')[1].match(/^  [\w-]+:$/gm), ['  decide:']);
  assert.match(workflow, /^    name: Admission receipt$/m);
  assert.match(workflow, /^      - name: Confirm \$\{\{ steps\.admit\.outputs\.receipt \|\| 'admission' \}\}$/m);
  assert.match(workflow, /^        if: steps\.admit\.outputs\.receipt != ''$/m);
});

test('a static receipt check requires the exact successful proof step', async () => {
  for (const change of [
    job => { job.name = 'decide'; },
    job => { job.conclusion = 'skipped'; },
    job => { delete job.steps; },
    job => { job.steps[0].name += 'x'; },
    job => { job.steps[0].conclusion = 'skipped'; },
  ]) {
    const f = fixture();
    await f.run();
    const list = f.api.actions.listJobsForWorkflowRun;
    f.api.actions.listJobsForWorkflowRun = args => {
      const result = list(args);
      change(result.data.jobs[0]);
      return result;
    };
    await assert.rejects(f.label(), /Missing controller receipt/);
  }
});

test('a comment cannot start a second pipeline for the writer’s own revision', async () => {
  const f = fixture();
  f.pr.user = f.pr.head.repo.owner = user;
  await assert.rejects(f.run(), /external fork/);
  assert.equal(f.checks.length, 0);
});

function forkUpdate(f, change = {}) {
  const ref = f.pr.head.sha;
  const list = f.api.actions.listWorkflowRuns;
  f.api.actions.listWorkflowRuns = args => {
    const { data } = list(args);
    if (args.workflow_id === 'entrypoint.yaml' && args.head_sha === ref) {
      data.workflow_runs.push({ id: 80, event: 'pull_request_target', path: '.github/workflows/entrypoint.yaml',
        repository: f.pr.base.repo, head_repository: f.pr.head.repo, head_branch: f.pr.head.ref,
        head_sha: ref, display_title: 'PR #2 synchronize · reviewed change', actor: contributor,
        status: 'completed', run_attempt: 1, ...change });
      data.total_count++;
    }
    return { data };
  };
}

test('a helper push to a writer fork requires the ordinary external approval for that revision', async () => {
  const f = fixture();
  f.pr.user = f.pr.head.repo.owner = user;
  const helper = { type: 'User', login: 'helper', id: 51 };
  const event = { action: 'synchronize', repository: f.pr.base.repo, sender: helper,
    pull_request: structuredClone(f.pr), before: base, after: head };
  const submission = { ...f.options, env: { ...f.options.env, GITHUB_ACTOR_ID: '51' },
    context: { ...f.context, eventName: 'pull_request_target', payload: event, runId: 80 } };
  assert.equal(await admit(submission), '');
  forkUpdate(f, { actor: helper });
  await f.run();
  assert.equal(await f.label(), 'external:' + head);
  assert.equal(await admit(submission), '');
  assert.equal(await f.label(90, { action: 'ready_for_review', sender: user }), '');
  f.sync();
  await f.run();
  assert.equal(await admit(f.options), 'external:' + after);
  f.comment.lastEditedAt = created;
  await assert.rejects(admit(f.options), /unedited/);
});

function renew(f, command, time) {
  const runId = f.context.runId + 1;
  Object.assign(f.context, command, { runId });
  f.options.env.GITHUB_ACTOR_ID = String(user.id);
  const body = '/ok-to-test ' + f.pr.head.sha;
  Object.assign(f.comment, { id: 'IC_12', createdAt: time, updatedAt: time, body });
  Object.assign(f.context.payload.comment, { node_id: f.comment.id, created_at: time, updated_at: time, body });
  const get = f.api.actions.getWorkflowRun;
  f.api.actions.getWorkflowRun = args => args.run_id === runId ?
    { data: { ...get(args).data, actor: user, event: 'issue_comment' } } : get(args);
}

for (const expiry of ['before', 'during', 'after']) {
  test('helper approval expiring ' + expiry + ' a merge requires a new command for the merged SHA', async () => {
    const f = fixture();
    const command = structuredClone(f.context);
    f.pr.user = f.pr.head.repo.owner = user;
    forkUpdate(f);
    await f.run();
    const tomorrow = new Date(Date.parse(created) + 86400000).toISOString();
    let now = f.options.now();
    f.options.now = () => now;
    const expire = () => { now = Date.parse(tomorrow) + 1000; };
    f.sync();
    if (expiry === 'before') expire();
    if (expiry === 'during') f.options.proof = () => { expire(); return 'merge'; };
    await f.run();
    const merged = JSON.parse(f.checks.at(-1).output.summary);
    assert.equal(merged.issued, Date.parse(created));
    assert.equal(merged.historyOnly, expiry !== 'after');
    if (expiry === 'after') {
      assert.equal(await admit(f.options), 'external:' + after);
      expire();
      await assert.rejects(admit(f.options), /expired/);
    } else {
      assert.equal(await admit(f.options), '');
      assert.equal(await f.label(90, { action: 'reopened', sender: user }), '');
    }

    renew(f, command, tomorrow);
    const receipt = f.receipts.get(32);
    f.receipts.delete(32);
    await assert.rejects(f.run(), /receipt/);
    assert.equal(f.signals.length, 1);
    f.receipts.set(32, receipt);
    await f.run();
    assert.equal(await f.label(91), 'external:' + after);
    const renewed = JSON.parse(f.checks.at(-1).output.summary);
    assert.equal(renewed.issued, Date.parse(tomorrow));
    assert.equal(renewed.depth, 0);
    assert.equal(renewed.original, after);
  });
}

test('helper merges beyond eight can prove the source but cannot extend the approval', async () => {
  const f = fixture();
  const command = structuredClone(f.context);
  f.pr.user = f.pr.head.repo.owner = user;
  forkUpdate(f);
  await f.run();
  for (let i = 0; i < 8; i++) {
    f.sync(String(i).repeat(40));
    await f.run();
  }
  assert.equal(await admit(f.options), 'external:' + f.pr.head.sha);
  for (const next of [after, 'd'.repeat(40)]) {
    f.sync(next);
    await f.run();
    assert.equal(await admit(f.options), '');
    assert.equal(JSON.parse(f.checks.at(-1).output.summary).historyOnly, true);
  }
  assert.equal(f.signals.length, 1);
  renew(f, command, new Date(f.options.now()).toISOString());
  await f.run();
  assert.equal(await f.label(91), 'external:' + f.pr.head.sha);
  f.sync('e'.repeat(40));
  await f.run();
  assert.equal(JSON.parse(f.checks.at(-1).output.summary).depth, 1);
  assert.equal(await admit(f.options), 'external:' + f.pr.head.sha);
});

test('expired helper provenance still requires every receipt, signature and clean merge', async () => {
  for (const invalidate of [
    f => f.receipts.clear(),
    f => { f.comment.lastEditedAt = created; },
    f => { f.api.repos.getCommit = () => ({ data: { sha: after, author: contributor, commit: {} } }); },
    f => { f.options.proof = () => 'rebase'; },
  ]) {
    const f = fixture();
    f.pr.user = f.pr.head.repo.owner = user;
    forkUpdate(f);
    await f.run();
    f.sync();
    f.options.now = () => Date.parse(created) + 86400000;
    invalidate(f);
    await assert.rejects(f.run());
    assert.equal(f.checks.length, 1);
  }
});

test('an automatic writer revision or unrelated run cannot enable a second route', async () => {
  for (const change of [
    { actor: user }, { actor: bot }, { actor: null }, { actor: { type: 'User' } },
    { display_title: 'PR #2 reopened · title' }, { display_title: 'PR #3 synchronize · title' },
    { display_title: 'PR 2 synchronize · title' }, { head_repository: { id: 8 } },
    { head_branch: 'unrelated' }, { head_sha: after }, { repository: { id: 9 } },
    { event: 'pull_request' }, { path: '.github/workflows/other.yml' },
  ]) {
    const f = fixture();
    f.pr.user = f.pr.head.repo.owner = user;
    forkUpdate(f, change);
    await assert.rejects(f.run(), /writer|external fork/);
    assert.equal(f.signals.length, 0);
  }
  const f = fixture();
  f.pr.user = f.pr.head.repo.owner = user;
  forkUpdate(f);
  forkUpdate(f, { id: 81, actor: user, display_title: 'PR #2 opened · title' });
  await assert.rejects(f.run(), /writer|external fork/);
  assert.equal(f.signals.length, 0);
});

test('an external submission with no original workflow can start ALL CI on the selected repository', async () => {
  const f = fixture();
  const repo = f.pr.base.repo;
  repo.full_name = 'matrixorigin/matrixone';
  f.context.payload.issue.url = f.event.issue_url = 'https://api.github.com/repos/matrixorigin/matrixone/issues/2';
  await f.run();
  assert.equal(JSON.parse(f.checks[0].output.summary).route, 'external');
  assert.equal(await f.label(), 'external:' + head);
  f.sync();
  await f.run();
  assert.equal(await admit(f.options), 'external:' + after);
  assert.equal(f.signals.length, 1);
});

test('an approval can start exactly the first matching Mergify run, even on retry', async () => {
  const f = fixture();
  await f.run();
  assert.equal(f.signals[0].conclusion, 'success');
  assert.equal(JSON.parse(f.checks[0].output.summary).entry, 90);
  assert.equal(await f.label(89), '');
  assert.equal(await f.label(90, { sender: user }), '');
  assert.equal(await f.label(90, { label: { name: 'safe-to-test' } }), '');
  assert.equal(await f.label(90, { action: 'unlabeled' }), '');
  await assert.rejects(f.label(91), /matching approval/);
  f.options.env.GITHUB_RUN_ATTEMPT = '2';
  assert.equal(await f.label(), 'external:' + head);
  f.access.permission = 'read';
  await assert.rejects(f.label(), /write access/);
  f.access.permission = 'write';
  f.comment.lastEditedAt = created;
  await assert.rejects(f.label(), /unedited/);
  f.comment.lastEditedAt = null;
  f.options.now = () => Date.parse(created) + 86400000;
  await assert.rejects(f.label(), /expired/);
});

test('label preflight waits for its own successful receipt without blocking the controller', async () => {
  const f = fixture();
  let polls = 0;
  f.options.wait = async () => {
    polls++;
    await controller({ ...f.options, wait: async () => {} });
  };
  assert.equal(await f.label(), 'external:' + head);
  assert.equal(polls, 1);
  f.receipts.clear();
  await assert.rejects(f.label(), /receipt/);
});

for (const [name, change] of Object.entries({
  'other workflow': r => { r.path = '.github/workflows/other.yml'; },
  'native workflow with a label title': r => { r.path = '.github/workflows/entrypoint.yaml'; },
  'approval workflow with a native title': r => { r.display_title = 'PR #2 synchronize · test'; },
  'different actor': r => { r.actor = user; },
  'wrong fork': r => { r.head_repository = { id: 9 }; },
  'wrong PR': r => { r.display_title = 'CI label 3 ' + head; },
  'late previous run': r => { r.created_at = created; },
  'rerun': r => { r.run_attempt = 2; },
  'completed run': r => { r.status = 'completed'; },
  'two matches': (r, data) => { data.workflow_runs.push({ ...r, id: 91 }); data.total_count++; },
  'incomplete history': (_, data) => { data.total_count++; },
})) test('no admission for ' + name + ' during label delivery', async () => {
  const f = fixture();
  const list = f.api.actions.listWorkflowRuns;
  f.api.actions.listWorkflowRuns = args => {
    const { data } = list(args);
    if (data.total_count) change(data.workflow_runs[0], data);
    return { data };
  };
  await assert.rejects(f.run(), /trigger CI|one new|Incomplete/);
  assert.equal(f.signals[0].conclusion, 'failure');
  assert.equal(f.checks.length, 0);
  assert.equal(f.receipts.size, 0);
});

function labelHistory(f, count, mutate = () => {}) {
  const list = f.api.actions.listWorkflowRuns;
  const ignored = Array.from({ length: count }, (_, i) => ({
    id: 1000 + i, event: 'pull_request_target', head_sha: head, status: 'completed',
    path: '.github/workflows/approved-pr-ci.yml', display_title: 'CI label ignored', actor: bot,
    repository: f.pr.base.repo, head_repository: f.pr.head.repo, head_branch: f.pr.head.ref,
  }));
  f.api.actions.listWorkflowRuns = args => {
    if (args.workflow_id !== 'approved-pr-ci.yml') return list(args);
    const rows = [...ignored, ...list(args).data.workflow_runs];
    const offset = ((args.page ?? 1) - 1) * args.per_page;
    const data = { total_count: rows.length, workflow_runs: rows.slice(offset, offset + args.per_page) };
    mutate(data, args.page);
    return { data };
  };
}

test('ordinary label history cannot hide a new approval or an active earlier run', async () => {
  for (const count of [99, 100, 101, 999]) {
    const f = fixture();
    labelHistory(f, count);
    await f.run();
    assert.equal(await f.label(), 'external:' + head);
  }
  const f = fixture();
  activeRun(f, 'CI label 2 ' + head);
  labelHistory(f, 100);
  await assert.rejects(f.run(), /previous CI request/);
  assert.equal(f.signals.length, 0);
});

test('incomplete, overlapping, changing or excessive label history grants nothing', async () => {
  for (const change of [
    data => { data.workflow_runs.pop(); },
    data => { data.workflow_runs[0].id = 1000; },
    data => { data.total_count++; },
  ]) {
    const f = fixture();
    labelHistory(f, 100, (data, page) => {
      if (page === 2) change(data);
    });
    await assert.rejects(f.run(), /history/);
    assert.equal(f.signals[0].conclusion, 'failure');
    assert.equal(f.receipts.size, 0);
  }
  const full = fixture();
  labelHistory(full, 1000);
  await assert.rejects(full.run(), /exceeds the admission limit/);
  assert.equal(full.signals[0].conclusion, 'failure');
  assert.equal(full.receipts.size, 0);
});

test('a missing wake-up fails within twelve polls, and an uncleared label blocks a second request', async () => {
  const f = fixture();
  let elapsed = 0;
  f.options.wait = async ms => { elapsed += ms; };
  f.api.actions.listWorkflowRuns = () => ({ data: { workflow_runs: [], total_count: 0 } });
  await assert.rejects(f.run(), /Mergify/);
  assert.equal(elapsed, 120000);
  assert.equal(f.signals[0].conclusion, 'failure');
  f.pr.labels = [{ name: 'ci:run-approved' }];
  await assert.rejects(f.run(), /label to clear/);
  assert.equal(f.signals.length, 1);
});

test('only stopped requests can be cleared and cleanup cannot itself authorize CI', async () => {
  const f = fixture();
  await f.run();
  f.signals[0].status = 'in_progress';
  f.checks.length = 0;
  f.receipts.clear();
  f.context.runId++;
  const get = f.api.actions.getWorkflowRun;
  f.api.actions.getWorkflowRun = args => ({ data: { ...get(args).data, status: 'in_progress' } });
  await assert.rejects(f.run(), /previous CI request/);
  assert.equal(f.signals[0].status, 'in_progress');
  f.api.actions.getWorkflowRun = get;
  await assert.rejects(f.run(), /Cleared a stopped/);
  assert.equal(f.signals[0].conclusion, 'cancelled');
  assert.equal(f.receipts.size, 0);
});

function activeRun(f, display_title) {
  const list = f.api.actions.listWorkflowRuns;
  f.api.actions.listWorkflowRuns = args => {
    const { data } = list(args);
    const workflow = display_title.startsWith('CI label ') ? 'approved-pr-ci.yml' : 'entrypoint.yaml';
    if (args.workflow_id !== workflow) return { data };
    data.workflow_runs.push({ id: 88, path: '.github/workflows/' + workflow, actor: bot,
      head_repository: f.pr.head.repo, repository: f.pr.base.repo, head_branch: f.pr.head.ref,
      head_sha: f.pr.head.sha, display_title, status: 'in_progress', event: 'pull_request_target' });
    data.total_count++;
    return { data };
  };
}

test('a fresh command can replace a waiting sync and only its selected run may start', async () => {
  const f = fixture();
  const command = structuredClone(f.context);
  f.sync();
  const sync = structuredClone(f.context);
  activeRun(f, 'PR #2 synchronize · merged main');
  Object.assign(f.context, command);
  f.options.env.GITHUB_ACTOR_ID = String(user.id);
  f.context.payload.comment.body = f.comment.body = '/ok-to-test ' + after;
  await f.run();
  assert.equal(await f.label(), 'external:' + after);
  Object.assign(f.context, sync);
  f.options.env.GITHUB_ACTOR_ID = String(bot.id);
  f.options.wait = async () => assert.fail('a late sync must yield immediately');
  await f.run();
  assert.equal(f.checks.length, 1);
  assert.equal(await admit(f.options), '');
  assert.equal(await f.label(), 'external:' + after);
});

test('a second comment cannot displace an active label run', async () => {
  const label = fixture();
  activeRun(label, 'CI label 2 ' + head);
  await assert.rejects(label.run(), /previous CI request/);
  assert.equal(label.signals.length, 0);
});

for (const failed of [false, true]) test(failed ?
  'a failed sync publisher does not block a fresh approval' :
  'a second comment cannot displace an admitted sync', async () => {
  const f = fixture();
  const command = structuredClone(f.context);
  await f.run();
  f.sync();
  await f.run();
  activeRun(f, 'PR #2 synchronize · merged main');
  Object.assign(f.context, command, { runId: 33 });
  f.options.env.GITHUB_ACTOR_ID = String(user.id);
  f.context.payload.comment.node_id = f.comment.id = 'IC_12';
  f.context.payload.comment.body = f.comment.body = '/ok-to-test ' + after;
  if (failed) {
    const get = f.api.actions.getWorkflowRun;
    f.api.actions.getWorkflowRun = args => ({ data: { ...get(args).data, conclusion: 'failure' } });
    await f.run();
    assert.equal(f.signals.length, 2);
    assert.equal(JSON.parse(f.checks.at(-1).output.summary).entry, 91);
  } else {
    await assert.rejects(f.run(), /previous CI request/);
    assert.equal(f.signals.length, 1);
  }
});

test('a head change or revoked command while the app is delivering cannot mint a receipt', async () => {
  for (const change of [
    f => { f.pr.head.sha = after; },
    f => { f.comment.lastEditedAt = created; },
    f => { f.access.permission = 'read'; },
  ]) {
    const f = fixture();
    f.options.wait = async () => change(f);
    await assert.rejects(f.run(), /changed|unedited|write access/);
    assert.equal(f.receipts.size, 0);
    assert.equal(f.checks.length, 0);
  }
});

test('new commits on main do not invalidate the tested head, but a rewritten base or a push does', async () => {
  for (const outside of [true, false]) {
    const f = outside ? fixture() : writerPR();
    await f.run();
    const event = { pull_request: structuredClone(f.pr) };
    const decision = () => outside ? f.label(90, event) : f.route();
    const admitted = await decision();
    assert.equal(admitted, (outside ? 'external:' : 'writer:') + head);
    f.pr.base.sha = after;
    let status = 'ahead';
    f.api.repos.compareCommitsWithBasehead = ({ basehead }) => {
      assert.equal(basehead, base + '...' + after);
      return { data: { status, merge_base_commit: { sha: base } } };
    };
    assert.equal(await decision(), admitted);
    status = 'diverged';
    await assert.rejects(decision(), /changed/);
    status = 'ahead';
    f.pr.head.sha = '1'.repeat(40);
    await assert.rejects(decision(), /changed/);
  }
});

function allowAdvance(f, from, to) {
  f.api.repos.compareCommitsWithBasehead = ({ basehead }) => {
    assert.equal(basehead, from + '...' + to);
    return { data: { status: 'ahead', merge_base_commit: { sha: from } } };
  };
}

for (const action of ['ready_for_review', 'reopened']) {
  test(action + ' reuses a writer submission only across a proven main advance', async () => {
    const f = writerPR();
    await f.run();
    f.pr.base.sha = after;
    f.context.payload.pull_request = structuredClone(f.pr);
    f.context.payload.action = action;
    await assert.rejects(f.route(), /base changed/);
    allowAdvance(f, base, after);
    assert.equal(await f.route(), 'writer:' + head);
  });
}

for (const sync of [false, true]) {
  test('main advancing during ' + (sync ? 'merge proof' : 'approval delivery') + ' preserves the event base', async () => {
    for (const valid of [true, false]) {
      const f = fixture();
      const nextBase = 'd'.repeat(40);
      if (valid) allowAdvance(f, base, nextBase);
      if (sync) {
        await f.run();
        f.sync();
        f.options.proof = () => { f.pr.base.sha = nextBase; return 'merge'; };
      } else {
        f.options.wait = async () => { f.pr.base.sha = nextBase; };
      }
      if (!valid) {
        await assert.rejects(f.run(), /base changed/);
        assert.equal(f.receipts.size, sync ? 1 : 0);
        continue;
      }
      await f.run();
      const grant = JSON.parse(f.checks.at(-1).output.summary);
      assert.equal(grant.base, base);
      assert.equal(grant.historyOnly, false);
      assert.equal(sync ? await admit(f.options) : await f.label(), 'external:' + f.pr.head.sha);
    }
  });
}

test('routing fails closed for missing input, wrong repository, stale PR or unavailable permissions', async () => {
  for (const mutate of [
    f => { delete f.options.env.FORK_CI_REPOSITORY; },
    f => { f.options.env.FORK_CI_REPOSITORY = '08'; },
    f => { f.pr.head.sha = after; },
    f => { f.pr.base.sha = after; },
    f => { f.pr.head.repo.id++; },
    f => { f.api.repos.getCollaboratorPermissionLevel = () => { throw Error('API unavailable'); }; },
  ]) {
    const f = writerPR();
    mutate(f);
    await assert.rejects(f.route());
    assert.equal(f.checks.length, 0);
  }
  const f = writerPR();
  f.options.env.GITHUB_ACTOR_ID = '777';
  assert.equal(await f.route(), '');
  await assert.rejects(f.run(), /actor/);
});

for (const action of ['reopened', 'ready_for_review']) {
  test(action + ' waits for the current submission and its completed receipt', async () => {
    const f = writerPR({ action: 'synchronize' });
    const submission = structuredClone(f.context.payload);
    f.context.payload.action = action;
    const get = f.api.actions.getWorkflowRun;
    let polls = 0;
    f.options.wait = async ms => {
      assert.equal(ms, 10000);
      if (++polls === 1) await controller({ ...f.options, context: { ...f.context, payload: submission } });
    };
    f.api.actions.getWorkflowRun = args => polls === 1 ?
      { data: { ...get(args).data, status: 'in_progress', conclusion: null } } : get(args);
    assert.equal(await f.route(), 'writer:' + f.pr.head.sha);
    assert.equal(polls, 2);
    assert.equal(f.checks.length, 1);
    f.receipts.clear();
    await assert.rejects(f.route(), /receipt/);
  });

  test(action + ' cannot acquire trust from the event or a stale submission', async () => {
    const f = writerPR({ action });
    let elapsed = 0;
    f.options.wait = async ms => { elapsed += ms; };
    await assert.rejects(f.route(), /Missing writer submission receipt/);
    assert.equal(elapsed, 240000);
    f.options.wait = async () => { f.pr.base.sha = after; };
    await assert.rejects(f.route(), /changed/);
    const g = writerPR();
    await g.run();
    g.context.payload.action = action;
    const get = g.api.actions.getWorkflowRun;
    g.api.actions.getWorkflowRun = args => ({ data: { ...get(args).data, status: 'queued', conclusion: null } });
    g.options.wait = async () => {
      g.access.permission = 'read';
      g.api.actions.getWorkflowRun = get;
    };
    await assert.rejects(g.route(), /write access/);
  });
}

function existingWriter(depth = 1, options) {
  const f = writerPR(options);
  const common = { event: 'pull_request_target', status: 'completed', run_attempt: 1,
    head_sha: head, head_branch: f.pr.head.ref, head_repository: f.pr.head.repo,
    repository: f.pr.base.repo, actor: user, created_at: created };
  const submission = { ...common, id: 11, path: '.github/workflows/external-ci-admission.yml',
    display_title: 'CI admission PR 2', conclusion: 'skipped' };
  const suite = { ...common, id: 12, path: '.github/workflows/entrypoint.yaml',
    display_title: 'PR 2 existing change', conclusion: 'success' };
  const runs = [submission, suite];
  f.api.actions.listWorkflowRuns = ({ workflow_id, head_sha }) => {
    const rows = runs.filter(r => r.path === '.github/workflows/' + workflow_id && r.head_sha === head_sha);
    return { data: { total_count: rows.length, workflow_runs: rows } };
  };
  const commits = new Map([[head, { sha: head, author: user }]]);
  for (let i = 0; i < depth; i++) {
    const before = f.pr.head.sha;
    f.pr.base.sha = (i + 1).toString(16).repeat(40);
    f.sync((i + 20).toString(16).repeat(20));
    const ref = f.pr.head.sha;
    commits.set(ref, { ...f.api.repos.getCommit({ ref }).data, parents: [{ sha: before }, { sha: f.pr.base.sha }] });
  }
  f.api.repos.getCommit = ({ ref }) => ({ data: commits.get(ref) });
  f.options.wait = async () => {};
  return { ...f, submission, suite, runs, commits };
}

test('a skipped writer submission and matching successful suite recover only the current sync', async () => {
  for (const depth of [1, 3, 8]) {
    const f = existingWriter(depth);
    f.options.wait = async () => assert.fail('the historical submission is already complete');
    f.options.proof = (_, prior, current) => {
      assert.equal(prior.head, head);
      assert.equal(prior.merges.length, depth - 1);
      let parent = head;
      for (const rev of [...prior.merges, current]) {
        assert.deepEqual(f.commits.get(rev.head).parents, [{ sha: parent }, { sha: rev.base }]);
        parent = rev.head;
      }
      return 'merge';
    };
    await f.run();
    assert.equal(f.checks.length, 1);
    const grant = JSON.parse(f.checks[0].output.summary);
    assert.equal(grant.depth, depth);
    assert.equal(grant.original, head);
    assert.equal(grant.predecessor, f.submission.id);
    assert.equal(grant.merges, undefined);
    assert.equal(await f.route(), 'writer:' + f.pr.head.sha);
  }
});

for (const [name, change] of Object.entries({
  'another PR': f => { f.submission.display_title += '0'; },
  'another source': f => { f.suite.head_repository = { id: 9 }; },
  'another branch': f => { f.submission.head_branch = 'other'; },
  'another actor': f => { f.suite.actor = contributor; },
  'helper push': f => { f.suite.actor = f.submission.actor = contributor; },
  'wrong event': f => { f.submission.event = 'issue_comment'; },
  'partial receipt': f => { f.submission.conclusion = 'failure'; },
  'rerun': f => { f.submission.run_attempt = 2; },
  'failed suite': f => { f.suite.conclusion = 'failure'; },
  'duplicate submission': f => { f.runs.push({ ...f.submission, id: 44 }); },
  'revoked permission': f => { f.access.permission = 'read'; },
  'unsigned intermediate': f => { f.commits.get(f.context.payload.before).commit.verification.verified = false; },
  'intermediate rebase': f => { f.commits.get(f.context.payload.before).parents.pop(); },
})) test('writer recovery rejects ' + name, async () => {
  const f = existingWriter(3);
  change(f);
  f.options.proof = () => assert.fail('unverified history reached the Git proof');
  await assert.rejects(f.run(), /No prior grant/);
  assert.equal(f.checks.length, 0);
});

test('a long sync chain or outside submission cannot use writer recovery', async () => {
  for (const f of [existingWriter(9), existingWriter(2, { author: contributor, owner: contributor })]) {
    await assert.rejects(f.run(), /No prior grant/);
    assert.equal(f.checks.length, 0);
  }
});

function updateByWriter(f) {
  const updater = { id: 51, login: 'updater', type: 'User' };
  const access = { user: updater, permission: 'write' };
  const { payload, runId } = f.context;
  payload.sender = updater;
  f.options.env.GITHUB_ACTOR_ID = String(updater.id);
  const getPermission = f.api.repos.getCollaboratorPermissionLevel;
  f.api.repos.getCollaboratorPermissionLevel = args =>
    args.username === updater.login ? { data: access } : getPermission(args);
  const getCommit = f.api.repos.getCommit;
  const commit = { ...getCommit({ ref: payload.after }).data, author: updater,
    parents: [{ sha: payload.before }, { sha: payload.pull_request.base.sha }] };
  f.api.repos.getCommit = args => args.ref === payload.after ? { data: commit } : getCommit(args);
  const getRun = f.api.actions.getWorkflowRun;
  f.api.actions.getWorkflowRun = args => {
    const result = getRun(args);
    if (args.run_id === runId) result.data.actor = updater;
    return result;
  };
  return { commit, access };
}

test('preflight and admission select the same pool for merge proofs and direct submissions', () => {
  const yaml = fs.readFileSync(path.join(__dirname, '../workflows/external-ci-admission.yml'), 'utf8');
  const entry = fs.readFileSync(path.join(__dirname, '../workflows/entrypoint.yaml'), 'utf8');
  const runner = job => job.match(/^    runs-on: (?:>-\s*)?\$\{\{ ([\s\S]*?) \}\}$/m)[1];
  const preflight = runner(entry.split('  preflight:')[1]);
  const receipt = runner(yaml.split('  decide:')[1]);
  const mount = yaml.split('Bound the proof filesystem')[1].split('if: >-')[1].split('\n        run:')[0];
  for (const [action, sender, internal, needsProof] of [
    ['opened', user, false, false],
    ['synchronize', user, false, false],
    ['synchronize', contributor, true, false],
    ['synchronize', contributor, false, true],
    ['synchronize', bot, false, true],
    ['synchronize', bot, true, true],
    ['created', user, false, false],
  ]) {
    const event = { action, sender };
    const comment = action === 'created';
    if (!comment) event.pull_request = { user, author_association: 'CONTRIBUTOR', head: { repo: { id: internal ? 8 : 22 } } };
    const github = { event, event_name: comment ? 'issue_comment' : 'pull_request_target',
      repository_id: '8', base_ref: 'main' };
    assert.equal(runInNewContext('(' + mount + ')', { github }), needsProof);
    for (const label of ['control', '', undefined]) {
      const vars = { CI_CONTROL_RUNNER_LABEL: label, FORK_CI_REPOSITORY: '8' };
      const expected = needsProof ? 'ubuntu-latest' : label || 'ubuntu-latest';
      assert.equal(runInNewContext(receipt, { github, vars }), expected);
      if (!comment) assert.equal(runInNewContext(preflight, { github, vars }), expected);
    }
  }
  const vars = { FORK_CI_REPOSITORY: '8', CI_CONTROL_RUNNER_LABEL: 'control' };
  for (const [action, sender, activeRunner] of [
    ['synchronize', bot, 'ubuntu-latest'],
    ['reopened', user, 'ubuntu-latest'],
    ['ready_for_review', user, 'ubuntu-latest'],
    ['labeled', bot, 'control'],
  ]) {
    const github = { event: { sender, action }, event_name: 'pull_request_target', base_ref: 'main', repository_id: '8' };
    const select = overrides => runInNewContext(preflight, { github: { ...github, ...overrides }, vars });
    assert.equal(select({}), activeRunner, action);
    assert.equal(select({ base_ref: '4.2-dev' }), 'control', action);
    assert.equal(select({ repository_id: '9' }), 'control', action);
  }
  assert.match(yaml, /timeout-minutes: 5/);
  assert.match(yaml, /size=2G,nosuid,nodev,noexec,uid=\$\(id -u\),mode=0700/);
});

test('a second writer update reaches the controller with a bounded proof filesystem', () => {
  const yaml = fs.readFileSync(path.join(__dirname, '../workflows/external-ci-admission.yml'), 'utf8');
  const f = existingWriter();
  updateByWriter(f);
  const github = { event: f.context.payload, event_name: 'pull_request_target', run_attempt: 1,
    ref: 'refs/heads/main', repository_id: f.pr.base.repo.id };
  const enabled = section => runInNewContext('(' + yaml.split(section)[1].split('if: >-')[1]
    .split(/\n +(?:runs-on|run):/)[0] + ')', { github, vars: { FORK_CI_REPOSITORY: github.repository_id } });
  assert.equal(enabled('  decide:'), true);
  assert.equal(enabled('Bound the proof filesystem'), true);
  github.event.sender = user;
  assert.equal(enabled('Bound the proof filesystem'), false);
});

for (const reviewed of [false, true]) {
  test('a manual update of ' + (reviewed ? 'a reviewed' : 'an unreviewed') + ' helper push needs a new command', async () => {
    const f = fixture();
    const command = structuredClone(f.context);
    f.pr.user = f.pr.head.repo.owner = user;
    forkUpdate(f);
    if (reviewed) {
      await f.run();
      assert.equal(await f.label(), 'external:' + head);
    }
    f.sync();
    updateByWriter(f);
    forkUpdate(f, { actor: f.context.payload.sender });
    f.options.proof = () => assert.fail('a helper push cannot supply writer provenance');
    f.options.wait = async () => assert.fail('no writer receipt will be issued');
    await f.run();
    assert.equal(f.checks.length, Number(reviewed));
    assert.equal(await admit(f.options), '');

    f.options.wait = async () => {};
    renew(f, command, created);
    await f.run();
    assert.equal(await f.label(reviewed ? 91 : 90), 'external:' + after);
  });
}

for (const check of ['controller', 'preflight']) {
  for (const evidence of ['submission', 'approval']) {
    test(check + ' stops waiting when the previous helper ' + evidence + ' appears', async () => {
      const f = fixture();
      f.pr.user = f.pr.head.repo.owner = user;
      const hidden = f.api.actions.listWorkflowRuns;
      forkUpdate(f);
      const visible = f.api.actions.listWorkflowRuns;
      if (evidence === 'approval') await f.run();
      const prior = f.checks.pop();
      f.api.actions.listWorkflowRuns = hidden;
      f.sync();
      updateByWriter(f);
      let waits = 0;
      f.options.wait = async () => {
        assert.equal(++waits, 1);
        if (prior) f.checks.push(prior);
        else f.api.actions.listWorkflowRuns = visible;
      };
      if (check === 'controller') await f.run();
      else assert.equal(await admit(f.options), '');
      assert.equal(waits, 1);
      assert.deepEqual(f.checks, prior ? [prior] : []);
    });
  }
}

function nextWriterUpdate(f, conclusion) {
  const { payload, runId } = f.context;
  forkUpdate(f, { actor: payload.sender });
  if (conclusion !== undefined) {
    f.runs.push({ ...f.submission, id: runId, actor: payload.sender, head_sha: f.pr.head.sha,
      status: conclusion ? 'completed' : 'in_progress', conclusion });
  }
  f.commits.set(after, { ...f.commits.get(f.pr.head.sha), sha: after });
  f.pr.base.sha = base;
  f.sync(after);
  updateByWriter(f);
}

for (const outcome of ['skipped controller', 'skipped receipt job', 'skipped confirmation step']) {
  test('a second update needs approval without polling after a ' + outcome, async () => {
    const f = existingWriter();
    updateByWriter(f);
    nextWriterUpdate(f, outcome === 'skipped controller' ? 'skipped' : 'success');
    const job = { name: 'Admission receipt', conclusion: 'skipped' };
    if (outcome === 'skipped confirmation step') {
      job.conclusion = 'success';
      job.steps = [{ name: 'Confirm admission', conclusion: 'skipped' }];
    }
    f.api.actions.listJobsForWorkflowRun = () => ({ data: { jobs: [job] } });
    f.options.wait = async () => assert.fail('the previous controller finished without a receipt');
    await f.run();
    assert.equal(await f.route(), '');
    assert.equal(f.checks.length, 0);
  });
}

for (const [state, conclusion] of [['not visible', undefined], ['running', null], ['successful', 'success']]) {
  test('a second update waits for a late receipt when the previous controller is ' + state, async () => {
    const f = existingWriter();
    updateByWriter(f);
    await f.run();
    const prior = f.checks.pop();
    nextWriterUpdate(f, conclusion);
    const list = f.api.actions.listJobsForWorkflowRun;
    let waits = 0;
    f.api.actions.listJobsForWorkflowRun = args => waits ? list(args) : { data: { jobs: [] } };
    f.options.wait = async () => {
      assert.equal(++waits, 1);
      f.checks.push(prior);
    };
    await f.run();
    assert.equal(waits, 1);
    assert.equal(JSON.parse(f.checks.at(-1).output.summary).predecessor, Number(prior.external_id));
    assert.equal(await admit(f.options), 'writer:' + after);
  });
}

for (const [conclusion, waits] of [['failure', 0], ['cancelled', 1], ['timed_out', 1]]) {
  test('writer update stops waiting when the prior controller ends with ' + conclusion, async () => {
    const f = writerPR();
    await f.run();
    const prior = f.context.runId;
    f.sync();
    updateByWriter(f);
    const get = f.api.actions.getWorkflowRun;
    let polls = 0;
    f.api.actions.getWorkflowRun = args => {
      assert.equal(args.run_id, prior);
      const { data } = get(args);
      if (polls < waits) return { data: { ...data, status: 'in_progress', conclusion: null } };
      return { data: { ...data, conclusion } };
    };
    f.options.wait = async () => assert.ok(++polls <= waits, 'the prior controller already stopped');
    assert.equal(await f.route(), '');
    assert.equal(polls, waits);
    await assert.rejects(f.run(), /Untrusted grant origin/);
    assert.equal(f.checks.length, 1);
  });
}

test('another writer can update main and the next Mergify sync inherits the owner', async () => {
  const f = writerPR();
  await f.run();
  f.sync();
  const { access } = updateByWriter(f);
  f.options.wait = async () => f.run();
  assert.equal(await f.route(), 'writer:' + after);
  const grant = JSON.parse(f.checks.at(-1).output.summary);
  assert.equal(grant.user, user.id);
  assert.equal(grant.updater.id, access.user.id);
  assert.equal(grant.predecessor, 31);
  f.options.env.GITHUB_RUN_ATTEMPT = '2';
  assert.equal(await f.route(), 'writer:' + after);
  access.permission = 'read';
  assert.equal(await f.route(), '');
  access.permission = 'write';
  f.options.env.GITHUB_RUN_ATTEMPT = '1';
  f.sync('d'.repeat(40));
  await f.run();
  assert.equal(await f.route(), 'writer:' + f.pr.head.sha);
  assert.equal(JSON.parse(f.checks.at(-1).output.summary).updater, undefined);
});

for (const [name, change] of Object.entries({
  'ordinary push': c => c.parents.pop(),
  'another author': c => { c.author = user; },
  'different main': c => { c.parents[1].sha = head; },
  'wrong predecessor': c => { c.parents[0].sha = base; },
  'unsigned merge': c => { c.commit.verification.verified = false; },
  'non-GitHub merge': c => { c.committer.id = user.id; },
})) test('a second writer cannot automatically submit ' + name, async () => {
  const f = existingWriter();
  change(updateByWriter(f).commit);
  await f.run();
  assert.equal(f.checks.length, 0);
  assert.equal(await f.route(), '');
});

test('both writers must retain permission through the merge proof', async () => {
  for (const owner of [true, false]) {
    const f = existingWriter();
    const { access } = updateByWriter(f);
    f.options.proof = () => {
      (owner ? f.access : access).permission = 'read';
      return 'merge';
    };
    await assert.rejects(f.run(), /write access/);
    assert.equal(f.checks.length, 0);
  }
});

function cancelledSubmission() {
  const f = existingWriter(2);
  updateByWriter(f);
  f.suite.conclusion = 'cancelled';
  const sync = { actor: bot, head_sha: f.context.payload.before };
  f.runs.push({ ...f.submission, ...sync, id: 13 }, { ...f.suite, ...sync, id: 14, conclusion: 'success' });
  return f;
}

test('first verified legacy sync corroborates a cancelled owner run for a writer update', async () => {
  const f = cancelledSubmission();
  await f.run();
  assert.equal(await f.route(), 'writer:' + f.pr.head.sha);
  assert.equal(JSON.parse(f.checks[0].output.summary).depth, 2);
});

for (const [name, change] of Object.entries({
  'failed owner suite': f => { f.suite.conclusion = 'failure'; },
  'missing sync admission': f => f.runs.splice(2, 1),
  'another actor': f => { f.runs[3].actor = user; },
  'another SHA': f => { f.runs[3].head_sha = f.pr.head.sha; },
  'retried suite': f => { f.runs[3].run_attempt = 2; },
  'duplicate suite': f => f.runs.push({ ...f.runs[3], id: 15 }),
})) test('legacy writer update rejects ' + name, async () => {
  const f = cancelledSubmission();
  change(f);
  await assert.rejects(f.run(), /No prior grant/);
  assert.equal(f.checks.length, 0);
});

test('a successful controller can precede visibility of its receipt job and step', async () => {
  const f = existingWriter(3);
  await f.run();
  const list = f.api.actions.listJobsForWorkflowRun;
  let polls = 0;
  f.api.actions.listJobsForWorkflowRun = args => {
    const result = list(args);
    if (polls === 0) result.data.jobs = [];
    if (polls === 1) result.data.jobs[0].steps = [];
    return result;
  };
  f.options.wait = async ms => {
    assert.equal(ms, 3000);
    polls++;
  };
  assert.equal(await f.route(), 'writer:' + f.pr.head.sha);
  assert.equal(polls, 2);
});

for (const [name, retries] of [['missing', 2], ['replaced', 1], ['mismatched', 0], ['failed', 0]]) {
  test('receipt confirmation stops on a ' + name + ' proof', async () => {
    const f = existingWriter();
    await f.run();
    const list = f.api.actions.listJobsForWorkflowRun;
    f.api.actions.listJobsForWorkflowRun = args => {
      const result = list(args);
      const step = result.data.jobs[0].steps[0];
      if (name === 'mismatched') step.name += 'x';
      else if (name === 'failed') step.conclusion = 'failure';
      else result.data.jobs = [];
      return result;
    };
    let polls = 0;
    f.options.wait = async () => {
      if (name === 'replaced') f.checks[0].id++;
      polls++;
    };
    await assert.rejects(f.route(), /Missing controller receipt/);
    assert.equal(polls, retries);
  });
}

async function overlappingWriterSyncs(depth = 2, timing = 'during') {
  const first = existingWriter(1);
  const next = existingWriter(depth);
  await first.run();
  if (depth === 2) assert.equal(first.pr.head.sha, next.context.payload.before);
  const publish = () => {
    next.checks.push(first.checks[0]);
    next.receipts.set(first.context.runId, first.receipts.get(first.context.runId));
  };
  if (timing === 'before') publish();
  else next.options.proof = () => {
    publish();
    return 'merge';
  };
  return { first, next };
}

for (const pending of [false, true]) {
  test('writer recovery reuses a late ' + (pending ? 'pending' : 'completed') + ' predecessor', async () => {
    const { first, next } = await overlappingWriterSyncs();
    let polls = 0;
    const get = next.api.actions.getWorkflowRun;
    next.api.actions.getWorkflowRun = args => pending && !polls ?
      { data: { ...get(args).data, status: 'in_progress', conclusion: null } } : get(args);
    next.options.wait = async ms => {
      assert.equal(ms, 10000);
      polls++;
    };
    await next.run();
    assert.equal(polls, pending ? 1 : 0);
    const grant = JSON.parse(next.checks.at(-1).output.summary);
    assert.equal(grant.predecessor, first.context.runId);
    assert.equal(grant.depth, 2);
    assert.equal(await next.route(), 'writer:' + next.pr.head.sha);
  });
}

test('a late receipt cannot change the verified merge base', async () => {
  const { first, next } = await overlappingWriterSyncs();
  const output = first.checks[0].output;
  output.summary = JSON.stringify({ ...JSON.parse(output.summary), base: head });
  await assert.rejects(next.run(), /Conflicting writer history/);
  assert.equal(next.checks.length, 1);
});

test('a late predecessor must have a confirmed receipt', async () => {
  const { first, next } = await overlappingWriterSyncs();
  first.receipts.clear();
  await assert.rejects(next.run(), /Missing controller receipt/);
  assert.equal(next.checks.length, 1);
});

for (const [name, error] of [
  ['timeout', /Unconfirmed writer receipt/],
  ['removed receipt', /history changed/],
  ['revoked access', /write access/],
]) test('writer recovery stops on ' + name + ' while confirming a late receipt', async () => {
  const { next } = await overlappingWriterSyncs();
  const get = next.api.actions.getWorkflowRun;
  next.api.actions.getWorkflowRun = args =>
    ({ data: { ...get(args).data, status: 'queued', conclusion: null } });
  let elapsed = 0;
  next.options.wait = async ms => {
    elapsed += ms;
    if (name === 'removed receipt') next.checks.pop();
    if (name === 'revoked access') {
      next.access.permission = 'read';
      next.api.actions.getWorkflowRun = get;
    }
  };
  await assert.rejects(next.run(), error);
  assert.equal(elapsed, name === 'timeout' ? 120000 : 10000);
  assert.equal(next.receipts.has(next.context.runId), false);
});

for (const timing of ['before', 'during']) {
  test('a receipt published ' + timing + ' recovery bridges a missing middle sync', async () => {
    const { first, next } = await overlappingWriterSyncs(3, timing);
    next.options.wait = async () => assert.fail('the earlier receipt is confirmed');
    await next.run();
    const grant = JSON.parse(next.checks.at(-1).output.summary);
    assert.equal(grant.predecessor, first.context.runId);
    assert.equal(grant.depth, 3);
    assert.equal(await next.route(), 'writer:' + next.pr.head.sha);
  });
}

test('writer recovery links the closest confirmed receipt across a missing sync', async () => {
  const { first, next } = await overlappingWriterSyncs(4, 'before');
  const second = existingWriter(2);
  second.checks.push(first.checks[0]);
  second.receipts.set(first.context.runId, first.receipts.get(first.context.runId));
  await second.run();
  next.options.proof = () => {
    next.checks.push(second.checks.at(-1));
    next.receipts.set(second.context.runId, second.receipts.get(second.context.runId));
    return 'merge';
  };
  await next.run();
  const grant = JSON.parse(next.checks.at(-1).output.summary);
  assert.equal(grant.predecessor, second.context.runId);
  assert.equal(grant.depth, 4);
  assert.equal(await next.route(), 'writer:' + next.pr.head.sha);
});

for (const change of ['removed', 'replaced', 'edited']) {
  test('an earlier receipt cannot be ' + change + ' during the Git proof', async () => {
    const { next } = await overlappingWriterSyncs(3, 'before');
    next.options.proof = () => {
      if (change === 'removed') next.checks.pop();
      if (change === 'replaced') next.checks[0].id++;
      if (change === 'edited') next.checks[0].output.summary += ' ';
      return 'merge';
    };
    await assert.rejects(next.run(), /history changed/);
    assert.equal(next.receipts.has(next.context.runId), false);
  });
}

test('an intervening receipt takes precedence over historical evidence', async () => {
  const f = existingWriter(3);
  const original = writerPR();
  await original.run();
  f.options.proof = () => {
    f.checks.push(original.checks[0]);
    return 'merge';
  };
  await assert.rejects(f.run(), /history changed/);
  assert.equal(f.receipts.size, 0);
});

test('a bot sync on a writer fork can wait for the authenticated admission without requesting approval', async () => {
  const f = writerPR();
  await f.run();
  f.sync();
  let polls = 0;
  f.options.wait = async ms => {
    assert.equal(ms, 10000);
    if (++polls === 2) await f.run();
  };
  assert.equal(await f.route(), 'writer:' + f.pr.head.sha);
  assert.equal(polls, 2);
  assert.equal(JSON.parse(f.checks[1].output.summary).before, head);
  f.access.permission = 'read';
  assert.equal(await f.route(), '');
});

test('the native gate waits for receipt completion and rejects a failed issuing run', async () => {
  const f = writerPR();
  await f.run();
  f.sync();
  await f.run();
  const get = f.api.actions.getWorkflowRun;
  let elapsed = 0;
  f.options.wait = async ms => { elapsed += ms; };
  f.api.actions.getWorkflowRun = args => elapsed < 30000 ?
    { data: { ...get(args).data, status: 'in_progress', conclusion: null } } : get(args);
  assert.equal(await f.route(), 'writer:' + f.pr.head.sha);
  assert.equal(elapsed, 30000);
  f.api.actions.getWorkflowRun = args => ({ data: { ...get(args).data, conclusion: 'cancelled' } });
  await assert.rejects(f.route(), /origin/);
});

test('a fork changing owners while admission is in progress cannot retain the grant', async () => {
  const f = writerPR();
  f.api.repos.getCollaboratorPermissionLevel = () => {
    f.pr.head.repo.owner = contributor;
    return { data: f.access };
  };
  await assert.rejects(f.route(), /changed/);
  await assert.rejects(f.run(), /changed/);
  assert.equal(f.checks.length, 0);
});

function pendingSync() {
  const f = existingWriter();
  const run = { ...f.submission, id: f.context.runId, actor: bot, head_sha: f.pr.head.sha,
    status: 'queued', conclusion: null };
  f.runs.push(run);
  return { f, run };
}

for (const status of ['queued', 'in_progress']) {
  test('preflight defers a sync with ' + status + ' admission until a full rerun', async () => {
    const { f, run } = pendingSync();
    run.status = status;
    let elapsed = 0, message;
    f.options.wait = async ms => { elapsed += ms; };
    f.options.onPending = text => { message = text; };
    assert.equal(await f.route(), '');
    assert.equal(elapsed, 240000);
    assert.match(message, new RegExp('/actions/runs/' + run.id));
    assert.match(message, /Re-run all jobs/);
    assert.doesNotMatch(message, /push|ok-to-test/i);
    assert.equal(f.checks.length, 0);

    await f.run();
    f.options.env.GITHUB_RUN_ATTEMPT = '2';
    f.options.wait = async () => assert.fail('receipt is ready');
    assert.equal(await f.route(), 'writer:' + f.pr.head.sha);
  });
}

for (const [state, error] of [
  ['pending'], ['not visible'], ['missing', /Missing writer submission receipt/],
  ['still pending', /Missing writer submission receipt/], ['different run', /Missing writer submission receipt/],
  ['replaced', /receipt changed/], ['wrong digest', /Missing controller receipt/],
  ['missing step', /Missing controller receipt/], ['superseded head', /PR changed/],
]) {
  test('receipt verification when admission finishes at the deadline: ' + state, async () => {
    const { f, run } = pendingSync();
    await f.run();
    const hidden = ['not visible', 'missing', 'different run'].includes(state) && f.checks.pop();
    let elapsed = 0, lookups = 0;
    f.options.wait = async ms => { elapsed += ms; };
    const get = f.api.actions.getWorkflowRun;
    f.api.actions.getWorkflowRun = args => {
      const { data } = get(args);
      if (!lookups || state === 'still pending') return { data: { ...data, status: 'in_progress', conclusion: null } };
      return { data };
    };
    const list = f.api.actions.listWorkflowRuns;
    f.api.actions.listWorkflowRuns = args => {
      assert.equal(++lookups, 1);
      Object.assign(run, { status: 'completed', conclusion: 'success' });
      if (state === 'not visible' || state === 'different run') f.checks.push(hidden);
      if (state === 'different run') run.id++;
      if (state === 'replaced') f.checks[0].id++;
      if (state === 'wrong digest') f.receipts.set(run.id, 'wrong');
      if (state === 'missing step') f.api.actions.listJobsForWorkflowRun = () => ({ data: { jobs: [] } });
      if (state === 'superseded head') f.pr.head.sha = after;
      return list(args);
    };
    if (error) await assert.rejects(f.route(), error);
    else assert.equal(await f.route(), 'writer:' + f.pr.head.sha);
    assert.equal(elapsed, 240000);
    assert.equal(lookups, 1);
  });
}

test('an unrelated or ambiguous admission cannot turn missing evidence into a queue notice', async () => {
  for (const change of [
    { display_title: 'CI admission PR 22' }, { head_branch: 'another' }, { head_repository: { id: 44 } },
    { head_sha: head }, { actor: user }, { run_attempt: 2 }, { status: 'unknown' },
  ]) {
    const { f, run } = pendingSync();
    Object.assign(run, change);
    f.options.onPending = () => assert.fail('unrelated run');
    await assert.rejects(f.route(), /Missing writer submission receipt/);
  }
  const { f, run } = pendingSync();
  f.runs.push({ ...run, id: run.id + 1 });
  await assert.rejects(f.route(), /Multiple admission runs/);
});

test('preflight reports a failed controller separately from a missing receipt', async () => {
  const { f, run } = pendingSync();
  Object.assign(run, { status: 'completed', conclusion: 'failure' });
  await assert.rejects(f.route(), /admission.*failure.*actions\/runs\//i);
});

test('a missing receipt cannot grant access or keep a native runner waiting indefinitely', async () => {
  const f = writerPR();
  f.sync();
  let elapsed = 0;
  f.options.wait = async ms => { elapsed += ms; };
  await assert.rejects(f.run(), /writer.*push a new commit/i);
  assert.equal(elapsed, 120000);
  elapsed = 0;
  await assert.rejects(f.route(), /Missing writer submission receipt/);
  assert.equal(elapsed, 240000);
  f.options.wait = async () => { f.pr.head.sha = head; };
  await assert.rejects(f.route(), /changed/);
});

for (const [name, mutate] of Object.entries({
  'invalid signature': c => { c.commit.verification.verified = false; },
  'unsigned commit': c => { delete c.commit.verification; },
  'different GitHub signer': c => { c.committer.id++; },
  'different merge author': c => { c.author = contributor; },
  'wrong commit': c => { c.sha = head; },
})) test('native Mergify admission rejects ' + name, async () => {
  const f = writerPR();
  await f.run();
  f.sync();
  const get = f.api.repos.getCommit;
  f.api.repos.getCommit = args => {
    const result = get(args);
    mutate(result.data);
    return result;
  };
  f.options.proof = () => assert.fail('unverified bot must be rejected before Git work');
  await assert.rejects(f.run(), /GitHub-verified/);
  assert.equal(f.checks.length, 1);
});

test('superseded writer merge supports the next bot merge but cannot run tests', async () => {
  const f = writerPR();
  await f.run();
  f.sync();
  const first = structuredClone(f.context);
  f.sync('d'.repeat(40));
  const second = structuredClone(f.context);
  Object.assign(f.context, first);
  await f.run();
  const grant = JSON.parse(f.checks.at(-1).output.summary);
  assert.equal(grant.route, 'writer');
  assert.equal(grant.historyOnly, true);
  Object.assign(f.pr, structuredClone(first.payload.pull_request));
  assert.equal(await f.route(), '');
  Object.assign(f.pr, structuredClone(second.payload.pull_request));
  Object.assign(f.context, second);
  await f.run();
  assert.equal(await f.route(), 'writer:' + f.pr.head.sha);
  f.context.payload.before = head;
  assert.equal(await f.route(), '');
});

test('maintainer approval and two verified updates keep expiry and distinct head checks', async () => {
  const f = fixture();
  await f.run();
  f.sync();
  await f.run();
  f.sync('d'.repeat(40));
  await f.run();
  const results = f.checks.map(c => JSON.parse(c.output.summary));
  assert.deepEqual(results.map(g => g.depth), [0,1,2]);
  assert.ok(results.every(g => g.issued === Date.parse(created)));
  assert.equal(new Set(f.checks.map(c => c.head_sha)).size, 3);
  assert.ok(f.checks.every(c => c.name !== 'CI Required'));
});

test('the lifecycle query excludes ordinary discussion and old closures', async () => {
  const f = fixture();
  const read = f.options.github.graphql;
  let queried = false;
  f.options.github.graphql = (query, args) => {
    if (query.includes('query Lifecycle')) {
      queried = true;
      assert.match(query, /CLOSED_EVENT, BASE_REF_CHANGED_EVENT, CONVERT_TO_DRAFT_EVENT, HEAD_REF_FORCE_PUSHED_EVENT/);
      f.timeline.nodes.push({ createdAt: '2026-12-26T10:01:00Z' });
    }
    return read(query, args);
  };
  await f.run();
  assert.ok(queried);
  assert.equal(f.checks.length, 1);
});

for (const [name, change] of Object.entries({
  'read access': f => { f.access.permission = 'read'; },
  'edited comment': f => { f.comment.lastEditedAt = created; },
  'edited event': f => { f.context.payload.action = 'edited'; },
  'missing author': f => { f.comment.author = null; },
  'extra command': f => { f.event.body += '\nmore'; },
  'missing SHA': f => { f.event.body = '/ok-to-test'; },
  'short SHA': f => { f.event.body = '/ok-to-test ' + head.slice(0, 12); },
  'different live command': f => { f.comment.body = '/ok-to-test ' + after; },
  'wrong run attempt': f => { f.options.env.GITHUB_RUN_ATTEMPT = '2'; },
  'wrong repository selector': f => { f.options.env.FORK_CI_REPOSITORY = '9'; },
  'non-numeric selector': f => { f.options.env.FORK_CI_REPOSITORY = 'test'; },
  'non-fork PR': f => { f.pr.head.repo = f.pr.base.repo; },
  'private pilot': f => { f.pr.base.repo.private = true; },
  'issue instead of PR': f => { delete f.context.payload.issue.pull_request; },
  'comment URL mismatch': f => { f.event.issue_url += '0'; },
  'comment on another PR': f => { f.comment.issue.number++; },
  'different base repository': f => { f.comment.issue.repository.databaseId++; },
  'different author': f => { f.comment.author.databaseId++; },
  'different sender': f => { f.context.payload.sender = { ...user, id: 19 }; },
  'bot command': f => { f.context.payload.sender = f.event.user = bot; },
  'mismatched creation time': f => { f.comment.createdAt = '2026-12-26T10:01:00Z'; },
  'different comment node': f => { f.comment.id = 'IC_12'; },
  'review approval': f => { f.context.eventName = 'pull_request_review'; },
  'ordinary comment': f => { f.event.body = 'Looks good'; },
  'untrusted command ref': f => { f.options.env.GITHUB_REF = 'refs/heads/topic'; },
  'retargeted PR': f => { f.pr.base.ref = 'release'; },
  'draft PR': f => { f.pr.draft = true; },
  'missing original SHA': f => { f.pr.head.sha = null; },
  'stale SHA': f => { f.pr.head.sha = after; },
  'partial history': f => { f.timeline.pageInfo.hasNextPage = true; },
  'closed and reopened': f => { f.timeline.nodes.push({ event: 'closed', createdAt: created }); },
  'permission service failure': f => { f.api.repos.getCollaboratorPermissionLevel = () => { throw Error('503'); }; },
  'race before publication': f => { f.api.checks.listForRef = () => {
    f.pr.head.sha = after;
    return { data: { total_count: 0, check_runs: [] } };
  }; },
})) test('reject ' + name, async () => {
  const f = fixture();
  change(f);
  await assert.rejects(f.run());
  assert.equal(f.checks.length, 0);
});

for (const [name, change] of Object.entries({
  'different bot name': f => { f.context.payload.sender = { ...bot, login: 'other[bot]' }; },
  'different bot type': f => { f.context.payload.sender = { ...bot, type: 'User' }; },
  'forged bot': f => { f.context.payload.sender = { ...bot, id: 2 }; },
  'external force push': f => { f.timeline.nodes.push({event: 'head_ref_force_pushed', actor: user, createdAt: created}); },
  'bot force push': f => { f.timeline.nodes.push({ createdAt: created, actor: { databaseId: bot.id } }); },
  'changed original command': f => { f.comment.body = '/ok-to-test ' + after; },
  'changed PR identity': f => { f.context.payload.pull_request.head.repo.id++; },
  'different event head': f => { f.context.payload.after = head; },
  'revocation during proof': f => {
    f.options.proof = () => { f.comment.lastEditedAt = created; return 'merge'; };
  },
  'permission loss during proof': f => {
    f.options.proof = () => { f.access.permission = 'read'; return 'merge'; };
  },
  'revoked writer': f => { f.access.permission = 'read'; },
  'missing receipt': f => f.receipts.clear(),
  'forged summary': f => { f.checks[0].output.summary += ' '; },
  'deleted command': f => {
    const read = f.options.github.graphql;
    f.options.github.graphql = (q, args) => q.includes('query Command') ? { node: null } : read(q, args);
  },
  'unexpected proof result': f => { f.options.proof = () => 'rebase'; },
  'old policy': f => {
    const output = f.checks[0].output;
    output.summary = JSON.stringify({ ...JSON.parse(output.summary), version: 'other' });
  },
  'different branch': f => { f.pr.head.ref = 'other'; },
  'expiry': f => { f.options.now = () => Date.parse(created) + 86400000; },
  'unverified tree': f => { f.options.proof = () => { throw Error('conflict'); }; },
})) test('cannot inherit after ' + name, async () => {
  const f = fixture();
  await f.run();
  f.sync();
  change(f);
  await assert.rejects(f.run());
  assert.equal(f.checks.length, 1);
});

test('other PRs sharing the same commit cannot shadow the matching receipt', async () => {
  const f = fixture();
  await f.run();
  const other = structuredClone(f.checks[0]);
  other.id++;
  other.output.summary = JSON.stringify({ ...JSON.parse(other.output.summary), key: 'another PR' });
  f.checks.push(other);
  f.sync();
  await f.run();
  assert.equal(JSON.parse(f.checks.at(-1).output.summary).predecessor, 31);
});

for (const delay of [2, 13]) test('receipt pending for ' + delay + ' polls', async () => {
  const f = fixture();
  await f.run();
  f.sync();
  const get = f.api.actions.getWorkflowRun;
  let waits = 0;
  f.options.wait = async ms => { assert.equal(ms, 10000); waits++; };
  f.api.actions.getWorkflowRun = args => waits < delay ?
    { data: { ...get(args).data, status: 'in_progress', conclusion: null } } : get(args);
  if (delay > 12) {
    await assert.rejects(f.run(), /No prior grant/);
    assert.equal(f.checks.length, 1);
  } else {
    await f.run();
    assert.equal(f.checks.length, 2);
  }
  assert.equal(waits, Math.min(12, delay));
});

test('invalid issuing workflow metadata stops inheritance without waiting', async () => {
  const f = fixture();
  await f.run();
  f.sync();
  const get = f.api.actions.getWorkflowRun;
  f.api.actions.getWorkflowRun = args => ({ data: { ...get(args).data, status: 'queued', run_attempt: 2 } });
  f.options.wait = async () => assert.fail('a rerun cannot complete a first-attempt receipt');
  await assert.rejects(f.run(), /origin/);
  assert.equal(f.checks.length, 1);
});

test('time spent reading the predecessor counts against the two-minute deadline', async () => {
  const f = fixture();
  await f.run();
  f.sync();
  const get = f.api.actions.getWorkflowRun;
  let elapsed = 0;
  f.options.now = () => Date.parse(created) + 1000 + elapsed;
  f.api.actions.getWorkflowRun = args => { elapsed += 120001; return get(args); };
  await assert.rejects(f.run(), /No prior grant/);
  assert.equal(f.checks.length, 1);
});

test('a sync without a committed predecessor stops before comment lookup or Git work', async () => {
  const f = fixture();
  f.sync();
  f.api.repos.getCommit = ({ ref }) => ({ data: { sha: ref, author: contributor, commit: {} } });
  f.options.wait = async () => assert.fail('ordinary external commit cannot issue its own receipt');
  f.options.github.graphql = () => assert.fail('missing predecessor');
  f.options.proof = () => assert.fail('missing predecessor');
  await assert.rejects(f.run(), /No prior grant.*ok-to-test/);
  assert.equal(f.checks.length, 0);
  assert.equal(f.receipts.size, 0);
});

test('an ordinary unapproved parent cannot leave sync preflight polling for a receipt', async () => {
  const f = fixture();
  const original = structuredClone(f.context);
  f.sync();
  const sync = structuredClone(f.context);
  f.api.repos.getCommit = ({ ref }) => ({ data: { sha: ref, author: contributor, commit: {} } });
  f.options.wait = async () => assert.fail('nothing can publish this sync');
  assert.equal(await admit(f.options), '');
  assert.equal(f.signals.length, 0);
  assert.equal(f.checks.length, 0);
  renew(f, original, new Date(f.options.now()).toISOString());
  f.options.wait = async () => {};
  await f.run();
  assert.equal(await f.label(), 'external:' + after);
  assert.equal(await admit({ ...f.options, context: sync,
    env: { ...f.options.env, GITHUB_ACTOR_ID: String(bot.id) } }), '');
});

test('an expired outside approval cannot leave the new sync waiting for inheritance', async () => {
  const f = fixture();
  await f.run();
  f.sync();
  f.options.now = () => Date.parse(created) + 86400000;
  f.options.wait = async () => assert.fail('approval expired before the merge');
  assert.equal(await admit(f.options), '');
  await assert.rejects(f.run(), /expired/);
  assert.equal(f.checks.length, 1);
});

test('a failed prior controller without a new approval stops sync preflight immediately', async () => {
  const f = fixture();
  await f.run();
  f.sync();
  const get = f.api.actions.getWorkflowRun;
  f.api.actions.getWorkflowRun = args => ({ data: { ...get(args).data, conclusion: 'failure' } });
  f.options.wait = async () => assert.fail('the previous controller has stopped');
  assert.equal(await admit(f.options), '');
  await assert.rejects(f.run(), /Untrusted grant origin/);
  assert.equal(f.checks.length, 1);
});

// The label was delivered, but the admission check is not yet visible.
async function syncDuringApproval(previous) {
  const f = fixture();
  const command = structuredClone(f.context);
  await f.run();
  if (previous) {
    if (previous === 'expired') f.options.now = () => Date.parse(created) + 86400001;
    renew(f, command, new Date(f.options.now()).toISOString());
    await f.run();
  }
  const approval = f.checks.pop();
  const commit = f.api.repos.getCommit;
  f.api.repos.getCommit = args => args.ref === head ?
    { data: { sha: head, author: contributor, commit: {} } } : commit(args);
  f.sync();
  return { f, approval };
}

for (const previous of [undefined, 'expired', 'failed']) {
  test('a clean sync waits for approval publication with ' + (previous || 'no') + ' prior approval', async () => {
    const { f, approval } = await syncDuringApproval(previous);
    const publisher = Number(approval.external_id);
    const get = f.api.actions.getWorkflowRun;
    f.api.actions.getWorkflowRun = args => {
      const { data } = get(args);
      if (previous === 'failed' && args.run_id === 31) data.conclusion = 'failure';
      if (args.run_id === publisher && !f.checks.includes(approval))
        Object.assign(data, { status: 'in_progress', conclusion: null });
      return { data };
    };
    f.options.wait = async () => {
      assert.ok(!f.checks.includes(approval));
      f.checks.push(approval);
    };
    assert.equal(await admit({ ...f.options, wait: f.run }), 'external:' + after);
    assert.equal(JSON.parse(f.checks.at(-1).output.summary).predecessor, publisher);
  });
}

test('a successful label request alone never authorizes a sync', async () => {
  const { f } = await syncDuringApproval();
  let elapsed = 0;
  f.options.wait = async ms => { elapsed += ms; };
  await assert.rejects(f.run(), /No prior grant/);
  assert.equal(elapsed, 120000);
  await assert.rejects(admit(f.options), /No matching approval/);
  assert.equal(f.checks.length, 0);
});

test('a failed publisher or a request on another PR cannot keep an outside sync waiting', async () => {
  for (const unrelated of [true, false]) {
    const { f } = await syncDuringApproval();
    if (unrelated) f.signals[0].output.title = 'CI triggered for PR #3';
    else {
      const get = f.api.actions.getWorkflowRun;
      f.api.actions.getWorkflowRun = args => ({ data: { ...get(args).data, conclusion: 'failure' } });
    }
    f.options.wait = async () => assert.fail('no matching publisher');
    assert.equal(await admit(f.options), '');
    await assert.rejects(f.run(), /No prior grant/);
    assert.equal(f.checks.length, 0);
  }
});

test('external sync preflight waits for a pending approval or a signed intermediate merge', async () => {
  for (const intermediate of [false, true]) {
    const f = fixture();
    await f.run();
    f.sync();
    const first = structuredClone(f.context);
    if (intermediate) f.sync('d'.repeat(40));
    const get = f.api.repos.getCommit;
    f.api.repos.getCommit = args => {
      assert.notEqual(args.ref, head, 'an existing receipt needs no commit lookup');
      return get(args);
    };
    const last = structuredClone(f.context);
    let waits = 0;
    f.options.wait = async () => {
      assert.equal(++waits, 1);
      if (intermediate) {
        Object.assign(f.context, first);
        await f.run();
        Object.assign(f.context, last);
      }
      await f.run();
    };
    assert.equal(await admit(f.options), 'external:' + f.pr.head.sha);
    assert.equal(waits, 1);
  }
});

test('a fresh command on the live tip recovers a missed synchronization', async () => {
  const f = fixture();
  const original = structuredClone(f.context);
  f.sync();
  await assert.rejects(f.run(), /No prior grant/);
  Object.assign(f.context, original, { runId: 33 });
  f.options.env.GITHUB_ACTOR_ID = String(user.id);
  f.context.payload.comment.body = f.comment.body = '/ok-to-test ' + after;
  await f.run();
  assert.equal(f.checks.length, 1);
  const grant = JSON.parse(f.checks[0].output.summary);
  assert.equal(grant.head, after);
  assert.equal(grant.original, after);
  assert.equal(grant.depth, 0);
  assert.equal(grant.predecessor, undefined);
});

for (const writer of [true, false]) {
  test('out-of-order merges wait for the exact ' + (writer ? 'writer' : 'external') + ' receipt', async () => {
    const f = writer ? writerPR() : fixture();
    await f.run();
    f.sync();
    const earlier = structuredClone(f.context);
    f.sync('d'.repeat(40));
    const later = structuredClone(f.context);
    let waits = 0;
    f.options.wait = async ms => {
      assert.equal(ms, 10000);
      assert.equal(++waits, 1);
      Object.assign(f.context, earlier);
      await f.run();
      Object.assign(f.context, later);
    };
    await f.run();
    assert.equal(waits, 1);
    const [, prior, current] = f.checks.map(c => JSON.parse(c.output.summary));
    assert.equal(prior.historyOnly, true);
    assert.equal(current.predecessor, prior.run);
    assert.equal(current.historyOnly, false);
    assert.equal(await admit(f.options), (writer ? 'writer:' : 'external:') + f.pr.head.sha);
  });
}

for (const timing of ['before', 'during']) test('second merge arrives ' + timing + ' first proof', async () => {
  const f = fixture();
  await f.run();
  f.sync();
  const first = structuredClone(f.context);
  const secondHead = 'd'.repeat(40);
  const secondBase = 'e'.repeat(40);
  f.pr.base.sha = secondBase;
  allowAdvance(f, base, secondBase);
  f.sync(secondHead);
  const second = structuredClone(f.context);
  Object.assign(f.context, first);
  if (timing === 'during') Object.assign(f.pr, structuredClone(first.payload.pull_request));
  f.options.proof = (_, prior, next) => {
    assert.equal(prior.head, head);
    assert.equal(next.head, after);
    assert.equal(next.base, base);
    Object.assign(f.pr, structuredClone(second.payload.pull_request));
    return 'merge';
  };
  await f.run();
  const predecessor = JSON.parse(f.checks[1].output.summary);
  assert.equal(predecessor.historyOnly, true);
  await assert.rejects(admit(f.options), /PR changed/);
  assert.equal(f.checks.length, 2);
  assert.equal(predecessor.head, after);
  assert.equal(predecessor.predecessor, 31);
  // Even if GitHub returns the previous revision, it cannot schedule CI.
  Object.assign(f.pr, structuredClone(first.payload.pull_request));
  assert.equal(await admit(f.options), '');
  Object.assign(f.pr, structuredClone(second.payload.pull_request));
  Object.assign(f.context, second);
  f.options.proof = (_, prior, next) => {
    assert.equal(prior.head, after);
    assert.equal(next.head, secondHead);
    return 'merge';
  };
  await f.run();
  const latest = JSON.parse(f.checks[2].output.summary);
  assert.equal(latest.predecessor, 32);
  assert.equal(latest.issued, predecessor.issued);
  assert.equal(latest.historyOnly, false);
  assert.equal(await admit(f.options), 'external:' + secondHead);
});

test('a second sync cannot skip a missing predecessor', async () => {
  const f = fixture();
  await f.run();
  f.sync();
  f.sync('d'.repeat(40));
  await assert.rejects(f.run(), /No prior grant/);
  assert.equal(f.checks.length, 1);
});

test('a verified sync cannot carry authorization across an ordinary contributor push', async () => {
  const f = fixture();
  await f.run();
  f.sync();
  f.pr.head.sha = 'd'.repeat(40);
  await f.run();
  await assert.rejects(admit(f.options), /PR changed/);
  f.sync('e'.repeat(40));
  await assert.rejects(f.run(), /No prior grant/);
});

function addOtherChecks(f, count) {
  const other = structuredClone(f.checks[0]);
  other.output.summary = JSON.stringify({ ...JSON.parse(other.output.summary), key: 'another PR' });
  for (let i = 0; i < count; i++) f.checks.unshift({ ...other, id: i + 2 });
}

for (const count of [101, 1000]) test('last page of ' + count + ' checks controls deduplication and inheritance', async () => {
  const f = fixture();
  await f.run();
  addOtherChecks(f, count - 1);
  await assert.rejects(f.run(), /Duplicate/);
  f.sync();
  await f.run();
  assert.equal(JSON.parse(f.checks.at(-1).output.summary).predecessor, 31);
});

for (const [name, change] of Object.entries({
  'over limit': data => { data.total_count = 1001; },
  'short page': data => { data.check_runs.pop(); },
  'overlapping pages': data => { data.check_runs[0].id = 101; },
  'changed count': data => { data.total_count++; },
})) test('deny incomplete check history: ' + name, async () => {
  const f = fixture();
  await f.run();
  addOtherChecks(f, 100);
  const read = f.api.checks.listForRef;
  let calls = 0;
  f.api.checks.listForRef = args => {
    const result = read(args);
    if (args.ref === head) {
      calls++;
      if (args.page === (name === 'over limit' ? 1 : 2)) change(result.data);
    }
    return result;
  };
  f.sync();
  await assert.rejects(f.run(), /history/);
  assert.equal(calls, name === 'over limit' ? 1 : 2);
  assert.equal(f.checks.length, 101);
});

test('expiry during the final live read prevents publication', async () => {
  const f = fixture();
  let reads = 0;
  let time = Date.parse(created) + 1000;
  f.options.now = () => time;
  const get = f.api.pulls.get;
  f.api.pulls.get = args => {
    if (++reads === 2) time = Date.parse(created) + 86400000;
    return get(args);
  };
  await assert.rejects(f.run(), /expired/);
  assert.equal(reads, 2);
  assert.equal(f.checks.length, 0);
});

for (const [status, conclusion, retry] of [
  ['completed', 'failure', true], ['completed', 'cancelled', true], ['completed', 'timed_out', true],
  ['in_progress', null, false], ['completed', 'success', false], ['completed', null, false],
]) test('redelivery after ' + status + ' / ' + conclusion, async () => {
  const f = fixture();
  await f.run();
  f.receipts.clear();
  f.context.runId++;
  const get = f.api.actions.getWorkflowRun;
  f.api.actions.getWorkflowRun = args => ({ data: { ...get(args).data, status, conclusion } });
  if (retry) {
    await f.run();
    assert.equal(f.checks.length, 2);
    assert.equal(JSON.parse(f.checks[1].output.summary).issued, Date.parse(created));
    assert.ok(f.receipts.has(f.context.runId));
  } else {
    await assert.rejects(f.run(), /Duplicate/);
    assert.equal(f.checks.length, 1);
  }
});

test('real clean merge succeeds, wrong parents, changed content, conflicts and rebases fail', async t => {
  const cwd = fs.mkdtempSync(path.join(tmpdir(), 'ci-history-'));
  t.after(() => fs.rmSync(cwd, { recursive: true, force: true }));
  const git = (...args) => execFileSync('git', ['-c','user.name=test','-c','user.email=test@example.org',
    '-c','core.hooksPath=/dev/null',...args], {cwd, encoding: 'utf8', stdio: 'pipe'}).trim();
  function commit(name, text) {
    fs.writeFileSync(path.join(cwd,name), text);
    git('add', name);
    git('commit','-qm','update');
    return git('rev-parse','HEAD');
  }
  git('init','-q','-b','main');
  const root = commit('shared', 'original');
  git('checkout','-qb','topic');
  const first = commit('shared', 'approved');
  const old = { base: root, head: commit('file','second') };
  git('checkout','-q','main');
  const base = commit('other','new');
  git('checkout','-q','topic');
  git('merge','--no-edit',base);
  const merged = git('rev-parse','HEAD');
  const prove = head => proveSync(cwd,old,{ base,head });
  const f = fixture();
  f.pr.head.sha = old.head;
  f.pr.base.sha = old.base;
  f.event.body = f.comment.body = '/ok-to-test ' + old.head;
  f.options.proof = (_, before, next) => proveSync(cwd, before, next);
  await f.run();
  f.pr.base.sha = base;
  f.sync(merged);
  await f.run();
  assert.equal(JSON.parse(f.checks[1].output.summary).method, 'merge');
  assert.equal(f.checks[1].head_sha, merged);
  const forged = (...parents) => git('commit-tree', git('rev-parse', 'HEAD^{tree}'),
    ...parents.flatMap(p => ['-p',p]), '-m','merge');
  assert.throws(() => prove(forged(base,old.head)), /parents/);
  fs.chmodSync(path.join(cwd, 'file'), 0o755);
  git('add', '--chmod=+x', 'file');
  git('commit', '-qm', 'mode change');
  assert.throws(() => prove(forged(old.head,base)), /tree/);
  commit('extra','unexpected');
  assert.throws(() => prove(forged(old.head,base)), /tree/);
  git('checkout','-q','--detach',base);
  git('cherry-pick',first,old.head);
  assert.throws(() => prove(git('rev-parse','HEAD')), /parents/);
  const tip = git('rev-parse','HEAD');
  assert.throws(() => proveSync(cwd, { head: old.head, base: null }, { base, head: tip }), /Invalid revision/);
  git('checkout','-q','main');
  const advanced = commit('more', 'advanced');
  git('checkout', '-q', '--detach', merged);
  git('merge', '--no-edit', advanced);
  const latest = { base: advanced, head: git('rev-parse', 'HEAD') };
  assert.equal(proveSync(cwd, { head: old.head, merges: [{ base, head: merged }] }, latest), 'merge');
  assert.throws(() => proveSync(cwd, { head: old.head, merges: [{ base, head: tip }] }, latest), /parents/);
  git('checkout', '-q', 'main');
  const conflict = commit('shared','conflict');
  assert.throws(() => proveSync(cwd,old,{ base: conflict,head: forged(old.head,conflict) }));
});

test('duplicate delivery, replay and sync depth are bounded', async () => {
  const f = fixture();
  await f.run();
  f.context.runId = 39;
  await assert.rejects(f.run(), /Duplicate/);
  for (let i = 0; i < 8; i++) {
    f.sync(String(i).repeat(40));
    await f.run();
  }
  f.sync(after);
  await assert.rejects(f.run(), /limit/);
  assert.equal(f.checks.length, 9);
  f.options.wait = async () => assert.fail('the ninth merge needs fresh approval');
  assert.equal(await admit(f.options), '');
});

test('failed check publication cannot issue a receipt', async () => {
  const f = fixture();
  f.api.checks.create = () => { throw Error('unavailable'); };
  await assert.rejects(f.run(), /unavailable/);
  assert.equal(f.receipts.size, 0);
});

test('an approval check without a trusted originating workflow cannot be inherited', async () => {
  const f = fixture();
  await f.run();
  f.sync();
  const read = f.api.actions.getWorkflowRun;
  f.api.actions.getWorkflowRun = args => {
    const run = read(args);
    run.data.path = '.github/workflows/other.yml';
    return run;
  };
  await assert.rejects(f.run(), /origin/);
});

test('ordinary labels never trigger ALL CI and only the protected relay can call it', () => {
  const entry = fs.readFileSync(path.join(__dirname, '../workflows/entrypoint.yaml'), 'utf8');
  const relay = fs.readFileSync(path.join(__dirname, '../workflows/approved-pr-ci.yml'), 'utf8');
  assert.match(entry, /pull_request_target:\n    types: \[ opened, synchronize, reopened, ready_for_review \]/);
  assert.match(entry, /\n  workflow_call:/);
  assert.match(relay, /pull_request_target:\n    types: \[labeled\]\n    branches: \[main\]/);
  assert.match(relay, /uses: \.\/\.github\/workflows\/entrypoint\.yaml/);
  assert.doesNotMatch(relay, /concurrency:|secrets\.TOKEN_ACTION|^    name: .*\$\{\{/m);
  const tests = relay.split('\n  tests:')[1].split('\n  result:')[0];
  assert.match(tests, /checks: read/);
  assert.doesNotMatch(tests, /checks: write|\*publish/);
  assert.match(relay, /needs: \[start, tests\]/);
  const invoke = relay.match(/    if: >-\n((?:      [^\n]+\n)+)/)[1];
  const relayTitle = relay.match(/run-name: >-\n  \$\{\{ ([\s\S]*?) \}\}\n/)[1];
  const title = entry.match(/run-name: >-\n  \$\{\{ ([\s\S]*?) \}\}\n/)[1];
  const group = entry.match(/^  group: >-\n\s*\$\{\{ ([\s\S]*?) \}\}$/m)[1];
  const preflight = entry.match(/name: CI preflight\n    if: >-\n([\s\S]*?)\n    runs-on:/)[1];
  const content = entry.match(/id: check_pr_valid\n        if: (.*)/)[1];
  const format = (s, ...args) => s.replace(/\{(\d+)\}/g, (_, i) => args[i]);
  for (const [action, sender, name, base_ref, enabled, runs] of [
    ['labeled', bot, 'ci:run-approved', 'main', true, true],
    ['labeled', bot, 'ci:run-approved', 'main', false, false],
    ['labeled', bot, 'ci:run-approved', '4.2-dev', true, false],
    ['labeled', user, 'ci:run-approved', 'main', true, false],
    ['labeled', { ...bot, id: user.id }, 'ci:run-approved', 'main', true, false],
    ['labeled', user, 'kind/bug', 'main', true, false],
    ['labeled', bot, 'kind/enhancement', 'main', false, false],
    ['labeled', bot, 'kind/test-ci', 'main', true, false],
    ['labeled', bot, 'size/M', 'main', true, false],
    ['labeled', bot, 'kind/test-ci', '3.0-dev', false, false],
    ['opened', contributor, '', 'main', true, true],
    ['synchronize', bot, '', 'main', true, true],
    ['synchronize', user, '', 'main', false, true],
    ['synchronize', bot, '', '4.2-dev', true, true],
    ['reopened', user, '', '4.2-dev', false, true],
    ['ready_for_review', user, '', 'main', true, true],
  ]) {
    const event = { action, number: 2, sender, label: { name }, repository: { default_branch: 'main' }, pull_request: {
      title: 'CI label ignored', head: { sha: head, repo: { full_name: 'user/repo' }, ref: 'topic' },
    } };
    const ref = file => 'pilot/test/.github/workflows/' + file + '@refs/heads/main';
    const options = { format, vars: { FORK_CI_REPOSITORY: enabled ? '8' : '' },
      github: { event, base_ref, repository_id: '8', run_id: 90, workflow: 'MatrixOne ALL CI',
        event_name: 'pull_request_target', repository: 'pilot/test',
        workflow_ref: ref(action === 'labeled' ? 'approved-pr-ci.yml' : 'entrypoint.yaml') } };
    for (const file of ['other.yml', action === 'labeled' ? 'entrypoint.yaml' : 'approved-pr-ci.yml']) {
      assert.equal(runInNewContext(preflight, { ...options, github: { ...options.github, workflow_ref: ref(file) } }), false);
    }
    assert.equal(runInNewContext(preflight, options), runs);
    assert.equal(runInNewContext(preflight, { ...options, github: { ...options.github, event_name: 'pull_request' } }), false);
    if (action === 'labeled') {
      assert.equal(base_ref === 'main' && runInNewContext(invoke, options), runs);
      assert.equal(runInNewContext(group, options), 'ci-label-90');
      if (runs) assert.equal(runInNewContext(relayTitle, options), 'CI label 2 ' + head);
      else if (sender !== bot || name !== 'ci:run-approved') assert.equal(runInNewContext(relayTitle, options), 'CI label ignored');
    } else if (enabled && base_ref === 'main') {
      assert.equal(runInNewContext(title, options), 'PR #2 ' + action + ' · CI label ignored');
      const current = runInNewContext(group, options);
      event.pull_request.head.sha = after;
      assert.notEqual(runInNewContext(group, options), current);
      event.pull_request.head.sha = head;
      event.number++;
      assert.notEqual(runInNewContext(group, options), current);
      event.number--;
    } else {
      assert.equal(runInNewContext(group, options), 'user/repo/topic/MatrixOne ALL CI');
      assert.match(runInNewContext(title, options), /^PR 2 /);
    }
    if (!runs) continue;
    for (const revision of ['', 'external:' + head, 'writer:' + head]) {
      const steps = { admit: { outputs: { revision } } };
      assert.equal(runInNewContext(content, { ...options, steps }),
        !enabled || base_ref !== 'main' || !!revision);
    }
  }
  assert.ok(entry.indexOf('id: admit') < entry.indexOf('secrets.TOKEN_ACTION'));
  assert.match(entry, /admission: \$\{\{ needs\.preflight\.outputs\.admission \}\}/);
  assert.match(entry, /await admit\(\{ github, context \}\) !== approved/);
  const rules = fs.readFileSync(path.join(__dirname, '../mergify.yml'), 'utf8');
  assert.match(rules, /- base=main\n +\- "check-pending = @github-actions\/External CI request"\n +actions:\n +label:\n +toggle:\n +- ci:run-approved/);
});

test('ordinary labels reserve no runner and a partial retry cannot start the shared suite', () => {
  const yaml = fs.readFileSync(path.join(__dirname, '../workflows/approved-pr-ci.yml'), 'utf8');
  const condition = job => yaml.split('\n  ' + job + ':')[1].match(/^    if: (.*)$/m)[1];
  const start = condition('tests');
  const finish = condition('result');
  for (const [check_id, attempt, tests, publisher] of [
    ['', '', false, false], ['200', '1', false, true], ['201', '2', true, true],
  ]) {
    const scope = { needs: { start: { outputs: { check_id, attempt } } },
      github: { run_attempt: '2' }, always: () => true, cancelled: () => false };
    assert.equal(runInNewContext(start, scope), tests);
    assert.equal(runInNewContext(finish, scope), publisher);
    assert.equal(runInNewContext(finish, { ...scope, cancelled: () => true }), publisher);
  }
  assert.match(yaml, /CHECK_ATTEMPT: \$\{\{ needs\.start\.outputs\.attempt \}\}/);
  assert.match(yaml, /VERIFIED_ATTEMPT: \$\{\{ needs\.tests\.outputs\.verified_attempt \}\}/);
  assert.match(yaml, /CHECK_ID: \$\{\{ needs\.start\.outputs\.check_id \}\}/);
  assert.match(yaml, /CALL_RESULT: \$\{\{ needs\.tests\.result \}\}/);
  assert.match(yaml, /ref: \$\{\{ github\.workflow_sha \}\}/);
  assert.doesNotMatch(yaml, /ref: .*head|download-artifact|checks: write-all/);
});

async function approvedRun() {
  const f = fixture();
  await f.run();
  const checks = [];
  const updates = [];
  const env = { ...f.options.env, GITHUB_ACTOR_ID: String(bot.id),
    GITHUB_WORKFLOW_REF: 'pilot/test/.github/workflows/approved-pr-ci.yml@refs/heads/main',
    PHASE: 'start', CALL_RESULT: 'success', VERIFIED_ATTEMPT: '1' };
  const context = { ...f.context, eventName: 'pull_request_target', runId: 90, payload: {
    repository: f.pr.base.repo, action: 'labeled', pull_request: structuredClone(f.pr),
    sender: bot, label: { name: 'ci:run-approved' },
  } };
  const core = { setOutput(key, value) {
    assert.equal(key, 'check_id');
    env.CHECK_ID = value;
    env.CHECK_ATTEMPT = env.GITHUB_RUN_ATTEMPT;
  } };
  const get = id => checks.find(check => check.id === id);
  Object.assign(f.api.checks, {
    create(args) {
      const data = { ...args, id: 200 + checks.length, app: { id: 15368 } };
      checks.push(data);
      return { data };
    },
    get: ({ check_run_id }) => ({ data: get(check_run_id) }),
    update(args) {
      updates.push(args);
      Object.assign(get(args.check_run_id), args);
    },
  });
  const run = () => publish({ ...f.options, env, context, core });
  return { ...f, checks, updates, env, context, start: run, finish() { env.PHASE = 'finish'; return run(); } };
}

test('only an admitted external run creates a pending check and finishes its own attempt', async () => {
  const f = await approvedRun();
  await f.start();
  assert.equal(f.env.CHECK_ID, '200');
  assert.equal(f.checks[0].name, 'CI Required');
  assert.equal(f.checks[0].head_sha, head);
  assert.equal(f.checks[0].external_id, 'approved-pr-ci/90/1');
  assert.equal(f.checks[0].status, 'in_progress');
  assert.equal(f.checks[0].details_url, 'https://github.com/pilot/test/actions/runs/90/attempts/1');
  await f.finish();
  assert.equal(f.checks[0].conclusion, 'success');
  await assert.rejects(f.finish(), /does not belong/);
  Object.assign(f.env, { PHASE: 'start', GITHUB_RUN_ATTEMPT: '2', VERIFIED_ATTEMPT: '2' });
  await f.start();
  assert.equal(f.checks[1].status, 'in_progress');
  assert.equal(f.checks[1].external_id, 'approved-pr-ci/90/2');
  await f.finish();
  assert.deepEqual(f.updates.map(u => [u.check_run_id, u.conclusion]), [[200, 'success'], [201, 'success']]);
});

test('cancellation closes the current check and a full retry owns a new one', async () => {
  const yaml = fs.readFileSync(path.join(__dirname, '../workflows/approved-pr-ci.yml'), 'utf8');
  const result = yaml.split('\n  result:')[1];
  const finish = result.match(/^    if: (.*)$/m)[1];
  const checkout = yaml.match(/id: trusted\n +if: (.*)/)[1];
  const cleanup = result.match(/name: Close cancelled check\n +if: (.*)/)[1];
  const cancelled = result.match(/^          CALL_RESULT: (\w+)$/m)[1];
  for (const [call, stopped] of [['cancelled', false], ['cancelled', true], ['success', true]]) {
    const f = await approvedRun();
    await f.start();
    const needs = { start: { outputs: { check_id: f.env.CHECK_ID } }, tests: { result: call } };
    const steps = { trusted: { outcome: 'success' }, publish: { outcome: stopped ? 'skipped' : 'success' } };
    const ctx = { needs, steps, env: { PHASE: 'finish' }, always: () => true,
      cancelled: () => stopped, success: () => !stopped };
    assert.ok(runInNewContext(finish, ctx));
    assert.ok(runInNewContext(checkout, ctx));
    f.env.CALL_RESULT = runInNewContext(cleanup, ctx) ? cancelled : call;
    await f.finish();
    assert.equal(f.checks[0].status, 'completed');
    assert.equal(f.checks[0].conclusion, 'cancelled');
    steps.publish.outcome = 'success';
    assert.equal(runInNewContext(cleanup, ctx), false);
    Object.assign(f.env, { PHASE: 'start', GITHUB_RUN_ATTEMPT: '2', VERIFIED_ATTEMPT: '2', CALL_RESULT: 'success' });
    await f.start();
    await f.finish();
    assert.deepEqual(f.updates.map(u => [u.check_run_id, u.conclusion]), [[200, 'cancelled'], [201, 'success']]);
  }
});

test('partial retries direct the operator to a full rerun without touching the previous check', async () => {
  const f = await approvedRun();
  await f.start();
  f.env.GITHUB_RUN_ATTEMPT = '2';
  f.api.checks.get = () => assert.fail('an earlier check must not be reused');
  for (const result of ['skipped', 'cancelled']) {
    f.env.CALL_RESULT = result;
    await assert.rejects(f.finish(), /Re-run all jobs/);
  }
  assert.deepEqual(f.updates, []);
});

test('approval follows the native gate when a reusable workflow reports failure', async () => {
  const entry = fs.readFileSync(path.join(__dirname, '../workflows/entrypoint.yaml'), 'utf8');
  const gate = entry.split('\n  ci-required:')[1].split('\n  matrixone-ci-30:')[0];
  const output = gate.match(/^      verified_attempt: \$\{\{ (.*) \}\}$/m)[1];
  const attempt = (status, outcome) => runInNewContext(output, {
    job: { status }, steps: { verify: { outcome } }, github: { run_attempt: '1' },
  });
  assert.match(entry, /value: \$\{\{ jobs\.ci-required\.outputs\.verified_attempt \}\}/);
  const pass = { result: 'success' };
  const jobs = {
    preflight: { ...pass, outputs: { pr_valid: 'true', sdk_required: 'false',
      compose_group: '0', launch_group: '1', generation: '90-1' } },
    'docs-check': pass, 'matrixone-ci': pass, 'matrixone-coverage-merge': pass,
    'matrixone-ut-coverage': { ...pass, outputs: { coverage_ready: 'true' } },
    'matrixone-compose-ci': pass, 'matrixone-standalone-ci': pass,
  };
  for (const [scope, failed, required] of [
    ['bvt', 'matrixone-shared-build', false],
    ['full', 'matrixone-shared-build', false],
    ['docs', 'matrixone-utils-ci', false],
    ['ut', 'matrixone-ci', true],
    ['sdk', 'python-sdk', true],
    ['bvt', 'matrixone-compose-ci', true],
    ['full', 'matrixone-coverage-merge', true],
    ['docs', 'docs-check', true],
  ]) {
    const needs = { ...jobs, [failed]: { result: 'failure' } };
    needs.preflight.outputs.sdk_required = String(scope === 'sdk');
    let result = 'success';
    try {
      verifyResults(scope, needs);
    } catch (error) {
      assert.equal(error.message, failed + ': failure');
      result = 'failure';
    }
    assert.equal(result, required ? 'failure' : 'success', failed);
    const f = await approvedRun();
    await f.start();
    f.env.CALL_RESULT = 'failure';
    f.env.VERIFIED_ATTEMPT = attempt(result, result);
    if (required) await assert.rejects(f.finish());
    else await f.finish();
    assert.equal(f.checks[0].conclusion, result, failed);
  }
  for (const [job, step] of [['success', 'skipped'], ['success', 'failure'], ['failure', 'success'], ['cancelled', 'success']])
    assert.equal(attempt(job, step), '');
});

test('ordinary labels, missing receipts, wrong sources and unselected runs create no required check', async () => {
  for (const change of [
    f => { f.context.payload.label.name = 'kind/bug'; },
    f => { f.context.payload.sender = user; }, f => { f.env.GITHUB_ACTOR_ID = '7'; },
    f => { f.context.runId--; }, f => { f.receipts.clear(); }, f => { f.pr.head.sha = after; },
    f => { f.context.eventName = 'workflow_dispatch'; }, f => { f.env.GITHUB_WORKFLOW_REF = 'other'; },
    f => { f.env.FORK_CI_REPOSITORY = ''; }, f => { f.access.permission = 'read'; },
  ]) {
    const f = await approvedRun();
    change(f);
    await assert.rejects(f.start());
    assert.deepEqual(f.checks, []);
    assert.deepEqual(f.updates, []);
  }
});

test('an unverified result or a revoked grant closes the admitted check as failed', async () => {
  for (const change of [
    f => { f.env.CALL_RESULT = 'skipped'; },
    f => { delete f.env.CALL_RESULT; }, f => { f.env.CALL_RESULT = 'failure'; f.env.VERIFIED_ATTEMPT = '2'; },
    f => { delete f.env.VERIFIED_ATTEMPT; }, f => { f.env.VERIFIED_ATTEMPT = '2'; },
    f => { f.access.permission = 'read'; }, f => { f.pr.head.sha = after; },
    f => { f.comment.lastEditedAt = created; }, f => { f.receipts.clear(); },
  ]) {
    const f = await approvedRun();
    await f.start();
    change(f);
    await assert.rejects(f.finish());
    assert.deepEqual(f.updates.map(u => u.conclusion), ['failure']);
  }
});

test('a retry cannot update another attempt, app, head or check', async () => {
  for (const change of [
    f => { f.env.GITHUB_RUN_ATTEMPT = '2'; }, f => { f.checks[0].name = 'other'; },
    f => { f.env.CALL_RESULT = 'cancelled'; f.checks[0].external_id = 'approved-pr-ci/90/2'; },
    f => { f.checks[0].app.id++; }, f => { f.checks[0].head_sha = after; },
    f => { f.checks[0].external_id = 'approved-pr-ci/91/1'; }, f => { f.context.runId++; },
    f => { f.env.CHECK_ID = '0'; }, f => { f.checks[0].status = 'completed'; },
  ]) {
    const f = await approvedRun();
    await f.start();
    change(f);
    await assert.rejects(f.finish());
    assert.deepEqual(f.updates, []);
  }
});

test('check creation and publication failures propagate without a passing result', async () => {
  const f = await approvedRun();
  f.api.checks.create = () => { throw Error('create failed'); };
  await assert.rejects(f.start(), /create failed/);
  assert.equal(f.env.CHECK_ID, undefined);
  const g = await approvedRun();
  await g.start();
  g.api.checks.update = () => { throw Error('update failed'); };
  await assert.rejects(g.finish(), /update failed/);
  assert.equal(g.checks[0].status, 'in_progress');
});

test('admission serializes commands and pushes per PR and head through receipt publication', () => {
  const yaml = fs.readFileSync(path.join(__dirname, '../workflows/external-ci-admission.yml'), 'utf8');
  const expression = yaml.match(/group: >-\n\s*\$\{\{ ([\s\S]*?) \}\}\n  queue: max/)[1];
  const group = event => runInNewContext(expression, {
    github: { event, run_id: 42 }, fromJSON: JSON.parse,
    startsWith: (text, prefix) => text.startsWith(prefix), contains: (list, val) => list.includes(val),
    format: (s, ...args) => s.replace(/\{(\d+)\}/g, (_, i) => args[i]),
  });
  const push = (number, sha) => group({ pull_request: { number, head: { sha } } });
  const command = (body, author_association = 'MEMBER') => group({
    issue: { pull_request: {}, number: 2 }, comment: { body, author_association },
  });
  assert.equal(push(2, head), command('/ok-to-test ' + head));
  assert.notEqual(push(2, head), push(3, head));
  assert.notEqual(push(2, head), push(2, after));
  assert.notEqual(push(2, head), command('/ok-to-test ' + head, 'NONE'));
  assert.notEqual(push(2, head), command('hello'));
});

test('only a new PR conversation command may request comment admission', () => {
  const yaml = fs.readFileSync(path.join(__dirname, '../workflows/external-ci-admission.yml'), 'utf8');
  assert.match(yaml, /issue_comment:\n    types: \[created\]/);
  assert.match(yaml, /github.event.issue.pull_request/);
  assert.doesNotMatch(yaml, /pull_request_review|workflow_run:|\$\{\{\s*github.event.comment.body\s*\}\}/);
  assert.match(yaml, /^concurrency:\n  group: [\s\S]*?^  queue: max$/m);
  assert.doesNotMatch(yaml, /cancel-in-progress/);
  assert.doesNotMatch(yaml, /download-artifact|actions\/cache/);
  assert.doesNotMatch(yaml, /workflow_dispatch:|inputs\./);
  assert.match(yaml, /vars.FORK_CI_REPOSITORY == github.repository_id/);
  assert.match(yaml, /ref: \$\{\{ github.workflow_sha \}\}/);
  assert.match(yaml, /persist-credentials: false/);
  assert.doesNotMatch(yaml, /CI Required|secrets:|self-hosted|actions: write/);
  assert.doesNotMatch(yaml.split('\njobs:')[1], /pull_request.head.sha/);
  assert.match(yaml, /size=2G,nosuid,nodev,noexec/);
  for (const [, action] of yaml.matchAll(/uses: (\S+)/g)) assert.match(action, /@[a-f0-9]{40}$/);
});
