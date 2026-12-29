'use strict';

const assert = require('node:assert/strict');
const { execFileSync } = require('node:child_process');
const { readFileSync } = require('node:fs');
const { join, resolve } = require('node:path');
const test = require('node:test');
const { runInNewContext } = require('node:vm');
const { releaseCompletedCoverageWorkers } = require('./cancel-superseded.cjs');

const workflow = file => readFileSync(join(__dirname, '../workflows', file), 'utf8');
const dir = resolve(process.env.COVERAGE_COMPANION_DIR);
const pin = execFileSync('git', ['-C', dir, 'rev-parse', 'HEAD'], { encoding: 'utf8' }).trim();
const sharedDir = resolve(process.env.SHARED_COMPANION_DIR);
const sharedPin = execFileSync('git', ['-C', sharedDir, 'rev-parse', 'HEAD'], { encoding: 'utf8' }).trim();
const fixture = JSON.parse(execFileSync('python3',
  ['-I', join(__dirname, 'coverage-standby-pinned-fixture.py'), dir], { encoding: 'utf8' }));

function assertCompanionPins(entry, worker, contract, pin, sharedPin) {
  assert.match(pin, /^[a-f0-9]{40}$/);
  assert.match(sharedPin, /^[a-f0-9]{40}$/);
  const pinnedUses = (text, name) => [...text.matchAll(new RegExp(
    `^[ \\t]*uses:[ \\t]+matrixorigin/CI/\\.github/workflows/${name}\\.yaml@([^ \\t\\r\\n]+)[ \\t]*$`, 'gm'))]
    .map(([, ref]) => ref);
  assert.deepEqual(pinnedUses(entry, 'coverage-ut'), [pin]);
  assert.ok(entry.includes(`ref: ${pin}\n          path: .shared-entry`),
    'preflight must evaluate the same selector as the normal Coverage workflow');
  assert.deepEqual(pinnedUses(entry, 'coverage-merge'), [pin]);
  assert.deepEqual(pinnedUses(worker, 'coverage-worker'), [pin, pin, sharedPin]);
  assert.deepEqual(pinnedUses(entry, 'shared-pr-ut'), [sharedPin]);
  assert.deepEqual(pinnedUses(entry, 'ci'), ['main', sharedPin, 'release/3.0-dev']);
  assert.deepEqual(pinnedUses(worker, 'ci'), [sharedPin]);
  const checkouts = [...contract.matchAll(
    /^[ \t]*repository: matrixorigin\/CI\n[ \t]*ref:[ \t]*([^ \t\r\n]+)[ \t]*$/gm)].map(([, ref]) => ref);
  assert.deepEqual(checkouts, [pin, sharedPin],
    'the contract must exercise both the legacy and shared CI revisions');
}

test('the protected caller and all worker routes agree with their pinned selectors', () => {
  const entry = workflow('entrypoint.yaml');
  const worker = workflow('coverage-standby-worker.yaml');
  assert.match(entry, /^on:\n  pull_request_target:/m);
  assert.match(entry, /branches: \[ main, 4\.2-dev,/);
  const allowed = Object.fromEntries([...worker.matchAll(/contains\(fromJSON\('([^']+)'\), fromJSON\(inputs.ticket\)\.(site|scale_set)\)/g)]
    .map(([, list, field]) => [field, JSON.parse(list).sort()]));
  assert.deepEqual(allowed, fixture.placements);
  assert.ok(!worker.includes('CS_COVERAGE_CAPACITY'),
    'the worker must never receive the capacity read credential');
  assertCompanionPins(entry, worker, workflow('coverage-identity-contract.yml'), pin, sharedPin);
  assert.ok(worker.includes('uses: ./.github/workflows/coverage-standby-identity.yaml'));
});

test('only an eligible full PR switches both UT jobs, including on the release branch', () => {
  const entry = workflow('entrypoint.yaml');
  const legacy = readFileSync(join(dir, '.github/workflows/coverage-ut.yaml'), 'utf8');
  const reviewed = legacy.match(/ref: ([a-f0-9]{40})\n          path: reviewed/)[1];
  assert.ok(entry.includes(`ref: ${reviewed}\n          path: .shared-reviewed`));
  assert.match(entry, /shared_ut: \$\{\{ steps\.shared_entry\.outputs\.allowed \}\}/);
  assert.match(entry, /shared_head: \$\{\{ steps\.shared_entry\.outputs\.head_sha \}\}/);
  assert.match(entry, /shared_source: \$\{\{ steps\.shared_entry\.outputs\.head_repository \}\}/);
  assert.match(entry, /admitted_head: \$\{\{ needs\.preflight\.outputs\.shared_head \}\}/);
  assert.match(entry, /admitted_source: \$\{\{ needs\.preflight\.outputs\.shared_source \}\}/);
  const selector = entry.split('      - id: shared_entry\n')[1].split('      - id: plan\n')[0];
  assert.match(selector, /if: steps\.shared_ut\.outputs\.enabled == 'true'/);
  assert.match(selector, /python3 \.shared-entry\/scripts\/coverage_pr_entry\.py/);
  assert.match(selector, /COVERAGE_ENABLE_4_2_DEV: \$\{\{ github\.base_ref == '4\.2-dev' \}\}/);
  assert.match(selector, /COVERAGE_ADMISSION: \$\{\{ steps\.admit\.outputs\.revision \}\}/);
  const normal = ['matrixone-ci', 'matrixone-ut-coverage'];
  const shared = ['matrixone-ci-shared-sca', 'matrixone-shared-ut'];
  for (const base of ['main', '4.2-dev']) {
    for (const allowed of ['true', 'false', '']) {
      const chosen = (allowed_attempt) => [...normal, ...shared].filter(name => {
        const outputs = { pr_valid: 'true', scope: 'full', shared_ut: allowed, allowed_attempt };
        const block = entry.split(`\n  ${name}:\n`)[1];
        const condition = block.match(/^    if: \$\{\{ (.*) \}\}$/m)[1];
        return runInNewContext(condition, {
          needs: { preflight: { outputs } }, github: { base_ref: base, run_attempt: '2' },
          contains: (items, value) => items.includes(value), fromJSON: JSON.parse,
        });
      });
      assert.deepEqual(chosen('any'), allowed === 'true' ? shared : normal);
      assert.deepEqual(chosen('2'), allowed === 'true' ? shared : normal);
      assert.deepEqual(chosen('1'), []);
    }
  }
});

test('both shared worker pins and the legacy worker pin are enforced', () => {
  const entry = workflow('entrypoint.yaml');
  const worker = workflow('coverage-standby-worker.yaml');
  const contract = workflow('coverage-identity-contract.yml');
  const wrong = '0000000000000000000000000000000000000000';
  for (const path of ['coverage-worker', 'ci']) {
    assert.throws(() => assertCompanionPins(entry,
      worker.replace(`${path}.yaml@${sharedPin}`, `${path}.yaml@${wrong}`), contract, pin, sharedPin));
  }
  assert.throws(() => assertCompanionPins(entry,
    worker.replace(`coverage-worker.yaml@${pin}`, `coverage-worker.yaml@${wrong}`), contract, pin, sharedPin));
  assert.throws(() => assertCompanionPins(
    entry.replace(`shared-pr-ut.yaml@${sharedPin}`, `shared-pr-ut.yaml@${wrong}`), worker, contract, pin, sharedPin));
  assert.throws(() => assertCompanionPins(
    entry.replace(`ref: ${pin}`, `ref: ${wrong}`), worker, contract, pin, sharedPin));
});

test('pinned failed-group retry and completed-attempt cleanup isolate same-name workers', async () => {
  const { parent, runs, jobs, artifacts, retry } = fixture;
  assert.deepEqual(retry, { child: 55, group: 0, attempt: 2, dispatch_count: 1 });
  assert.deepEqual([52, 53, 55].map(id => runs[id].display_title), ['GROUP0', 'GROUP0', 'GROUP0']);

  const markerReads = new Map(), cancelled = [];
  const actions = {
    getWorkflow: async ({ workflow_id }) => ({ data: {
      id: { 'entrypoint.yaml': 7, 'coverage-standby-worker.yaml': 8 }[workflow_id],
    } }),
    getWorkflowRunAttempt: async ({ run_id, attempt_number }) => {
      assert.equal(run_id, parent.id);
      assert.equal(attempt_number, 1); // cleanup the failed attempt, not the new attempt 2
      return { data: parent };
    },
    listWorkflowRuns: async ({ status }) => {
      assert.equal(status, undefined);
      const rows = Object.values(runs);
      return { data: { workflow_runs: rows, total_count: rows.length } };
    },
    listWorkflowRunArtifacts: async () => ({ data: { artifacts } }),
    getWorkflowRun: async ({ run_id }) => ({ data: runs[run_id] }),
    listJobsForWorkflowRunAttempt: async ({ run_id, attempt_number }) => {
      assert.equal(attempt_number, 1); // the dedicated worker has its own attempt number
      const n = (markerReads.get(run_id) || 0) + 1;
      markerReads.set(run_id, n);
      const rows = run_id === 52 && n === 1 ? jobs[run_id].slice(1) : jobs[run_id];
      return { data: { jobs: rows, total_count: rows.length } };
    },
    cancelWorkflowRun: async ({ run_id }) => {
      cancelled.push(run_id);
      assert.equal(run_id, 52);
      assert.equal(markerReads.get(run_id), 2);
      runs[run_id] = { ...runs[run_id], status: 'completed', conclusion: 'cancelled' };
    },
  };
  const summary = { addHeading() { return this; }, addRaw() { return this; }, async write() {} };
  await releaseCompletedCoverageWorkers({
    github: { rest: { actions }, request: async () => assert.fail('unexpected force cancel') },
    context: { eventName: 'workflow_run', repo: { owner: 'matrixorigin', repo: 'matrixone' },
      payload: { action: 'completed', workflow_run: parent } },
    core: { info() {}, summary }, wait: async () => {},
  });
  assert.deepEqual(cancelled, [52]);
  for (const id of [53, 55]) assert.equal(runs[id].status, 'in_progress');
  assert.equal(runs[54].conclusion, 'success');
  console.log(JSON.stringify({ companion: pin, retry, cancelled, preserved: [53, 54, 55],
    queuedMarkerReads: markerReads.get(52) }));
});
