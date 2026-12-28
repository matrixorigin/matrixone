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
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { cpSync, mkdtempSync, mkdirSync, readFileSync, rmSync, writeFileSync } = require('node:fs');
const { spawnSync } = require('node:child_process');
const { tmpdir } = require('node:os');
const { join } = require('node:path');
const { runInNewContext } = require('node:vm');
const { classify, resolveScope, verifyResults } = require('./change-scope.cjs');

const modified = filename => ({ filename, status: 'modified' });
test('only narrow kernel test, documentation and SDK paths receive exemptions', () => {
  for (const [paths, expected] of [
    [['README.md', 'docs/design/a.md'], 'docs'],
    [['BUILD.md', 'pkg/common/moerr/error_handling.md', 'etc/DEV_README.md'], 'docs'],
    [['.agents/skills/mo-dev/SKILL.md', '.claude/skills/mo-dev/SKILL.md', '.github/copilot-instructions.md'], 'docs'],
    [['docs/cn/source/index.rst', 'pkg/sql/README.MD', 'optools/guide.RST'], 'docs'],
    [['fixtures.md', 'pkg/fixtures-notes/README.md'], 'docs'],
    [['docs/design/a.svg'], 'docs'],
    [['pkg/sql/plan/a_test.go'], 'ut'],
    [['pkg/tests/upgrade/a_test.go', 'pkg/sql/README.md'], 'ut'],
    [['test/distributed/cases/a.test', 'test/distributed/cases/a.result'], 'bvt'],
    [['test/distributed/cases/a.sql', 'BUILD.md'], 'bvt'],
    [['pkg/a_test.go', 'test/distributed/cases/a.test'], 'full'],
    [['pkg/a_test.go', 'pkg/a.go'], 'full'],
    [['pkg/tests/testutils/helper.go'], 'full'],
    [['pkg/embed/testing.go'], 'full'],
    [['pkg/a/testdata/input.json'], 'full'],
    [['pkg/a/testdata/input.md'], 'full'],
    [['pkg/Fixtures/input.rst'], 'full'],
    [['pkg/fixtures/a_test.go'], 'full'],
    [['docs/fixtures/example.svg'], 'full'],
    [['pkg/a/README.md', 'pkg/a.go'], 'full'],
    [['docs/example.mdx'], 'full'], [['docs/input.txt'], 'full'],
    [['docs/example.html'], 'full'], [['pkg/a.svg'], 'full'],
    [['pkg/input.md\n'], 'full'], [['docs/input.rst\r\n'], 'full'],
    [['go.mod'], 'full'], [['Makefile'], 'full'],
    [['.github/workflows/entrypoint.yaml'], 'full'],
    [['test/distributed/run.sh'], 'full'],
    [['docs/example.sh'], 'full'], [['etc/cn.toml'], 'full'],
    [['pkg/../main_test.go'], 'full'],
    [['clients/python/matrixone/client.py'], 'sdk'],
    [['clients/python/tests/offline/a.py', 'pkg/sql/README.md'], 'sdk'],
    [['clients/python/tests/fixtures/input.md'], 'sdk'],
    [['clients/python/pyproject.toml', 'clients/python/requirements.txt'], 'sdk'],
    [['clients/python/client.py', 'pkg/a_test.go'], 'full'],
    [['clients/python/client.py', 'test/distributed/cases/a.sql'], 'full'],
  ]) assert.equal(classify(paths.map(modified), paths.length).scope, expected, paths.join(','));
});

test('renames consider the old path, including production-to-doc and production-to-test', () => {
  for (const filename of ['docs/a.md', 'pkg/README.md', 'BUILD.rst', 'pkg/a_test.go']) {
    assert.deepEqual(classify([{ filename, previous_filename: 'pkg/a.go', status: 'renamed' }], 1), { scope: 'full', sdk_required: false });
  }
  assert.deepEqual(classify([{ filename: 'pkg/b_test.go', previous_filename: 'pkg/a_test.go', status: 'renamed' }], 1), { scope: 'ut', sdk_required: false });
  assert.deepEqual(classify([{ filename: 'pkg/a_test.go', status: 'removed' }], 1), { scope: 'ut', sdk_required: false });
  assert.deepEqual(classify([{ filename: 'pkg/README.md', previous_filename: 'BUILD.rst', status: 'renamed' }], 1), { scope: 'docs', sdk_required: false });
  for (const [filename, previous_filename] of [
    ['pkg/README.md', 'pkg/testdata/input.md'],
    ['pkg/fixtures/input.rst', 'BUILD.rst'],
  ]) assert.deepEqual(classify([{ filename, previous_filename, status: 'renamed' }], 1), { scope: 'full', sdk_required: false });
  for (const status of ['added', 'removed']) {
    assert.deepEqual(classify([{ filename: 'pkg/README.md', status }], 1), { scope: 'docs', sdk_required: false });
  }
});

test('empty, capped, incomplete, duplicate and malformed lists fail closed', () => {
  const file = modified('pkg/a_test.go');
  for (const [files, count] of [
    [[], 0], [[file], 2], [[file, file], 2], [null, 1],
    [[{ ...file, status: 'renamed' }], 1], [[{ ...file, status: 'unknown' }], 1],
    [[null], 1], [[modified(null)], 1],
    [Array.from({ length: 3000 }, (_, i) => modified(`pkg/a${i}_test.go`)), 3000],
  ]) assert.deepEqual(classify(files, count), { scope: 'full', sdk_required: true });
  assert.deepEqual(classify([file], 1, true), { scope: 'full', sdk_required: true });
});

function client({ files = [modified('pkg/a_test.go')], revisions, error = false, baseRef = 'main' } = {}) {
  const pr = { number: 1, head: { sha: 'head' }, base: { sha: 'base', ref: baseRef }, changed_files: 1 };
  let calls = 0;
  return {
    context: { repo: { owner: 'owner', repo: 'repo' }, payload: { pull_request: pr } },
    github: {
      rest: { pulls: { get: async () => ({ data: revisions ? revisions[calls++] : pr }), listFiles: 'listFiles' } },
      paginate: async (method, params) => {
        assert.equal(method, 'listFiles');
        assert.equal(params.per_page, 100);
        if (error) throw new Error('API unavailable');
        return files;
      },
    },
    pr,
  };
}

test('API failure falls back to full and both sides of pagination check the revision', async () => {
  assert.deepEqual(await resolveScope(client()), { scope: 'ut', sdk_required: false });
  assert.deepEqual(await resolveScope(client({ error: true })), { scope: 'full', sdk_required: true });
  const { pr } = client();
  const movedHead = { ...pr, head: { sha: 'new' } };
  const movedBase = { ...pr, base: { ...pr.base, sha: 'new' } };
  const retargeted = { ...pr, base: { ...pr.base, ref: '4.2-dev' } };
  for (const revisions of [[movedHead], [pr, movedHead], [pr, movedBase],
    [retargeted, retargeted], [pr, retargeted]]) {
    await assert.rejects(resolveScope(client({ revisions })), /revision changed/);
  }
  for (const baseRef of [undefined, null, '']) {
    const fixture = client();
    fixture.pr.base.ref = baseRef;
    await assert.rejects(resolveScope(fixture), /Missing pull request base branch/);
  }
});

function movedMain({ baseRef = 'main', admitted = true } = {}) {
  const fixture = client({ baseRef, files: [modified('README.md')] });
  const { pr, github } = fixture;
  pr.state = 'open';
  pr.user = { id: 7 };
  pr.base = { ref: baseRef, sha: 'a'.repeat(40), repo: { id: 1 } };
  pr.head = { ref: 'topic', sha: 'b'.repeat(40), repo: { id: 2, owner: pr.user } };
  const next = structuredClone(pr);
  next.base.sha = 'c'.repeat(40);
  const comparison = { base_commit: { sha: pr.base.sha }, files: [modified('pkg/a_test.go')] };
  const progress = { status: 'ahead', merge_base_commit: { sha: pr.base.sha } };
  github.rest.pulls.get = () => ({ data: next });
  github.rest.repos = { compareCommitsWithBasehead: ({ basehead, per_page }) => {
    assert.equal(per_page, 1);
    if (basehead === pr.base.sha + '...' + next.base.sha) return { data: progress };
    if (basehead === next.base.sha + '...' + pr.base.sha) return { data: { status: 'behind' } };
    assert.equal(basehead, pr.base.sha + '...' + pr.head.sha);
    return { data: comparison };
  } };
  return { ...fixture, admitted, comparison, progress, next };
}

test('an admitted rerun compares the event commits when main advances', async () => {
  const f = movedMain();
  let reads = 0;
  f.github.paginate = () => { reads++; return [modified('README.md')]; };
  assert.deepEqual(await resolveScope(f), { scope: 'ut', sdk_required: false });
  assert.equal(reads, 0);
  for (const options of [{ admitted: false }, { baseRef: '4.2-dev' }])
    await assert.rejects(resolveScope(movedMain(options)), /revision changed/);
});

test('incomplete frozen comparisons and drift during pagination retain full CI with SDK', async () => {
  for (const change of [
    f => { f.comparison.files = []; },
    f => { f.comparison.base_commit.sha = f.next.base.sha; },
    f => { delete f.pr.changed_files; },
    f => { f.comparison.files = Array.from({ length: 300 }, (_, i) => modified(i + '.md')); f.pr.changed_files = 300; },
    f => { f.forceFull = true; },
    f => {
      const get = f.github.rest.pulls.get;
      f.github.rest.pulls.get = () => { f.github.rest.pulls.get = get; return { data: f.pr }; };
    },
  ]) {
    const f = movedMain();
    change(f);
    assert.deepEqual(await resolveScope(f), { scope: 'full', sdk_required: true });
  }
});

test('a proven advance cannot substitute for a matching PR or a stable head', async () => {
  for (const change of [
    f => { f.progress.status = 'diverged'; },
    f => { f.progress.merge_base_commit.sha = f.next.base.sha; },
    f => { f.next.base.ref = 'release'; },
    f => { f.next.head.sha = 'd'.repeat(40); },
    f => { f.next.number++; },
    f => { f.next.head.ref = 'other'; },
    f => { f.next.state = 'closed'; },
    f => { f.next.head.repo.id++; },
    f => { f.next.head.repo.owner.id++; },
    f => { f.github.rest.repos.compareCommitsWithBasehead = () => { throw Error('comparison unavailable'); }; },
    f => {
      const get = f.github.rest.pulls.get;
      f.github.rest.pulls.get = () => { f.github.rest.pulls.get = () => ({ data: f.pr }); return get(); };
    },
  ]) {
    const f = movedMain();
    change(f);
    await assert.rejects(resolveScope(f), /changed|unavailable|open PR/);
  }
});

test('scope planning recovers a confirmed throttle and still checks the live revision', async () => {
  const rateLimit = Object.assign(new Error('API rate limit exceeded for installation'), {
    status: 403, response: { headers: { 'retry-after': '60' } },
  });
  for (const stale of [false, true]) {
    const fixture = client();
    const get = fixture.github.rest.pulls.get;
    const waits = [];
    let reads = 0;
    fixture.github.rest.pulls.get = async (...args) => {
      if (++reads === 1) throw rateLimit;
      if (stale && reads === 3) return { data: { ...fixture.pr, head: { sha: 'new' } } };
      return get(...args);
    };
    const result = resolveScope({ ...fixture, sleep: async ms => waits.push(ms) });
    if (stale) await assert.rejects(result, /revision changed while classifying/);
    else assert.deepEqual(await result, { scope: 'ut', sdk_required: false });
    assert.deepEqual(waits, [60_000]);
    assert.equal(reads, 3);
  }

  for (const [error, expectedWaits, expectedReads] of [
    [rateLimit, [60_000, 60_000], 3],
    [Object.assign(new Error('secondary rate limit'), { status: 403 }), [60_000], 2],
    [Object.assign(new Error('Resource not accessible by integration'), { status: 403 }), [], 1],
  ]) {
    const fixture = client();
    const waits = [];
    let reads = 0;
    fixture.github.rest.pulls.get = async () => {
      reads++;
      throw error;
    };
    await assert.rejects(resolveScope({ ...fixture, sleep: async ms => waits.push(ms) }), e => e === error);
    assert.deepEqual(waits, expectedWaits);
    assert.equal(reads, expectedReads);
  }
});

test('a new explicit rate-limit hint can shorten the retry delay', async () => {
  const fixture = client();
  const get = fixture.github.rest.pulls.get;
  const waits = [];
  const retryAfter = ['60', '5'];
  fixture.github.rest.pulls.get = async (...args) => {
    if (retryAfter.length) throw Object.assign(new Error('rate limited'), {
      status: 429, response: { headers: { 'retry-after': retryAfter.shift() } },
    });
    return get(...args);
  };
  assert.deepEqual(await resolveScope({ ...fixture, sleep: async ms => waits.push(ms) }),
    { scope: 'ut', sdk_required: false });
  assert.deepEqual(waits, [60_000, 5_000]);
});

for (const stage of ['revision', 'files']) {
  test(`scope respects the later quota reset during ${stage} reads`, async () => {
    const fixture = client();
    const error = Object.assign(new Error('rate limited'), {
      status: 429, response: { headers: {
        'retry-after': '1', 'x-ratelimit-remaining': '0',
        'x-ratelimit-reset': String(Math.floor(Date.now() / 1000) + 600),
      } },
    });
    const calls = [];
    fixture.github.rest.pulls.get = async () => {
      calls.push('revision');
      if (stage === 'revision') throw error;
      return { data: fixture.pr };
    };
    fixture.github.paginate = async () => {
      calls.push('files');
      throw error;
    };
    // The reset exceeds the shared 120s budget. Do not sleep or issue another read.
    await assert.rejects(resolveScope({ ...fixture, sleep: async ms => calls.push(ms) }), e => e === error);
    assert.deepEqual(calls, stage === 'revision' ? ['revision'] : ['revision', 'files']);
  });
}

test('limited file pagination keeps full CI and still verifies the live revision', async () => {
  for (const exhausted of [false, true]) {
    const fixture = client();
    const get = fixture.github.rest.pulls.get;
    const calls = [];
    const headers = exhausted ? { 'x-ratelimit-remaining': '0', 'retry-after': '60' } :
      { 'retry-after': '121' };
    fixture.github.rest.pulls.get = async (...args) => {
      calls.push('revision');
      return get(...args);
    };
    fixture.github.paginate = async () => {
      calls.push('files');
      throw Object.assign(new Error('rate limited'), { status: 429, response: { headers } });
    };
    assert.deepEqual(await resolveScope({ ...fixture, sleep: async ms => calls.push(ms) }),
      { scope: 'full', sdk_required: true });
    assert.deepEqual(calls, exhausted ? ['revision', 'files', 60_000, 'revision'] :
      ['revision', 'files', 'revision']);
  }
});

test('file counts beyond the API cap use full CI without paginating', async () => {
  const fixture = client();
  fixture.pr.changed_files = 3000;
  fixture.github.paginate = async () => assert.fail('capped file list cannot select a narrower plan');
  assert.deepEqual(await resolveScope(fixture), { scope: 'full', sdk_required: true });
});

function results() {
  const needs = Object.fromEntries(['docs-check', 'python-sdk', 'matrixone-ci',
    'matrixone-ut-coverage', 'matrixone-compose-ci', 'matrixone-standalone-ci',
    'matrixone-coverage-merge'].map(job => [job, { result: 'success' }]));
  needs.preflight = { result: 'success', outputs: {
    pr_valid: 'true', allowed_attempt: 'any', sdk_required: 'false', compose_group: '0', launch_group: '1', generation: '123-1',
  } };
  needs['matrixone-ut-coverage'].outputs = { coverage_ready: 'true' };
  return needs;
}

function workflowJobs(filename) {
  const workflow = readFileSync(join(__dirname, '../workflows', filename), 'utf8');
  return Object.fromEntries([...workflow.matchAll(/^  ([\w-]+):\n([\s\S]*?)(?=^  [\w-]+:\n|$(?![\s\S]))/gm)]
    .map(match => [match[1], match[2]]));
}

const entrypointJobs = () => workflowJobs('entrypoint.yaml');

test('PR size labels use the job token so they do not trigger another CI run', () => {
  const job = entrypointJobs()['matrixone-utils-ci'];
  assert.match(job, /^    permissions:\n      pull-requests: write$/m);
  assert.match(job, /^    secrets:\n      TOKEN_ACTION: \$\{\{ secrets\.GITHUB_TOKEN \}\}$/m);
});

test('the default-branch workflow dispatches Coverage for main and 4.2-dev PRs', () => {
  const dispatcher = entrypointJobs()['matrixone-ut-coverage'];
  const condition = dispatcher.match(/^    if: \$\{\{ (.*) \}\}$/m)[1];
  const releaseOptIn = dispatcher.match(/^      enable_4_2_dev: \$\{\{ (.*) \}\}$/m)[1];
  for (const [base, scope, valid, dispatched, release] of [
    ['main', 'full', 'true', true, false],
    ['4.2-dev', 'full', 'true', true, true],
    ['v4.2.8-hotfix', 'full', 'true', true, false],
    ['4.2-dev', 'docs', 'true', false],
    ['4.2-dev', 'full', 'false', false],
  ]) {
    const context = {
      github: { event_name: 'pull_request_target', ref: 'refs/heads/main', base_ref: base },
      needs: { preflight: { outputs: { scope, pr_valid: valid, allowed_attempt: 'any' } } },
    };
    assert.equal(runInNewContext(condition, context), dispatched, `${base} / ${scope} / valid=${valid}`);
    if (dispatched) assert.equal(runInNewContext(releaseOptIn, context), release, base);
  }
});

test('Coverage workers and the final collector use the dispatcher revision', () => {
  const entry = entrypointJobs();
  const dispatcher = entry['matrixone-ut-coverage'];
  const collector = entry['matrixone-coverage-merge'];
  const worker = workflowJobs('coverage-standby-worker.yaml');
  assert.ok(worker.cs.includes("runner_label: ${{ fromJSON(inputs.ticket).scale_set || 'cs-node-cache-7c14g' }}"));
  assert.ok(worker.idc.includes('runner_label: amd64-mo-shanghai-ut-safe'));
  const calls = [
    [dispatcher, 'coverage-ut'],
    [collector, 'coverage-merge'],
    [worker.cs, 'coverage-worker'],
    [worker.idc, 'coverage-worker'],
  ];
  const pins = calls.map(([job, expected]) => {
    const call = job.match(/^    uses: matrixorigin\/CI\/\.github\/workflows\/([\w-]+)\.yaml@([0-9a-f]{40})$/m);
    assert.ok(call, `expected an immutable ${expected} workflow reference`);
    assert.equal(call[1], expected);
    return call[2];
  });
  assert.equal(new Set(pins).size, 1, 'update the Coverage workflow pins together');
  assert.match(collector, /^      ut_group_runs: \$\{\{ needs\.matrixone-ut-coverage\.outputs\.ut_group_runs \}\}$/m);
  assert.match(collector, /^      actions: read$/m);
  const artifactSelection = collector.match(/^      coverage_artifact_ids: >-\n[\s\S]+?\}\}/m)[0];
  const producers = [...artifactSelection.matchAll(/needs\.([\w-]+)\.outputs\.coverage_artifact_id/g)]
    .map(match => match[1]);
  assert.deepEqual(producers, ['matrixone-compose-ci', 'matrixone-standalone-ci', 'matrixone-ut-coverage']);
});

test('actual preflight applies main-only SDK policy to routing and the required check', async () => {
  const block = entrypointJobs().preflight;
  const script = block.split('        id: scope\n')[1].match(/          script: \|\n([\s\S]*?)(?=      - id: plan)/)[1]
    .split('\n').map(line => line.slice(12)).join('\n');
  const sdkCondition = entrypointJobs()['python-sdk'].match(/^    if: \$\{\{ (.*) \}\}$/m)[1];
  for (const [paths, expected, options = {}] of [
    [['BUILD.md', 'pkg/sql/README.md', 'docs/cn/source/index.rst'], { scope: 'docs', sdk_required: 'false' }],
    [['clients/python/pyproject.toml'], { scope: 'sdk', sdk_required: 'true' }],
    [['clients/python/client.py', '.agents/skills/mo-dev/SKILL.md'], { scope: 'sdk', sdk_required: 'true' }],
    [['clients/python/client.py', 'pkg/a.go'], { scope: 'full', sdk_required: 'true' }],
    [['pkg/a_test.go', 'BUILD.md'], { scope: 'ut', sdk_required: 'false' }],
    [['test/distributed/cases/a.sql', 'pkg/sql/README.md'], { scope: 'bvt', sdk_required: 'false' }],
    [['pkg/testdata/input.md'], { scope: 'full', sdk_required: 'false' }],
    [['pkg/a.go'], { scope: 'full', sdk_required: 'false' }],
    [['clients/python/client.py'], { scope: 'full', sdk_required: 'false' }, { baseRef: '4.2-dev' }],
    [['.github/workflows/python-sdk.yml'], { scope: 'full', sdk_required: 'false' }, { baseRef: 'v4.2.8-hotfix' }],
    [['clients/python/client.py', 'pkg/a.go'], { scope: 'full', sdk_required: 'false' }, { baseRef: '4.1-dev' }],
    [['.github/ci/change-scope.cjs'], { scope: 'full', sdk_required: 'false' }, { baseRef: '4.2-dev' }],
    [['.github/workflows/entrypoint.yaml'], { scope: 'full', sdk_required: 'false' }, { baseRef: 'v4.2.8-hotfix' }],
    [['pkg/a_test.go'], { scope: 'full', sdk_required: 'true' }, { forceFull: true }],
    [['pkg/a_test.go'], { scope: 'full', sdk_required: 'false' }, { baseRef: '4.2-dev', forceFull: true }],
    [['pkg/a_test.go'], { scope: 'full', sdk_required: 'true' }, { error: true }],
    [['pkg/a_test.go'], { scope: 'full', sdk_required: 'false' }, { baseRef: 'v4.2.8-hotfix', error: true }],
    [['pkg/a_test.go'], { scope: 'full', sdk_required: 'false' }, { baseRef: '4.2-dev', count: 2 }],
    [['README.md'], { scope: 'docs', sdk_required: 'false' }, { baseRef: '4.2-dev' }],
    [['pkg/a_test.go'], { scope: 'ut', sdk_required: 'false' }, { baseRef: 'v4.2.8-hotfix' }],
    [['test/distributed/cases/a.sql'], { scope: 'bvt', sdk_required: 'false' }, { baseRef: '4.1-dev' }],
  ]) {
    const fixture = client({ ...options, files: paths.map(modified) });
    fixture.pr.changed_files = options.count ?? paths.length;
    const outputs = {};
    const summary = { addHeading() { return this; }, addRaw() { return this; }, async write() {} };
    await runInNewContext(`(async () => { ${script} })()`, {
      ...fixture,
      require(path) {
        assert.equal(path, './.github/ci/change-scope.cjs');
        return { resolveScope };
      },
      process: { env: { FORCE_FULL: String(options.forceFull === true) } },
      core: { setOutput: (name, value) => { outputs[name] = value; }, summary },
    });
    assert.deepEqual(outputs, expected, fixture.pr.base.ref + ': ' + paths.join(','));
    const needs = results();
    Object.assign(needs.preflight.outputs, outputs);
    const sdkSelected = runInNewContext(sdkCondition, {
      needs, github: { base_ref: fixture.pr.base.ref }, cancelled: () => false,
    });
    assert.equal(sdkSelected, expected.sdk_required === 'true');
    needs['python-sdk'].result = sdkSelected ? 'success' : 'skipped';
    assert.match(verifyResults(outputs.scope, needs), /all required jobs passed/);
  }
  assert.match(block, /sdk_required: \$\{\{ steps\.scope\.outputs\.sdk_required \}\}/);
});

function checkoutSpec(block) {
  const lines = block.split('\n');
  const checkoutIndex = lines.findIndex(line => /^      - uses: actions\/checkout@/.test(line));
  assert.notEqual(checkoutIndex, -1, 'job must contain the trusted checkout');
  const withIndex = checkoutIndex + (lines[checkoutIndex + 1].trim().startsWith('if:') ? 2 : 1);
  assert.equal(lines[withIndex].trim(), 'with:');
  const spec = {};
  for (const line of lines.slice(withIndex + 1)) {
    if (/^      (?:- |#)/.test(line) || /^  [\w-]+:/.test(line)) break;
    const match = line.match(/^\s{10}([\w-]+):\s*(.+)$/);
    if (match) spec[match[1]] = match[2];
  }
  return spec;
}

function selectFixtureCheckout(block, context, refs) {
  const spec = checkoutSpec(block);
  const expressions = {
    'github.repository': context.repository,
    'github.workflow_sha': context.workflowSha,
    'github.event.pull_request.base.sha': context.baseSha,
    'github.event.pull_request.head.sha': context.headSha,
  };
  const resolve = value => {
    const match = value.match(/^\$\{\{\s*(.+?)\s*\}\}$/);
    return match ? expressions[match[1]] : value;
  };
  const repository = resolve(spec.repository);
  const ref = resolve(spec.ref);
  assert.equal(repository, context.repository, 'checkout must stay in the target repository');
  const refName = Object.entries({
    base: context.baseSha,
    workflow: context.workflowSha,
    head: context.headSha,
  }).find(([, value]) => value === ref)?.[0];
  assert.ok(refName, `unexpected checkout ref: ${ref}`);
  return { repository, ref, refName, path: refs[refName] };
}

function provenanceScript(block) {
  const lines = block.split('\n');
  const nameIndex = lines.findIndex(line => line.includes('name: Record CI provenance'));
  const runIndex = lines.findIndex((line, index) => index > nameIndex && line.trim() === 'run: |');
  assert.ok(nameIndex >= 0 && runIndex > nameIndex, 'job must have a provenance run step');
  const script = [];
  for (const line of lines.slice(runIndex + 1)) {
    if (/^      (?:- |#)/.test(line) || /^  [\w-]+:/.test(line)) break;
    if (line.trim() === '') {
      script.push('');
    } else {
      assert.match(line, /^          /, 'provenance script indentation must be valid');
      script.push(line.slice(10));
    }
  }
  return script.join('\n');
}

test('gates accept intentional omissions but reject failed, cancelled, skipped or missing required work', () => {
  const jobs = {
    docs: ['docs-check'], sdk: ['python-sdk'], ut: ['matrixone-ci'],
    bvt: ['matrixone-compose-ci', 'matrixone-standalone-ci'],
    full: ['matrixone-ci', 'matrixone-ut-coverage', 'matrixone-compose-ci',
      'matrixone-standalone-ci', 'matrixone-coverage-merge'],
  };
  for (const [scope, required] of Object.entries(jobs)) {
    const needs = results();
    needs.preflight.outputs.sdk_required = scope === 'sdk' ? 'true' : 'false';
    for (const job of Object.keys(needs)) {
      if (!['preflight', ...required].includes(job)) needs[job].result = 'skipped';
    }
    assert.match(verifyResults(scope, needs), /passed/);
    for (const job of ['preflight', ...required]) {
      for (const result of ['failure', 'cancelled', 'skipped', undefined]) {
        assert.throws(() => verifyResults(scope, { ...needs, [job]: { result } }));
      }
    }
  }
  assert.throws(() => verifyResults('', results()));
  const needs = results();
  needs['preflight'].outputs.pr_valid = 'false';
  assert.throws(() => verifyResults('docs', needs));
});

test('a successful eligibility job cannot hide skipped UT coverage', () => {
  for (const scope of ['full']) {
    for (const ready of ['false', '', undefined]) {
      const needs = results();
      needs['matrixone-ut-coverage'].outputs.coverage_ready = ready;
      assert.throws(() => verifyResults(scope, needs), /not eligible/);
    }
  }
});

test('successful preflight cannot hide a missing or non-complementary BVT plan', () => {
  for (const scope of ['bvt', 'full']) {
    for (const override of [
      { compose_group: undefined }, { launch_group: '' }, { launch_group: '0' },
      { compose_group: '2' }, { generation: '' }, { generation: '123' },
    ]) {
      const needs = results();
      Object.assign(needs.preflight.outputs, override);
      assert.throws(() => verifyResults(scope, needs), /BVT plan/);
    }
  }
  for (const scope of ['docs', 'ut']) {
    const needs = results();
    needs.preflight.outputs = { pr_valid: 'true', sdk_required: 'false' };
    assert.match(verifyResults(scope, needs), /passed/);
  }
});

test('preflight runs classification only for valid modern PRs and plans only BVT scopes', () => {
  const block = entrypointJobs().preflight;
  const steps = block.split(/^      - /m).slice(1);
  const checkout = steps.find(step => step.startsWith('uses: actions/checkout@'));
  const scopeStep = steps.find(step => /id: scope\n/.test(step));
  const plan = steps.find(step => step.startsWith('id: plan\n'));
  const selected = (step, scope, valid, base) => {
    const expression = step.match(/^        if: \$\{\{ (.*) \}\}$/m)[1];
    return runInNewContext(expression, {
      steps: { check_pr_valid: { outputs: { pull_valid: valid } }, scope: { outputs: { scope } } },
      github: { base_ref: base }, fromJSON: JSON.parse, contains: (values, value) => values.includes(value),
    });
  };
  for (const scope of ['docs', 'ut', 'bvt', 'full']) {
    for (const base of ['main', '4.2-dev', '3.0-dev']) {
      for (const valid of ['true', 'false', '']) {
        const modernValid = valid === 'true' && base !== '3.0-dev';
        assert.equal(selected(checkout, scope, valid, base), base !== '3.0-dev');
        assert.equal(selected(scopeStep, scope, valid, base), modernValid);
        assert.equal(selected(plan, scope, valid, base), modernValid && ['bvt', 'full'].includes(scope));
      }
    }
  }
  assert.match(block, /pr_valid: \$\{\{ steps.check_pr_valid.outputs.pull_valid \}\}/);
  for (const output of ['compose_group', 'launch_group', 'generation']) {
    assert.ok(block.includes(`${output}: \u0024{{ steps.plan.outputs.${output} }}`));
  }
  for (const [job, jobBlock] of Object.entries(entrypointJobs())) {
    assert.doesNotMatch(jobBlock, /needs[.:].*(?:check-pr-valid|change-scope|bvt-group-plan)/, job);
    if (job.endsWith('-30')) {
      assert.match(jobBlock, /needs: preflight/);
      assert.match(jobBlock, /needs.preflight.outputs.pr_valid == 'true' && github.base_ref == '3.0-dev'/);
    }
  }
});

function controlRunner(block, github, vars) {
  const expression = block.match(/^    runs-on: (?:>-\s*)?\$\{\{ ([\s\S]*?) \}\}$/m)[1];
  return runInNewContext(expression, { github, vars, fromJSON: JSON.parse,
    contains: (values, value) => values.includes(value) });
}

test('direct submissions place both control jobs together without moving merges or outside pushes', () => {
  const preflight = entrypointJobs().preflight;
  const receipt = workflowJobs('external-ci-admission.yml').decide;
  const user = { type: 'User', id: 42 };
  const fork = { id: 9, owner: user };
  const repo = { id: 8 };
  const vars = { CI_CONTROL_RUNNER_LABEL: 'control', FORK_CI_REPOSITORY: '8' };
  const hosted = 'ubuntu-latest';
  const check = (expected, { action = 'synchronize', sender = user, actor = sender.id,
    source = fork, association = 'MEMBER', event = 'pull_request_target' } = {}) => {
    const github = { event_name: event, repository_id: '8', actor_id: String(actor), base_ref: 'main',
      event: { action, sender, pull_request: { user, author_association: association, head: { repo: source } } } };
    for (const job of [preflight, receipt]) {
      assert.equal(controlRunner(job, github, vars), expected);
      assert.equal(controlRunner(job, github, { FORK_CI_REPOSITORY: '8' }), hosted);
    }
  };
  for (const action of ['opened', 'synchronize']) {
    for (const association of ['OWNER', 'MEMBER', 'COLLABORATOR']) check('control', { action, association });
    check('control', { action, source: repo, association: 'CONTRIBUTOR' });
    check(hosted, { action, association: 'CONTRIBUTOR' });
  }
  for (const change of [
    { association: '' }, { actor: 10 }, { sender: { id: 10, type: 'User' } },
    { sender: { id: 37929162, type: 'Bot' } }, { source: { id: 9, owner: { id: 10, type: 'User' } } },
    { source: { id: 9, owner: { id: 42, type: 'Organization' } } }, { source: {} },
    { action: 'labeled' }, { action: 'reopened' }, { action: 'ready_for_review' },
    { event: 'issue_comment', action: 'created' },
  ]) check(hosted, change);
});

test('inactive preflight, required and cancellation jobs keep the configured control runner', () => {
  const blocks = entrypointJobs();
  const controller = readFileSync(join(__dirname, '../workflows/ci-cancellation.yml'), 'utf8');
  for (const block of [blocks.preflight, blocks['ci-required'], controller]) {
    for (const label of ['', undefined, 'ci-control-linux']) {
      for (const [base, selection] of [['main', ''], ['main', '8'], ['4.2-dev', '8']]) {
        const github = { base_ref: base, repository_id: '8', event_name: 'pull_request_target', event: { action: 'reopened' } };
        const vars = { CI_CONTROL_RUNNER_LABEL: label, FORK_CI_REPOSITORY: selection };
        const active = block === blocks.preflight && base === 'main' && selection === '8';
        assert.equal(controlRunner(block, github, vars), active ? 'ubuntu-latest' : label || 'ubuntu-latest');
      }
    }
    assert.match(block, block === blocks.preflight ? /timeout-minutes: 10/ : /timeout-minutes: [56]/);
  }
  assert.equal(Object.keys(blocks).filter(job => /^(?:preflight|check-pr-valid|change-scope|bvt-group-plan)$/.test(job)).length, 1);
  assert.doesNotMatch(blocks['docs-check'], /CI_CONTROL_RUNNER_LABEL/);
  assert.doesNotMatch(blocks['matrixone-ci'], /CI_CONTROL_RUNNER_LABEL/);
});

test('entrypoint routes each scope through one required check', () => {
  const blocks = entrypointJobs();
  const routed = ['docs-check', 'matrixone-shared-build', 'matrixone-ci',
    'matrixone-ut-coverage', 'matrixone-upgrade-ci', 'matrixone-compose-ci',
    'matrixone-standalone-ci', 'matrixone-coverage-merge', 'matrixone-utils-ci', 'python-sdk'];
  const cases = [
    ['docs', false, ['docs-check', 'matrixone-utils-ci']],
    ['ut', false, ['matrixone-ci', 'matrixone-utils-ci']],
    ['bvt', false, ['matrixone-shared-build', 'matrixone-compose-ci', 'matrixone-standalone-ci', 'matrixone-utils-ci']],
    ['sdk', true, ['python-sdk']],
    ['full', false, routed.filter(job => !['docs-check', 'python-sdk'].includes(job))],
    ['full', true, routed.filter(job => job !== 'docs-check')],
  ];
  for (const [scope, sdkRequired, wanted] of cases) {
    const needs = results();
    needs.preflight.outputs.scope = scope;
    needs.preflight.outputs.sdk_required = String(sdkRequired);
    needs['matrixone-shared-build'] = { result: 'success' };
    // GitHub retains successful job outputs across a failed-only retry.
    // Evaluate the actual gate on every scope, including the two BVT jobs.
    for (const [revision, firstAttempt, current, fresh] of [
      ['', '1', '2', true], ['writer:sha', '1', '2', true],
      ['external:sha', '1', '1', true], ['external:sha', '1', '2', false],
      ['external:sha', '2', '2', true],
    ]) {
      const selector = blocks.preflight.match(/^      allowed_attempt: \$\{\{ (.*) \}\}$/m)[1];
      needs.preflight.outputs.allowed_attempt = runInNewContext(selector, {
        github: { run_attempt: firstAttempt }, steps: { admit: { outputs: { revision } } },
        startsWith: (s, prefix) => s.startsWith(prefix),
      });
      const selected = routed.filter(job => {
        const expression = blocks[job].match(/^    if: \$\{\{ (.*) \}\}$/m)[1]
          .replace(/needs\.([\w-]+)/g, "needs['$1']");
        return runInNewContext(expression, {
          needs, github: { base_ref: 'main', run_attempt: current }, cancelled: () => false,
          contains: (values, value) => values.includes(value), fromJSON: JSON.parse,
        });
      });
      assert.deepEqual(selected, fresh ? wanted : [], [scope, revision, firstAttempt, current].join('/'));
    }
  }
  const gates = blocks['ci-required'];
  assert.match(gates, /if: \$\{\{ always\(\)/);
  const name = gates.match(/^    name: \$\{\{ (.*) \}\}$/m)[1];
  const publish = gates.match(/^    if: \$\{\{ (.*) \}\}$/m)[1];
  for (const [base, action, enabled, admission, required] of [
    ['main', 'opened', false, '', true],
    ['main', 'synchronize', true, 'writer:sha', true],
    ['main', 'synchronize', true, 'external:sha', true],
    ['main', 'synchronize', true, '', false],
    ['main', 'labeled', true, 'external:sha', true],
    ['main', 'labeled', true, '', false],
    ['main', 'labeled', false, '', false],
    ['4.2-dev', 'opened', true, '', true],
    ['4.2-dev', 'labeled', true, '', false],
    ['3.0-dev', 'labeled', true, '', false],
  ]) {
    const options = { always: () => true, needs: { preflight: { result: 'success', outputs: { admission } } },
      github: { event: { action }, base_ref: base, repository_id: '8' },
      vars: { FORK_CI_REPOSITORY: enabled ? '8' : '' } };
    assert.equal(runInNewContext(name, options), required && action !== 'labeled' ? 'CI Required' : 'CI verification');
    assert.equal(runInNewContext(publish, options), required);
    options.needs.preflight.result = 'skipped';
    assert.equal(runInNewContext(name, options), 'CI verification');
    assert.equal(runInNewContext(publish, options), false);
  }
  assert.doesNotMatch(gates, /^    strategy:/m);
  const gateNeeds = gates.match(/^    needs: \[(.*)\]$/m)[1].split(', ');
  assert.deepEqual(gateNeeds.slice().sort(), Object.keys(results()).sort());
  for (const job of ['matrixone-ci', 'matrixone-ut-coverage', 'matrixone-compose-ci',
    'matrixone-standalone-ci', 'matrixone-coverage-merge']) {
    assert.match(blocks[job], /name: .* execution\n/);
    assert.ok(gates.match(/^    needs: (.*)$/m)[1].includes(job));
  }
  for (const job of ['preflight', 'ci-required']) {
    assert.match(blocks[job], /repository: \$\{\{ github.repository \}\}/);
    assert.match(blocks[job], /ref: \$\{\{ github.workflow_sha \}\}/);
    assert.doesNotMatch(blocks[job], /ref: \$\{\{ github.event.pull_request.base.sha \}\}/);
    assert.match(blocks[job], /persist-credentials: false/);
    assert.match(blocks[job], /WORKFLOW_SHA: \$\{\{ github.workflow_sha \}\}/);
    assert.match(blocks[job], /PR_BASE_SHA: \$\{\{ github.event.pull_request.base.sha \}\}/);
    assert.match(blocks[job], /PR_HEAD_SHA: \$\{\{ github.event.pull_request.head.sha \}\}/);
    assert.doesNotMatch(blocks[job], /ref:\s*main/);
    const provenance = blocks[job].indexOf('name: Record CI provenance');
    const checkout = blocks[job].indexOf('uses: actions/checkout@');
    assert.ok(provenance >= 0 && provenance < checkout, `${job} records provenance before checkout`);
    const provenanceBlock = blocks[job].slice(provenance, checkout);
    assert.match(provenanceBlock, /GITHUB_STEP_SUMMARY/);
    assert.match(provenanceBlock, /echo "- Workflow SHA: \$\{WORKFLOW_SHA\}"/);
    assert.match(provenanceBlock, /echo "- PR base SHA: \$\{PR_BASE_SHA\}"/);
    assert.match(provenanceBlock, /echo "- PR head SHA: \$\{PR_HEAD_SHA\}"/);
  }
});

test('a failed-only external retry cannot reuse successful tests to publish CI Required', async () => {
  const gate = entrypointJobs()['ci-required'];
  const script = gate.split('          script: |\n')[1].split('\n\n')[0];
  const needs = results();
  Object.assign(needs.preflight.outputs, { admission: 'external:sha', allowed_attempt: '1' });
  const env = { JOB_RESULTS: JSON.stringify(needs), SCOPE: 'full', GITHUB_RUN_ATTEMPT: '2' };
  await assert.rejects(runInNewContext('(async () => {\n' + script + '\n})()', {
    process: { env },
    require: path => {
      assert.equal(path, './.github/ci/change-scope.cjs');
      return { verifyResults };
    },
  }), /Re-run all jobs/);
});

test('provenance remains available when helper loading or checkout fails', () => {
  const root = mkdtempSync(join(tmpdir(), 'matrixone-ci-provenance-summary-'));
  try {
    const values = {
      WORKFLOW_SHA: 'workflow-sha',
      PR_BASE_SHA: 'base-sha',
      PR_HEAD_SHA: 'head-sha',
    };
    for (const job of ['preflight', 'ci-required']) {
      const summaryPath = join(root, `${job}.md`);
      const result = spawnSync('/bin/bash', [
        '-eu',
        '-c',
        `${provenanceScript(entrypointJobs()[job])}\n# Simulated checkout failure\nexit 42`,
      ], {
        env: { ...process.env, ...values, GITHUB_STEP_SUMMARY: summaryPath },
        encoding: 'utf8',
      });
      assert.equal(result.status, 42, result.stderr);
      assert.match(readFileSync(summaryPath, 'utf8'), /Workflow SHA: workflow-sha/);
      assert.match(readFileSync(summaryPath, 'utf8'), /PR head SHA: head-sha/);
    }
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

function loadFixtureHelper(path) {
  delete require.cache[require.resolve(path)];
  return require(path);
}

test('workflow provenance selects both helpers from the actual checkout config', async () => {
  const root = mkdtempSync(join(tmpdir(), 'matrixone-ci-provenance-'));
  const refs = Object.fromEntries(['base', 'workflow', 'head'].map(ref => {
    const dir = join(root, ref);
    mkdirSync(join(dir, '.github', 'ci'), { recursive: true });
    return [ref, dir];
  }));
  try {
    cpSync(join(__dirname, 'change-scope.cjs'), join(refs.workflow, '.github', 'ci', 'change-scope.cjs'));
    writeFileSync(
      join(refs.head, '.github', 'ci', 'change-scope.cjs'),
      "module.exports = { resolveScope: async () => 'docs', verifyResults: () => { throw new Error('untrusted helper selected'); } };\n",
    );

    const context = {
      repository: 'matrixorigin/matrixone',
      workflowSha: 'workflow-sha',
      baseSha: 'base-sha',
      headSha: 'head-sha',
    };
    const blocks = entrypointJobs();
    const changeScopeCheckout = selectFixtureCheckout(blocks['preflight'], context, refs);
    const ciRequiredCheckout = selectFixtureCheckout(blocks['ci-required'], context, refs);
    assert.equal(changeScopeCheckout.refName, 'workflow');
    assert.deepEqual(ciRequiredCheckout, changeScopeCheckout);

    const basePath = join(refs.base, '.github', 'ci', 'change-scope.cjs');
    const workflowPath = changeScopeCheckout.path + '/.github/ci/change-scope.cjs';
    const headPath = join(refs.head, '.github', 'ci', 'change-scope.cjs');
    assert.throws(() => require(basePath), /Cannot find module/);

    const workflowHelper = loadFixtureHelper(workflowPath);
    const headHelper = loadFixtureHelper(headPath);
    assert.deepEqual(await workflowHelper.resolveScope(client({ files: [modified('pkg/a.go')] })), { scope: 'full', sdk_required: false });
    assert.match(workflowHelper.verifyResults('full', results()), /all required jobs passed/);
    assert.equal(await headHelper.resolveScope(client({ files: [modified('pkg/a.go')] })), 'docs');
    assert.throws(() => headHelper.verifyResults('full', results()), /untrusted helper selected/);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('entrypoint runs the complete race-UT suite on one runner', () => {
  const caller = entrypointJobs()['matrixone-ci'];
  assert.match(caller, /^    uses: matrixorigin\/CI\/\.github\/workflows\/ci\.yaml@main$/m);
  assert.match(caller, /^    with:\n      ut_parallel: 8\n      ut_sharded: false$/m);
});

test('SDK impact is retained across mixed changes, control files and both rename paths', () => {
  for (const [files, expected] of [
    [[modified('clients/python/README.md')], { scope: 'sdk', sdk_required: true }],
    [[{ filename: 'clients/python/requirements.txt', status: 'removed' }], { scope: 'sdk', sdk_required: true }],
    [[modified('clients/python/pyproject.toml'), modified('README.md')], { scope: 'sdk', sdk_required: true }],
    [[modified('pkg/a.go'), modified('clients/python/a.py')], { scope: 'full', sdk_required: true }],
    [[modified('pkg/a.go')], { scope: 'full', sdk_required: false }],
    [[modified('.github/workflows/python-sdk.yml')], { scope: 'sdk', sdk_required: true }],
    [[modified('.github/ci/change-scope.cjs')], { scope: 'full', sdk_required: true }],
    [[modified('.github/workflows/entrypoint.yaml')], { scope: 'full', sdk_required: true }],
    [[modified('.github/workflows/approved-pr-ci.yml')], { scope: 'full', sdk_required: true }],
    [[{ filename: 'clients/python/a.py', previous_filename: 'pkg/a.go', status: 'renamed' }], { scope: 'full', sdk_required: true }],
    [[{ filename: 'pkg/a.go', previous_filename: 'clients/python/a.py', status: 'renamed' }], { scope: 'full', sdk_required: true }],
    [[{ filename: 'clients/python/b.py', previous_filename: 'clients/python/a.py', status: 'renamed' }], { scope: 'sdk', sdk_required: true }],
    [[{ filename: 'pkg/README.md', previous_filename: 'clients/python/README.md', status: 'renamed' }], { scope: 'sdk', sdk_required: true }],
    [[{ filename: 'clients/python/README.md', previous_filename: 'BUILD.rst', status: 'renamed' }], { scope: 'sdk', sdk_required: true }],
    [[modified('clients/python//a.py')], { scope: 'full', sdk_required: true }],
    [[{ filename: 'clients/python/a.py', previous_filename: 'pkg/../a.go', status: 'renamed' }], { scope: 'full', sdk_required: true }],
  ]) assert.deepEqual(classify(files, files.length), expected, JSON.stringify(files));
  assert.deepEqual(classify([modified('clients/python/a.py')], 1, true), { scope: 'full', sdk_required: true });
});

test('the required check enforces SDK flags and SDK results for mixed full runs', () => {
  for (const value of [undefined, true, false, '', 'yes', 'TRUE']) {
    const needs = results();
    needs.preflight.outputs.sdk_required = value;
    assert.throws(() => verifyResults('full', needs), /SDK requirement/);
  }
  for (const scope of ['docs', 'ut', 'bvt']) {
    const needs = results();
    needs.preflight.outputs.sdk_required = 'true';
    assert.throws(() => verifyResults(scope, needs), /SDK requirement/);
  }
  assert.throws(() => verifyResults('sdk', results()), /SDK requirement/);
  const needs = results();
  needs.preflight.outputs.sdk_required = 'true';
  assert.match(verifyResults('full', needs), /passed/);
  for (const result of ['failure', 'cancelled', 'skipped', undefined]) {
    assert.throws(() => verifyResults('full', { ...needs, 'python-sdk': { result } }), /python-sdk/);
  }
  const missing = { ...needs };
  delete missing['python-sdk'];
  assert.throws(() => verifyResults('full', missing), /python-sdk/);
  needs['matrixone-ci'].result = 'failure';
  assert.throws(() => verifyResults('full', needs), /matrixone-ci/);
});

test('SDK routing rejects invalid preflight, cancellations and legacy branches', () => {
  const block = entrypointJobs()['python-sdk'];
  const expression = block.match(/^    if: \$\{\{ (.*) \}\}$/m)[1]
    .replace(/needs\.([\w-]+)/g, "needs['$1']");
  for (const [overrides, cancelled, base, expected] of [
    [{}, false, 'main', true],
    [{ result: 'failure' }, false, 'main', false],
    [{ outputs: { pr_valid: 'false', sdk_required: 'true' } }, false, 'main', false],
    [{}, true, 'main', false],
    [{}, false, '3.0-dev', false],
    [{ outputs: { pr_valid: 'true', sdk_required: 'false' } }, false, 'main', false],
  ]) {
    const preflight = { result: 'success', outputs: { pr_valid: 'true', sdk_required: 'true', allowed_attempt: 'any' }, ...overrides };
    assert.equal(runInNewContext(expression, {
      needs: { preflight }, github: { base_ref: base }, cancelled: () => cancelled,
    }), expected);
  }
  assert.match(block, /^    uses: \.\/\.github\/workflows\/python-sdk.yml$/m);
  assert.match(block, /^    permissions:\n      contents: read$/m);
  assert.doesNotMatch(block, /secrets:|environment:/);
});

test('the reusable SDK owner preserves the matrix and isolates untrusted checkout', () => {
  const sdk = readFileSync(join(__dirname, '../workflows/python-sdk.yml'), 'utf8');
  const sections = Object.fromEntries([...sdk.matchAll(/^  ([\w-]+):\n([\s\S]*?)(?=^  [\w-]+:\n|$(?![\s\S]))/gm)]
    .map(match => [match[1], match[2]]));
  assert.match(sdk, /^  workflow_call:$/m);
  assert.doesNotMatch(sdk, /^  pull_request(?:_target)?:$/m);
  assert.match(sdk, /branches: \[develop\]/);
  const offline = sections.offline;
  assert.match(offline, /timeout-minutes: 30/);
  assert.match(offline, /runs-on: ubuntu-latest/);
  assert.doesNotMatch(offline, /secrets\.|environment:|actions\/cache/);
  assert.doesNotMatch(sdk, /continue-on-error:/);
  const checkout = checkoutSpec(offline);
  assert.equal(checkout.repository, '${{ github.event.pull_request.head.repo.full_name || github.repository }}');
  assert.equal(checkout.ref, '${{ github.event.pull_request.head.sha || github.sha }}');
  assert.equal(checkout['persist-credentials'], 'false');
  assert.equal(checkout['allow-unsafe-pr-checkout'], "${{ github.event_name == 'pull_request_target' }}");
  assert.match(offline, /actions\/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1/);
  assert.ok(offline.indexOf('Record SDK provenance') < offline.indexOf('Install package'));
  assert.match(offline, /WORKFLOW_SHA: \$\{\{ github.workflow_sha \}\}/);
  assert.match(offline, /flake8 matrixone --select=E9,F63,F7,F82/);
  assert.match(offline, /if: \$\{\{ matrix.python == '3.12' && matrix.sqlalchemy == '>=2.0,<2.1' \}\}/);
  assert.match(offline, /fail-fast: false/);
  assert.match(offline, /^        python: \['3\.10', '3\.12'\]$/m);
  assert.match(offline, /^        sqlalchemy: \['>=1\.4\.54,<1\.5', '>=2\.0,<2\.1', '>=2\.1,<3'\]$/m);
  assert.match(offline, /exclude:\n          - python: '3.10'\n            sqlalchemy: '>=2.1,<3'/);
  assert.match(offline, /include:\n          - python: '3\.10'\n            sqlalchemy: '==1\.4\.54'/);
  assert.match(offline, /include:[\s\S]*?- python: '3.11'\n            sqlalchemy: '>=2.1,<3'/);
  assert.match(offline, /SQLALCHEMY_RANGE: \$\{\{ matrix\.sqlalchemy \}\}/);
  assert.match(offline, /"SQLAlchemy\[asyncio\]\$\{SQLALCHEMY_RANGE\}"/);
  assert.match(offline, /- name: Assert exact supported SQLAlchemy floor\n        if: \$\{\{ matrix\.sqlalchemy == '==1\.4\.54' \}\}\n        run: python -c "import sqlalchemy; assert sqlalchemy\.__version__ == '1\.4\.54', sqlalchemy\.__version__"/);
  assert.ok(offline.indexOf('Assert exact supported SQLAlchemy floor') < offline.indexOf('Run required offline contracts without skips'));
  assert.match(offline, /name: python-sdk-\$\{\{ github.event.pull_request.head.sha \|\| github.sha \}\}-\$\{\{ github.run_id \}\}-\$\{\{ github.run_attempt \}\}-\$\{\{ strategy.job-index \}\}/);
  assert.match(offline, /if: \$\{\{ !cancelled\(\) \}\}/);
  const core = checkoutSpec(sections['core-import']);
  assert.match(sections['core-import'], /include:\n          - python: '3\.8'\n            sqlalchemy: '==1\.4\.54'/);
  assert.equal(core.repository, checkout.repository);
  assert.equal(core.ref, checkout.ref);
  assert.equal(core['persist-credentials'], 'false');
  assert.equal(core['allow-unsafe-pr-checkout'], checkout['allow-unsafe-pr-checkout']);
  assert.doesNotMatch(sections['core-import'], /secrets\.|environment:/);
  const onlineExpression = sections.online.match(/^    if: (.*)$/m)[1];
  for (const [event, enabled, expected] of [
    ['pull_request_target', true, false], ['workflow_call', true, false],
    ['push', true, false], ['workflow_dispatch', false, false], ['workflow_dispatch', true, true],
  ]) assert.equal(runInNewContext(onlineExpression, { github: { event_name: event }, inputs: { online: enabled } }), expected);
  assert.match(sections.online, /^    environment: matrixone-sdk-\$\{\{ matrix\.server \}\}$/m);
  assert.match(sections.online, /^        server: \['4\.2\.9', 'current-source'\]$/m);
  const databaseGuard = sections.online.match(/      - name: Validate extended-suite database configuration\n        run: \|\n([\s\S]*?)(?=^      -)/m)[1];
  for (const database of ['', 'sdk_contracts']) {
    const result = spawnSync('bash', ['-eu', '-c', databaseGuard], {
      env: { ...process.env, MATRIXONE_DATABASE: database }, encoding: 'utf8',
    });
    assert.equal(result.status === 0, database !== '', result.stderr);
    if (!database) assert.match(result.stderr, /Configure MATRIXONE_DATABASE/);
  }
  assert.match(offline, /- name: Run required offline contracts without skips\n        run: python scripts\/run_contracts\.py --output offline-contracts/);
  assert.match(sections.online, /python scripts\/run_contracts\.py --server "\$MO_SDK_TARGET" --output online-contracts/);
  assert.match(sections.online, /^      MO_SDK_TARGET: \$\{\{ matrix\.server \}\}$/m);
  assert.doesNotMatch(sections.online, /SDK_SERVER_TARGET:/);
  const contractRunner = readFileSync(join(__dirname, '../../clients/python/scripts/run_contracts.py'), 'utf8');
  const requiredSelection = contractRunner.match(/^FULL_SELECTION = \[([\s\S]*?)^\]/m);
  assert.ok(requiredSelection, 'the required server selection must be explicit');
  const requiredFiles = [...requiredSelection[1].matchAll(/'([^']+)'/g)].map(match => match[1]);
  const ignoredFiles = [...sections.online.matchAll(/--ignore=([^\s]+)/g)].map(match => match[1]);
  assert.ok(requiredFiles.length > 0);
  assert.match(sections.online, /python -m pytest tests\/online tests\/analytics /);
  assert.equal(new Set(ignoredFiles).size, ignoredFiles.length, 'extended exclusions must be unique');
  assert.deepEqual(ignoredFiles.sort(), requiredFiles.sort(), 'each required file runs once, outside the extended phase');
  const group = sdk.match(/^  group: (.*)$/m)[1];
  assert.ok(group.startsWith('python-sdk/'));
  assert.ok(group.includes('github.event.pull_request.head.repo.full_name || github.repository'));
  assert.ok(group.includes('github.event.pull_request.head.ref || github.ref'));
  const entry = readFileSync(join(__dirname, '../workflows/entrypoint.yaml'), 'utf8');
  assert.doesNotMatch(entry.match(/^concurrency:\n([\s\S]*?)\n  cancel-in-progress:/m)[1], /python-sdk\//);
  assert.match(readFileSync(join(__dirname, '../workflows/ci-scope-check.yml'), 'utf8'), /'\.github\/workflows\/python-sdk.yml'/);
});

test('SDK workflow-only changes select SDK while trust and mixed kernel edits retain full scope', () => {
  for (const path of ['.github/workflows/python-sdk.yml', 'clients/python/matrixone/client.py']) {
    assert.deepEqual(classify([modified(path)], 1), { scope: 'sdk', sdk_required: true });
  }
  assert.deepEqual(classify([modified('clients/python/a.py'), modified('.github/workflows/python-sdk.yml')], 2), { scope: 'sdk', sdk_required: true });
  for (const other of ['pkg/a.go', 'pkg/a_test.go', '.github/workflows/entrypoint.yaml', '.github/ci/change-scope.cjs']) {
    assert.deepEqual(classify([modified('.github/workflows/python-sdk.yml'), modified(other)], 2),
      { scope: 'full', sdk_required: true });
  }
  assert.deepEqual(classify([{ filename: '.github/workflows/python-sdk.yml', previous_filename: 'pkg/a.go', status: 'renamed' }], 1), { scope: 'full', sdk_required: true });
});

test('Iceberg module checks retain the dependency path configuration', () => {
  const workflow = readFileSync(join(__dirname, '../workflows/iceberg-connector.yml'), 'utf8');
  const trigger = workflow.split('\npermissions:')[0];
  const paths = [...trigger.matchAll(/^      - '([^']+)'$/gm)].map(match => match[1]);
  // GitHub owns glob matching. Check the declared dependency boundary, not a local reimplementation.
  assert.deepEqual(paths, [
    '**/*.go', '**/go.mod', '**/go.sum', 'go.work', 'go.work.sum',
    '**/*.s', '**/*.S', '**/*.c', '**/*.cc', '**/*.cpp', '**/*.h', '**/*.syso',
    'pkg/iceberg/**', 'cgo/**', 'thirdparties/**', 'Makefile',
    '.github/workflows/iceberg-connector.yml', '.github/ci/**',
  ]);
  assert.match(readFileSync(join(__dirname, '../workflows/ci-scope-check.yml'), 'utf8'), /'\.github\/workflows\/iceberg-connector.yml'/);
});

test('main is validated before merge without post-merge test or cache producers', () => {
  const workflow = name => readFileSync(join(__dirname, '../workflows', name), 'utf8');
  const trigger = name => workflow(name).split('\npermissions:')[0].split('\njobs:')[0];
  for (const name of ['merge-trigger-standalone.yaml', 'merge-trigger-tke.yaml']) {
    assert.match(trigger(name), /branches: \[ '\[0-9\]\+\.\[0-9\]\+\*' \]/);
    assert.doesNotMatch(trigger(name), /branches:.*\bmain\b/);
  }
  const sdk = trigger('python-sdk.yml');
  assert.match(sdk, /workflow_call:/);
  assert.match(sdk, /push:\n    branches: \[develop\]/);
  assert.match(sdk, /workflow_dispatch:/);
  assert.match(trigger('native-dependency-check.yml'), /pull_request:/);
  assert.match(trigger('native-dependency-check.yml'), /workflow_dispatch:/);
  for (const name of ['native-dependency-check.yml', 'sca-go-module-cache.yaml', 'jstfu-maven-cache.yaml']) {
    assert.doesNotMatch(trigger(name), /^  push:/m);
  }
  for (const name of ['sca-go-module-cache.yaml', 'jstfu-maven-cache.yaml']) {
    assert.match(trigger(name), /^  schedule:/m);
    assert.match(trigger(name), /^  workflow_dispatch:/m);
  }
  const sca = workflow('sca-go-module-cache.yaml');
  const saveTools = sca.indexOf('name: Save static-check tools');
  assert.ok(saveTools >= 0);
  assert.ok(saveTools < sca.indexOf('name: Restore golangci-lint analysis cache'));
  assert.ok(saveTools < sca.indexOf('name: Build native SCA prerequisites'));
  assert.match(trigger('entrypoint.yaml'), /branches: \[ main,/);
  assert.match(trigger('ci-cancellation.yml'), /pull_request_target:\n    types: \[closed\]/);
});

test('preflight keeps PR validation and normal CI routing without the registry check', () => {
  const block = entrypointJobs().preflight;
  assert.match(block, /matrixorigin\/CI\/actions\/pulls-content-check@main/);
  assert.match(block, /ref: \$\{\{ github\.workflow_sha \}\}/);
  assert.match(block, /require\('\.\/\.github\/ci\/change-scope\.cjs'\)/);
  assert.doesNotMatch(block, /check-function-registry|registry_required/);
  for (const path of ['pkg/sql/plan/function/function_id.go', 'optools/check-function-registry/main.go']) {
    assert.deepEqual(classify([modified(path)], 1), { scope: 'full', sdk_required: false });
  }
});
