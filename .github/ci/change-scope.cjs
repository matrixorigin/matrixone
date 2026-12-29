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

// Ordinary documentation and SDK changes have their own checks; fixtures,
// shared helpers, build/CI configuration and unknown paths retain kernel CI.
function validPath(path) {
  return typeof path === 'string' && !path.split('/').some(p => !p || p === '.' || p === '..');
}

const sdkControlPaths = ['.github/workflows/python-sdk.yml',
  '.github/ci/change-scope.cjs', '.github/workflows/entrypoint.yaml', '.github/workflows/approved-pr-ci.yml'];
function category(path) {
  if (!validPath(path)) return 'full';
  if (path.startsWith('clients/python/') || path === '.github/workflows/python-sdk.yml') return 'sdk';
  if (/(^|\/)(testdata|fixtures)\//i.test(path)) return 'full';
  const extension = path.slice(path.lastIndexOf('.')).toLowerCase();
  if (extension === '.md' || extension === '.rst' ||
      /^docs\/.*\.(png|jpg|jpeg|gif|svg)$/.test(path)) return 'docs';
  if (/^pkg\/.*_test\.go$/.test(path)) return 'ut';
  if (/^test\/distributed\/cases\/.*\.(sql|test|result)$/.test(path)) return 'bvt';
  return 'full';
}

const fileListLimit = 3000;
const fullPlan = () => ({ scope: 'full', sdk_required: true });

function classify(files, expectedCount, forceFull = false) {
  if (forceFull || !Array.isArray(files) || files.length === 0 ||
      files.length !== expectedCount || files.length >= fileListLimit) return fullPlan();
  const kinds = new Set();
  const names = new Set();
  let sdkRequired = false;
  for (const file of files) {
    if (!file || !['added', 'modified', 'removed', 'renamed'].includes(file.status) ||
        !validPath(file.filename) || names.has(file.filename)) return fullPlan();
    names.add(file.filename);
    const paths = [file.filename];
    // Both kernel scope and SDK impact follow both sides of a rename.
    if (file.status === 'renamed') {
      if (!validPath(file.previous_filename)) return fullPlan();
      paths.push(file.previous_filename);
    }
    for (const path of paths) {
      const kind = category(path);
      kinds.add(kind);
      sdkRequired ||= kind === 'sdk' || sdkControlPaths.includes(path);
    }
  }
  kinds.delete('docs');
  const scope = kinds.size === 0 ? 'docs' :
    kinds.size === 1 ? [...kinds][0] : 'full';
  return { scope, sdk_required: sdkRequired };
}

function rateLimit(error) {
  const headers = error?.response?.headers ?? {};
  const retryAfter = headers['retry-after'];
  const exhausted = headers['x-ratelimit-remaining'] === '0';
  const rateLimited = error?.status === 429 || (error?.status === 403 &&
    (retryAfter !== undefined || exhausted ||
      /^api rate limit exceeded|secondary rate limit/i.test(error.message ?? '')));
  if (!rateLimited) return undefined;
  const seconds = Number(retryAfter);
  const reset = Number(headers['x-ratelimit-reset']);
  let delay = Number.isFinite(seconds) && seconds >= 0 ? seconds * 1000 : undefined;
  // Retry-After cannot shorten the wait for an exhausted primary quota.
  if (exhausted && Number.isFinite(reset)) {
    delay = Math.max(delay ?? 0, reset * 1000 - Date.now());
  }
  return { delay: delay === undefined ? undefined : Math.max(delay, 1000), exhausted };
}

// Admission and scope must agree on the PR identity across all live reads.
const commitSHA = /^[0-9a-f]{40}$/;

function mainRevision(pr) {
  if (pr.state !== 'open' || pr.base.ref !== 'main' ||
      !pr.head.repo?.id || !pr.base.repo?.id || !pr.head.ref || !pr.user?.id ||
      (pr.head.repo.id !== pr.base.repo.id && !pr.head.repo.owner?.id) ||
      !commitSHA.test(pr.head.sha) || !commitSHA.test(pr.base.sha))
    throw Error('Expected an open PR targeting main');
  return { key: JSON.stringify([pr.base.repo.id, pr.number, pr.base.ref, pr.user.id,
    pr.head.repo.id, pr.head.repo.owner?.id, pr.head.ref]),
    head: pr.head.sha, base: pr.base.sha };
}

async function verifyBase(api, repo, from, to) {
  if (!commitSHA.test(from) || !commitSHA.test(to))
    throw new Error('Invalid PR base revision');
  if (from === to) return to;
  const { data } = await api.repos.compareCommitsWithBasehead({ ...repo,
    basehead: from + '...' + to, per_page: 1 });
  if (data.status !== 'ahead' || data.merge_base_commit?.sha !== from)
    throw new Error('PR base changed without a verified fast-forward');
  return to;
}

// The live PR file list follows main. A rerun must retain the event diff.
// Compare returns at most 300 files, all on the first page.
async function eventScope(api, repo, pr) {
  const count = pr.changed_files;
  if (!Number.isSafeInteger(count) || count < 1 || count >= 300) return fullPlan();
  const { data } = await api.repos.compareCommitsWithBasehead({ ...repo,
    basehead: pr.base.sha + '...' + pr.head.sha, per_page: 1 });
  return data.base_commit?.sha === pr.base.sha ? classify(data.files, count) : fullPlan();
}

async function resolveScope({ github, context, forceFull, admitted = false,
  sleep = require('node:timers/promises').setTimeout }) {
  const eventPR = context.payload.pull_request;
  if (!eventPR) throw new Error('Missing pull request');
  const baseRef = eventPR.base?.ref;
  if (typeof baseRef !== 'string' || !baseRef) throw new Error('Missing pull request base branch');
  const params = { ...context.repo, pull_number: eventPR.number };
  const expected = admitted && baseRef === 'main' ? mainRevision(eventPR) : null;
  async function checkRevision(pr, previousBase, message) {
    if (pr.head.sha !== eventPR.head.sha || pr.base.ref !== baseRef) throw new Error(message);
    if (!expected) {
      if (pr.base.sha !== previousBase) throw new Error(message);
      return;
    }
    if (mainRevision(pr).key !== expected.key) throw new Error(message);
    await verifyBase(github.rest, context.repo, previousBase, pr.base.sha);
  }
  // Share one recovery allowance across all reads inside the preflight job.
  let remainingWait = 120_000;
  async function waitForQuota(error, delay) {
    if (delay > remainingWait) throw error;
    remainingWait -= delay;
    await sleep(delay);
  }
  async function readRevision() {
    let backoff = 0;
    for (;;) {
      try {
        return (await github.rest.pulls.get(params)).data;
      } catch (error) {
        const throttle = rateLimit(error);
        if (!throttle) throw error;
        backoff = throttle.delay === undefined ? Math.max(60_000, backoff * 2) : 0;
        await waitForQuota(error, throttle.delay ?? backoff);
      }
    }
  }
  const before = await readRevision();
  await checkRevision(before, eventPR.base.sha, 'PR revision changed; use the newer CI run');
  const moved = before.base.sha !== eventPR.base.sha;
  let plan = fullPlan();
  if (!forceFull) {
    try {
      if (moved) {
        plan = await eventScope(github.rest, context.repo, eventPR);
      } else if (before.changed_files > 0 && before.changed_files < fileListLimit) {
        const files = await github.paginate(github.rest.pulls.listFiles, { ...params, per_page: 100 });
        plan = classify(files, before.changed_files);
      }
    } catch (error) {
      // Keep the full plan. Only a proven shared quota blocks the next
      // revision read too. Do not restart a partial file-list pagination.
      const throttle = rateLimit(error);
      if (throttle?.exhausted) await waitForQuota(error, throttle.delay ?? 60_000);
    }
  }
  const after = await readRevision();
  await checkRevision(after, before.base.sha, 'PR revision changed while classifying');
  if (!moved && before.base.sha !== after.base.sha) return fullPlan();
  // The SDK PR contract is maintained on main. SDK-only release edits retain
  // full kernel CI instead of becoming a successful empty plan.
  return baseRef === 'main' ? plan : {
    scope: plan.scope === 'sdk' ? 'full' : plan.scope,
    sdk_required: false,
  };
}

function verifyResults(scope, needs) {
  if (needs.preflight?.result !== 'success' ||
      needs.preflight?.outputs?.pr_valid !== 'true') {
    throw new Error('PR validation or scope planning did not succeed');
  }
  const sdkRequired = needs.preflight.outputs.sdk_required;
  if (!['true', 'false'].includes(sdkRequired) ||
      (scope === 'sdk' && sdkRequired !== 'true') ||
      (['docs', 'ut', 'bvt'].includes(scope) && sdkRequired !== 'false')) {
    throw new Error('Missing or inconsistent SDK requirement');
  }
  const sharedUT = needs.preflight.outputs.shared_ut === 'true';
  if (sharedUT && scope !== 'full') {
    throw new Error('Shared Coverage and Race is only eligible for the full PR scope');
  }
  const required = {
    docs: ['docs-check'],
    sdk: ['python-sdk'],
    ut: ['matrixone-ci'],
    bvt: ['matrixone-compose-ci', 'matrixone-standalone-ci'],
    full: [...(sharedUT ? ['matrixone-ci-shared-sca', 'matrixone-shared-ut'] :
      ['matrixone-ci', 'matrixone-ut-coverage']),
      'matrixone-compose-ci', 'matrixone-standalone-ci', 'matrixone-coverage-merge'],
  }[scope];
  if (sdkRequired === 'true' && scope === 'full') required.push('python-sdk');
  if (!required) throw new Error(`Invalid CI scope: ${scope}`);
  if (scope === 'full' || scope === 'bvt') {
    const { compose_group, launch_group, generation } = needs.preflight.outputs;
    if (!['0', '1'].includes(compose_group) || !['0', '1'].includes(launch_group) ||
        compose_group === launch_group || !/^[1-9][0-9]*-[1-9][0-9]*$/.test(generation || '')) {
      throw new Error('Missing or invalid complementary BVT plan');
    }
  }
  for (const job of required) {
    if (needs[job]?.result !== 'success') throw new Error(`${job}: ${needs[job]?.result || 'missing'}`);
  }
  if (required.includes('matrixone-ut-coverage') &&
      needs['matrixone-ut-coverage']?.outputs?.coverage_ready !== 'true') {
    throw new Error('UT coverage was not eligible to execute');
  }
  if (sharedUT) {
    const published = needs['matrixone-shared-ut']?.outputs?.ut_group_runs || '';
    if (needs['matrixone-shared-ut']?.outputs?.coverage_ready !== 'true' ||
        !/^\["[1-9][0-9]*","[1-9][0-9]*"\]$/.test(published) ||
        new Set(JSON.parse(published)).size !== 2) {
      throw new Error('Shared Coverage workers did not publish two distinct run IDs');
    }
  }
  return `CI scope ${scope}: all required jobs passed; other suites intentionally omitted.` +
    (scope === 'full' ? '' : scope === 'sdk' ?
      ' Kernel coverage was intentionally not evaluated for this SDK-only change.' :
      ' Coverage was not evaluated for this test/document-only change.');
}

// Shared by the analyzer and BVT consumers, after checkout. No API pagination,
// mutable branch comparison, or remembered plan can change the tested revision.
function immutableChanges({ cwd = process.cwd(), env = process.env, git, report = () => {} } = {}) {
  const full = reason => { report(reason); return null; };
  const fs = require('node:fs');
  const { execFileSync } = require('node:child_process');
  git ||= args => execFileSync('git', args, {
    cwd, encoding: 'utf8', timeout: 30000, maxBuffer: 8 * 1024 * 1024,
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  if (env.GITHUB_ACTIONS !== 'true' || !env.GITHUB_EVENT_PATH ||
      !['pull_request', 'pull_request_target'].includes(env.GITHUB_EVENT_NAME)) return full('immutable PR event unavailable');
  try {
    const pr = JSON.parse(fs.readFileSync(env.GITHUB_EVENT_PATH, 'utf8')).pull_request;
    const base = pr?.base?.sha;
    const head = pr?.head?.sha;
    if (![base, head].every(sha => /^[0-9a-f]{40}$/.test(sha || '')) ||
        git(['rev-parse', 'HEAD']).trim() !== head) return full('invalid PR revision or checkout head mismatch');
    // Local edits cannot use a committed-input exemption. Include untracked
    // inputs too; ignored native outputs and runner reports are not source.
    if (git(['status', '--porcelain', '--untracked-files=all', '--ignore-submodules=none']).trim()) return full('checkout contains uncommitted inputs');
    try {
      git(['cat-file', '-e', `${base}^{commit}`]);
    } catch {
      // Fetch the immutable object only. Do not move a checkout or local ref.
      if (!/^[A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+$/.test(env.GITHUB_REPOSITORY || '')) return full('base unavailable and repository identity invalid');
      git(['fetch', '--no-tags', '--depth=1',
        `https://github.com/${env.GITHUB_REPOSITORY}.git`, base]);
    }
    // Tree comparison also works when a shallow checkout lacks ancestry. Both
    // sides of a rename are roots; do not hide removals behind rename matching.
    const raw = git(['diff', '--no-ext-diff', '--no-renames', '--ignore-submodules=none', '--name-status', '-z', base, head]);
    const fields = raw.split('\0');
    if (fields.pop() !== '' || fields.length === 0 || fields.length % 2) return full('empty or malformed immutable diff');
    const files = [];
    for (let i = 0; i < fields.length; i += 2) {
      if (!['A', 'M', 'D', 'T'].includes(fields[i]) || !validPath(fields[i + 1])) return full('unsupported immutable diff entry');
      files.push({ status: fields[i], filename: fields[i + 1] });
    }
    return files;
  } catch {
    return full('immutable event, Git status, base fetch or diff unavailable');
  }
}

module.exports = { category, classify, resolveScope, mainRevision, verifyBase, verifyResults, immutableChanges };
