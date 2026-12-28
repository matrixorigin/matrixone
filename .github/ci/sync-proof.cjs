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

const { execFileSync } = require('node:child_process');
const { mkdtempSync, rmSync } = require('node:fs');
const { tmpdir } = require('node:os');
const { join } = require('node:path');

const sha = /^[0-9a-f]{40}$/;

// Work on objects only. No checkout, submodule update, repository scripts,
// credentials or inherited Git config. An incomplete proof is a denial.
function proveSync(remote, previous, next) {
  const hosted = remote.startsWith('https://github.com/');
  if (hosted && (!process.env.CI_PROOF_TMP || process.platform !== 'linux'))
    throw Error('Bounded proof worker unavailable');
  const chain = [...(previous.merges || []), next];
  const ids = [previous.head, ...chain.flatMap(rev => [rev.base, rev.head])];
  if (!previous.merges) ids.push(previous.base);
  if (!ids.every(id => typeof id === 'string' && sha.test(id))) throw Error('Invalid revision');
  const cwd = mkdtempSync(join(process.env.CI_PROOF_TMP || tmpdir(), 'ci-proof-'));
  const deadline = Date.now() + 120000;
  const env = {
    PATH: process.env.PATH, HOME: cwd, GIT_CONFIG_NOSYSTEM: '1', GIT_TERMINAL_PROMPT: '0',
  };
  function git(...args) {
    const timeout = deadline - Date.now();
    if (timeout <= 0) throw Error('Sync proof timed out');
    const command = process.platform === 'linux' ?
      ['timeout', '--kill-after=2s', Math.ceil(timeout / 1000) + 's',
        ...(process.env.CI_PROOF_TMP ? ['prlimit', '--nproc=128:128', '--'] : []), 'git'] : ['git'];
    return execFileSync(command[0], [...command.slice(1), '-c', 'core.hooksPath=/dev/null', ...args], {
      cwd, env, encoding: 'utf8', timeout: timeout + 3500, maxBuffer: 1024 * 1024, stdio: 'pipe',
    }).trim();
  }
  try {
    git('init', '--bare', '--template=');
    git('remote', 'add', 'origin', remote);
    // A shallow local fixture is not a promisor remote. Do not allow
    // recursive lazy fetches from it on older Git versions.
    const filter = hosted ? ['--filter=blob:none'] : [];
    git('fetch', '--no-tags', '--no-recurse-submodules', ...filter, 'origin', ...new Set(ids));
    if (git('rev-parse', '--is-shallow-repository') !== 'false') throw Error('Incomplete history');
    // A skipped submission has no recorded base. Derive its common ancestor
    // with the first protected main parent inside the same bounded Git proof.
    let prior = previous.merges ?
      { head: previous.head, base: git('merge-base', previous.head, chain[0].base) } : previous;
    for (const revision of chain) {
      verifyTrees(git, prior, revision);
      prior = revision;
    }
    return 'merge';
  } finally {
    rmSync(cwd, { recursive: true, force: true });
  }
}

function verifyTrees(git, previous, next) {
  const parents = git('show', '-s', '--format=%P', next.head);
  if (parents !== previous.head + ' ' + next.base) throw Error('Wrong merge parents');
  git('merge-base', '--is-ancestor', previous.base, next.base);
  if (git('merge-base', previous.head, next.base) === next.base) throw Error('Already up to date');
  const expected = git('merge-tree', '--write-tree', previous.head, next.base);
  if (expected !== git('rev-parse', next.head + '^{tree}')) throw Error('Unexpected sync tree');
  return 'merge';
}

module.exports = { proveSync, verifyTrees };
