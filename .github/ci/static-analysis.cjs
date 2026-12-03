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

const path = require('node:path');
const { execFileSync } = require('node:child_process');
const { category, immutableChanges } = require('./change-scope.cjs');

// Emit one bounded record per main-module package/variant. Go owns import and
// build-tag resolution, including test-only importers; no source import parser.
const inventoryFields = 'Name,ImportPath,Dir,Module,Imports,' +
  'GoFiles,CgoFiles,TestGoFiles,XTestGoFiles';

// go list emits adjacent JSON objects rather than an array. Frame the objects;
// JSON.parse remains the decoder (including escaped strings and nested values).
function inventory(text) {
  const records = [];
  let depth = 0, start = 0, quoted = false, escaped = false;
  for (let i = 0; i < text.length; i++) {
    const c = text[i];
    if (depth === 0 && !quoted) {
      if (/\s/.test(c)) continue;
      if (c !== '{') throw new Error('Invalid Go inventory');
    }
    if (quoted) {
      if (escaped) escaped = false;
      else if (c === '\\') escaped = true;
      else if (c === '"') quoted = false;
    } else if (c === '"') quoted = true;
    else if (c === '{') { if (depth++ === 0) start = i; }
    else if (c === '}') {
      if (--depth < 0) throw new Error('Invalid Go inventory');
      if (depth === 0) {
        const p = JSON.parse(text.slice(start, i + 1));
        if (p.Module?.Main) {
          // The only non-source main-module GoFiles are Go's generated test
          // entrypoints in its build cache. Regular package files are relative.
          const generatedMain = p.Name === 'main' && p.ImportPath.endsWith('.test') &&
            p.GoFiles?.length && p.GoFiles.every(file => path.isAbsolute(file));
          records.push({ id: p.ImportPath, dir: p.Dir, imports: p.Imports || [],
            sources: [...(generatedMain ? [] : p.GoFiles || []), ...(p.CgoFiles || []),
              ...(p.TestGoFiles || []), ...(p.XTestGoFiles || [])] });
        }
      }
    } else if (depth === 0 && !/\s/.test(c)) throw new Error('Invalid Go inventory');
  }
  if (depth || quoted || !records.length) throw new Error('Incomplete Go inventory');
  return records;
}

function assertRuntimePlannerBoundary(records) {
  const module = 'github.com/matrixorigin/matrixone';
  const planner = `${module}/pkg/sql/plan`;
  const queue = ['vm/engine/readutil', 'vm/engine/disttae/cache', 'sql/colexec/shuffle']
    .map(pkg => `${module}/pkg/${pkg}`);
  const parent = new Map(queue.map(id => [id, null]));
  const imports = new Map(records.map(record => [record.id, record.imports]));
  for (let i = 0; i < queue.length; i++) {
    const id = queue[i];
    if (id === planner) {
      const chain = [];
      for (let next = id; next; next = parent.get(next)) chain.unshift(next.slice(module.length + 1));
      throw new Error(`runtime package imports the SQL planner: ${chain.join(' -> ')}`);
    }
    for (const dep of imports.get(id) || []) {
      if (!imports.has(dep) || parent.has(dep)) continue;
      parent.set(dep, id);
      queue.push(dep);
    }
  }
}

// The optools Go tests exercise these shell scripts. The SCA Make recipes
// and analyzers do not source them. Keep other build/CI scripts on full SCA.
const raceRunnerScripts = new Set([
  'optools/run_ut.sh', 'optools/ut_tools.bash', 'optools/ut_process.bash', 'optools/ut_link_gate.sh',
]);

function goChanges(files, report = () => {}) {
  if (!files?.length) { report('no verified changed inputs'); return null; }
  const changed = [];
  for (const file of files) {
    if (file.status === 'T') { report(`file type changed: ${JSON.stringify(file.filename.slice(0, 200))}`); return null; }
    if (/^pkg\/.*\.go$/.test(file.filename) &&
        !/(^|\/)(testdata|fixtures)\//i.test(file.filename)) {
      changed.push(file.filename);
    } else if (/^optools\/[^/]+_test\.go$/.test(file.filename) ||
               (file.status === 'M' && raceRunnerScripts.has(file.filename))) {
      changed.push(file.filename);
    } else if (!['docs', 'bvt'].includes(category(file.filename))) {
      report(`input requires full analysis: ${JSON.stringify(file.filename.slice(0, 200))}`);
      return null;
    }
  }
  // No Go change means the cheap policy check still runs, but these analyzers
  // have no changed inputs. Keep a nonempty full scan rather than inventing a
  // separate successful-empty mode in this first increment.
  if (!changed.length) report('no changed Go inputs');
  return changed.length ? changed : null;
}

function selectPackages(files, records, root, report = () => {}) {
  const full = reason => { report(reason); return ['./...']; };
  const changed = goChanges(files, report);
  if (!changed || !records.length) return ['./...'];
  const owners = new Map();
  const variants = new Map();
  const reverse = new Map();
  for (const record of records) {
    const relative = path.relative(root, record.dir);
    if (!relative || relative.startsWith('..') || path.isAbsolute(relative) ||
        !/^[\w./-]+$/.test(relative)) return full('package owner is outside the supported source layout');
    const owner = `./${relative}`;
    owners.set(relative, owner);
    variants.set(record.id, owner);
  }
  // Imports already resolves production, internal-test and external-test
  // variants. Keep those identities until traversal ends: a test importer does
  // not make its owner's unchanged production consumers affected.
  for (const record of records) {
    for (const imported of record.imports || []) {
      if (!variants.has(imported)) {
        // A main-module test variant missing from discovery is not a known
        // external dependency. Do not guess how its package ID maps.
        if (imported.includes(' [')) return full('test variant is missing from the verified graph');
        continue;
      }
      if (!reverse.has(imported)) reverse.set(imported, new Set());
      reverse.get(imported).add(record.id);
    }
  }
  const selected = new Set();
  const production = new Set();
  for (const file of changed) {
    const owner = owners.get(path.posix.dirname(file));
    if (!owner) return full('changed package is missing from the verified graph');
    selected.add(owner);
    if (!file.endsWith('_test.go')) production.add(owner);
  }
  // A changed production source belongs to every active variant of its owner.
  const pending = [];
  for (const [id, owner] of variants) {
    if (production.has(owner)) pending.push(id);
  }
  const seen = new Set(pending);
  for (let i = 0; i < pending.length; i++) {
    for (const consumer of reverse.get(pending[i]) || []) {
      selected.add(variants.get(consumer));
      if (!seen.has(consumer)) {
        seen.add(consumer);
        pending.push(consumer);
      }
    }
  }
  return selected.size && selected.size < owners.size / 2 ? [...selected].sort() :
    full(`affected closure reaches full-scan threshold (${selected.size}/${owners.size} packages)`);
}

// Local developer mode: compare the working tree, including staged, unstaged
// and untracked inputs, with its merge base against a named ref. Unlike the PR
// event comparison this is deliberately mutable; it never gates CI.
function localChanges({ cwd = process.cwd(), base, git, report = () => {} } = {}) {
  const full = reason => { report(reason); return null; };
  git ||= args => execFileSync('git', args, {
    cwd, encoding: 'utf8', timeout: 30000, maxBuffer: 8 * 1024 * 1024,
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  try {
    const mergeBase = git(['merge-base', base, 'HEAD']).trim();
    const raw = git(['diff', '--no-ext-diff', '--no-renames', '--ignore-submodules=none',
      '--name-status', '-z', mergeBase]);
    const fields = raw.split('\0');
    if (fields.pop() !== '' || fields.length % 2) return full('malformed local diff');
    const files = [];
    for (let i = 0; i < fields.length; i += 2) {
      if (!['A', 'M', 'D', 'T'].includes(fields[i])) return full('unsupported local diff entry');
      files.push({ status: fields[i], filename: fields[i + 1] });
    }
    for (const filename of git(['ls-files', '--others', '--exclude-standard', '-z']).split('\0')) {
      if (filename) files.push({ status: 'A', filename });
    }
    return files;
  } catch {
    return full(`local merge base with ${JSON.stringify(base)} or diff unavailable`);
  }
}

function plan({ cwd = process.cwd(), env = process.env, run = execFileSync } = {}) {
  // Always verify the whole production/test graph once, including on fallback.
  // Discovery failure is a real SCA failure, not a successful empty selection.
  const text = run('go', ['list', '-mod=readonly', '-deps', '-test', `-json=${inventoryFields}`, './...'], {
    cwd, encoding: 'utf8', maxBuffer: 32 * 1024 * 1024,
    env: { ...env, GOWORK: 'off' }, stdio: ['ignore', 'pipe', 'inherit'],
  });
  const records = inventory(text);
  assertRuntimePlannerBoundary(records);
  const report = reason => console.error(`SCA full-scan reason: ${reason}`);
  const local = env.SCA_LOCAL_BASE;
  let files = null;
  if (env.SCA_FULL === '1') report('SCA_FULL=1');
  else if (local) files = localChanges({ cwd, base: local, report });
  else files = immutableChanges({ cwd, env, report });
  if (files) {
    // Git status omits ignored files, but Go still compiles an ignored .go
    // file inside a package. Require every real source input to be committed
    // and regular; generated/untracked inputs and source symlinks keep full SCA.
    try {
      const entries = run('git', ['ls-files', '--stage', '-z'], {
        cwd, encoding: 'utf8', maxBuffer: 8 * 1024 * 1024,
        stdio: ['ignore', 'pipe', 'pipe'],
      });
      const tracked = new Set(entries.split('\0').flatMap(entry => {
        const match = /^100(?:644|755) [0-9a-f]+ 0\t([\s\S]+)$/.exec(entry);
        return match ? [match[1]] : [];
      }));
      // Local mode already reports untracked, non-ignored inputs as changes.
      if (local) for (const f of files) if (f.status === 'A') tracked.add(f.filename);
      if (records.some(p => p.sources.some(source =>
        !tracked.has(path.relative(cwd, path.resolve(p.dir, source)).split(path.sep).join('/'))))) {
        report('Go graph contains untracked, generated or nonregular source inputs');
        files = null;
      }
    } catch {
      report('tracked source inventory unavailable');
      files = null;
    }
  }
  const selected = selectPackages(files, records, cwd, report);
  const total = new Set(records.map(p => p.dir)).size;
  console.error(`SCA selection: ${selected[0] === './...' ? 'full graph' : `${selected.length}/${total} packages`}`);
  return selected;
}

if (require.main === module) {
  try {
    process.stdout.write(`${plan().join(' ')}\n`);
  } catch (error) {
    console.error(`SCA package discovery failed: ${error.message}`);
    process.exitCode = 1;
  }
}
module.exports = { assertRuntimePlannerBoundary, goChanges, inventoryFields, inventory, localChanges, selectPackages, plan };
