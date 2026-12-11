#!/usr/bin/env python3
"""One-runner test-only A/B of existing ordinary embedded packages."""
import collections
import json
import os
import pathlib
import re
import signal
import subprocess
import sys
import time

ROOT = pathlib.Path.cwd()
OUT = ROOT / 'scratch/race60-pool-canary'
OUT.mkdir(parents=True, exist_ok=True)
PKGS = {
    'upgrade': 'pkg/tests/upgrade',
    'arrowload': 'pkg/tests/arrowload',
    'partition': 'pkg/tests/partition',
    'shard': 'pkg/tests/shard',
    'multicn': 'pkg/tests/sqlintegration/multicn',
    'testutils': 'pkg/tests/testutils',
}
COST = {
    'TestViewDescriptionSubscription': 106.04,
    'TestReleasedCatalogLoginRepairsRoutineSchema': 83.39,
    'TestV407UpgradePropertyGraphViews': 40.59,
    'TestV406MaintenanceCleansHistoricalOrphanObjectPrivileges': 37.37,
    'TestV407UpgradeDatabaseDefaults': 32.61,
    'TestV407UpgradeRefreshesStatistics': 31.72,
    'TestV406MaintenanceIsTenantLocalAndCleansLateCreatedTenant': 28.88,
    'TestPythonRoutineSQLBoundaries': 27.17,
    'TestViewDescriptionPublicSQL': 18.62,
    'TestV407LoginRepairsTenantCreatedAfterUpgradeSnapshot': 17.33,
    'TestV407LoginRejectsAccountDroppedAfterAuthentication': 11.13,
    'TestV406UpgradeRecoversLegacyTinyText': 10.41,
    'TestV407UpgradeAddsIndexMetadataProvenanceColumns': 6.73,
    'TestViewDescriptionUdfDatabaseContext': 6.73,
    'TestViewDescriptionPrivileges': 6.14,
    'TestV406UpgradeCreatesViewMetadataCatalogTables': 1.49,
}
env = os.environ.copy()
env['GOMAXPROCS'] = '2'
env['MO_TEST_CLUSTER_ADMISSION_POOL_SIZE'] = '4'
env['CGO_CFLAGS'] = f'-I{ROOT}/cgo -I{ROOT}/thirdparties/install/include'
env['CGO_LDFLAGS'] = f'-Wl,-rpath,{ROOT}/thirdparties/install/lib:{ROOT}/cgo -L{ROOT}/thirdparties/install/lib -L{ROOT}/cgo -lmo -lusearch_c -lm'
env['LD_LIBRARY_PATH'] = f'{ROOT}/thirdparties/install/lib:{ROOT}/cgo:' + env.get('LD_LIBRARY_PATH', '')

def command(args, **kwargs):
    print('+', ' '.join(map(str, args)), flush=True)
    return subprocess.run(args, check=True, env=env, **kwargs)

binaries = {}
for name, pkg in PKGS.items():
    binary = OUT / (name + '.test')
    command(['go', 'test', '-mod=readonly', '-vet=off', '-race', '-gcflags=all=-dwarf=false',
             '-tags=matrixone_test', '-p=2', '-c', '-o', str(binary), './' + pkg])
    if not binary.is_file():
        raise RuntimeError(f'{name} test binary missing')
    binaries[name] = binary

result = command([str(binaries['upgrade']), '-test.list=.'], cwd=ROOT / PKGS['upgrade'], capture_output=True, text=True)
names = [x.strip() for x in result.stdout.splitlines() if re.fullmatch(r'(?:Test|Fuzz|Example)[A-Za-z0-9_]*', x.strip())]
if not names or len(set(names)) != len(names):
    raise RuntimeError('upgrade inventory empty or duplicated')
groups = [[] for _ in range(4)]
costs = [0.0] * len(groups)
for name in sorted(names, key=lambda n: (-COST.get(n, 1.0), names.index(n))):
    i = min(range(len(groups)), key=lambda j: (costs[j], j))
    groups[i].append(name)
    costs[i] += COST.get(name, 1.0)
if any(not g for g in groups) or sorted(sum(groups, [])) != sorted(names):
    raise RuntimeError('invalid upgrade partition')
print('upgrade group sizes and estimates:', [(len(g), round(c, 1)) for g, c in zip(groups, costs)], flush=True)

def stats():
    cgroup = pathlib.Path('/sys/fs/cgroup')
    info = {}
    for fname in ('memory.current', 'memory.stat', 'memory.events', 'cpu.stat'):
        try:
            text = (cgroup / fname).read_text().strip()
        except OSError:
            continue
        if fname == 'memory.current':
            info['memory_current'] = int(text)
        else:
            for row in text.splitlines():
                k, v = row.split()
                if k in ('anon', 'file', 'oom', 'oom_kill', 'usage_usec', 'throttled_usec'):
                    info[fname + '.' + k] = int(v)
    return info

def run(mode, jobs):
    active = {}
    next_job = 0
    failed = []
    max_current = max_anon = 0
    begin = time.monotonic()
    initial = stats()
    print('RUN', mode, 'initial', initial, flush=True)
    try:
        while next_job < len(jobs) or active:
            while next_job < len(jobs) and len(active) < 4:
                pkg, label, pattern = jobs[next_job]
                filename = OUT / f'{mode}-{label}.jsonl'
                f = filename.open('w')
                import_path = 'github.com/matrixorigin/matrixone/' + PKGS[pkg]
                args = ['go', 'tool', 'test2json', '-t', '-p', import_path, str(binaries[pkg]),
                        '-test.paniconexit0', '-test.v=test2json', '-test.short', '-test.count=1', '-test.timeout=40m']
                if pattern:
                    args += ['-test.run=' + pattern]
                p = subprocess.Popen(args, env=env, cwd=ROOT / PKGS[pkg], stdout=f, stderr=subprocess.STDOUT, start_new_session=True)
                active[label] = (p, f, pkg, filename)
                next_job += 1
                print(f'{mode} +{time.monotonic()-begin:.1f}s start {label} pid={p.pid}', flush=True)
            for label, (p, f, pkg, filename) in list(active.items()):
                rc = p.poll()
                if rc is None:
                    continue
                f.close()
                del active[label]
                print(f'{mode} +{time.monotonic()-begin:.1f}s finish {label} rc={rc}', flush=True)
                if rc:
                    failed.append((label, rc))
            sample = stats()
            max_current = max(max_current, sample.get('memory_current', 0))
            max_anon = max(max_anon, sample.get('memory.stat.anon', 0))
            if failed:
                break
            if active:
                time.sleep(1)
    finally:
        for p, f, _, _ in active.values():
            try: os.killpg(p.pid, signal.SIGTERM)
            except ProcessLookupError: pass
        for p, f, _, _ in active.values():
            try: p.wait(timeout=10)
            except subprocess.TimeoutExpired:
                os.killpg(p.pid, signal.SIGKILL)
                p.wait()
            f.close()
    elapsed = time.monotonic() - begin
    final = stats()
    summary = {'mode': mode, 'seconds': round(elapsed, 2), 'max_current_bytes': max_current,
               'max_anon_bytes': max_anon, 'initial': initial, 'final': final, 'failed': failed}
    print('SUMMARY', json.dumps(summary, sort_keys=True), flush=True)
    (OUT / (mode + '-summary.json')).write_text(json.dumps(summary, indent=2))
    if failed:
        raise RuntimeError(f'{mode} failed: {failed}')

baseline = [(name, name, None) for name in ('upgrade','arrowload','partition','shard','multicn','testutils')]
pooled = [('multicn','multicn',None)]
for i, group in enumerate(groups):
    pooled.append(('upgrade',f'upgrade-{i}', '^(' + '|'.join(re.escape(n) for n in group) + ')$'))
pooled += [(name, name, None) for name in ('arrowload','partition','shard','testutils')]
run('pooled', pooled)
run('baseline', baseline)

def cases(mode):
    result = {}
    for filename in OUT.glob(mode + '-*.jsonl'):
        for line in filename.open():
            try: event = json.loads(line)
            except json.JSONDecodeError: continue
            if event.get('Test') and event.get('Action') in ('pass','fail','skip'):
                key = (event['Package'],event['Test'])
                if key in result:
                    raise RuntimeError(f'duplicate terminal test event in {mode}: {key}')
                result[key] = event['Action']
    return result

before, after = cases('baseline'), cases('pooled')
missing = sorted(set(before) - set(after))
extra = sorted(set(after) - set(before))
changed = sorted(k for k in before.keys() & after.keys() if before[k] != after[k])
print('PARITY baseline',len(before),'pooled',len(after),'missing',len(missing),'extra',len(extra),'changed',len(changed),flush=True)
(OUT / 'parity.json').write_text(json.dumps({'baseline':len(before),'pooled':len(after),'missing':missing,'extra':extra,'changed':changed}, indent=2))
if not before or missing or extra or changed:
    raise RuntimeError('test case results differ between layouts')
