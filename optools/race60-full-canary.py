#!/usr/bin/env python3
"""Run the complete race UT on one normal CI runner with a memory guard."""
import collections
import json
import os
import pathlib
import signal
import subprocess
import threading
import time

ROOT=pathlib.Path.cwd()
OUT=ROOT/'scratch/race60-full-canary'
OUT.mkdir(parents=True,exist_ok=True)
CGROUP=pathlib.Path('/sys/fs/cgroup')
ANON_LIMIT=11*1024**3


def stats():
    result={}
    for name in ('memory.current','memory.stat','memory.events','cpu.stat','io.stat'):
        data=(CGROUP/name).read_text().strip()
        if name=='memory.current': result[name]=int(data)
        elif name=='io.stat':
            totals=collections.Counter()
            for line in data.splitlines():
                for field in line.split()[1:]:
                    key,value=field.split('=',1)
                    if key in ('rbytes','wbytes'): totals[key]+=int(value)
            result.update({f'{name}.{key}':value for key,value in totals.items()})
        else:
            for line in data.splitlines():
                key,value=line.split()
                if key in ('anon','file','oom','oom_kill','usage_usec','throttled_usec'):
                    result[f'{name}.{key}']=int(value)
    return result


def main():
    maximum=(CGROUP/'memory.max').read_text().strip()
    if not maximum.isdigit() or ANON_LIMIT>=int(maximum):
        raise RuntimeError('memory guard requires a bounded cgroup above its threshold')
    before=stats()
    if any(k not in before for k in ('memory.stat.anon','memory.events.oom','memory.events.oom_kill')):
        raise RuntimeError('required cgroup memory counters unavailable')
    peak={'memory.current':0,'memory.stat.anon':0}
    guard=threading.Event();done=threading.Event()
    started=time.monotonic()
    process=subprocess.Popen(['make','ut','UT_CONFIGURED=1','UT_PARALLEL=8','UT_TIMEOUT=40','UT_SHARD=all'],cwd=ROOT,start_new_session=True)
    def sample():
        while not done.is_set():
            try:
                current=stats()
                for key in peak: peak[key]=max(peak[key],current.get(key,0))
                unsafe='memory.stat.anon' not in current or current['memory.stat.anon']>ANON_LIMIT
            except Exception as exc:
                print(f'MEMORY GUARD: cannot read cgroup: {exc}',flush=True)
                unsafe=True
            if unsafe:
                guard.set()
                try:os.killpg(process.pid,signal.SIGTERM)
                except ProcessLookupError:pass
                return
            done.wait(1)
    thread=threading.Thread(target=sample,daemon=True);thread.start()
    try:
        while process.poll() is None:
            if guard.wait(1):
                try:process.wait(timeout=90)
                except subprocess.TimeoutExpired:
                    os.killpg(process.pid,signal.SIGKILL);process.wait()
                break
    finally:
        done.set();thread.join()
    after=stats()
    summary={'seconds':round(time.monotonic()-started,2),'status':process.returncode,
             'guard':guard.is_set(),'before':before,'after':after,'peak':peak}
    (OUT/'summary.json').write_text(json.dumps(summary,indent=2))
    print('SUMMARY',json.dumps(summary,sort_keys=True),flush=True)
    if process.returncode or guard.is_set() or any(after[k]!=before[k] for k in ('memory.events.oom','memory.events.oom_kill')):
        raise RuntimeError('full UT failed or memory guard was triggered')
    checkpoint=(ROOT/'ut-report/ut-checkpoint.log').read_text()
    if 'label=pooled embedded-cluster race-test packages' not in checkpoint:
        raise RuntimeError('mixed embedded scheduler did not execute')
    reports=list((ROOT/'scratch').glob('*-UT-Report.out'))
    if len(reports)!=1:raise RuntimeError(f'expected one UT report, found {len(reports)}')
    expected={f'TestCloneCommitMutation{s}AcrossCNs' for s in ('TableClone','TableBranch','DatabaseClone','DatabaseBranch')}
    expected.update({'TestGroupDerivesAvgFromSumAndCount', 'TestDataBranchAfterTableClear', 'TestDataBranchClearBoundaryAfterGC', 'TestDataBranchPick', 'TestInsertRowAliasSQLContracts', 'TestInsertRowAliasRollbackAfterWorkspaceWrites', 'TestReplayCancellation'})
    passed=set()
    roots=collections.defaultdict(dict)
    with reports[0].open() as report:
        for line in report:
            try:event=json.loads(line)
            except json.JSONDecodeError:continue
            test=event.get('Test','')
            if event.get('Action') not in ('pass','skip','fail') or not test or '/' in test:continue
            pkg=event['Package']
            if test in roots[pkg]: raise RuntimeError(f'duplicate terminal result: {pkg} {test}')
            roots[pkg][test]=[event['Action'], event.get('Elapsed',0)]
            if event['Action']=='pass' and test in expected:passed.add(test)
    (OUT/'roots.json').write_text(json.dumps(roots,sort_keys=True))
    for suffix in ('embed','tests/dml','tests/issues/isolated','tests/sqlintegration'):
        package='github.com/matrixorigin/matrixone/pkg/'+suffix
        if f'event=finish stage=embedded-prebuild label={package} status=0 ' not in checkpoint or not roots[package]:
            raise RuntimeError(f'prebuild or execution missing: {package}')
        print(package,len(roots[package]),'roots')
    missing=expected-passed
    if missing:raise RuntimeError(f'expected test roots missing: {sorted(missing)}')
    print('Full UT verified all expected roots and mixed scheduler.',flush=True)


if __name__=='__main__':main()
