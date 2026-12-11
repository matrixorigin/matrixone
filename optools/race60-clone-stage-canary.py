#!/usr/bin/env python3
"""Compare the real embed race stage before and after splitting the clone matrix."""
import collections
import json
import os
import pathlib
import signal
import subprocess
import threading
import time

ROOT = pathlib.Path.cwd()
OUT = ROOT / 'scratch/race60-clone-stage'
OUT.mkdir(parents=True, exist_ok=True)
BASE = 'a6336923b02e4a4aff793eeb8100b6e3c73d1147'
TEST = 'pkg/embed/clone_commit_matrix_test.go'
PACKAGE = 'github.com/matrixorigin/matrixone/pkg/embed'
MARKER = "if [[ 'SCA' == $TEST_TYPE ]]; then\n"
APPEND = r'''
trap handle_ut_termination TERM
configure_race_test_flags || exit 91
start_ut_heartbeat
stage_status=0
run_embedded_tests "$CANARY_SCOPE" || stage_status=$?
if ut_drain_failed; then handle_ut_termination 125; fi
stop_ut_heartbeat
cp "$UT_CHECKPOINT" "$CANARY_CHECKPOINT"
printf '%s\n' "$UT_REPORT" > "$CANARY_RAW_PATH"
exit "$stage_status"
'''


def git_file(path):
    return subprocess.check_output(['git', 'show', f'{BASE}:{path}'], text=True)


def cgroup_stats():
    values = {}
    base = pathlib.Path('/sys/fs/cgroup')
    for name in ('memory.current', 'memory.stat', 'memory.events', 'cpu.stat', 'io.stat'):
        try:
            data = (base / name).read_text().strip()
        except OSError:
            continue
        if name == 'memory.current':
            values[name] = int(data)
        elif name == 'io.stat':
            total = collections.Counter()
            for line in data.splitlines():
                for field in line.split()[1:]:
                    key, value = field.split('=', 1)
                    if key in ('rbytes', 'wbytes'):
                        total[key] += int(value)
            values.update({f'{name}.{key}': value for key, value in total.items()})
        else:
            for line in data.splitlines():
                key, value = line.split()
                if key in ('anon', 'file', 'oom', 'oom_kill', 'usage_usec', 'throttled_usec'):
                    values[f'{name}.{key}'] = int(value)
    return values


def normalized_name(name):
    old = 'TestCloneCommitMutationMatrixAcrossCNs'
    parts = name.split('/')
    if parts[0] == old:
        return name if len(parts) > 1 else None
    for title, surface in [('TableClone','table_clone'), ('TableBranch','table_branch'),
                           ('DatabaseClone','database_clone'), ('DatabaseBranch','database_branch')]:
        if parts[0] == f'TestCloneCommitMutation{title}AcrossCNs':
            if len(parts) == 1:
                return None
            return '/'.join([old, parts[1], surface, *parts[2:]])
    return name


def test_results(path):
    cases = collections.Counter()
    slow = []
    for line in path.open():
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue
        name = event.get('Test')
        action = event.get('Action')
        if name and action in ('pass', 'fail', 'skip'):
            name = normalized_name(name)
            if name:
                cases[(event.get('Package'), name, action)] += 1
                if '/' not in name:
                    slow.append((event.get('Elapsed',0), name))
    return cases, sorted(slow, reverse=True)


def run(mode, source, script, profile):
    (ROOT / TEST).write_text(source)
    if script.count(MARKER) != 1:
        raise RuntimeError('cannot locate the UT entrypoint')
    entry = OUT / f'{mode}-entry.bash'
    entry.write_text(script.split(MARKER)[0] + APPEND)
    profile_path = OUT / f'{mode}-profile.tsv'
    profile_path.write_text(profile)
    raw_path = OUT / f'{mode}-raw-path.txt'
    checkpoint = OUT / f'{mode}-checkpoint.log'
    env = os.environ.copy()
    env.update({'UT_WORKDIR':str(OUT/mode), 'UT_PARALLEL':'8', 'UT_TIMEOUT':'40',
                'UT_PREBUILD_EMBEDDED':'0', 'UT_EMBEDDED_BATCHES':'4',
                'UT_EMBEDDED_PACKAGE_PARALLEL':'4', 'UT_ISSUES_BATCHES':'8',
                'UT_ISSUES_BATCH_PARALLEL':'4', 'UT_RACE_COST_PROFILE':str(profile_path),
                'CANARY_SCOPE':PACKAGE, 'CANARY_CHECKPOINT':str(checkpoint),
                'CANARY_RAW_PATH':str(raw_path)})
    subprocess.run(['go','clean','-testcache'],cwd=ROOT,env=env,check=True)
    before = cgroup_stats()
    peak = {'memory.current':0, 'memory.stat.anon':0}
    stop = threading.Event()
    exceeded = threading.Event()
    started = time.monotonic()
    print(f'START {mode}: actual embed stage',flush=True)
    p = subprocess.Popen(['bash',str(entry),'UT'],cwd=ROOT/'optools',env=env,start_new_session=True)
    def sample():
        while not stop.is_set():
            data = cgroup_stats()
            for key in peak:
                peak[key] = max(peak[key],data.get(key,0))
            if data.get('memory.stat.anon',0) > 11*1024**3:
                exceeded.set()
                try: os.killpg(p.pid,signal.SIGTERM)
                except ProcessLookupError: pass
                return
            stop.wait(1)
    thread = threading.Thread(target=sample,daemon=True)
    thread.start()
    try:
        status = p.wait(timeout=2700)
    except subprocess.TimeoutExpired:
        os.killpg(p.pid,signal.SIGTERM)
        try: status=p.wait(timeout=30)
        except subprocess.TimeoutExpired:
            os.killpg(p.pid,signal.SIGKILL);status=p.wait()
    finally:
        stop.set();thread.join()
    summary={'mode':mode,'seconds':round(time.monotonic()-started,2),'status':status,
             'before':before,'after':cgroup_stats(),'peak':peak,'anon_guard':exceeded.is_set()}
    (OUT/f'{mode}-summary.json').write_text(json.dumps(summary,indent=2))
    print('SUMMARY',json.dumps(summary,sort_keys=True),flush=True)
    if status or exceeded.is_set() or not raw_path.exists():
        raise RuntimeError(f'{mode}: execution failed or memory guard triggered')
    raw=pathlib.Path(raw_path.read_text().strip())
    subprocess.run(['python3',str(ROOT/'optools/validate_ut_report.py'),'--require-complete',str(raw)],check=True)
    cases,slow=test_results(raw)
    (OUT/f'{mode}-slow-tests.json').write_text(json.dumps(slow,indent=2))
    if not cases or any(action=='fail' or count!=1 for (_,_,action),count in cases.items()):
        raise RuntimeError(f'{mode}: failed, duplicate or missing test results')
    return cases


def main():
    test_path=ROOT/TEST
    candidate=test_path.read_text()
    before=git_file(TEST)
    scripts={x:(git_file(x),(ROOT/x).read_text()) for x in ('optools/run_ut.sh','optools/testdata/ut_race_cost_profile.tsv')}
    env=os.environ.copy()
    env['CGO_CFLAGS']=f'-I{ROOT}/cgo -I{ROOT}/thirdparties/install/include'
    env['CGO_LDFLAGS']=f'-Wl,-rpath,{ROOT}/thirdparties/install/lib:{ROOT}/cgo -L{ROOT}/thirdparties/install/lib -L{ROOT}/cgo -lmo -lusearch_c -lm'
    env['LD_LIBRARY_PATH']=f'{ROOT}/thirdparties/install/lib:{ROOT}/cgo:'+env.get('LD_LIBRARY_PATH','')
    try:
        # Warm the same dependency graph and both test-package variants; each
        # measured stage still performs its normal binary link and execution.
        for source in (before,candidate):
            test_path.write_text(source)
            subprocess.run(['go','list','-mod=readonly','-race','-gcflags=all=-dwarf=false','-tags=matrixone_test','-p=2','-test','-deps','-export',PACKAGE],cwd=ROOT,env=env,stdout=subprocess.DEVNULL,check=True)
        base=run('baseline',before,scripts['optools/run_ut.sh'][0],scripts['optools/testdata/ut_race_cost_profile.tsv'][0])
        after=run('candidate',candidate,scripts['optools/run_ut.sh'][1],scripts['optools/testdata/ut_race_cost_profile.tsv'][1])
        missing,extra=base-after,after-base
        parity={'baseline_cases':sum(base.values()),'candidate_cases':sum(after.values()),
                'missing':[list(k)+[v] for k,v in missing.items()],
                'extra':[list(k)+[v] for k,v in extra.items()]}
        (OUT/'parity.json').write_text(json.dumps(parity,indent=2))
        print('PARITY',json.dumps({k:len(v) if isinstance(v,list) else v for k,v in parity.items()}),flush=True)
        if missing or extra:
            raise RuntimeError('test results differ')
    finally:
        test_path.write_text(candidate)


if __name__=='__main__':
    main()
