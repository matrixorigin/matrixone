"""Isolated real Actions dispatch, shared reservation and terminal reconciliation.

Only startup probes are dispatched. All credentials stay on this trusted
controller. Lost dispatch responses retain claims and stop; never retry POST.
"""
import concurrent.futures
import importlib.util
import json
import os
from pathlib import Path
import sys
import time
import urllib.parse
import urllib.request
import uuid

sys.path.insert(0, os.path.join(os.getcwd(), 'ci-scheduler', 'scripts'))
from race_s3_cas import S3CAS
from race_shared_admission import SharedAdmission
from race_fencing import Fence
from race_failover import prepare_handoff
from race_reaper import release_terminal

spec = importlib.util.spec_from_file_location('preflight', 'probe/race_preflight.py')
preflight = importlib.util.module_from_spec(spec)
spec.loader.exec_module(preflight)
API = 'https://api.github.com/repos/matrixorigin/matrixone'
BRANCH = 'weilu-runner-test'
REV = os.environ['GITHUB_SHA']
PARENT = int(os.environ['GITHUB_RUN_ID'])
BATCH = int(os.environ['PR_COUNT'])
CASE = os.environ.get('FAULT_CASE', '')
CONTROLLER = os.environ.get('CONTROLLER_ID', '')
SESSION = os.environ.get('SHARED_SESSION', '')
if CONTROLLER and (CONTROLLER not in ('a', 'b', 'c') or not SESSION.isdecimal() or int(SESSION) != PARENT):
    raise ValueError('invalid isolated controller identity')
if CASE and CASE not in ('timeout-coverage', 'timeout-race', 'queued-coverage', 'queued-race'):
    raise ValueError('unknown isolated fault case')
SUFFIX = CASE or (f'controller-{CONTROLLER}' if CONTROLLER else str(BATCH))
assert BATCH in (1, 3) and os.environ['GITHUB_REF'] == 'refs/heads/' + BRANCH
assert os.environ['GITHUB_RUN_ATTEMPT'] == '1'
STATE = Path(os.environ['RUNNER_TEMP']) / ('shared-startup-' + SUFFIX + '.json')
store = S3CAS(os.environ['PROBE_S3_ENDPOINT'], os.environ['PROBE_S3_BUCKET'],
    f'ci-isolated-race-admission/entry-{PARENT}-{SESSION or SUFFIX}', os.environ['PROBE_S3_REGION'],
    os.environ['PROBE_S3_ACCESS'], os.environ['PROBE_S3_SECRET'])
admission, fence = SharedAdmission(store), Fence(store)
configs = {s: os.environ.get('CONFIG_' + s.upper(), '') for s in preflight.SITES}
state = {'children': [], 'plans': [], 'unknown': False}

def save():
    STATE.write_text(json.dumps(state))

def api(path, data=None):
    request = urllib.request.Request(API + path, data=None if data is None else json.dumps(data).encode(),
        headers={'Authorization': 'Bearer ' + os.environ['ACTIONS_TOKEN'],
                 'Accept': 'application/vnd.github+json', 'Content-Type': 'application/json'})
    with urllib.request.urlopen(request, timeout=20) as response:
        raw = response.read(2 * 1024 * 1024)
        return json.loads(raw) if raw else {}

def snapshot():
    for site, value in configs.items():
        os.environ['CONFIG_' + site.upper()] = value
    now = time.time()
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        sites = list(pool.map(preflight.read_site, preflight.SITES))
    nodes = []
    for site in sites:
        if site['state'] != 'ok':
            raise RuntimeError('capacity unavailable: ' + site['site'])
        for row in site['rows']:
            if row.get('state') != 'read' or row.get('arch') != 'amd64':
                continue
            slots = row.get('coverage_spare_before')
            if not isinstance(slots, int):
                continue
            n0 = row['node'] == 'mo-standard-0'
            nodes.append(dict(site=site['site'], node=row['node'], verified=True,
                cpu_m=row['free_cpu_m_after_pending'], memory_gib=row['free_mem_gib_after_pending'],
                pods=row['free_pods_after_pending'], race_pool_free=site.get('race_pool_free', 0) if n0 else 0,
                coverage_pool_free=slots, coverage_disk_slots=slots,
                race_disk_free_gib=site['nodefs_gib'] if n0 else 0,
                coverage_cpu_m=row['coverage_cpu_m'], coverage_memory_gib=row['coverage_memory_gib']))
    print('PREFLIGHT nodes=' + str(len(nodes)) + ' reserve_coverage=2', flush=True)
    return dict(complete=True, captured_at=now, nodes=nodes)

def dispatch(plan):
    assert api('/git/ref/heads/' + BRANCH)['object']['sha'] == REV
    nonce = uuid.uuid4().hex
    fixture = plan.get('fixture_label')
    if fixture:
        assert CASE.startswith('timeout-') and fixture.startswith('isolated-never-')
    ticket = dict(id=nonce, isolated=True, shared=True, kind='timeout-fixture' if fixture else plan['kind'],
                  label=fixture or plan['pool'],
                  parent=PARENT, revision=REV, batch=SUFFIX, claim=plan['claim'], generation=plan['generation'],
                  group=plan.get('group', 0))
    state['unknown'] = True
    save()  # Keep every claim if POST outcome is ambiguous.
    api('/actions/workflows/coverage-standby-worker.yaml/dispatches',
        {'ref': BRANCH, 'inputs': {'ticket': json.dumps(ticket), 'pool': 'cs'}})
    until = time.monotonic() + 75
    while time.monotonic() < until:
        runs = api('/actions/workflows/coverage-standby-worker.yaml/runs?' + urllib.parse.urlencode(
            {'branch': BRANCH, 'event': 'workflow_dispatch', 'per_page': 100}))['workflow_runs']
        matches = [r for r in runs if r['display_title'] == 'ISOLATED-ADMISSION-' + nonce
                   and r['head_sha'] == REV and r['run_attempt'] == 1]
        if len(matches) > 1:
            raise RuntimeError('ambiguous dispatch')
        if matches:
            run = matches[0]
            assert run['repository']['full_name'] == 'matrixorigin/matrixone'
            assert run['path'] == '.github/workflows/coverage-standby-worker.yaml'
            record = dict(plan, id=run['id'], nonce=nonce, expected={k: run[k] for k in
                ('id', 'repository', 'path', 'event', 'head_branch', 'head_sha', 'run_attempt', 'display_title')},
                dispatched_at=time.time(), selected=False)
            state['children'].append(record)
            state['unknown'] = False
            save()
            assert admission.attach_worker('attach-' + nonce, plan['claim'], str(run['id']))
            print(f"DISPATCH kind={plan['kind']} run={run['id']} pool={plan['pool']}", flush=True)
            return record
        time.sleep(3)
    raise RuntimeError('dispatch identity unresolved; claims retained')

def observation(child):
    run = api('/actions/runs/' + str(child['id']))
    for field, value in child['expected'].items():
        if field == 'repository':
            assert run[field]['full_name'] == value['full_name']
        else:
            assert run[field] == value
    jobs = api('/actions/runs/' + str(child['id']) + '/jobs?per_page=100')['jobs']
    leaf_name = 'timeout_fixture' if child.get('fixture_label') else 'gated-startup'
    leaves = [j for j in jobs if j['name'].endswith(leaf_name) and j['status'] != 'completed']
    if len(leaves) != 1:
        return run, None
    job = leaves[0]
    return run, dict(worker=str(child['id']), status=job['status'], runner_id=job.get('runner_id'),
                     runner_name=job.get('runner_name'), observed_at=time.time())

def select():
    snap = snapshot()
    def book(pr):
        return admission.acquire_bundle(SUFFIX + '-pr-' + str(pr), snap, now=time.time(), coverage_reserve=2)
    with concurrent.futures.ThreadPoolExecutor(max_workers=BATCH) as pool:
        booked = list(pool.map(book, range(BATCH)))
    for pr, result in enumerate(booked):
        if result['action'] == 'dispatch':
            for index, plan in enumerate(result['plan']):
                plan.update(ticket=f'{SUFFIX}-pr-{pr}-{index}', generation=1, group=index if index < 2 else 0)
                state['plans'].append(plan)
    save()
    if any(r['action'] != 'dispatch' for r in booked):
        # An all-or-nothing bundle is not persisted when it returns wait. A
        # controller that never dispatched a worker has nothing to reap.
        print('ADMISSION_WAIT controller=' + (CONTROLLER or 'single') + ' results=' +
              json.dumps([{'action': r['action'], 'reason': r.get('reason', '')} for r in booked]), flush=True)
        print('CAPACITY_N0 ' + json.dumps([{k: node[k] for k in
              ('site', 'cpu_m', 'memory_gib', 'pods', 'race_pool_free', 'coverage_pool_free',
               'coverage_disk_slots', 'race_disk_free_gib')}
               for node in snap['nodes'] if node['node'] == 'mo-standard-0']), flush=True)
        raise RuntimeError('not enough verified capacity for complete batch; no dispatch')
    for plan in state['plans']:
        assert fence.create('create-' + plan['ticket'], plan['ticket'], plan['claim'], plan['kind'])['action'] == 'created'
        dispatch(plan)
    until = time.monotonic() + 300
    chosen = {}
    while time.monotonic() < until and len(chosen) < 3 * BATCH:
        for child in list(state['children']):
            if child['ticket'] in chosen or child.get('superseded'):
                continue
            run, seen = observation(child)
            if run['status'] == 'completed':
                raise RuntimeError('worker ended before grant')
            if seen and (seen['runner_id'] or seen['runner_name']):
                assert seen['runner_name'].startswith(child['pool'] + '-')
                assert fence.start('start-' + child['nonce'], child['ticket'], child['generation'],
                                   child['claim'], str(child['id']))['action'] == 'start'
                chosen[child['ticket']] = child
                child['selected'] = True
                save()
            elif seen and time.time() - child['dispatched_at'] >= 180 and child['generation'] == 1:
                fresh = snapshot()
                _, seen = observation(child)
                result = prepare_handoff(store, operation_id='handoff-' + child['nonce'],
                    ticket=child['ticket'], kind=child['kind'], generation=1, old_claim=child['claim'],
                    old_site=child['pool'].split('-')[1], old_worker=str(child['id']),
                    observation=seen, snapshot=fresh, now=time.time(), coverage_reserve=2)
                if result['action'] == 'dispatch':
                    plan = dict(kind=child['kind'], pool=result['pool'], claim=result['claim'],
                                generation=result['generation'], ticket=child['ticket'], group=child.get('group', 0))
                    child['superseded'] = True
                    state['plans'].append(plan)
                    save()
                    dispatch(plan)
                    print('HANDOFF no_cancel=true old=' + str(child['id']), flush=True)
        if len(chosen) < 3 * BATCH:
            time.sleep(5)
    if len(chosen) != 3 * BATCH:
        raise TimeoutError('bounded queue wait exceeded; no blanket cancellation')
    Path('grants.json').write_text(json.dumps(dict(parent=PARENT, revision=REV,
        workers=[{k: c[k] for k in ('id', 'nonce', 'claim', 'generation')} for c in chosen.values()])))
    print(f'ADMISSION prs={BATCH} assigned={len(chosen)}', flush=True)

def reap():
    global state
    if not STATE.exists():
        return
    state = json.loads(STATE.read_text())
    if not state['plans'] and not state['children'] and not state['unknown']:
        print('REAP no_dispatch=true own_outstanding_claims=0', flush=True)
        return
    until = time.monotonic() + 540
    while time.monotonic() < until:
        pending = []
        for child in state['children']:
            if child.get('released'):
                continue
            run = api('/actions/runs/' + str(child['id']))
            result = release_terminal(store, operation_id='reap-' + child['nonce'], claim=child['claim'],
                                      expected=child['expected'], observed=run)
            if result['action'] == 'released':
                child.update(released=True, conclusion=run['conclusion'])
                save()
            else:
                pending.append(child)
        if not pending:
            break
        time.sleep(10)
    if pending or state['unknown']:
        raise RuntimeError('unresolved workers; shared claims retained for reconciliation')
    dispatched = {c['claim'] for c in state['children']}
    for plan in state['plans']:
        if plan['claim'] not in dispatched:
            admission.release('unused-' + plan['claim'], plan['claim'], proof='definitely_not_dispatched')
    data, _ = store.read()
    own = {p['claim'] for p in state['plans']}
    assert data is None or not any(row[0] in own for row in json.loads(data)['claims'])
    print('REAP own_outstanding_claims=0', flush=True)
    selected = [c for c in state['children'] if c['selected']]
    assert len(selected) == BATCH * 3 and all(c['conclusion'] == 'success' for c in selected)
    print(f'RESULT prs={BATCH} workers={len(selected)} startup_success=true no_ut=true', flush=True)
    # Keep the credential-free ledger as bounded diagnostic evidence; no live claims.

if __name__ == '__main__':
    if sys.argv[1] == 'select':
        select()
    else:
        reap()
