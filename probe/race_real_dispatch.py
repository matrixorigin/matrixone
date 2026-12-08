"""Guarded isolated real-dispatch smoke test. Never runs UT or changes clusters."""
import concurrent.futures
import importlib.util
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

sys.path.insert(0, os.path.join(os.getcwd(), 'ci-scheduler', 'scripts'))
from race_s3_cas import S3CAS
from race_shared_admission import SharedAdmission

spec = importlib.util.spec_from_file_location('preflight', 'probe/race_preflight.py')
preflight = importlib.util.module_from_spec(spec)
spec.loader.exec_module(preflight)
REPO = 'https://api.github.com/repos/matrixorigin/matrixone'
BRANCH = 'weilu-runner-test'
TOKEN = os.environ.pop('ACTIONS_TOKEN')
HEAD = os.environ['GITHUB_SHA']
parent = os.environ['GITHUB_RUN_ID']
key = 'ci-isolated-race-admission/real-dispatch-' + parent
store = S3CAS(os.environ['PROBE_S3_ENDPOINT'], os.environ['PROBE_S3_BUCKET'], key,
              os.environ['PROBE_S3_REGION'], os.environ['PROBE_S3_ACCESS'], os.environ['PROBE_S3_SECRET'])
admission = SharedAdmission(store)
children = []
unknown = False


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


opener = urllib.request.build_opener(NoRedirect())


def api(path, data=None):
    headers = {'Authorization': 'Bearer ' + TOKEN, 'Accept': 'application/vnd.github+json',
               'X-GitHub-Api-Version': '2022-11-28'}
    body = None if data is None else json.dumps(data).encode()
    if body is not None:
        headers['Content-Type'] = 'application/json'
    request = urllib.request.Request(REPO + path, data=body, headers=headers,
                                     method='GET' if data is None else 'POST')
    try:
        with opener.open(request, timeout=15) as response:
            raw = response.read(2 * 1024 * 1024)
            return json.loads(raw) if raw else {}
    except urllib.error.HTTPError as error:
        raise RuntimeError('github_api_status_' + str(error.code)) from None


def snapshot():
    started = time.time()
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as executor:
        sites = list(executor.map(preflight.read_site, preflight.SITES))
    nodes = []
    for site in sites:
        if site['state'] != 'ok':
            raise RuntimeError('site_capacity_unavailable_' + site['site'])
        row = next((r for r in site['rows'] if r.get('node') == 'mo-standard-0' and r.get('state') == 'read'), None)
        if not row or row.get('arch') != 'amd64':
            raise RuntimeError('node_capacity_unavailable_' + site['site'])
        slots = row.get('coverage_spare_before')
        if not isinstance(slots, int):
            raise RuntimeError('coverage_slots_unavailable_' + site['site'])
        nodes.append(dict(site=site['site'], node='mo-standard-0', verified=True,
                          cpu_m=row['free_cpu_m_after_pending'], memory_gib=row['free_mem_gib_after_pending'],
                          pods=row['free_pods_after_pending'], race_pool_free=int(site.get('race_valid') is True),
                          coverage_pool_free=slots, coverage_disk_slots=slots,
                          race_disk_free_gib=site['nodefs_gib'], coverage_cpu_m=row['coverage_cpu_m'],
                          coverage_memory_gib=row['coverage_memory_gib']))
    return {'complete': True, 'captured_at': started, 'nodes': nodes}


def lookup(nonce):
    result = api('/actions/workflows/coverage-standby-worker.yaml/runs?' +
                 urllib.parse.urlencode({'branch': BRANCH, 'event': 'workflow_dispatch', 'per_page': 100}))
    title = 'ISOLATED-ADMISSION-' + nonce
    matches = [r for r in result['workflow_runs'] if r['display_title'] == title and r['head_sha'] == HEAD
               and r['head_branch'] == BRANCH]
    if len(matches) > 1:
        raise RuntimeError('ambiguous_worker_identity')
    return matches[0]['id'] if matches else None


def dispatch(kind, label, claim):
    global unknown
    if api('/git/ref/heads/' + BRANCH)['object']['sha'] != HEAD:
        raise RuntimeError('test_branch_changed_before_dispatch')
    nonce = uuid.uuid4().hex
    ticket = json.dumps({'id': nonce, 'kind': kind, 'label': label, 'isolated': True}, separators=(',', ':'))
    unknown = True  # An interrupted POST may have been accepted; never retry blindly.
    api('/actions/workflows/coverage-standby-worker.yaml/dispatches',
        {'ref': BRANCH, 'inputs': {'ticket': ticket, 'pool': 'cs'}})
    deadline = time.monotonic() + 60
    child = None
    while time.monotonic() < deadline and child is None:
        child = lookup(nonce)
        if child is None:
            time.sleep(3)
    if child is None:
        print('DISPATCH_UNCERTAIN nonce=' + nonce, flush=True)
        raise RuntimeError('dispatch_identity_unresolved')
    children.append({'id': child, 'kind': kind, 'label': label, 'claim': claim, 'nonce': nonce})
    unknown = False
    if claim and not admission.attach_worker('attach-' + nonce, claim, str(child)):
        raise RuntimeError('claim_attach_failed')
    print('DISPATCH kind=' + kind + ' child=' + str(child) + ' pool=' + label, flush=True)
    return child


def run_state(child):
    run = api('/actions/runs/' + str(child))
    match = next((item for item in children if item['id'] == child), None)
    if (match is None or run.get('head_sha') != HEAD or run.get('head_branch') != BRANCH
            or run.get('display_title') != 'ISOLATED-ADMISSION-' + match['nonce']):
        raise RuntimeError('refuse_unverified_worker')
    return run


def main():
    snap = snapshot()
    claims = []
    for index, kind in enumerate(('coverage', 'coverage', 'race')):
        result = admission.acquire('reserve-' + str(index), kind, snap, now=time.time(), coverage_reserve=2)
        if result['action'] != 'dispatch':
            print('PREFLIGHT result=skip reason=' + result['reason'], flush=True)
            return
        claims.append((kind, result['pool'], result['claim']))
    print('PREFLIGHT result=pass reserve_coverage=2', flush=True)
    for kind, label, claim in claims:
        if time.time() - snap['captured_at'] > 60:
            raise RuntimeError('snapshot_stale_before_dispatch')
        dispatch(kind, label, claim)
    active = set()
    deadline = time.monotonic() + 240
    overlap = False
    while time.monotonic() < deadline:
        for child in children:
            jobs = api('/actions/runs/' + str(child['id']) + '/jobs?per_page=100')['jobs']
            job = next((j for j in jobs if j['name'] == 'startup'), None)
            if job and job.get('runner_name') and job['runner_name'].startswith(child['label'] + '-'):
                active.add(child['id'])
        if len(active) == 3:
            states = [run_state(child['id']) for child in children]
            overlap = all(s['status'] == 'in_progress' for s in states)
            break
        time.sleep(5)
    if not overlap:
        raise RuntimeError('simultaneous_assignment_not_observed')
    print('STARTUP all_three_assigned=yes overlap=yes', flush=True)
    for child in children:
        deadline = time.monotonic() + 240
        state = run_state(child['id'])
        while state['status'] != 'completed' and time.monotonic() < deadline:
            time.sleep(5)
            state = run_state(child['id'])
        if state['status'] != 'completed' or state.get('conclusion') != 'success':
            raise RuntimeError('worker_not_successful')
        if not admission.release('finish-' + str(child['id']), child['claim'], proof='verified_terminal', worker=str(child['id'])):
            raise RuntimeError('claim_release_failed')
        child['claim'] = None
    # The timeout fixture has a unique, never-provisioned runner label; this
    # exercises the real API without risking cancellation of a real UT job.
    fresh = snapshot()
    result = admission.acquire('reserve-timeout', 'race', fresh, now=time.time(), coverage_reserve=2)
    if result['action'] != 'dispatch':
        print('TIMEOUT_TEST result=skip reason=' + result['reason'], flush=True)
        raise RuntimeError('timeout_test_insufficient_capacity')
    fake_label = 'isolated-never-' + uuid.uuid4().hex
    child_id = dispatch('timeout-fixture', fake_label, result['claim'])
    deadline = time.monotonic() + 60
    observed = None
    while time.monotonic() < deadline:
        jobs = api('/actions/runs/' + str(child_id) + '/jobs?per_page=100')['jobs']
        observed = next((j for j in jobs if j['name'] == 'timeout_fixture'), None)
        if observed and observed['status'] == 'queued':
            break
        time.sleep(3)
    if not observed or observed['status'] != 'queued' or observed.get('runner_id') or observed.get('runner_name'):
        raise RuntimeError('timeout_fixture_not_unassigned')
    api('/actions/runs/' + str(child_id) + '/cancel', {})
    deadline = time.monotonic() + 90
    state = run_state(child_id)
    while state['status'] != 'completed' and time.monotonic() < deadline:
        time.sleep(3)
        state = run_state(child_id)
    if state['status'] != 'completed' or state.get('conclusion') != 'cancelled':
        raise RuntimeError('timeout_cancellation_unconfirmed')
    if not admission.release('finish-' + str(child_id), result['claim'], proof='verified_terminal', worker=str(child_id)):
        raise RuntimeError('timeout_claim_release_failed')
    children[-1]['claim'] = None
    print('TIMEOUT_TEST real_cancel=confirmed claim_release=confirmed', flush=True)


try:
    main()
except Exception as error:
    print('ISOLATED_DISPATCH result=failed reason=' + (str(error) if isinstance(error, RuntimeError) else type(error).__name__), flush=True)
    raise SystemExit(1) from None
finally:
    # These are exact, independently verified, disposable smoke-test children.
    # This cleanup policy must never be reused for real Coverage or Race runs.
    clean = not unknown
    for child in children:
        try:
            state = run_state(child['id'])
            if state['status'] != 'completed':
                api('/actions/runs/' + str(child['id']) + '/cancel', {})
                deadline = time.monotonic() + 60
                while state['status'] != 'completed' and time.monotonic() < deadline:
                    time.sleep(3)
                    state = run_state(child['id'])
            if state['status'] != 'completed':
                clean = False
        except Exception:
            clean = False
    if clean:
        status, _, _ = store._request('DELETE')
        print('ISOLATED_DISPATCH state_cleanup=' + ('success' if status in (200, 204) else 'failed'), flush=True)
        if status not in (200, 204):
            raise SystemExit('isolated state cleanup failed')
    else:
        print('ISOLATED_DISPATCH state_cleanup=retained_unresolved', flush=True)
