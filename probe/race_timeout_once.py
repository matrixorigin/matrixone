"""Isolated workflow-dispatch/cancel probe; never uses a real runner label."""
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

BASE = 'https://api.github.com/repos/matrixorigin/matrixone'
TOKEN = os.environ.pop('ACTIONS_TOKEN')
HEAD = os.environ['GITHUB_SHA']
BRANCH = 'weilu-runner-test'
nonce = uuid.uuid4().hex
store = S3CAS(os.environ['PROBE_S3_ENDPOINT'], os.environ['PROBE_S3_BUCKET'],
              'ci-isolated-race-admission/timeout-' + os.environ['GITHUB_RUN_ID'],
              os.environ['PROBE_S3_REGION'], os.environ['PROBE_S3_ACCESS'], os.environ['PROBE_S3_SECRET'])
admission = SharedAdmission(store)
child = None
unknown = False


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


opener = urllib.request.build_opener(NoRedirect())


def api(path, payload=None):
    headers = {'Authorization': 'Bearer ' + TOKEN, 'Accept': 'application/vnd.github+json'}
    data = None if payload is None else json.dumps(payload).encode()
    if data is not None:
        headers['Content-Type'] = 'application/json'
    request = urllib.request.Request(BASE + path, data=data, headers=headers, method='GET' if data is None else 'POST')
    try:
        with opener.open(request, timeout=15) as response:
            raw = response.read(2 * 1024 * 1024)
            return json.loads(raw) if raw else {}
    except urllib.error.HTTPError as error:
        raise RuntimeError('github_status_' + str(error.code)) from None


def verified_run(run_id):
    run = api('/actions/runs/' + str(run_id))
    if (run.get('head_sha') != HEAD or run.get('head_branch') != BRANCH
            or run.get('display_title') != 'ISOLATED-ADMISSION-' + nonce):
        raise RuntimeError('unverified_test_worker')
    return run


def main():
    global child, unknown
    now = time.time()
    nodes = []
    for site in ('jed', 'mty', 'mnl2', 'ruh'):
        enabled = site == 'jed'
        nodes.append(dict(site=site, node='mo-standard-0', verified=True,
                          cpu_m=7000 if enabled else 0, memory_gib=14 if enabled else 0,
                          pods=1 if enabled else 0, race_pool_free=int(enabled), coverage_pool_free=int(enabled),
                          coverage_disk_slots=int(enabled), race_disk_free_gib=80 if enabled else 0,
                          coverage_cpu_m=7000, coverage_memory_gib=12))
    # Synthetic capacity only: this fixture has a unique nonexistent label.
    claim = admission.acquire('reserve', 'race', {'complete': True, 'captured_at': now, 'nodes': nodes},
                              now=now, coverage_reserve=0)
    if claim['action'] != 'dispatch':
        raise RuntimeError('synthetic_claim_failed')
    if api('/git/ref/heads/' + BRANCH)['object']['sha'] != HEAD:
        raise RuntimeError('test_branch_changed')
    ticket = json.dumps({'id': nonce, 'kind': 'timeout-fixture', 'isolated': True,
                         'label': 'isolated-never-' + uuid.uuid4().hex}, separators=(',', ':'))
    unknown = True
    api('/actions/workflows/coverage-standby-worker.yaml/dispatches',
        {'ref': BRANCH, 'inputs': {'ticket': ticket, 'pool': 'cs'}})
    deadline = time.monotonic() + 75
    while child is None and time.monotonic() < deadline:
        query = urllib.parse.urlencode({'branch': BRANCH, 'event': 'workflow_dispatch', 'per_page': 100})
        runs = api('/actions/workflows/coverage-standby-worker.yaml/runs?' + query)['workflow_runs']
        found = [r for r in runs if r['head_sha'] == HEAD and r['display_title'] == 'ISOLATED-ADMISSION-' + nonce]
        if len(found) > 1:
            raise RuntimeError('ambiguous_test_worker')
        if found:
            child = found[0]['id']
        else:
            time.sleep(3)
    if child is None:
        print('TIMEOUT_FIXTURE unresolved_nonce=' + nonce, flush=True)
        raise RuntimeError('dispatch_unresolved')
    unknown = False
    if not admission.attach_worker('attach', claim['claim'], str(child)):
        raise RuntimeError('attach_failed')
    deadline = time.monotonic() + 75
    job = None
    while time.monotonic() < deadline:
        jobs = api('/actions/runs/' + str(child) + '/jobs?per_page=100')['jobs']
        job = next((j for j in jobs if j['name'] == 'timeout_fixture'), None)
        if job and job['status'] == 'queued':
            break
        time.sleep(3)
    if not job or job['status'] != 'queued' or job.get('runner_id') or job.get('runner_name'):
        raise RuntimeError('fixture_not_unassigned')
    print('TIMEOUT_FIXTURE child=' + str(child) + ' state=queued_unassigned', flush=True)
    verified_run(child)
    api('/actions/runs/' + str(child) + '/cancel', {})
    deadline = time.monotonic() + 90
    state = verified_run(child)
    while state['status'] != 'completed' and time.monotonic() < deadline:
        time.sleep(3)
        state = verified_run(child)
    if state['status'] != 'completed' or state.get('conclusion') != 'cancelled':
        raise RuntimeError('cancellation_not_confirmed')
    if not admission.release('release', claim['claim'], proof='verified_terminal', worker=str(child)):
        raise RuntimeError('claim_not_released')
    print('TIMEOUT_FIXTURE real_cancel=confirmed claim_release=confirmed', flush=True)


try:
    main()
except Exception as error:
    print('TIMEOUT_FIXTURE failure=' + (str(error) if isinstance(error, RuntimeError) else type(error).__name__), flush=True)
    raise SystemExit(1) from None
finally:
    clean = not unknown
    if child is not None:
        try:
            run = verified_run(child)
            if run['status'] != 'completed':
                api('/actions/runs/' + str(child) + '/cancel', {})
                deadline = time.monotonic() + 60
                while run['status'] != 'completed' and time.monotonic() < deadline:
                    time.sleep(3)
                    run = verified_run(child)
            clean = clean and run['status'] == 'completed'
        except Exception:
            clean = False
    if clean:
        status, _, _ = store._request('DELETE')
        print('TIMEOUT_FIXTURE state_cleanup=' + ('success' if status in (200, 204) else 'failed'), flush=True)
        if status not in (200, 204):
            raise SystemExit('isolated state cleanup failed')
    else:
        print('TIMEOUT_FIXTURE state_cleanup=retained_unresolved', flush=True)
