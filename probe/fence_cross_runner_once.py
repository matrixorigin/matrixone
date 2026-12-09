"""Isolated S3 fencing race; synthetic jobs, no CS runner dispatch."""
import json
import os
from pathlib import Path
import sys
import time

sys.path.insert(0, os.path.join(os.getcwd(), 'ci-scheduler', 'scripts'))
from race_failover import prepare_handoff
from race_fencing import Fence
from race_s3_cas import S3CAS
from race_shared_admission import SharedAdmission


def store():
    return S3CAS(os.environ['PROBE_S3_ENDPOINT'], os.environ['PROBE_S3_BUCKET'],
                 'ci-isolated-race-admission/fence-' + os.environ['GITHUB_RUN_ID'],
                 os.environ['PROBE_S3_REGION'], os.environ['PROBE_S3_ACCESS'], os.environ['PROBE_S3_SECRET'])


def capacity(now):
    nodes = []
    for site in ('jed', 'mty', 'mnl2', 'ruh'):
        available = site in ('jed', 'ruh')
        nodes.append(dict(site=site, node='mo-standard-0', verified=True,
                          cpu_m=14000 if available else 0, memory_gib=28 if available else 0,
                          pods=2 if available else 0, race_pool_free=int(available),
                          coverage_pool_free=2 if available else 0, coverage_disk_slots=2 if available else 0,
                          race_disk_free_gib=80 if available else 0, coverage_cpu_m=7000, coverage_memory_gib=12))
    return {'complete': True, 'captured_at': now, 'nodes': nodes}


def output(**values):
    with Path(os.environ['GITHUB_OUTPUT']).open('a') as stream:
        for key, value in values.items():
            print(key + '=' + str(value), file=stream)


def main():
    backend = store()
    admission = SharedAdmission(backend)
    fence = Fence(backend)
    mode = os.environ['PROBE_MODE']
    if mode == 'setup':
        now = time.time()
        claim = admission.acquire('setup-reserve', 'race', capacity(now), now=now, coverage_reserve=0)
        if claim['action'] != 'dispatch' or not admission.attach_worker('setup-attach', claim['claim'], 'synthetic-old'):
            raise RuntimeError('setup_claim_failed')
        if fence.create('setup-ticket', 'synthetic-pr-race', claim['claim'], 'race')['action'] != 'created':
            raise RuntimeError('setup_ticket_failed')
        print('FENCE_TEST setup=success synthetic=true', flush=True)
        output(claim=claim['claim'], site=claim['pool'].split('-')[1], start_at=str(int(time.time()) + 40))
    elif mode in ('start', 'handoff'):
        target = int(os.environ['START_AT'])
        if target - time.time() > 60:
            raise RuntimeError('invalid_start_time')
        while time.time() < target:
            time.sleep(min(1, target - time.time()))
        old = os.environ['OLD_CLAIM']
        if mode == 'start':
            result = fence.start('test-start', 'synthetic-pr-race', 1, old, 'synthetic-old')
        else:
            now = time.time()
            result = prepare_handoff(backend, operation_id='test-timeout', ticket='synthetic-pr-race', kind='race',
                                     generation=1, old_claim=old, old_site=os.environ['OLD_SITE'],
                                     old_worker='synthetic-old', snapshot=capacity(now), now=now, coverage_reserve=0,
                                     observation={'worker': 'synthetic-old', 'status': 'queued',
                                                  'runner_id': None, 'runner_name': '', 'observed_at': now})
        print('FENCE_TEST actor=' + mode + ' action=' + result['action'], flush=True)
    elif mode == 'verify':
        raw, _ = backend.read()
        if raw is None:
            raise RuntimeError('missing_state')
        state = json.loads(raw)
        ops = state['operations']
        start = ops['test-start']['result']['action']
        handoff = ops['test-timeout-fence']['result']['action']
        if (start, handoff) not in (('start', 'hold'), ('stale', 'handoff')):
            raise RuntimeError('both_execution_paths_allowed')
        claims = len(state['claims'])
        if claims != (1 if handoff == 'hold' else 2):
            raise RuntimeError('unexpected_capacity_release')
        print('FENCE_TEST result=pass start=' + start + ' handoff=' + handoff +
              ' claims=' + str(claims) + ' synthetic=true', flush=True)
    elif mode == 'cleanup':
        status, _, _ = backend._request('DELETE')
        print('FENCE_TEST cleanup=' + ('success' if status in (200, 204) else 'failed'), flush=True)
        if status not in (200, 204):
            raise RuntimeError('cleanup_failed')
    else:
        raise RuntimeError('invalid_mode')


try:
    main()
except Exception as error:
    print('FENCE_TEST failure=' + (str(error) if isinstance(error, RuntimeError) else type(error).__name__), flush=True)
    raise SystemExit(1) from None
