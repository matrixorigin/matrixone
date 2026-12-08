"""Synthetic shared-admission smoke test; never dispatches a UT runner."""
import json
import os
import sys
import time

sys.path.insert(0, os.path.join(os.getcwd(), 'ci-scheduler', 'scripts'))
from race_s3_cas import S3CAS
from race_shared_admission import SharedAdmission


def run():
    store = S3CAS(os.environ['PROBE_S3_ENDPOINT'], os.environ['PROBE_S3_BUCKET'],
                  os.environ['PROBE_KEY'], os.environ['PROBE_S3_REGION'],
                  os.environ['PROBE_S3_ACCESS'], os.environ['PROBE_S3_SECRET'])
    if os.environ['PROBE_MODE'] == 'contend':
        now = time.time()
        nodes = []
        for site in ('jed', 'mty', 'mnl2', 'ruh'):
            enabled = site == 'jed'
            nodes.append(dict(site=site, node='mo-standard-0', verified=True,
                              cpu_m=7000 if enabled else 0, memory_gib=14 if enabled else 0,
                              pods=1 if enabled else 0, race_pool_free=1 if enabled else 0,
                              coverage_pool_free=1 if enabled else 0, coverage_disk_slots=1 if enabled else 0,
                              race_disk_free_gib=80 if enabled else 0,
                              coverage_cpu_m=7000, coverage_memory_gib=12))
        snapshot = dict(complete=True, captured_at=now, nodes=nodes)
        result = SharedAdmission(store).acquire('worker-' + os.environ['PROBE_INDEX'],
                                                'race', snapshot, now=now, coverage_reserve=0)
        print('SHARED_ADMISSION action=' + result['action'], flush=True)
        if result['action'] not in ('dispatch', 'wait'):
            raise RuntimeError('unexpected action')
    elif os.environ['PROBE_MODE'] == 'verify-cleanup':
        try:
            data, _ = store.read()
            if data is None:
                raise RuntimeError('missing shared state')
            state = json.loads(data)
            actions = sorted(item.get('action') for item in state['operations'].values())
            if actions != ['dispatch', 'wait'] or len(state['claims']) != 1:
                raise RuntimeError('unexpected reservation outcome')
            print('SHARED_ADMISSION cross_runner=pass duplicate_prevented=pass', flush=True)
        finally:
            status, _, _ = store._request('DELETE')
            print('SHARED_ADMISSION cleanup=' + ('success' if status in (200, 204) else 'failed'), flush=True)
            if status not in (200, 204):
                raise RuntimeError('cleanup failed')
    else:
        raise RuntimeError('unknown probe mode')


try:
    run()
except Exception as error:
    print('SHARED_ADMISSION result=failed reason=' + type(error).__name__, flush=True)
    raise SystemExit(1)
