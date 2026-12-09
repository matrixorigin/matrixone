"""Three simulated PRs share one isolated CAS ledger and verified snapshot."""
import concurrent.futures
import importlib.util
import json
import os
from pathlib import Path
import sys
import time

sys.path.insert(0, os.path.join(os.getcwd(), 'ci-scheduler', 'scripts'))
from race_s3_cas import S3CAS
from race_shared_admission import SharedAdmission


def state_store():
    return S3CAS(os.environ['PROBE_S3_ENDPOINT'], os.environ['PROBE_S3_BUCKET'],
                 'ci-isolated-race-admission/multi-' + os.environ['GITHUB_RUN_ID'],
                 os.environ['PROBE_S3_REGION'], os.environ['PROBE_S3_ACCESS'], os.environ['PROBE_S3_SECRET'])


class ScratchCAS:
    def __init__(self):
        self.data = None
        self.version = 0
    def read(self):
        return self.data, str(self.version) if self.data is not None else None
    def write(self, data, etag):
        self.version += 1
        self.data = data


def snapshot():
    spec = importlib.util.spec_from_file_location('preflight', 'probe/race_preflight.py')
    preflight = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(preflight)
    captured_at = time.time()
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as executor:
        sites = list(executor.map(preflight.read_site, preflight.SITES))
    nodes = []
    for site in sites:
        if site['state'] != 'ok':
            raise RuntimeError('site_unavailable_' + site['site'])
        for row in site['rows']:
            if row.get('state') != 'read' or row.get('arch') != 'amd64':
                raise RuntimeError('node_unavailable_' + site['site'])
            slots = row.get('coverage_spare_before')
            if not isinstance(slots, int):
                raise RuntimeError('coverage_slots_unavailable_' + site['site'])
            is_n0 = row['node'] == 'mo-standard-0'
            nodes.append(dict(site=site['site'], node=row['node'], verified=True,
                              cpu_m=row['free_cpu_m_after_pending'], memory_gib=row['free_mem_gib_after_pending'],
                              pods=row['free_pods_after_pending'], race_pool_free=2 if is_n0 and site.get('race_valid') else 0,
                              coverage_pool_free=slots, coverage_disk_slots=slots,
                              race_disk_free_gib=site['nodefs_gib'] if is_n0 else 0,
                              coverage_cpu_m=row['coverage_cpu_m'], coverage_memory_gib=row['coverage_memory_gib']))
    return {'complete': True, 'captured_at': captured_at, 'nodes': nodes}


def output(**values):
    with Path(os.environ['GITHUB_OUTPUT']).open('a') as target:
        for key, value in values.items():
            print(key + '=' + value, file=target)


def main():
    mode = os.environ['PROBE_MODE']
    if mode in ('preflight', 'preflight_reserve'):
        data = snapshot()
        scratch = SharedAdmission(ScratchCAS())
        for index in range(3):
            result = scratch.acquire_bundle('preflight-' + str(index), data, now=time.time(), coverage_reserve=2)
            if result['action'] != 'dispatch':
                print('MULTI_PR_PREFLIGHT result=skip reason=' + result['reason'], flush=True)
                output(admitted='false', snapshot='{}', plan='[]', captured_at=str(int(data['captured_at'])))
                return
        print('MULTI_PR_PREFLIGHT result=pass reserve_coverage=2', flush=True)
        if mode == 'preflight_reserve':
            def reserve(index):
                result = SharedAdmission(state_store()).acquire_bundle(
                    'run-' + os.environ['GITHUB_RUN_ID'] + '-pr-' + str(index), data,
                    now=time.time(), coverage_reserve=2)
                if result['action'] == 'dispatch':
                    for item in result['plan']:
                        item['label'] = item.pop('pool')
                        item['kind'] = 'pr-' + str(index) + '-' + item['kind']
                print('MULTI_PR_RESERVE pr=' + str(index) + ' action=' + result['action'], flush=True)
                return result
            with concurrent.futures.ThreadPoolExecutor(max_workers=3) as executor:
                results = list(executor.map(reserve, range(3)))
            if any(result['action'] != 'dispatch' for result in results):
                print('MULTI_PR_ASSEMBLE result=skip', flush=True)
                output(admitted='false', snapshot='{}', plan='[]', captured_at=str(int(data['captured_at'])))
                return
            plan = [item for result in results for item in result['plan']]
            if len(plan) != 9 or len({item['claim'] for item in plan}) != 9:
                raise RuntimeError('duplicate_or_missing_claim')
            print('MULTI_PR_ASSEMBLE result=pass claims=9', flush=True)
            output(admitted='true', snapshot='{}', plan=json.dumps(plan, separators=(',', ':')),
                   captured_at=str(int(data['captured_at'])))
            return
        output(admitted='true', snapshot=json.dumps(data, separators=(',', ':')),
               captured_at=str(int(data['captured_at'])))
    elif mode == 'reserve':
        data = json.loads(os.environ['CAPACITY_SNAPSHOT'])
        index = os.environ['PR_INDEX']
        result = SharedAdmission(state_store()).acquire_bundle('run-' + os.environ['GITHUB_RUN_ID'] + '-pr-' + index,
                                                               data, now=time.time(), coverage_reserve=2)
        print('MULTI_PR_RESERVE pr=' + index + ' action=' + result['action'], flush=True)
        if result['action'] == 'dispatch':
            for entry in result['plan']:
                entry['label'] = entry.pop('pool')
                entry['kind'] = 'pr-' + index + '-' + entry['kind']
        Path(os.environ['RUNNER_TEMP'], 'shared-plan.json').write_text(json.dumps(result, separators=(',', ':')))
    elif mode == 'assemble':
        plan = []
        for index in range(3):
            result = json.loads(Path(os.environ['RUNNER_TEMP'], 'shared-plans', 'shared-plan-' + str(index), 'shared-plan.json').read_text())
            if result['action'] != 'dispatch' or len(result['plan']) != 3:
                print('MULTI_PR_ASSEMBLE result=skip', flush=True)
                output(admitted='false', plan='[]')
                return
            plan.extend(result['plan'])
        if len({item['claim'] for item in plan}) != 9:
            raise RuntimeError('duplicate_claim')
        print('MULTI_PR_ASSEMBLE result=pass claims=9', flush=True)
        output(admitted='true', plan=json.dumps(plan, separators=(',', ':')))
    elif mode == 'cleanup':
        status, _, _ = state_store()._request('DELETE')
        print('MULTI_PR_CLEANUP result=' + ('success' if status in (200, 204) else 'failed'), flush=True)
        if status not in (200, 204):
            raise RuntimeError('cleanup_failed')
    else:
        raise RuntimeError('invalid_mode')


try:
    main()
except Exception as error:
    print('MULTI_PR_FAILED reason=' + (str(error) if isinstance(error, RuntimeError) else type(error).__name__), flush=True)
    raise SystemExit(1) from None
