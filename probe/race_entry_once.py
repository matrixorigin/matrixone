"""Isolated S3 reservation and guarded real-coverage-headroom check."""
import concurrent.futures
import importlib.util
import os
import sys
import time

sys.path.insert(0, os.path.join(os.getcwd(), 'ci-scheduler', 'scripts'))
from race_s3_cas import S3CAS


def run():
    store = S3CAS(os.environ['PROBE_S3_ENDPOINT'], os.environ['PROBE_S3_BUCKET'],
                  'ci-isolated-race-admission/race-entry-' + os.environ['GITHUB_RUN_ID'],
                  os.environ['PROBE_S3_REGION'], os.environ['PROBE_S3_ACCESS'], os.environ['PROBE_S3_SECRET'])
    if os.environ['PROBE_MODE'] == 'cleanup':
        status, _, _ = store._request('DELETE')
        print('RACE_ENTRY reservation_cleanup=' + ('success' if status in (200, 204) else 'failed'), flush=True)
        if status not in (200, 204):
            raise RuntimeError('cleanup_failed')
        return
    from race_shared_admission import SharedAdmission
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
        row = next((r for r in site['rows'] if r.get('node') == 'mo-standard-0' and r.get('state') == 'read'), None)
        if not row or row.get('arch') != 'amd64' or not isinstance(row.get('coverage_spare_before'), int):
            raise RuntimeError('node_unavailable_' + site['site'])
        slots = row['coverage_spare_before']
        nodes.append(dict(site=site['site'], node='mo-standard-0', verified=True,
                          cpu_m=row['free_cpu_m_after_pending'], memory_gib=row['free_mem_gib_after_pending'],
                          pods=row['free_pods_after_pending'], race_pool_free=int(site.get('race_valid') is True),
                          coverage_pool_free=slots, coverage_disk_slots=slots, race_disk_free_gib=site['nodefs_gib'],
                          coverage_cpu_m=row['coverage_cpu_m'], coverage_memory_gib=row['coverage_memory_gib']))
    result = SharedAdmission(store).acquire('race-entry', 'race',
                 {'complete': True, 'captured_at': captured_at, 'nodes': nodes}, now=time.time(), coverage_reserve=2)
    admitted = result['action'] == 'dispatch'
    print('RACE_ENTRY admitted=' + str(admitted).lower() + ' reserve_coverage=2', flush=True)
    with open(os.environ['GITHUB_OUTPUT'], 'a') as output:
        print('admitted=' + str(admitted).lower(), file=output)
        print('label=' + (result['pool'] if admitted else ''), file=output)


try:
    run()
except Exception as error:
    print('RACE_ENTRY failure=' + (str(error) if isinstance(error, RuntimeError) else type(error).__name__), flush=True)
    raise SystemExit(1) from None
