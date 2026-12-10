"""Bounded GET-only preflight for a one-time 14 Coverage + 7 Race startup probe."""
import importlib.util
import itertools
import json
import os
import tempfile
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

spec = importlib.util.spec_from_file_location('model', 'probe/sca_headroom.py')
model = importlib.util.module_from_spec(spec)
spec.loader.exec_module(model)
cap = model.cap
model.SCA_CPU, model.SCA_MEMORY, model.SCA_WORK = 7000, 14 * cap.GIB, 0
SITES = ('jed', 'mty', 'mnl2', 'ruh')


def race_pool_headroom(pool, sets, pods, node, disk):
    """Count verified cold-start slots, not a fixed one-per-site allowance."""
    data, status, meta = pool['spec'], pool.get('status', {}), pool['metadata']
    template = data['template']['spec']
    runner = next(c for c in template['containers'] if c['name'] == 'runner')
    limits = runner['resources']['limits']
    maximum = data.get('maxRunners')
    current = status.get('currentRunners', 0)
    pending = status.get('pendingEphemeralRunners', 0)
    active = cap.runner_set(pool, sets)
    if active is None:
        return 0
    replicas = active['spec'].get('replicas', 0)
    if (meta.get('deletionTimestamp') or status.get('phase') != 'Running'
            or status.get('observedGeneration', meta.get('generation')) != meta.get('generation')
            or any(type(value) is not int or value < 0 for value in (maximum, current, pending, replicas))
            or data.get('runnerScaleSetName') != meta['name']
            or template.get('nodeSelector', {}).get('kubernetes.io/hostname') != 'mo-standard-0'
            or cap.node_availability(node, template)[0] is not True
            or cap.pod_request(template, 'cpu') > 7000
            or cap.pod_request(template, 'memory') > 14 * cap.GIB
            or cap.amount(limits['cpu']) != 7
            or cap.amount(limits['memory']) != 14 * cap.GIB
            or disk < 60):
        return 0
    prefix = active['metadata']['name'] + '-runner-'
    bound = sum(p['metadata'].get('namespace') == cap.ARC_NAMESPACE
                and p['metadata']['name'].startswith(prefix)
                and p['metadata'].get('labels', {}).get('actions-ephemeral-runner') == 'True'
                and not p['metadata'].get('deletionTimestamp')
                and p['status']['phase'] not in ('Succeeded', 'Failed') for p in pods)
    occupied = max(current + pending, replicas, bound)
    return max(0, min(maximum - occupied, int(disk // 60)))


def read_site(site):
    config = os.environ.pop('CONFIG_' + site.upper(), '')
    if not config:
        return {'site': site, 'state': 'missing_config'}
    try:
        state, rows = model.collect(site, config)
        with tempfile.TemporaryDirectory(prefix='three-pr-readonly-') as directory:
            get = cap.kube_reader({'kubeconfig': config, 'directory': directory})
            pools = get(cap.ARS_PATH, {})
            sets = get(cap.ERS_PATH, {})
            pods = get(cap.PODS_PATH, {'fieldSelector':
                'spec.nodeName=mo-standard-0,status.phase!=Succeeded,status.phase!=Failed'})
            nodes = get(cap.NODES_PATH, {})
            node = next(n for n in nodes if n['metadata']['name'] == 'mo-standard-0')
            base, ctx, token = cap.kubeconfig_connection(config, directory)
            opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), urllib.request.HTTPSHandler(context=ctx), cap.NoRedirect())
            headers = {'Accept': 'application/json'}
            if token:
                headers['Authorization'] = 'Bearer ' + token
            request = urllib.request.Request(base + '/api/v1/nodes/mo-standard-0/proxy/stats/summary', headers=headers)
            with opener.open(request, timeout=10) as response:
                disk = json.load(response)['node']['fs']['availableBytes'] / cap.GIB
        pool = next(p for p in pools if p['metadata']['name'] == f'cs-{site}-nc-n0-v1')
        free = race_pool_headroom(pool, sets, pods, node, disk)
        return {'site': site, 'state': state, 'rows': rows,
                'race_pool_free': free, 'race_valid': free > 0, 'nodefs_gib': round(disk, 2)}
    except Exception as error:
        return {'site': site, 'state': 'read_failed', 'error': type(error).__name__}


def build_plan(results):
    if any(s['state'] != 'ok' for s in results):
        return []
    by_site = {s['site']: s for s in results}
    race_sites = [s['site'] for s in results if s.get('race_pool_free', 0) >= 1 and any(
        r.get('node') == 'mo-standard-0' and r.get('arch') == 'amd64'
        and r.get('coverage_spare_after_sca') is not None for r in s['rows'])]
    for double_sites in itertools.combinations(race_sites, 3):
        choice = tuple(race_sites)
        if len(choice) != 4:
            return []
        doubled = [next(r for r in by_site[site]['rows'] if r.get('node') == 'mo-standard-0') for site in double_sites]
        if any(by_site[site]['race_pool_free'] < 2 for site in double_sites):
            continue
        if any(r.get('free_cpu_m_after_pending', 0) < 14000 or
               r.get('free_mem_gib_after_pending', 0) < 28.02 or
               r.get('free_pods_after_pending', 0) < 2 for r in doubled):
            continue
        slots = []
        for site in SITES:
            for row in by_site[site]['rows']:
                if row.get('state') != 'read' or row.get('arch') != 'amd64':
                    continue
                count = row.get('coverage_spare_after_sca') if site in choice and row.get('node') == 'mo-standard-0' else row.get('coverage_spare_before')
                if site in double_sites and row.get('node') == 'mo-standard-0' and isinstance(count, int):
                    count = min(count,
                                max(0, (row['free_cpu_m_after_pending'] - 14000) // row['coverage_cpu_m']),
                                max(0, int((row['free_mem_gib_after_pending'] - 28.02) // row['coverage_memory_gib'])),
                                max(0, row['free_pods_after_pending'] - 2))
                if isinstance(count, int) and count > 0:
                    slots.append([row['pool'], count])
        selected = []
        while len(selected) < 16:
            added = False
            for slot in slots:
                if slot[1] > 0:
                    selected.append(slot[0])
                    slot[1] -= 1
                    added = True
                    if len(selected) == 16:
                        break
            if not added:
                break
        if len(selected) >= 16:
            selected = selected[:14]
            plan = [{'kind': f'pr-{i // 2 + 1}-coverage-{i % 2}', 'label': label} for i, label in enumerate(selected)]
            plan += [{'kind': f'pr-{i + 1}-race', 'label': f'cs-{site}-nc-n0-v1'} for i, site in enumerate((*choice, *double_sites))]
            return plan
    return []
