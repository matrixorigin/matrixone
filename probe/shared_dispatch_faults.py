"""Fault injection against real isolated Actions workers; never execute UT."""
import json
from pathlib import Path
import sys
import time
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parent))
import shared_dispatch_startup as m

def claims():
    data, _ = m.store.read()
    return json.loads(data)['claims'] if data else []

def wait_observation(child, *, assigned, seconds=240):
    until = time.monotonic() + seconds
    while time.monotonic() < until:
        run, seen = m.observation(child)
        if run['status'] == 'completed':
            raise RuntimeError('worker ended before observation')
        if seen:
            has_runner = bool(seen['runner_id'] or seen['runner_name'])
            if assigned and has_runner:
                assert seen['runner_name'].startswith(child['pool'] + '-')
                return run, seen
            if not assigned and seen['status'] == 'queued' and not has_runner:
                return run, seen
        time.sleep(5)
    raise TimeoutError('fault observation deadline exceeded')

def make_plan(kind, result, generation=1):
    return dict(kind=kind, pool=result['pool'], claim=result['claim'], generation=generation,
                ticket=m.CASE, group=0)

def select():
    scenario, kind = m.CASE.split('-')
    # Bounded retries use fresh read-only snapshots, never lower the Coverage
    # reserve or manufacture capacity while another task is finishing.
    for attempt in range(5):
        snap = m.snapshot()
        result = m.admission.acquire('reserve-original-' + str(attempt), kind, snap,
                                     now=time.time(), coverage_reserve=2)
        if result['action'] == 'dispatch':
            break
        diagnostic = [{k: n[k] for k in ('site', 'node', 'cpu_m', 'memory_gib', 'pods',
                         'race_pool_free', 'coverage_pool_free', 'coverage_disk_slots', 'race_disk_free_gib')}
                      for n in snap['nodes'] if n['node'] == 'mo-standard-0']
        print('CAPACITY_WAIT ' + json.dumps(dict(attempt=attempt + 1, reason=result['reason'],
                                               nodes=diagnostic)), flush=True)
        if attempt == 4:
            raise RuntimeError('insufficient verified capacity after bounded retries: no dispatch')
        time.sleep(30)
    plan = make_plan(kind, result)
    if scenario == 'timeout':
        plan['fixture_label'] = 'isolated-never-' + uuid.uuid4().hex
    m.state['plans'].append(plan)
    m.save()
    assert m.fence.create('create-ticket', m.CASE, plan['claim'], kind)['action'] == 'created'
    original = m.dispatch(plan)
    if scenario == 'timeout':
        wait_observation(original, assigned=False)
        # Use the actual 180-second queue threshold, not an artificially aged timestamp.
        until = original['dispatched_at'] + 180
        while time.time() < until:
            time.sleep(min(10, until - time.time()))
        snap = m.snapshot()
        run, seen = wait_observation(original, assigned=False, seconds=30)
        result = m.prepare_handoff(m.store, operation_id='timeout-switch', ticket=m.CASE, kind=kind,
            generation=1, old_claim=original['claim'], old_site=original['pool'].split('-')[1],
            old_worker=str(original['id']), observation=seen, snapshot=snap, now=time.time(), coverage_reserve=2)
        assert result['action'] == 'dispatch', result
        replacement = make_plan(kind, result, generation=result['generation'])
        m.state['plans'].append(replacement)
        original['superseded'] = True
        m.save()
        assert replacement['pool'].split('-')[1] != original['pool'].split('-')[1]
        assert len(claims()) == 2
        # A queued old run cannot release its capacity just because the ticket moved.
        assert m.release_terminal(m.store, operation_id='premature-release', claim=original['claim'],
            expected=original['expected'], observed=run)['action'] == 'hold'
        assert m.fence.start('old-late-start-replay', m.CASE, 1, original['claim'], str(original['id']))['action'] == 'stale'
        chosen = m.dispatch(replacement)
        wait_observation(chosen, assigned=True)
        old_run, old_seen = m.observation(original)
        assert old_run['status'] != 'completed' and old_seen['status'] == 'queued'
        assert not old_seen['runner_id'] and not old_seen['runner_name']
        assert len(claims()) == 2
        print(f"FAULT timeout kind={kind} old_run={original['id']} new_run={chosen['id']} "
              f"from={original['pool']} to={chosen['pool']} old_still_queued=true "
              'cancel_during_switch=0 claims_before_terminal=2 old_start_replay=stale', flush=True)
    else:
        actual_run, actual = wait_observation(original, assigned=True)
        before = m.store.read()[0]
        # Preserve real job identity and assignment fields. Only status is injected.
        injected = dict(actual, status='queued', observed_at=time.time())
        result = m.prepare_handoff(m.store, operation_id='assigned-queued-check', ticket=m.CASE,
            kind=kind, generation=1, old_claim=original['claim'], old_site=original['pool'].split('-')[1],
            old_worker=str(original['id']), observation=injected, snapshot=snap, now=time.time(), coverage_reserve=2)
        assert result['action'] == 'hold', result
        assert m.store.read()[0] == before and len(claims()) == 1
        chosen = original
        print(f"FAULT assigned_queued kind={kind} run={original['id']} actual_status={actual['status']} "
              f"injected_status=queued runner_id={actual['runner_id']} runner_name={actual['runner_name']} "
              'decision=hold replacement_count=0 cancel_count=0 claim_unchanged=true', flush=True)
    assert m.fence.start('grant-original-or-replacement', m.CASE, chosen['generation'], chosen['claim'],
                         str(chosen['id']))['action'] == 'start'
    chosen['selected'] = True
    m.save()
    Path('grants.json').write_text(json.dumps(dict(parent=m.PARENT, revision=m.REV,
        workers=[{k: chosen[k] for k in ('id', 'nonce', 'claim', 'generation')}])))
    print('FAULT admission_granted=true case=' + m.CASE, flush=True)

def cleanup_and_reap():
    if not m.STATE.exists():
        print('FAULT no_state_no_dispatch=true', flush=True)
        return
    m.state = json.loads(m.STATE.read_text())
    # Never cancel a real assigned worker. Only the deliberately unserviceable,
    # unique-label fixture is cleaned up here, after the handoff test finished.
    for child in m.state['children']:
        if not child.get('fixture_label'):
            continue
        assert m.CASE.startswith('timeout-') and child['fixture_label'].startswith('isolated-never-')
        run, seen = m.observation(child)
        if run['status'] != 'completed':
            assert seen and seen['status'] == 'queued' and not seen['runner_id'] and not seen['runner_name']
            print('FIXTURE_CLEANUP cancelling_only_unserviceable_test_run=' + str(child['id']), flush=True)
            m.api('/actions/runs/' + str(child['id']) + '/cancel', {})
    until = time.monotonic() + 540
    pending = []
    while time.monotonic() < until:
        pending = []
        for child in m.state['children']:
            if child.get('released'):
                continue
            run = m.api('/actions/runs/' + str(child['id']))
            result = m.release_terminal(m.store, operation_id='reap-' + child['nonce'], claim=child['claim'],
                                         expected=child['expected'], observed=run)
            if result['action'] == 'released':
                child.update(released=True, conclusion=run['conclusion'])
                m.save()
                print(f"REAP case={m.CASE} run={child['id']} conclusion={run['conclusion']} released=true", flush=True)
            else:
                pending.append(child)
        if not pending:
            break
        time.sleep(10)
    if pending or m.state['unknown']:
        raise RuntimeError('unresolved worker or dispatch; claims retained')
    dispatched = {c['claim'] for c in m.state['children']}
    for plan in m.state['plans']:
        if plan['claim'] not in dispatched:
            m.admission.release('unused-' + plan['claim'], plan['claim'], proof='definitely_not_dispatched')
    assert not claims()
    print('REAP case=' + m.CASE + ' outstanding_claims=0', flush=True)
    chosen = [c for c in m.state['children'] if c['selected']]
    assert len(chosen) == 1 and chosen[0]['conclusion'] == 'success'
    print('FAULT_RESULT case=' + m.CASE + ' passed=true no_ut=true', flush=True)

if __name__ == '__main__':
    if sys.argv[1] == 'select':
        select()
    else:
        cleanup_and_reap()
