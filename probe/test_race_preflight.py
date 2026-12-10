"""Offline checks for the isolated four-site Race capacity probe."""
import unittest

from probe import race_preflight


class RacePoolHeadroomTests(unittest.TestCase):
    def setUp(self):
        cap = race_preflight.cap
        self.node = {
            'metadata': {'name': 'mo-standard-0', 'labels': {'kubernetes.io/hostname': 'mo-standard-0'}},
            'spec': {'taints': [], 'unschedulable': False},
            'status': {'conditions': [{'type': key, 'status': value} for key, value in (
                ('Ready', 'True'), ('MemoryPressure', 'False'), ('DiskPressure', 'False'),
                ('PIDPressure', 'False'))]},
        }
        self.pool = {
            'metadata': {'name': 'cs-jed-nc-n0-v1', 'uid': 'pool-uid', 'generation': 1},
            'spec': {
                'runnerScaleSetName': 'cs-jed-nc-n0-v1', 'maxRunners': 2,
                'template': {'spec': {
                    'nodeSelector': {'kubernetes.io/hostname': 'mo-standard-0'},
                    'containers': [{'name': 'runner', 'resources': {
                        'requests': {'cpu': '7', 'memory': '14Gi'},
                        'limits': {'cpu': '7', 'memory': '14Gi'}}}],
                }},
            },
            'status': {'phase': 'Running', 'observedGeneration': 1, 'currentRunners': 0},
        }
        self.set = {
            'metadata': {'name': 'race-set', 'ownerReferences': [{
                'controller': True, 'kind': 'AutoscalingRunnerSet', 'apiVersion': cap.ARC_API,
                'uid': 'pool-uid', 'name': 'cs-jed-nc-n0-v1'}]},
            'spec': {'replicas': 0},
        }

    def free(self, *, disk=180, pods=()):
        return race_preflight.race_pool_headroom(self.pool, [self.set], pods, self.node, disk)

    def test_two_slots_on_one_site_when_pool_node_and_disk_allow(self):
        self.assertEqual(self.free(), 2)
        self.assertEqual(self.free(disk=100), 1)

    def test_in_use_and_pending_runners_reduce_free_slots(self):
        self.pool['status']['currentRunners'] = 1
        self.assertEqual(self.free(), 1)
        self.pool['status']['pendingEphemeralRunners'] = 1
        self.assertEqual(self.free(), 0)
        self.pool['status']['currentRunners'] = 0
        self.pool['status']['pendingEphemeralRunners'] = 0
        self.set['spec']['replicas'] = 2
        self.assertEqual(self.free(), 0)

    def test_bound_runner_is_counted_even_if_arc_status_lags(self):
        pod = {'metadata': {'namespace': 'cicd', 'name': 'race-set-runner-0',
                            'labels': {'actions-ephemeral-runner': 'True'}},
               'status': {'phase': 'Running'}}
        self.assertEqual(self.free(pods=[pod]), 1)

    def test_unverified_pool_fails_closed(self):
        self.pool['spec']['maxRunners'] = True
        self.assertEqual(self.free(), 0)
        self.pool['spec']['maxRunners'] = 2
        self.node['spec']['unschedulable'] = True
        self.assertEqual(self.free(), 0)


if __name__ == '__main__':
    unittest.main()
