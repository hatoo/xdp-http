import json
from types import SimpleNamespace
import unittest
from compare import parse_result, summarize


class ResultTests(unittest.TestCase):
    def test_shb_worker_count_and_errors(self):
        data = {'threads': 2, 'requests': {'ok': 10, 'errors': 0, 'connectErrors': 0},
                'statusCodes': {'200': 10}, 'requestsPerSec': 10,
                'latencySeconds': {'percentiles': {'p50': .001, 'p99': .002}}}
        self.assertEqual(parse_result('shb', json.dumps(data), 2)['p99_us'], 2000)
        with self.assertRaises(AssertionError):
            parse_result('shb', json.dumps(data), 1)
        data['requests']['errors'] = 1
        with self.assertRaises(AssertionError):
            parse_result('shb', json.dumps(data), 2)

    def test_xdp_progress_and_forwarding_drops(self):
        data = ('threads: 2\ncompleted: 10\nstarted: 10\nstatus_2xx: 10\n'
                'request_errors: 0\nconnect_errors: 0\ndispatch_drops: 0\n'
                'worker_0_completed: 4\nworker_1_completed: 6\nrps: 10\n'
                'latency_us: mean=10 p50=9 p99=20 max=25\n')
        self.assertEqual(parse_result('xdp', data, 2)['completed'], 10)
        for invalid in [data.replace('dispatch_drops: 0', 'dispatch_drops: 1'),
                        data.replace('worker_1_completed: 6', 'worker_1_completed: 0'),
                        data.replace('worker_1_completed: 6', 'worker_1_completed: 7')]:
            with self.assertRaises(AssertionError):
                parse_result('xdp', invalid, 2)

    def test_summary_groups_workers_and_uses_median(self):
        args = SimpleNamespace(server='hfast', duration=5, repeats=3,
                               client_cpus='8,10', server_cpus='0,2,4,6')
        rows = [{'threads': t, 'connections': 64, 'tool': tool, 'rps': rate * t}
                for t in [1, 2] for tool, rates in [('shb', [10, 20, 900]), ('xdp', [30, 40, 50])]
                for rate in rates]
        report = summarize(args, rows)
        self.assertIn('| 1 | 64 | 20 | 40 | 2.00× |', report)
        self.assertIn('| 2 | 64 | 40 | 80 | 2.00× |', report)
        self.assertIn('13-byte body, hfast', report)


if __name__ == '__main__':
    unittest.main()
