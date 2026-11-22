import json
from types import SimpleNamespace
import unittest
from compare import parse_result, summarize, client_command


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


class ProtocolCommandTests(unittest.TestCase):
    def test_equal_multiplexing_and_h3_tls_flags(self):
        for protocol in ['h2', 'h3']:
            args = SimpleNamespace(protocol=protocol, parallel=32, shb_batch_linger=1,
                                   tool='shb', shb='shb', xdp='xdp', threads=2,
                                   connections=16, duration=5)
            shb = client_command(args, '8,10')
            args.tool = 'xdp'
            xdp = client_command(args, '8,10')
            flag = '--http2' if protocol == 'h2' else '--http3'
            self.assertIn(flag, shb)
            self.assertIn(flag, xdp)
            self.assertEqual(shb[shb.index('-p') + 1], '32')
            self.assertEqual(xdp[xdp.index('--parallel') + 1], '32')
            self.assertNotIn('-H', shb)
            self.assertNotIn('--host', xdp)
            self.assertEqual('--insecure' in xdp, protocol == 'h3')
            self.assertTrue(shb[-1].startswith('https://' if protocol == 'h3' else 'http://'))

    def test_h3_report_names_protocol_and_tuning(self):
        args = SimpleNamespace(server='hfast', protocol='h3', parallel=32, shb_batch_linger=1,
                               duration=5, repeats=1, client_cpus='8', server_cpus='0')
        rows = [dict(threads=1, connections=16, tool=t, rps=r) for t,r in [('shb',10),('xdp',20)]]
        report = summarize(args, rows)
        self.assertIn('HTTP/3 QUIC v1 + TLS 1.3', report)
        self.assertIn('streams per connection: 32', report)
        self.assertIn('batch-linger: 1', report)


if __name__ == '__main__':
    unittest.main()
