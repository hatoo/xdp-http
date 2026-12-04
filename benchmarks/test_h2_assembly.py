import copy
import json
import unittest

from h2_assembly_bench import audit, control_summary, comparison_summary, select_topology
from h2_assembly_fixture import BLOCK, Wire, padding


def frame(kind, flags, stream, data):
    return len(data).to_bytes(3, 'big') + bytes([kind, flags]) + stream.to_bytes(4, 'big') + data


class WireTests(unittest.TestCase):
    def test_all_transport_cuts(self):
        data = frame(1, 0, 1, BLOCK[:8]) + frame(9, 4, 1, BLOCK[8:])
        for cut in range(len(data) + 1):
            wire = Wire()
            wire.feed(data[:cut])
            wire.feed(data[cut:])
            self.assertEqual(wire.finish('small', [1])['header_frames'], 2)

    def test_near_limit_zero_table_and_alternating(self):
        wire = Wire()
        for stream, block in [(1, b'\x20' + BLOCK), (3, BLOCK + padding()[0])]:
            pieces = [block[:8], block[8:16392], block[16392:]]
            pieces = [piece for piece in pieces if piece]
            for i, piece in enumerate(pieces):
                wire.feed(frame(1 if i == 0 else 9, 4 if i == len(pieces)-1 else 0, stream, piece))
        self.assertEqual(wire.finish('alternating', [1, 3])['maximum_block'], 32760)

    def test_wrong_exposure_is_rejected(self):
        wire = Wire()
        wire.feed(frame(1, 4, 1, BLOCK))
        with self.assertRaises(ValueError):
            wire.finish('small', [1])

    def test_wrong_fields_are_rejected(self):
        wire = Wire()
        wire.feed(frame(1, 4, 1, b'\x89' + BLOCK[1:]))
        with self.assertRaises(ValueError):
            wire.finish('whole', [1])

    def test_orphan_interleaved_oversized_and_incomplete(self):
        for data in [frame(9, 4, 1, BLOCK),
                     frame(1, 0, 1, BLOCK) + frame(1, 4, 3, BLOCK),
                     frame(1, 4, 1, b'x' * 16385)]:
            with self.assertRaises(ValueError):
                Wire().feed(data)
        wire = Wire()
        wire.feed(frame(1, 4, 1, BLOCK)[:-1])
        with self.assertRaises(ValueError):
            wire.finish('whole', [1])


XDP = '''threads: 1
worker_0_started: 10
worker_0_completed: 10
worker_0_latency_samples: 10
started: 10
completed: 10
latency_samples: 10
request_errors: 0
connect_errors: 0
timeouts: 0
response_bytes: 590
forwarded_packets: 0
dispatch_drops: 0
status_2xx: 10
status_3xx: 0
status_4xx: 0
status_5xx: 0
rps: 100
latency_us: mean=20 p50=10 p99=30 max=40
'''


class AccountingTests(unittest.TestCase):
    def test_complete_ledger(self):
        self.assertEqual(audit('xdp', XDP, 1)['counts']['latency_samples'], 10)

    def test_samples_errors_drops_and_drain_are_required(self):
        for old, new in [('latency_samples: 10', 'latency_samples: 9'),
                         ('request_errors: 0', 'request_errors: 1'),
                         ('dispatch_drops: 0', 'dispatch_drops: 1'),
                         ('timeouts: 0', 'timeouts: 1'), ('started: 10', 'started: 11')]:
            with self.assertRaises((AssertionError, ValueError)):
                audit('xdp', XDP.replace(old, new), 1)

    def test_missing_duplicate_and_nan_are_rejected(self):
        for data in [XDP.replace('latency_samples: 10\n', ''),
                     XDP + 'completed: 10\n', XDP.replace('rps: 100', 'rps: nan')]:
            with self.assertRaises((ValueError, KeyError)):
                audit('xdp', data, 1)

    def test_shb_unresolved_is_explicit(self):
        data = dict(threads=1, requests=dict(ok=10, errors=0, connectErrors=0, total=10),
                    requestBudget=dict(used=12, unresolved=2), latencySamples=10,
                    statusCodes={'200': 10}, requestsPerSec=100,
                    latencySeconds={'percentiles': {'p50': .001, 'p99': .002}})
        self.assertEqual(audit('shb', json.dumps(data), 1)['unresolved_budget'], 2)
        for key in ('latencySamples', 'requestBudget'):
            wrong = copy.deepcopy(data)
            if key == 'latencySamples':
                wrong[key] = 9
            else:
                wrong[key]['unresolved'] = 0
            with self.assertRaises(ValueError):
                audit('shb', json.dumps(wrong), 1)


def rows(ratios=(1, 1, 1)):
    return [dict(round=i, label=label, rps=100*(ratio if label == 'B' else 1),
                 binary_sha256='same', p50_us=10, p99_us=30, client_cpu_seconds=1,
                 resource=dict(max_rss_kib=100))
            for i, ratio in enumerate(ratios) for label in ('A', 'B')]


class ComparisonTests(unittest.TestCase):
    def test_controls_and_explicit_noise_rejection(self):
        self.assertTrue(control_summary(rows((1.01, .99, 1.005)))['passed'])
        self.assertFalse(control_summary(rows((1.04, .99, 1.005)))['passed'])
        self.assertFalse(control_summary(rows((1.02, 1.02, 1.02)))['passed'])

    def test_missing_duplicate_and_nonidentical_controls(self):
        for wrong in [rows()[:-1], rows() + [rows()[0]]]:
            with self.assertRaises(ValueError):
                control_summary(wrong)
        wrong = rows()
        wrong[0]['binary_sha256'] = 'different'
        with self.assertRaises(ValueError):
            control_summary(wrong)

    def test_paired_gain_memory_and_latency(self):
        result = comparison_summary(rows((1.04, 1.06, 1.05)))
        self.assertAlmostEqual(result['median_gain'], .05)
        self.assertTrue(result['all_pairs_above_three_percent'])
        self.assertEqual(result['rss_delta_kib'], 0)
        self.assertEqual(result['p99_ratio'], 1)


class TopologyTests(unittest.TestCase):
    def test_smt_requires_explicit_option_and_distinct_cpus(self):
        rows = [dict(cpu=i, core=0, package=0) for i in range(2)]
        with self.assertRaises(RuntimeError):
            select_topology(rows)
        selected = select_topology(rows, allow_smt=True)
        self.assertEqual(selected['server_cpus'], [0])
        self.assertEqual(selected['client_cpus'], [1])
        self.assertEqual(selected['worker_counts'], [1])
        self.assertTrue(selected['shared_physical_core'])

    def test_physical_placement_remains_preferred(self):
        rows = [dict(cpu=i, core=i//2, package=0) for i in range(8)]
        selected = select_topology(rows, allow_smt=True)
        self.assertEqual(selected['server_cpus'], [0, 2])
        self.assertEqual(selected['client_cpus'], [4, 6])
        self.assertEqual(selected['worker_counts'], [1, 2])
        self.assertFalse(selected['shared_physical_core'])

    def test_single_cpu_cannot_be_shared(self):
        with self.assertRaises(RuntimeError):
            select_topology([dict(cpu=7, core=0, package=0)], allow_smt=True)


if __name__ == '__main__':
    unittest.main()
