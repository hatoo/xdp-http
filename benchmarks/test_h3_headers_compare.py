"""Keep CPU/transport qualification distinct from throughput comparisons."""
import copy
import argparse
import unittest

from h3_headers_compare import saturation, stream_count, summarize, CASES


class MeasurementTests(unittest.TestCase):
    def setUp(self):
        self.row = dict(passed=True, client_cpu=dict(user_seconds=3.8, system_seconds=.1, wall_seconds=4),
                        peer_thread_cpu_seconds={'1': 1}, peer_active_wall=4,
                        placement=dict(physical_separation=True), counts=dict(peer_lost_packets=0),
                        report=dict(rps='100'))

    def test_capacity_and_transport_gates(self):
        self.assertTrue(saturation(self.row))
        for key, subkey, value in [('client_cpu', 'user_seconds', 2), ('peer_thread_cpu_seconds', '1', 3.1),
                                   ('placement', 'physical_separation', False), ('counts', 'peer_lost_packets', 1)]:
            row = copy.deepcopy(self.row)
            row[key][subkey] = value
            self.assertFalse(saturation(row))

    def rows(self):
        rows = []
        for phase in ('primary', 'confirmation'):
            for case in CASES:
                for variant in ('baseline', 'candidate'):
                    for repeat in range(3):
                        result = copy.deepcopy(self.row)
                        result['report']['rps'] = 150 if variant == 'candidate' and case in ('h4k', 'h16k') else 100
                        rows.append(dict(phase=phase, case=case, variant=variant, repeat=repeat, result=result))
        return rows

    def test_requires_complete_independent_repetitions(self):
        rows = self.rows()
        self.assertTrue(summarize(rows)['eligible_for_review'])
        with self.assertRaises(ValueError):
            summarize(rows[:-1])
        rows[-1]['result']['report']['rps'] = 80
        rows[-2]['result']['report']['rps'] = 80
        self.assertFalse(summarize(rows)['eligible_for_review'])

    def test_minimum_separation_and_capacity_matter(self):
        for mutation in ('outlier', 'capacity'):
            rows = self.rows()
            for row in rows:
                if row['case'] == 'h4k' and row['variant'] == 'candidate':
                    if mutation == 'outlier':
                        row['result']['report']['rps'] = 99
                    else:
                        row['result']['client_cpu']['user_seconds'] = 2
                    break
            self.assertFalse(summarize(rows)['eligible_for_review'])

    def test_missing_cpu_measurement_cannot_establish_spare_capacity(self):
        for key, value in [('peer_thread_cpu_seconds', {}), ('peer_active_wall', 0)]:
            row = copy.deepcopy(self.row)
            row[key] = value
            self.assertFalse(saturation(row))
        row = copy.deepcopy(self.row)
        row['client_cpu']['wall_seconds'] = 0
        self.assertFalse(saturation(row))

    def test_control_failure_loss_and_smt_cannot_support_acceptance(self):
        for mutation in ('failure', 'loss', 'smt'):
            rows = self.rows()
            control = rows[0]['result']
            if mutation == 'failure':
                control['passed'] = False
            elif mutation == 'loss':
                control['counts']['peer_lost_packets'] = 1
            else:
                control['placement']['physical_separation'] = False
            self.assertFalse(summarize(rows)['eligible_for_review'])

    def test_duplicate_repeat_is_not_independent_evidence(self):
        rows = self.rows()
        rows[1]['repeat'] = rows[0]['repeat']
        with self.assertRaisesRegex(ValueError, 'repeat identifiers'):
            summarize(rows)

    def test_explicit_stream_count_remains_bounded(self):
        for value in ('1', '8', '32', '1024'):
            self.assertEqual(stream_count(value), int(value))
        for value in ('0', '-1', '1025'):
            with self.assertRaises(argparse.ArgumentTypeError):
                stream_count(value)


if __name__ == '__main__':
    unittest.main()
