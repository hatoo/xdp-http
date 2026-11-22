import json
from pathlib import Path
import tempfile
import unittest
from peak import candidates, profiles, representatives


class PeakTests(unittest.TestCase):
    def test_half_core_split_and_reuseport_coverage(self):
        cores = [[2*i, 2*i+1] for i in range(16)]
        physical, smt = profiles(cores)
        self.assertEqual(physical['threads'], 8)
        self.assertEqual(smt['threads'], 16)
        for p in [physical, smt]:
            self.assertEqual({cpu // 2 for cpu in p['server_cpus']}, set(range(8)))
            self.assertEqual({cpu // 2 for cpu in p['client_cpus']}, set(range(8, 16)))
            self.assertEqual({cpu % p['threads'] for cpu in p['client_cpus']}, set(range(p['threads'])))

    def test_impossible_residue_mapping_is_rejected(self):
        with self.assertRaises(ValueError):
            representatives([[0], [2]])

    def test_incomplete_configuration_cannot_be_a_peak(self):
        with tempfile.TemporaryDirectory() as tmp:
            rows = []
            for tool, rates in [('shb', [10, 20, 900]), ('xdp', [999, 999])]:
                rows += [{'tool': tool, 'threads': 8, 'connections': 64, 'rps': r,
                          'p99_us': 10, 'client_cpu_seconds': 5, 'server_cpu_seconds': 4} for r in rates]
            (Path(tmp) / 'results.json').write_text(json.dumps(rows))
            values = candidates(Path(tmp), {'name': 'physical'}, 3)
            self.assertEqual(len(values), 1)
            self.assertEqual(values[0]['tool'], 'shb')
            self.assertEqual(values[0]['median_rps'], 20)


if __name__ == '__main__':
    unittest.main()
