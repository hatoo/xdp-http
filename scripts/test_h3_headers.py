"""The duration/FIN audit must reject incomplete work and false samples."""
import copy
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from smoke_h3_headers import audit, main


class LedgerTests(unittest.TestCase):
    def setUp(self):
        self.counts = dict(threads=2, started=19, completed=19, latency_samples=19,
                           request_errors=0, connect_errors=0, timeouts=0, dispatch_drops=0,
                           forwarded_packets=7, response_bytes=19*24+6,
                           status_2xx=19, status_3xx=0, status_4xx=0, status_5xx=0)
        for worker, count in enumerate((11, 8)):
            self.counts.update({f'worker_{worker}_{key}': count
                                for key in ('started', 'completed', 'latency_samples')})
        self.events = [dict(event='config', streams=8, response_bytes=24, max_live=2),
                       *[dict(event='connection', id=i, requests=n, finished=n,
                              response_bytes=n*24, normal_close=True, lost_packets=0, sent_packets=n+3)
                         for i, n in enumerate((11, 8))],
                       dict(event='summary', admitted=2, refused=0, failed=0, peak_live=2)]

    def check(self, counts=None, events=None):
        stdout = '\n'.join(f'{k}: {v}' for k, v in (self.counts if counts is None else counts).items())
        return audit(stdout, self.events if events is None else events, 2, 2, 8, 24)

    def test_partial_final_concurrency_wave_is_counted(self):
        row = self.check()
        self.assertEqual(row['latency_samples'], 19)
        self.assertEqual(row['response_bytes'], 462)
        self.assertEqual(row['forwarded_packets'], 7)

    def test_every_count_change_is_rejected_except_forwarding(self):
        for key in self.counts.keys() - {'forwarded_packets'}:
            for delta in (-1, 1):
                with self.subTest(key=key, delta=delta):
                    counts = self.counts.copy()
                    counts[key] += delta
                    with self.assertRaises(ValueError):
                        self.check(counts=counts)

    def test_missing_counts(self):
        for key in self.counts:
            with self.subTest(key=key):
                counts = self.counts.copy()
                del counts[key]
                with self.assertRaises(ValueError):
                    self.check(counts=counts)

    def test_peer_mutations(self):
        changes = [(0, 'streams', 9), (0, 'response_bytes', 25), (0, 'max_live', 1),
                   (1, 'finished', 10), (1, 'requests', 12), (1, 'normal_close', False),
                   (1, 'response_bytes', 263), (1, 'id', 1), (1, 'event', 'partial'),
                   (3, 'admitted', 3), (3, 'refused', 1), (3, 'failed', 1), (3, 'peak_live', 3)]
        for index, key, value in changes:
            with self.subTest(index=index, key=key):
                events = copy.deepcopy(self.events)
                events[index][key] = value
                with self.assertRaises(ValueError):
                    self.check(events=events)

    def test_duplicate_missing_and_reordered_ledgers(self):
        for events in ([], self.events[:-1], self.events[1:],
                       self.events[:2]+self.events[3:], self.events[:2]+self.events[1:],
                       self.events[::-1]):
            with self.assertRaises(ValueError):
                self.check(events=events)

    def test_balanced_false_samples_still_fail_peer_totals(self):
        counts = self.counts.copy()
        for key in ('started', 'completed', 'latency_samples', 'status_2xx',
                    'worker_0_started', 'worker_0_completed', 'worker_0_latency_samples'):
            counts[key] += 1
        counts['response_bytes'] += 24
        with self.assertRaises(ValueError):
            self.check(counts=counts)

    def test_suite_retains_failures_and_checks_every_case(self):
        with tempfile.TemporaryDirectory() as directory:
            binary = Path(directory) / 'binary'
            binary.touch()
            output = Path(directory) / 'results'
            with patch('sys.argv', ['smoke', '--binary', str(binary), '--peer', str(binary),
                                    '--output', str(output)]), patch('smoke_h3_headers.subprocess.run') as run:
                run.side_effect = [type('Exit', (), {'returncode': int(i == 0)})() for i in range(10)]
                self.assertEqual(main(), 1)
                self.assertEqual(run.call_count, 10)
            self.assertEqual(json.loads((output/'suite.json').read_text()),
                             dict(failed=[dict(workers=1, case='static', exit=1)]))


if __name__ == '__main__':
    unittest.main()
