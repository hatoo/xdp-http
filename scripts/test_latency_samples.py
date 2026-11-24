import contextlib
import io
import json
from pathlib import Path
import tempfile
import subprocess
import sys
import unittest

from check_latency_samples import check, run_candidate


def report(workers=(2,), errors=0, timeouts=0):
    completed = sum(workers)
    values = dict(threads=len(workers), started=completed + errors,
                  completed=completed, latency_samples=completed,
                  request_errors=errors, connect_errors=0, timeouts=timeouts,
                  response_bytes=completed * 13, forwarded_packets=3,
                  dispatch_drops=0, status_2xx=completed, status_3xx=0,
                  status_4xx=0, status_5xx=0)
    for i, count in enumerate(workers):
        values.update({f'worker_{i}_started': count + (errors if i == 0 else 0),
                       f'worker_{i}_completed': count,
                       f'worker_{i}_latency_samples': count})
    return ''.join(f'{key}: {value}\n' for key, value in values.items())


class LatencySamplesTests(unittest.TestCase):
    def test_complete_partial_negative_and_empty_workers(self):
        for workers, errors, timeouts in [((2,), 0, 0), ((2, 3), 0, 0),
                                        ((0, 2), 1, 1), ((0, 0), 2, 2)]:
            result = check(report(workers, errors, timeouts))
            self.assertEqual(result['latency_samples'], sum(workers))

    def test_all_required_fields_must_be_present(self):
        lines = report((2, 3)).splitlines()
        for index, line in enumerate(lines):
            with self.subTest(field=line), self.assertRaisesRegex(ValueError, 'missing'):
                check('\n'.join(lines[:index] + lines[index + 1:]))

    def test_short_extra_and_cancelling_worker_counts(self):
        for output in [
            report().replace('latency_samples: 2', 'latency_samples: 1'),
            report().replace('latency_samples: 2', 'latency_samples: 3'),
            report((2, 3)).replace('worker_0_latency_samples: 2', 'worker_0_latency_samples: 1')
                          .replace('worker_1_latency_samples: 3', 'worker_1_latency_samples: 4'),
        ]:
            with self.subTest(output=output), self.assertRaises(ValueError):
                check(output)

    def test_wrong_merged_count(self):
        for total in (0, 4, 6):
            with self.subTest(total=total), self.assertRaises(ValueError):
                check(report((2, 3)).replace('\nlatency_samples: 5\n', f'\nlatency_samples: {total}\n'))

    def test_duplicate_and_unexpected_worker_fields(self):
        for line in ('latency_samples: 2', 'latency_samples: 1', 'worker_0_latency_samples: 2',
                     'worker_1_latency_samples: 0', 'worker_01_latency_samples: 0'):
            with self.subTest(line=line), self.assertRaises(ValueError):
                check(report() + line + '\n')

    def test_non_integer_negative_and_out_of_range_worker_counts(self):
        for value in ('-1', '+2', '2.0', 'NaN', '', ' 2'):
            with self.subTest(value=value), self.assertRaises(ValueError):
                check(report().replace('latency_samples: 2', f'latency_samples: {value}'))
        for threads in (0, 65):
            with self.assertRaises(ValueError):
                check(report().replace('threads: 1', f'threads: {threads}'))

    def test_drain_status_and_worker_completion_invariants(self):
        for before, after in [('started: 2', 'started: 3'),
                              ('worker_0_started: 2', 'worker_0_started: 1'),
                              ('request_errors: 0', 'request_errors: 1'),
                              ('timeouts: 0', 'timeouts: 1'),
                              ('status_2xx: 2', 'status_2xx: 1')]:
            with self.subTest(field=before), self.assertRaises(ValueError):
                check(report().replace(before, after))

    def run_fake(self, output, status, args=()):
        with tempfile.TemporaryDirectory() as directory:
            binary = Path(directory) / 'fake client'
            binary.write_text('#!/usr/bin/env python3\nimport sys\nsys.stdout.write(' +
                              repr(output) + ')\nsys.exit(' + str(status) + ')\n')
            binary.chmod(0o700)
            stdout, stderr = io.StringIO(), io.StringIO()
            with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
                code = run_candidate(binary, list(args))
            self.assertEqual(stdout.getvalue(), output)
            audit = json.loads(stderr.getvalue().split('LATENCY_AUDIT ', 1)[1])
            self.assertEqual(audit['status'], status)
            self.assertEqual(len(audit['sha256']), 64)
            return code, audit

    def test_wrapper_preserves_success_and_negative_exit_status(self):
        code, audit = self.run_fake(report((2, 3)), 0, ('--threads', '2', '--http2', '--path', '/large'))
        self.assertEqual(code, 0)
        self.assertEqual((audit['protocol'], audit['path']), ('h2', '/large'))
        code, audit = self.run_fake(report((0,), errors=2, timeouts=2), 1, ('--http3', '--path', '/stall'))
        self.assertEqual(code, 1)
        self.assertEqual(audit['counts']['latency_samples'], 0)

    def test_wrapper_rejects_startup_crashes_missing_samples_and_drops(self):
        for output, status in [('', 1), (report(), 139),
                               (report().replace('latency_samples: 2\n', ''), 1),
                               (report().replace('dispatch_drops: 0', 'dispatch_drops: 1'), 0)]:
            with self.subTest(status=status, output=output), self.assertRaises(ValueError):
                self.run_fake(output, status)

    def test_wrapper_rejects_different_worker_count(self):
        with self.assertRaisesRegex(ValueError, 'differs from command'):
            self.run_fake(report(), 0, ('--threads', '2'))

    def test_cli_distinguishes_expected_failure_from_audit_failure(self):
        checker = Path(__file__).with_name('check_latency_samples.py')
        with tempfile.TemporaryDirectory() as directory:
            binary = Path(directory) / 'fake client'
            for output, status, expected in [(report((0,), errors=2), 1, 1),
                                             ('', 1, 2), (report(), 139, 2),
                                             (report().replace('latency_samples: 2\n', ''), 1, 2)]:
                binary.write_text('#!/usr/bin/env python3\nimport sys\nsys.stdout.write(' +
                                  repr(output) + ')\nsys.exit(' + str(status) + ')\n')
                binary.chmod(0o700)
                result = subprocess.run([sys.executable, str(checker), '--run', str(binary)],
                                        capture_output=True, text=True)
                self.assertEqual(result.returncode, expected, result.stderr)
                if expected == 2:
                    self.assertIn('latency audit failed:', result.stderr)
                    self.assertNotIn('LATENCY_AUDIT ', result.stderr)


if __name__ == '__main__':
    unittest.main()
