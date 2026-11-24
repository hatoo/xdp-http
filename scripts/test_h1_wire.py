#!/usr/bin/env python3
import copy
import hashlib
import json
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
import unittest

from h1_wire_server import CASES, CONNECTIONS, HOLD_SECONDS, LIMIT, large_headers
from smoke_h1_wire import audit


def evidence(name, workers=2, samples=True):
    case = CASES[name]
    success = case.outcome == 'success'
    counts = dict(started=4, completed=4 if success else 0,
                  request_errors=0 if success else 4, connect_errors=0,
                  timeouts=4 if case.outcome == 'timeout' else 0,
                  response_bytes=len(case.wire) * 4, threads=workers,
                  dispatch_drops=0, forwarded_packets=17,
                  status_2xx=4 if success else 0, status_3xx=0, status_4xx=0, status_5xx=0)
    for i in range(workers):
        counts[f'worker_{i}_started'] = 4 // workers
        counts[f'worker_{i}_completed'] = 4 // workers if success else 0
        if samples:
            counts[f'worker_{i}_latency_samples'] = 4 // workers if success else 0
    if samples:
        counts['latency_samples'] = counts['completed']
    events = [dict(peer=['198.18.0.1', 20000 + i], path='/' + name, error=None,
                   sent=len(case.wire), acknowledged=len(case.wire),
                   wire_sha256=hashlib.sha256(case.wire).hexdigest(),
                   parts=list(map(len, case.parts)), ending=case.ending,
                   hold_seconds=HOLD_SECONDS, request_bytes=100) for i in range(4)]
    return counts, events


def report(counts):
    return ''.join(f'{key}: {value}\n' for key, value in counts.items())


class OracleTests(unittest.TestCase):
    def test_all_cases_with_and_without_explicit_samples(self):
        for name, case in CASES.items():
            for workers in (1, 2):
                for samples in (False, True):
                    with self.subTest(name=name, workers=workers, samples=samples):
                        counts, events = evidence(name, workers, samples)
                        row = audit(name, int(case.outcome != 'success'), report(counts), events, workers, samples)
                        self.assertEqual(row['explicit_samples'], counts.get('latency_samples'))

    def test_all_negative_cases_reject_false_success_and_wrong_failure(self):
        for name, case in CASES.items():
            counts, events = evidence(name)
            status = int(case.outcome != 'success')
            for wrong in (-9, 2, 1 - status):
                with self.subTest(name=name, wrong=wrong), self.assertRaises(ValueError):
                    audit(name, wrong, report(counts), events, 2)

    def test_missing_negative_duplicate_unsigned_counts(self):
        counts, events = evidence('ordinary')
        for key in counts:
            for value in (None, -1, '1.0', 'NaN'):
                broken = dict(counts)
                if value is None:
                    del broken[key]
                else:
                    broken[key] = value
                with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                    audit('ordinary', 0, report(broken), events, 2, True)
        with self.assertRaises(ValueError):
            audit('ordinary', 0, report(counts) + 'completed: 4\n', events, 2)

    def test_accounting_faults_and_incomplete_final_drain(self):
        counts, events = evidence('ordinary')
        for key in counts.keys() - {'forwarded_packets'}:
            broken = dict(counts)
            broken[key] += 1
            with self.subTest(key=key), self.assertRaises(ValueError):
                audit('ordinary', 0, report(broken), events, 2, True)

    def test_per_worker_sample_errors_cannot_cancel(self):
        counts, events = evidence('ordinary')
        counts['worker_0_latency_samples'] -= 1
        counts['worker_1_latency_samples'] += 1
        with self.assertRaises(ValueError):
            audit('ordinary', 0, report(counts), events, 2, True)

    def test_samples_are_never_inferred(self):
        counts, events = evidence('ordinary', samples=False)
        self.assertIsNone(audit('ordinary', 0, report(counts), events, 2)['explicit_samples'])
        with self.assertRaises(ValueError):
            audit('ordinary', 0, report(counts), events, 2, True)

    def test_wrong_error_class_is_rejected(self):
        for name in ('reset', 'timeout-partial', 'malformed'):
            counts, events = evidence(name)
            counts['timeouts'] = 0 if counts['timeouts'] else 4
            with self.subTest(name=name), self.assertRaises(ValueError):
                audit(name, 1, report(counts), events, 2)

    def test_missing_duplicate_or_wrong_peer(self):
        counts, events = evidence('fragmented')
        for broken in (events[:-1], events + events[:1], [events[0]] * 4):
            with self.assertRaises(ValueError):
                audit('fragmented', 0, report(counts), broken, 2)

    def test_wire_ledger_faults(self):
        counts, events = evidence('reset-partial')
        faults = dict(path='/ordinary', error='fixture failed', sent=1,
                      acknowledged=0, wire_sha256='0' * 64, parts=[1], ending='fin',
                      hold_seconds=0, request_bytes=0)
        for key, value in faults.items():
            broken = copy.deepcopy(events)
            broken[0][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                audit('reset-partial', 1, report(counts), broken, 2)

    def test_exact_header_boundaries_and_large_body(self):
        for n in (LIMIT - 1, LIMIT, LIMIT + 1):
            header = large_headers(n)
            self.assertEqual(len(header), n)
            self.assertTrue(header.endswith(b'\r\n\r\n'))
        for name, n in (('header-near-limit', LIMIT - 1), ('header-limit', LIMIT)):
            wire = CASES[name].wire
            self.assertEqual(wire.index(b'\r\n\r\n') + 4, n)
            self.assertEqual(len(wire) - n, 131071)


class SocketFixtureTests(unittest.TestCase):
    def test_real_tcp_wire_fin_reset_and_ledger(self):
        # Exercise the real stdlib peer, independent of the AF_XDP client. These
        # checks validate fixture behavior and are not native client evidence.
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            ready, events = root / 'ready', root / 'events'
            log = (root / 'peer.log').open('w')
            peer = subprocess.Popen([sys.executable, str(Path(__file__).with_name('h1_wire_server.py')),
                                     '--host', '127.0.0.1', '--port', '0', '--ready-file', str(ready),
                                     '--events-file', str(events)], stdout=log, stderr=log)
            try:
                deadline = time.monotonic() + 5
                while not ready.exists():
                    self.assertIsNone(peer.poll())
                    self.assertLess(time.monotonic(), deadline)
                    time.sleep(.01)
                port = int(ready.read_text())
                for name, case in CASES.items():
                    with self.subTest(name=name):
                        client = socket.create_connection(('127.0.0.1', port), timeout=5)
                        client.sendall(f'GET /{name} HTTP/1.1\r\nHost: fixture\r\n\r\n'.encode())
                        received, reset = b'', False
                        with client:
                            while True:
                                try:
                                    data = client.recv(65536)
                                except ConnectionResetError:
                                    reset = True
                                    break
                                if not data:
                                    break
                                received += data
                                if case.ending == 'wait' and len(received) == len(case.wire):
                                    break
                        self.assertEqual(received, case.wire)
                        self.assertEqual(reset, case.ending == 'reset')
            finally:
                peer.terminate()
                try:
                    peer.wait(timeout=8)
                except subprocess.TimeoutExpired:
                    peer.kill()
                    peer.wait()
                    raise
                log.close()
            self.assertEqual(peer.returncode, 0, (root / 'peer.log').read_text())
            rows = [json.loads(line) for line in events.read_text().splitlines()]
            self.assertEqual(len(rows), len(CASES))
            for row in rows:
                case = CASES[row['path'][1:]]
                self.assertIsNone(row['error'], row)
                self.assertEqual(row['sent'], len(case.wire))
                self.assertEqual(row['acknowledged'], len(case.wire))
                self.assertEqual(row['wire_sha256'], hashlib.sha256(case.wire).hexdigest())


if __name__ == '__main__':
    unittest.main()
