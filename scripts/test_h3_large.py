"""Receipt mutations must fail even when completion totals appear plausible."""
import copy
import unittest

from check_h3_large import BODY, CASES, audit_native, audit_peer


def ledger(case='complete', requests=8):
    target = BODY - 1 if case == 'truncated' else 32768 if case in ('reset', 'timeout') else BODY
    frames = (target + 16383) // 16384
    wire = 14 + target + frames * 5 - (2 if case == 'truncated' else 0)
    rows = [dict(stream=i * 4, case=case, body_target=target, body_queued=target,
                 data_frames=frames, peak_buffer=49181, wire_queued=wire, wire_acked=wire,
                 fin_offset=wire if case in ('complete', 'truncated') else None,
                 fin_acked=case in ('complete', 'truncated'), reset_sent=case == 'reset',
                 sender_finished=case in ('complete', 'truncated', 'reset')) for i in range(requests)]
    groups = (rows[:4], rows[4:]) if requests == 8 else (rows,)
    return dict(body=BODY, chunk=16384, buffer_limit=65536, maximum=requests, requests=requests,
                failures=[], connections=[dict(connection=n, responses=group,
                    uni=[dict(stream=i, wire_queued=1, wire_acked=1) for i in (3, 7, 11)])
                    for n, group in enumerate(groups)])


def output(case='complete', workers=2):
    completed = 8 if case == 'complete' else 0
    counts = dict(threads=workers, started=8, completed=completed, latency_samples=completed,
                  request_errors=8 - completed, connect_errors=0,
                  timeouts=8 if case in ('no-fin', 'timeout') else 0,
                  response_bytes=audit_peer(ledger(case), case, 8)['received_wire_bytes'],
                  forwarded_packets=99, dispatch_drops=0, status_2xx=completed,
                  status_3xx=0, status_4xx=0, status_5xx=0)
    for i in range(workers):
        counts.update({f'worker_{i}_started': 8 // workers,
                       f'worker_{i}_completed': completed // workers,
                       f'worker_{i}_latency_samples': completed // workers})
    return '\n'.join(f'{k}: {v}' for k, v in counts.items())


class ReceiptTests(unittest.TestCase):
    def test_all_positive_and_negative_ledgers(self):
        for case in CASES:
            with self.subTest(case=case):
                audit_peer(ledger(case), case, 8)
                for workers in (1, 2):
                    audit_native(ledger(case), case, int(case != 'complete'), output(case, workers), workers)

    def test_queue_is_not_receipt(self):
        peer = ledger()
        peer['connections'][0]['responses'][0]['wire_acked'] -= 1
        with self.assertRaisesRegex(ValueError, 'acknowledgments'):
            audit_peer(peer, 'complete', 8)

    def test_data_receipt_is_not_fin_receipt(self):
        peer = ledger()
        peer['connections'][0]['responses'][0]['fin_acked'] = False
        with self.assertRaisesRegex(ValueError, 'FIN'):
            audit_peer(peer, 'complete', 8)

    def test_each_stream_contract_is_checked(self):
        mutations = dict(case='no-fin', body_target=BODY-1, body_queued=BODY-1,
                         data_frames=127, peak_buffer=65537, wire_queued=0,
                         wire_acked=2**50, fin_offset=None, reset_sent=True, sender_finished=False)
        for field, value in mutations.items():
            with self.subTest(field=field):
                peer = ledger()
                peer['connections'][0]['responses'][-1][field] = value
                with self.assertRaises(ValueError):
                    audit_peer(peer, 'complete', 8)

    def test_missing_duplicate_and_additional_receipts(self):
        for change in ('missing', 'duplicate', 'additional'):
            peer = ledger()
            rows = peer['connections'][0]['responses']
            if change == 'missing': rows.pop()
            if change == 'duplicate': rows[-1] = copy.deepcopy(rows[0])
            if change == 'additional': rows.append(copy.deepcopy(rows[0]))
            with self.subTest(change=change), self.assertRaises(ValueError):
                audit_peer(peer, 'complete', 8)

    def test_fixture_failure_or_critical_gap(self):
        for change in ('failure', 'critical-gap', 'critical-missing', 'connection-duplicate'):
            peer = ledger()
            if change == 'failure': peer['failures'].append('callback exception')
            if change == 'critical-gap': peer['connections'][0]['uni'][0]['wire_acked'] = 0
            if change == 'critical-missing': peer['connections'][0]['uni'].pop()
            if change == 'connection-duplicate': peer['connections'].append(copy.deepcopy(peer['connections'][0]))
            with self.subTest(change=change), self.assertRaises(ValueError):
                audit_peer(peer, 'complete', 8)

    def test_missing_fin_cannot_count_as_complete(self):
        with self.assertRaises(ValueError):
            audit_native(ledger('no-fin'), 'no-fin', 0, output(), 2)

    def test_connection_concurrency_is_not_just_a_request_total(self):
        peer = ledger()
        peer['connections'][0]['responses'].extend(peer['connections'].pop()['responses'])
        with self.assertRaisesRegex(ValueError, 'two connections'):
            audit_native(peer, 'complete', 0, output(), 2)

    def test_negative_cases_cannot_have_fin_or_omit_reset(self):
        for case in ('no-fin', 'timeout', 'reset'):
            peer = ledger(case)
            peer['connections'][0]['responses'][0]['fin_acked'] = True
            with self.subTest(case=case), self.assertRaises(ValueError):
                audit_peer(peer, case, 8)
        peer = ledger('reset')
        peer['connections'][0]['responses'][0]['reset_sent'] = False
        with self.assertRaises(ValueError):
            audit_peer(peer, 'reset', 8)

    def test_counts_samples_drops_bytes_and_exit_status_are_independent(self):
        for field in ('started', 'response_bytes', 'request_errors', 'connect_errors',
                      'dispatch_drops', 'latency_samples', 'worker_0_latency_samples', 'timeouts'):
            lines = output().splitlines()
            lines = [f'{field}: 17' if line.startswith(field + ': ') else line for line in lines]
            with self.subTest(field=field), self.assertRaises(ValueError):
                audit_native(ledger(), 'complete', 0, '\n'.join(lines), 2)
        with self.assertRaises(ValueError):
            audit_native(ledger(), 'complete', 1, output(), 2)


if __name__ == '__main__':
    unittest.main()
