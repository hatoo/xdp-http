"""Independent string/field oracles and deliberately corrupted audit evidence."""
import copy
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
from h3_qpack import BASELINE_CASES, cases, decode
from smoke_qpack import audit


def evidence(name='indexed-eos', baseline=False):
    case = cases()[name]
    ok = int(baseline or case['status'] is not None)
    fields = dict(started=1, completed=ok, request_errors=1-ok, connect_errors=0,
                  timeouts=int(name == 'stall'), latency_samples=ok, threads=1,
                  dispatch_drops=0, status_2xx=ok, status_3xx=0, status_4xx=0, status_5xx=0,
                  worker_0_started=1, worker_0_completed=ok, worker_0_latency_samples=ok)
    wire = case['wire']
    return dict(case=name, workers=1, baseline=baseline, client_exit=0 if ok else 1, failures=[],
                stdout='\n'.join(f'{k}: {v}' for k, v in fields.items()), stderr='',
                peers=[dict(requests=[dict(id=0, method='GET', path='/'+name)],
                            packets=[dict(frames=[dict(frame_type='stream', stream_id=0, offset=0,
                                     length=len(wire), data=wire.hex(), fin=True)])])],
                cleanup=dict(client_reaped=True, communication_joined=True, server_closed=True, peers_closed=True))


class QpackTests(unittest.TestCase):
    def test_two_independent_oracles_and_literal_representations(self):
        import pylsqpack
        for case in cases().values():
            if case['oracle_valid']:
                decode(bytes.fromhex(case['section']))
            else:
                with self.assertRaises(pylsqpack.DecompressionFailed):
                    decode(bytes.fromhex(case['section']))
        self.assertEqual(len(BASELINE_CASES), 19)

    def test_false_success_never_passes_candidate(self):
        row = evidence(baseline=True)
        audit(row)
        row['baseline'] = False
        with self.assertRaises(ValueError):
            audit(row)
        audit(evidence())
        audit(evidence('valid-small'))

    def test_wrong_accounting_drops_and_timeouts_are_rejected(self):
        for before, after in [('latency_samples: 0', 'latency_samples: 1'),
                              ('dispatch_drops: 0', 'dispatch_drops: 1'),
                              ('request_errors: 1', 'request_errors: 0'),
                              ('timeouts: 0', 'timeouts: 1'),
                              ('connect_errors: 0', 'connect_errors: 1'),
                              ('worker_0_started: 1', 'worker_0_started: 2')]:
            row = evidence()
            row['stdout'] = row['stdout'].replace(before, after)
            with self.assertRaises(ValueError):
                audit(row)

    def test_wire_fin_cleanup_and_requests_are_required(self):
        for mutate in [lambda r: r['peers'][0]['packets'][0]['frames'][0].update(fin=False),
                       lambda r: r['peers'][0]['requests'].clear(),
                       lambda r: r['peers'][0]['packets'].clear(),
                       lambda r: r['cleanup'].update(server_closed=False),
                       lambda r: r['failures'].append('peer failure')]:
            row = evidence()
            mutate(row)
            with self.assertRaises(ValueError):
                audit(row)

    def test_reset_and_stall_are_distinct(self):
        row = evidence('reset')
        with self.assertRaises(ValueError):
            audit(row)
        row['peers'][0]['packets'][0]['frames'].append(dict(frame_type='reset_stream', stream_id=0,
            error_code=0x10c, final_size=len(cases()['reset']['wire'])))
        audit(row)
        row = evidence('stall')
        row['peers'][0]['packets'].clear()
        audit(row)

    def test_retransmitted_bytes_must_match(self):
        row = evidence()
        duplicate = copy.deepcopy(row['peers'][0]['packets'][0])
        row['peers'][0]['packets'].append(duplicate)
        audit(row)
        part = duplicate['frames'][0]
        data = bytearray.fromhex(part['data'])
        data[-1] ^= 1
        part['data'] = data.hex()
        with self.assertRaises(ValueError):
            audit(row)


if __name__ == '__main__':
    unittest.main()
