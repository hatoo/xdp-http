"""Independent wire decoding and falsified-ledger regression cases."""
import copy
import asyncio
from pathlib import Path
import sys
import unittest
from unittest.mock import AsyncMock, patch
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
from aioquic.buffer import Buffer
import pylsqpack
from h3_goaway import CASES, Peer, goaway, response, varint
from smoke_goaway import audit


def frame(sid, data, fin=False):
    return dict(frame_type='stream', stream_id=sid, offset=0, length=len(data), data=data.hex(), fin=fin)


def evidence(name='large', workers=1):
    case = CASES[name]
    fields = dict(threads=workers, started=len(case.ids)*workers, completed=case.completed*workers,
                  latency_samples=case.completed*workers, request_errors=(len(case.ids)-case.completed)*workers,
                  timeouts=int(case.ending == 'timeout')*workers, connect_errors=0, dispatch_drops=0,
                  forwarded_packets=0, response_bytes=1000000, status_2xx=case.completed*workers,
                  status_3xx=0, status_4xx=0, status_5xx=0)
    peers = []
    for i in range(workers):
        fields.update({f'worker_{i}_started': len(case.ids), f'worker_{i}_completed': case.completed,
                       f'worker_{i}_latency_samples': case.completed})
        frames = [frame(3, b'\x00\x04\x00' + b''.join(goaway(n) for n in case.cutoffs))]
        for sid in case.ids:
            wire = response(13 if case.sparse and sid == 4 else case.body)
            if sid not in case.accepted:
                if case.partial and sid == 12:
                    frames.append(frame(sid, response(13)[:-7]))
            elif sid == 0 and case.ending != 'fin':
                frames.append(frame(sid, wire[:-7]))
                if case.ending == 'reset':
                    frames.append(dict(frame_type='reset_stream', stream_id=sid, error_code=0x10c,
                                       final_size=len(wire)-7))
            else:
                frames.append(frame(sid, wire, True))
        peers.append(dict(requests=[dict(id=sid, method='GET', path='/'+name) for sid in case.ids],
                          control=3, sent_goaway=True, packets=[dict(frames=frames)]))
    return dict(case=name, workers=workers, failures=[], peers=peers,
                client_exit=int(case.completed == 0), stdout='\n'.join(f'{k}: {v}' for k, v in fields.items()),
                cleanup=dict(client_reaped=True, communication_joined=True, tasks_joined=True,
                             server_closed=True, peers_closed=True))


class GoawayTests(unittest.TestCase):
    def test_small_accepted_responses_are_flushed_together(self):
        async def run():
            pending, batches = [], []

            def send(sid, data, end_stream=False):
                pending.append((sid, data, end_stream))

            def flush():
                batches.append(pending[:])
                pending.clear()

            peer = SimpleNamespace(case=CASES['half'], started=0,
                                   http=SimpleNamespace(_local_control_stream_id=3),
                                   _quic=SimpleNamespace(send_stream_data=send), transmit=flush)
            with patch('h3_goaway.asyncio.sleep', new=AsyncMock()):
                await Peer.answer(peer)
            self.assertEqual(batches, [[(3, goaway(16), False)],
                                      [(sid, response(13), True) for sid in (0, 4, 8, 12)]])
        asyncio.run(run())

    def test_literal_wire_decodes_with_independent_libraries(self):
        for size in (13, 32768):
            wire = Buffer(data=response(size))
            self.assertEqual(wire.pull_uint_var(), 1)
            block = wire.pull_bytes(wire.pull_uint_var())
            _, fields = pylsqpack.Decoder(0, 0).feed_header(0, block)
            self.assertEqual(fields, [(b':status', b'200'), (b'content-length', str(size).encode())])
            self.assertEqual(wire.pull_uint_var(), 0)
            self.assertEqual(wire.pull_uint_var(), size)
            self.assertEqual(wire.pull_bytes(size), b'x'*size)
            self.assertTrue(wire.eof())
        for value in (0, 12, 24, 32, 63, 64, 16383, 16384, 2**30-1, 2**30, 2**62-1):
            self.assertEqual(Buffer(data=varint(value)).pull_uint_var(), value)
            buf = Buffer(data=goaway(value))
            self.assertEqual(buf.pull_uint_var(), 7)
            length = buf.pull_uint_var()
            self.assertEqual(buf.pull_uint_var(), value)
            self.assertEqual(length, len(varint(value)))
            self.assertTrue(buf.eof())
        for invalid in (-1, 2**62):
            with self.assertRaises(ValueError):
                varint(invalid)

    def test_all_cases_have_exact_counts_and_expected_cancellations(self):
        for name, case in CASES.items():
            for workers in (1, 2):
                with self.subTest(name=name, workers=workers):
                    counts = audit(evidence(name, workers))
                    self.assertEqual(counts['request_errors'],
                                     counts['goaway_cancellations'] + counts['accepted_errors'])
                    self.assertEqual(counts['latency_samples'], case.completed*workers)

    def test_count_sample_status_drop_and_cleanup_corruption_is_rejected(self):
        for key in ('started', 'completed', 'request_errors', 'latency_samples', 'timeouts',
                    'connect_errors', 'dispatch_drops', 'status_2xx', 'worker_0_started',
                    'worker_0_completed', 'worker_0_latency_samples'):
            row = evidence()
            lines = row['stdout'].splitlines()
            row['stdout'] = '\n'.join(f'{key}: {int(line.split(": ")[1])+1}'
                                       if line.startswith(key+': ') else line for line in lines)
            with self.subTest(key=key), self.assertRaises(ValueError):
                audit(row)
        for key in evidence()['cleanup']:
            row = evidence()
            row['cleanup'][key] = False
            with self.subTest(key=key), self.assertRaises(ValueError):
                audit(row)

    def test_missing_goaway_fin_requests_and_unexpected_success_are_rejected(self):
        mutations = [
            lambda r: r['peers'].clear(),
            lambda r: r['peers'][0]['requests'].pop(),
            lambda r: r['peers'][0]['requests'].append(r['peers'][0]['requests'][0]),
            lambda r: r['peers'][0].update(sent_goaway=False),
            lambda r: r['peers'][0]['packets'][0]['frames'].pop(0),
            lambda r: r['peers'][0]['packets'][0]['frames'][0].update(fin=True),
            lambda r: r['peers'][0]['packets'][0]['frames'][1].update(fin=False),
            lambda r: r['peers'][0]['packets'][0]['frames'].append(frame(16, response(13), True)),
            lambda r: r['failures'].append('peer task failed'),
            lambda r: r.update(client_exit=1),
        ]
        for index, mutate in enumerate(mutations):
            row = evidence()
            mutate(row)
            with self.subTest(index=index), self.assertRaises(ValueError):
                audit(row)

    def test_fragmented_reordered_and_duplicate_emission_is_consistent(self):
        row = evidence()
        frames = row['peers'][0]['packets'][0]['frames']
        original = frames.pop(1)
        data = bytes.fromhex(original['data'])
        chunks = []
        for offset in range(0, len(data), 1200):
            part = frame(original['stream_id'], data[offset:offset+1200], offset+1200 >= len(data))
            part['offset'] = offset
            chunks.append(part)
        frames.extend(reversed(chunks))
        duplicate = copy.deepcopy(chunks[0])
        frames.append(duplicate)
        audit(row)
        duplicate['data'] = (b'!' + bytes.fromhex(duplicate['data'])[1:]).hex()
        with self.assertRaises(ValueError):
            audit(row)

    def test_accepted_reset_and_timeout_cannot_become_samples(self):
        for name in ('reset', 'timeout'):
            row = evidence(name)
            audit(row)
            row['peers'][0]['packets'][0]['frames'][1] = frame(0, response(13), True)
            with self.subTest(name=name), self.assertRaises(ValueError):
                audit(row)

    def test_goaway_bytes_inside_settings_are_not_a_goaway_frame(self):
        row = evidence()
        control = row['peers'][0]['packets'][0]['frames'][0]
        # The same GOAWAY-looking suffix is now inside an enclosing frame.
        data = bytes.fromhex(control['data'])
        swallowed = data[:2] + varint(len(data)-3) + data[3:]
        control.update(length=len(swallowed), data=swallowed.hex())
        with self.assertRaises(ValueError):
            audit(row)

    def test_completed_response_bytes_cannot_disappear(self):
        row = evidence()
        row['stdout'] = row['stdout'].replace('response_bytes: 1000000', 'response_bytes: 0')
        with self.assertRaises(ValueError):
            audit(row)


if __name__ == '__main__':
    unittest.main()
