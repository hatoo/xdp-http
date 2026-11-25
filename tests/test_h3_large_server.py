"""Exercise real aioquic sender ACK callbacks, buffering and negative fixtures."""
from pathlib import Path
import sys
import unittest
from unittest.mock import Mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
from aioquic.quic.packet_builder import QuicDeliveryState
from aioquic.quic.stream import QuicStream
from h3_large_server import BODY, BUFFER_LIMIT, CASES, Response, body


class PumpTests(unittest.TestCase):
    def exercise(self, case):
        quic = Mock()
        stream = QuicStream(stream_id=4)
        quic._streams = {4: stream}
        quic.send_stream_data.side_effect = lambda sid, data, end_stream=False: stream.sender.write(data, end_stream)
        quic.reset_stream.side_effect = lambda sid, error: stream.sender.reset(error)
        protocol = Mock(_quic=quic)
        response = Response(protocol, 4, case)
        response.pump()
        first = response.snapshot()
        self.assertLess(first['body_queued'], BODY)
        self.assertEqual(first['wire_acked'], 0)
        self.assertFalse(first['fin_acked'])
        pending = len(stream.sender._buffer)
        for _ in range(4): response.pump()
        self.assertEqual(len(stream.sender._buffer), pending, 'no ACK, no unbounded buffering')
        for _ in range(200):
            sender = stream.sender
            start, stop = sender._buffer_start, sender._buffer_stop
            fin = sender._buffer_fin == stop
            sender.on_data_delivery(QuicDeliveryState.LOST, start, stop, fin)
            self.assertEqual(sender._buffer_start, start, 'loss is not receipt')
            sender.on_data_delivery(QuicDeliveryState.ACKED, start, stop, fin)
            response.pump()
            self.assertLessEqual(len(sender._buffer), BUFFER_LIMIT)
            if response.body_queued == response.target and sender._buffer_start == sender._buffer_stop:
                break
        else:
            self.fail('fixture failed to make bounded progress')
        row = response.snapshot()
        self.assertEqual(row['body_queued'], response.target)
        self.assertEqual(row['wire_queued'], row['wire_acked'])
        self.assertEqual(row['fin_acked'], case in ('complete', 'truncated'))
        self.assertEqual(row['reset_sent'], case == 'reset')

    def test_all_endings_under_ack_loss_and_backpressure(self):
        for case in CASES:
            with self.subTest(case=case): self.exercise(case)

    def test_pattern_is_stream_and_offset_sensitive(self):
        self.assertEqual(body(4, 253, 8), bytes((4 + 253 + n) % 256 for n in range(8)))
        self.assertNotEqual(body(0, 0, 100), body(4, 0, 100))
        self.assertEqual(body(4, 0, 500)[37:], body(4, 37, 463))


if __name__ == '__main__':
    unittest.main()
