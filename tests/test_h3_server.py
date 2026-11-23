"""The independent partial-write oracle requires exact bytes and FIN."""
import importlib.util
import sys
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import Mock
from aioquic.h3.events import DataReceived, HeadersReceived

spec = importlib.util.spec_from_file_location('h3_server', Path(__file__).resolve().parents[1] / 'scripts/h3_server.py')
fixture = importlib.util.module_from_spec(spec)
sys.path.insert(0, str(Path(spec.origin).parent))
spec.loader.exec_module(fixture)


class RequestOracleTests(unittest.TestCase):
    def run_events(self, events):
        http = Mock()
        http.handle_event.side_effect = [[event] for event in events]
        server = SimpleNamespace(http=http, request_checks={}, transmit=Mock())
        states = []
        for _ in events:
            fixture.Server.quic_event_received(server, object())
            states.append((http.send_headers.call_count, http.send_data.call_count))
        return server, states

    def headers(self, values, ended=False):
        return HeadersReceived(headers=[(b':path', b'/check-request')] +
                               [(b'x-write-check', v) for v in values],
                               stream_id=0, stream_ended=ended)

    def assert_status(self, server, expected):
        self.assertEqual(server.http.send_headers.call_args.args,
                         (0, [(b':status', expected), (b'content-length', b'13')]))
        server.http.send_data.assert_called_once_with(0, b'x' * 13, end_stream=True)
        self.assertEqual(server.request_checks, {})

    def test_header_fin_validates_exact_value(self):
        server, states = self.run_events([self.headers([b'0123456789abcdef' * 64], True)])
        self.assertEqual(states, [(1, 1)])
        self.assert_status(server, b'200')

    def test_separate_fin_is_required_before_success(self):
        server, states = self.run_events([
            self.headers([b'0123456789abcdef' * 64]),
            DataReceived(data=b'', stream_id=0, stream_ended=False),
            DataReceived(data=b'', stream_id=0, stream_ended=True),
        ])
        self.assertEqual(states, [(0, 0), (0, 0), (1, 1)])
        self.assert_status(server, b'200')

    def test_missing_truncated_corrupt_and_duplicate_values_fail(self):
        value = b'0123456789abcdef' * 64
        for values in [[], [value[:-1]], [b'x' + value[1:]], [value, value]]:
            with self.subTest(values=values):
                server, _ = self.run_events([self.headers(values, True)])
                self.assert_status(server, b'400')

    def test_unexpected_body_fails_even_if_fin_arrives_later(self):
        server, states = self.run_events([
            self.headers([b'0123456789abcdef' * 64]),
            DataReceived(data=b'x', stream_id=0, stream_ended=False),
            DataReceived(data=b'', stream_id=0, stream_ended=True),
        ])
        self.assertEqual(states, [(0, 0), (0, 0), (1, 1)])
        self.assert_status(server, b'400')


if __name__ == '__main__':
    unittest.main()
