"""Keep cached fixture encoding identical to the independent HPACK encoder."""
import unittest
from pathlib import Path
import sys
import hpack
import h2.config
import h2.connection
import h2.events
import h2.settings

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
from h2_server import CONTINUATION_VALUE, CONTINUATION_BYTES, CONTINUATION_HUFFMAN, FixtureHuffman


HEADERS = [(':status', '200'), ('content-length', '13'),
           ('content-type', 'text/plain'), ('x-fixture', CONTINUATION_VALUE)]


class FixtureEncodingTests(unittest.TestCase):
    def test_block_bytes_and_dynamic_table_updates_match(self):
        original = hpack.Encoder()
        cached = hpack.Encoder()
        cached.huffman_coder = FixtureHuffman(cached.huffman_coder)
        decoder = hpack.Decoder()
        for capacity in [0, 4096, 0]:
            original.header_table_size = cached.header_table_size = capacity
            for headers in [HEADERS, HEADERS, HEADERS[:-1], HEADERS]:
                expected = original.encode(headers)
                actual = cached.encode(headers)
                self.assertEqual(actual, expected)
                self.assertEqual(decoder.decode(actual), headers)

    def test_only_the_fixture_value_uses_the_cache(self):
        class Delegate:
            def __init__(self):
                self.calls = []

            def encode(self, value):
                self.calls.append(value)
                return b'delegated'

        delegate = Delegate()
        cached = FixtureHuffman(delegate)
        self.assertEqual(cached.encode(CONTINUATION_BYTES), CONTINUATION_HUFFMAN)
        self.assertEqual(delegate.calls, [])
        for value in [None, b'', b'200', CONTINUATION_BYTES[:-1], CONTINUATION_BYTES + b'x']:
            self.assertEqual(cached.encode(value), b'delegated')
        self.assertEqual(len(delegate.calls), 5)
        self.assertEqual(len(CONTINUATION_BYTES), 25600)
        self.assertGreater(len(CONTINUATION_HUFFMAN), 16384)

    def test_complete_hyper_h2_response_frames_match(self):
        client = h2.connection.H2Connection()
        client.initiate_connection()
        client.update_settings({h2.settings.SettingCodes.HEADER_TABLE_SIZE: 0})
        for sid in [1, 3, 5, 7]:
            client.send_headers(sid, [(':method', 'GET'), (':scheme', 'http'),
                                     (':authority', 'localhost'), (':path', '/continuation')],
                                end_stream=True)
        request = client.data_to_send()
        outputs = []
        for use_cache in [False, True]:
            server = h2.connection.H2Connection(config=h2.config.H2Configuration(client_side=False))
            if use_cache:
                server.encoder.huffman_coder = FixtureHuffman(server.encoder.huffman_coder)
            server.initiate_connection()
            server.receive_data(request)
            for sid in [1, 3, 5, 7]:
                server.send_headers(sid, HEADERS)
                server.send_data(sid, b'x' * 13, end_stream=True)
            outputs.append(server.data_to_send())
        self.assertEqual(outputs[0], outputs[1])
        events = client.receive_data(outputs[1])
        self.assertEqual(sum(isinstance(e, h2.events.StreamEnded) for e in events), 4)
        self.assertEqual(sum(isinstance(e, h2.events.DataReceived) for e in events), 4)


if __name__ == '__main__':
    unittest.main()
