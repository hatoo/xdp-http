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
from h2_server import METADATA_PATHS, metadata_response
from h2_server import ASSEMBLY_PATHS, assembly_response
from hyperframe.frame import Frame, HeadersFrame, ContinuationFrame, DataFrame


HEADERS = [(':status', '200'), ('content-length', '13'),
           ('content-type', 'text/plain'), ('x-fixture', CONTINUATION_VALUE)]


class FixtureEncodingTests(unittest.TestCase):
    def test_assembly_phases_and_alternating_sizes_decode_independently(self):
        for path in ASSEMBLY_PATHS:
            client = h2.connection.H2Connection()
            client.initiate_connection()
            client.update_settings({h2.settings.SettingCodes.HEADER_TABLE_SIZE: 0})
            server = h2.connection.H2Connection(config=h2.config.H2Configuration(client_side=False))
            server.encoder.huffman_coder = FixtureHuffman(server.encoder.huffman_coder)
            server.initiate_connection()
            server.receive_data(client.data_to_send())
            client.receive_data(server.data_to_send())
            for sid in range(1, 65, 2):
                client.send_headers(sid, [(':method', 'GET'), (':scheme', 'http'),
                                         (':authority', 'localhost'), (':path', path)], end_stream=True)
                server.receive_data(client.data_to_send())
                self.assertTrue(assembly_response(server, sid, path))
                output = server.data_to_send()
                wire = memoryview(output)
                blocks, block, continuations = [], b'', 0
                while wire:
                    frame, size = Frame.parse_frame_header(wire[:9])
                    frame.parse_body(wire[9:9 + size])
                    wire = wire[9 + size:]
                    if isinstance(frame, (HeadersFrame, ContinuationFrame)):
                        block += frame.data
                        continuations += isinstance(frame, ContinuationFrame)
                        if 'END_HEADERS' in frame.flags:
                            self.assertLessEqual(len(block), 32768)
                            blocks.append(hpack.Decoder().decode(block))
                            block = b''
                self.assertFalse(block)
                large = ('x-fixture', CONTINUATION_VALUE)
                normal = [(':status', '200'), ('content-length', '13')]
                if path == '/continuation-trailers':
                    self.assertEqual(blocks, [[(':status', '103'), large], normal + [large], [large]])
                    self.assertEqual(continuations, 3)
                else:
                    self.assertEqual(blocks, [normal + ([large] if sid % 4 == 1 else [])])
                    self.assertEqual(continuations, int(sid % 4 == 1))
                events = client.receive_data(output)
                self.assertEqual(sum(isinstance(e, h2.events.StreamEnded) for e in events), 1)
                self.assertEqual(b''.join(e.data for e in events if isinstance(e, h2.events.DataReceived)),
                                 b'hello world!!')

    def test_metadata_fixture_wire_is_independently_decodable(self):
        for path in METADATA_PATHS:
            client = h2.connection.H2Connection()
            client.initiate_connection()
            client.update_settings({h2.settings.SettingCodes.HEADER_TABLE_SIZE: 0})
            for sid in [1, 3]:
                client.send_headers(sid, [(':method', 'GET'), (':scheme', 'http'),
                                         (':authority', 'localhost'), (':path', path)], end_stream=True)
            server = h2.connection.H2Connection(config=h2.config.H2Configuration(client_side=False))
            server.initiate_connection()
            server.receive_data(client.data_to_send())
            server.data_to_send()
            decoder = hpack.Decoder()
            for sid in [1, 3]:
                self.assertTrue(metadata_response(server, sid, path))
                wire = memoryview(server.data_to_send())
                blocks, block, body, continuations, endings = [], b'', b'', 0, 0
                while wire:
                    frame, size = Frame.parse_frame_header(wire[:9])
                    frame.parse_body(wire[9:9 + size])
                    wire = wire[9 + size:]
                    self.assertEqual(frame.stream_id, sid)
                    endings += 'END_STREAM' in frame.flags
                    if isinstance(frame, (HeadersFrame, ContinuationFrame)):
                        continuations += isinstance(frame, ContinuationFrame)
                        block += frame.data
                        if 'END_HEADERS' in frame.flags:
                            blocks.append(decoder.decode(block))
                            block = b''
                    elif isinstance(frame, DataFrame):
                        body += frame.data
                self.assertFalse(block)
                self.assertEqual(endings, 1)
                if path == '/length-103':
                    self.assertEqual(blocks, [[(':status', '103'), ('content-length', '0')],
                                              [(':status', '200'), ('content-length', '0')]])
                elif path in ('/length-204', '/length-continuation'):
                    self.assertEqual(blocks[0][:2], [(':status', '204'), ('content-length', '0')])
                    self.assertEqual(bool(continuations), path == '/length-continuation')
                    if continuations:
                        self.assertEqual(blocks[0][2], ('x-fixture', CONTINUATION_VALUE))
                elif path == '/valid-204':
                    self.assertEqual(blocks, [[(':status', '204')]])
                elif path == '/valid-304':
                    self.assertEqual(blocks, [[(':status', '304'), ('content-length', '13')]])
                else:
                    expected = [[(':status', '200'), ('content-length', '13')]]
                    if path != '/length-mixed' or sid == 1:
                        expected.append([('content-length', '0')])
                    self.assertEqual(blocks, expected)
                    self.assertEqual(body, b'hello world!!')
                if path not in ('/length-trailer', '/length-mixed'):
                    self.assertEqual(body, b'')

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
