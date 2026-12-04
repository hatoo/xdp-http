#!/usr/bin/env python3
"""Independent HTTP/2 fixture (test-only dependency: hyper-h2==4.3.0)."""
import argparse
import socketserver
import h2.config
import h2.connection
import h2.events
import hpack


CONTINUATION_VALUE = '0123456789abcdef' * 1600
CONTINUATION_BYTES = CONTINUATION_VALUE.encode('ascii')
# Python HPACK encodes this long value using repeated big-integer shifts. Cache
# that one immutable result before accepting clients, so simultaneous requests
# exercise fragmented headers rather than waiting behind repeated fixture work.
CONTINUATION_HUFFMAN = hpack.Encoder().huffman_coder.encode(CONTINUATION_BYTES)


class FixtureHuffman:
    def __init__(self, encoder):
        self.encoder = encoder

    def encode(self, value):
        if value == CONTINUATION_BYTES:
            return CONTINUATION_HUFFMAN
        return self.encoder.encode(value)


METADATA_PATHS = (
    '/length-103', '/length-204', '/length-trailer', '/length-continuation',
    '/length-mixed', '/valid-204', '/valid-304',
)

REUSE_PATHS = ('/cache-repeat', '/cache-changing', '/cache-large', '/cache-phases')


def reuse_response(conn, sid, path):
    """Exercise stateless metadata hits, misses, bypass and later re-admission."""
    if path not in REUSE_PATHS:
        return False
    sequence = sid // 2
    changing = path == '/cache-changing' or (path == '/cache-phases' and 64 <= sequence % 192 < 128)
    value = f'{sequence:08x}' if changing else 'constant'
    if path == '/cache-large':
        value = '0123456789abcdef' * 8
    # Sensitive/never-indexed fields are legal with a zero dynamic table and
    # have no encoder-state dependency. The ordinary fixture still exercises
    # hyper-h2's default incremental representations.
    fields = [(':status', '200'), ('content-length', '13'), ('x-fixture', value)]
    conn.send_headers(sid, [hpack.NeverIndexedHeaderTuple(*field) for field in fields])
    conn.send_data(sid, b'hello world!!', end_stream=True)
    return True


def metadata_response(conn, sid, path):
    """Use independent hyper-h2/HPACK framing, including deliberately bad fields."""
    if path not in METADATA_PATHS:
        return False
    if path == '/valid-204':
        conn.send_headers(sid, [(':status', '204')], end_stream=True)
    elif path == '/valid-304':
        conn.send_headers(sid, [(':status', '304'), ('content-length', '13')], end_stream=True)
    elif path == '/length-103':
        conn.send_headers(sid, [(':status', '103'), ('content-length', '0')])
        conn.send_headers(sid, [(':status', '200'), ('content-length', '0')], end_stream=True)
    elif path in ('/length-204', '/length-continuation'):
        headers = [(':status', '204'), ('content-length', '0')]
        if path == '/length-continuation':
            headers.append(('x-fixture', CONTINUATION_VALUE))
        conn.send_headers(sid, headers, end_stream=True)
    else:
        good = path == '/length-mixed' and sid % 4 == 3
        conn.send_headers(sid, [(':status', '200'), ('content-length', '13')])
        conn.send_data(sid, b'hello world!!', pad_length=2, end_stream=good)
        if not good:
            conn.send_headers(sid, [('content-length', '0')], end_stream=True)
    return True


class Handler(socketserver.BaseRequestHandler):
    def handle(self):
        conn = h2.connection.H2Connection(config=h2.config.H2Configuration(client_side=False, header_encoding='utf-8'))
        conn.encoder.huffman_coder = FixtureHuffman(conn.encoder.huffman_coder)
        conn.initiate_connection()
        pending = {}
        try:
            self.request.sendall(conn.data_to_send())
            while data := self.request.recv(65536):
                for event in conn.receive_data(data):
                    if isinstance(event, h2.events.RequestReceived):
                        path = dict(event.headers)[':path']
                        sid = event.stream_id
                        if metadata_response(conn, sid, path):
                            continue
                        if reuse_response(conn, sid, path):
                            continue
                        if path == '/stall':
                            continue
                        if path == '/reset':
                            conn.reset_stream(sid, error_code=2)
                            continue
                        size = 2 * 1024 * 1024 if path == '/large' else 13
                        if path == '/interim':
                            conn.send_headers(sid, [(':status', '103'), ('link', '</style.css>')])
                        headers = [(':status', '200'), ('content-length', str(size)), ('content-type', 'text/plain')]
                        if path == '/continuation':
                            # Force a CONTINUATION even after Huffman compression.
                            headers += [('x-fixture', CONTINUATION_VALUE)]
                        conn.send_headers(sid, headers)
                        if path == '/truncated':
                            # hyper-h2 permits a local application to emit a short
                            # body; the client must check content-length itself.
                            conn.send_data(sid, b'short', end_stream=True)
                        else:
                            pending[sid] = [size, path == '/trailers']
                    elif isinstance(event, h2.events.StreamReset):
                        pending.pop(event.stream_id, None)
                # Round-robin body chunks: exercise multiplexing, connection and
                # stream flow control, and trailers on an independent stack.
                while pending:
                    progressed = False
                    for sid, state in list(pending.items()):
                        n = min(state[0], conn.local_flow_control_window(sid), conn.max_outbound_frame_size)
                        if n <= 0:
                            continue
                        state[0] -= n
                        end = state[0] == 0
                        conn.send_data(sid, b'x' * n, end_stream=end and not state[1])
                        if end:
                            if state[1]:
                                conn.send_headers(sid, [('x-finished', 'yes')], end_stream=True)
                            del pending[sid]
                        progressed = True
                    if not progressed:
                        break
                output = conn.data_to_send()
                if output:
                    self.request.sendall(output)
        except (OSError, h2.exceptions.H2Error):
            return


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--host', default='198.18.0.2')
    parser.add_argument('--port', type=int, default=8080)
    args = parser.parse_args()
    class Server(socketserver.ThreadingTCPServer):
        allow_reuse_address = True
        daemon_threads = True
    with Server((args.host, args.port), Handler) as server:
        print(server.server_address[1], flush=True)
        server.serve_forever()
