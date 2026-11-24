#!/usr/bin/env python3
"""Independent aioquic peer for critical/unknown unidirectional closure tests.

Separate from the ordinary smoke fixture: these paths deliberately violate H3.
Only public QUIC send/reset APIs construct the closing frames. The pinned H3
implementation owns the critical stream IDs and their ordinary type prefixes.
"""
import argparse
import asyncio
import json
import tempfile
from pathlib import Path

from aioquic.asyncio import QuicConnectionProtocol, serve
from aioquic.h3.connection import H3Connection
from aioquic.h3.events import HeadersReceived
from aioquic.quic.configuration import QuicConfiguration
from aioquic.quic.events import ConnectionTerminated, ProtocolNegotiated
from h3_server import certificate


class Server(QuicConnectionProtocol):
    events_file = None

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.http = None
        self.closed_stream = False
        self.path = None

    def quic_event_received(self, event):
        if isinstance(event, ConnectionTerminated):
            if self.events_file:
                with open(self.events_file, 'a') as output:
                    output.write(json.dumps(dict(path=self.path,
                        error_code=event.error_code, reason=event.reason_phrase)) + '\n')
            return
        if isinstance(event, ProtocolNegotiated):
            self.http = H3Connection(self._quic)
        if self.http is None:
            return
        # Once this deliberately broken connection closes a critical stream,
        # do not ask H3 to emit more encoder/decoder instructions on it.
        if self.closed_stream and self.path.split('/')[2] in ('control', 'encoder', 'decoder'):
            return
        for received in self.http.handle_event(event):
            if not isinstance(received, HeadersReceived):
                continue
            path = dict(received.headers).get(b':path', b'/').decode()
            _, group, kind, ending = path.split('/')
            assert group == 'closure' and ending in ('fin', 'reset')
            self.path = path
            if not self.closed_stream:
                self.closed_stream = True
                if kind in ('control', 'encoder', 'decoder'):
                    stream = getattr(self.http, '_local_' + kind + '_stream_id')
                else:
                    stream = self._quic.get_next_available_stream_id(is_unidirectional=True)
                    # Unknown type, absent type, or incomplete two-byte type.
                    prefix = {'unknown': b'\x21', 'empty': b'', 'partial': b'\x40'}[kind]
                    self._quic.send_stream_data(stream, prefix)
                if ending == 'fin':
                    self._quic.send_stream_data(stream, b'', end_stream=True)
                else:
                    self._quic.reset_stream(stream, 0x100)
            if kind in ('unknown', 'empty', 'partial'):
                self.http.send_headers(received.stream_id,
                    [(b':status', b'200'), (b'content-length', b'13')])
                self.http.send_data(received.stream_id, b'x' * 13, end_stream=True)
        self.transmit()


async def main(args):
    Server.events_file = args.events_file
    with tempfile.TemporaryDirectory(prefix='xdp-critical-') as directory:
        cert, key = certificate(directory)
        config = QuicConfiguration(is_client=False, alpn_protocols=['h3'],
                                   max_data=4 << 20, max_stream_data=1 << 20)
        config.load_cert_chain(cert, key)
        server = await serve(args.host, args.port, configuration=config, create_protocol=Server)
        port = server._transport.get_extra_info('sockname')[1]
        print(port, flush=True)
        if args.ready_file:
            Path(args.ready_file).write_text(str(port))
        try:
            await asyncio.Future()
        finally:
            server.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--host', default='198.18.0.2')
    parser.add_argument('--port', type=int, default=8080)
    parser.add_argument('--ready-file')
    parser.add_argument('--events-file')
    asyncio.run(main(parser.parse_args()))
