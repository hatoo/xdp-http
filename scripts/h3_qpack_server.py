#!/usr/bin/env python3
"""Loopback independent QUIC fixture for the Rust client's exact-count tests."""
import argparse
import asyncio
import tempfile

from aioquic.asyncio import QuicConnectionProtocol, serve
from aioquic.h3.connection import H3Connection
from aioquic.h3.events import HeadersReceived
from aioquic.quic.configuration import QuicConfiguration
from h3_qpack import cases
from h3_server import certificate


class Peer(QuicConnectionProtocol):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.http = H3Connection(self._quic)
        self.tasks = set()

    async def answer(self, sid, case):
        await asyncio.sleep(case.get('delay', .002))
        if case is cases()['stall']:
            return
        wire = case['mixed_wire'] if case['mixed'] and (sid // 4) % 2 else case['wire']
        offset = 0
        while offset < len(wire):
            size = (1 if offset < 16 else 4096) if case['fragmented'] else len(wire)
            chunk = wire[offset:offset+size]
            offset += len(chunk)
            self._quic.send_stream_data(sid, chunk, end_stream=offset == len(wire) and not case['reset'])
            self.transmit()
            if case['fragmented']:
                await asyncio.sleep(.002)
        if case['reset']:
            self._quic.reset_stream(sid, 0x10c)
            self.transmit()

    def quic_event_received(self, event):
        for received in self.http.handle_event(event):
            if isinstance(received, HeadersReceived):
                path = dict(received.headers)[b':path'].decode().removeprefix('/')
                task = asyncio.create_task(self.answer(received.stream_id, cases()[path]))
                self.tasks.add(task)
                task.add_done_callback(self.tasks.remove)


async def main():
    cases()  # Check and cache every independent fixture before accepting peers.
    with tempfile.TemporaryDirectory() as directory:
        cert, key = certificate(directory)
        config = QuicConfiguration(is_client=False, alpn_protocols=['h3'], max_data=4 << 20, max_stream_data=1 << 20)
        config.load_cert_chain(cert, key)
        server = await serve('127.0.0.1', 0, configuration=config, create_protocol=Peer)
        print(server._transport.get_extra_info('sockname')[1], flush=True)
        try:
            await asyncio.Future()
        finally:
            server.close()


if __name__ == '__main__':
    argparse.ArgumentParser(description=__doc__).parse_args()
    asyncio.run(main())
