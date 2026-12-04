#!/usr/bin/env python3
"""Bounded independent GOAWAY peer; literal HTTP/3 and QPACK response bytes.

The 1.2 second hold lets a duration-one client stop submitting before GOAWAY.
This is a correctness fixture, not a throughput benchmark. aioquic is pinned
because the wire ledger and the H3 control stream ID use its private hooks.
"""
import argparse
import asyncio
from dataclasses import dataclass
from functools import partial
import tempfile

import aioquic
from aioquic.asyncio import QuicConnectionProtocol, serve
from aioquic.h3.connection import H3Connection
from aioquic.h3.events import HeadersReceived
from aioquic.quic.configuration import QuicConfiguration

from h3_server import certificate


@dataclass(frozen=True)
class Case:
    cutoffs: tuple
    sparse: bool = False
    partial: bool = False
    body: int = 13
    ending: str = 'fin'

    @property
    def ids(self):
        return tuple(range(0, 36 if self.sparse else 32, 4))

    @property
    def accepted(self):
        return tuple(sid for sid in self.ids if sid < self.cutoffs[-1])

    @property
    def completed(self):
        return len(self.accepted) - int(self.ending != 'fin')


CASES = {
    'all': Case((0,)),
    'half': Case((16,)),
    'empty': Case((32,)),
    'sparse': Case((12,), sparse=True),
    'lowering': Case((24, 24, 12), sparse=True),
    'partial': Case((12,), sparse=True, partial=True),
    'large': Case((24, 12), sparse=True, partial=True, body=32768),
    'reset': Case((12,), sparse=True, partial=True, ending='reset'),
    'timeout': Case((12,), sparse=True, partial=True, ending='timeout'),
}
HOLD_SECONDS = 1.2


def varint(value):
    for width, tag in ((1, 0), (2, 1), (4, 2), (8, 3)):
        if 0 <= value < 1 << (width * 8 - 2):
            return (value | tag << (width * 8 - 2)).to_bytes(width, 'big')
    raise ValueError('QUIC integer out of range')


def response(size):
    length = str(size).encode()
    # Required Insert Count=0, Delta Base=0, static :status 200 and a literal
    # content-length value with static name reference 4. No Huffman dependency.
    section = b'\x00\x00\xd9\x54' + bytes([len(length)]) + length
    return b'\x01' + varint(len(section)) + section + b'\x00' + varint(size) + b'x' * size


def goaway(cutoff):
    payload = varint(cutoff)
    return b'\x07' + varint(len(payload)) + payload


class Peer(QuicConnectionProtocol):
    def __init__(self, *args, peers, failures, **kwargs):
        super().__init__(*args, **kwargs)
        self.http = H3Connection(self._quic)
        self.requests = []
        self.tasks = []
        self.failures = failures
        self.case = self.name = None
        self.started = None
        self.replacement = asyncio.Event()
        self.sent_goaway = False
        self.logger = self._quic._quic_logger
        if self.logger is not None:
            encode = self.logger.encode_stream_frame
            self.logger.encode_stream_frame = lambda part, stream_id: (
                encode(part, stream_id=stream_id) | {'data': part.data.hex()})
        peers.append(self)

    async def answer(self):
        case = self.case
        if case.sparse:
            self._quic.send_stream_data(4, response(13), end_stream=True)
            self.transmit()
            # A replacement is evidence that the client processed the prior
            # completion before the cutoff, rather than merely ACKing a packet.
            await asyncio.wait_for(self.replacement.wait(), 3)
        if case.partial:
            self._quic.send_stream_data(12, response(13)[:-7])
            self.transmit()
        await asyncio.sleep(max(0, self.started + HOLD_SECONDS - asyncio.get_running_loop().time()))
        control = self.http._local_control_stream_id
        self._quic.send_stream_data(control, b''.join(goaway(n) for n in case.cutoffs))
        self.sent_goaway = True
        self.transmit()
        # Separate control from accepted FINs to exercise a real response drain.
        await asyncio.sleep(.02)
        for sid in case.accepted:
            if case.sparse and sid == 4:
                continue
            wire = response(case.body)
            if sid == 0 and case.ending != 'fin':
                self._quic.send_stream_data(sid, wire[:-7])
                self.transmit()
                if case.ending == 'reset':
                    # aioquic resets at the highest transmitted offset, so
                    # flush the partial body before emitting RESET_STREAM.
                    await asyncio.sleep(.02)
                    self._quic.reset_stream(sid, 0x10c)
                    self.transmit()
                continue
            for offset in range(0, len(wire), 4096):
                end = min(offset + 4096, len(wire))
                self._quic.send_stream_data(sid, wire[offset:end], end_stream=end == len(wire))
                if case.body > 4096:
                    self.transmit()
                    await asyncio.sleep(.002)
        # Small accepted responses fit together in a single QUIC datagram.
        # Flushing after every 24-byte response creates unnecessary packets
        # while duration-limited workers finish their shared drain.
        self.transmit()

    def completed_task(self, task):
        if not task.cancelled() and task.exception() is not None:
            self.failures.append(repr(task.exception()))

    def quic_event_received(self, event):
        try:
            for received in self.http.handle_event(event):
                if not isinstance(received, HeadersReceived):
                    continue
                fields = dict(received.headers)
                name = fields[b':path'].decode().removeprefix('/')
                if self.name is None:
                    self.name, self.case = name, CASES[name]
                    self.started = asyncio.get_running_loop().time()
                if (name != self.name or fields[b':method'] != b'GET'
                        or not received.stream_ended or received.stream_id not in self.case.ids
                        or any(r['id'] == received.stream_id for r in self.requests)):
                    raise ValueError('unexpected or duplicate request')
                self.requests.append(dict(id=received.stream_id, method='GET', path='/'+name))
                if len(self.requests) == 8:
                    if {r['id'] for r in self.requests} != set(range(0, 32, 4)):
                        raise ValueError('initial request window differs')
                    task = asyncio.create_task(self.answer())
                    self.tasks.append(task)
                    task.add_done_callback(self.completed_task)
                elif len(self.requests) == 9:
                    self.replacement.set()
        except Exception as error:
            self.failures.append(repr(error))


async def loopback():
    peers, failures = [], []
    with tempfile.TemporaryDirectory() as directory:
        cert, key = certificate(directory)
        config = QuicConfiguration(is_client=False, alpn_protocols=['h3'],
                                   max_data=4 << 20, max_stream_data=1 << 20)
        config.load_cert_chain(cert, key)
        server = await serve('127.0.0.1', 0, configuration=config,
                             create_protocol=partial(Peer, peers=peers, failures=failures))
        print(server._transport.get_extra_info('sockname')[1], flush=True)
        try:
            while True:
                await asyncio.sleep(.05)
                if failures:
                    raise ValueError(failures)
        finally:
            server.close()


if __name__ == '__main__':
    argparse.ArgumentParser(description=__doc__).parse_args()
    if aioquic.__version__ != '1.3.0':
        raise ValueError('requires aioquic==1.3.0')
    asyncio.run(loopback())
