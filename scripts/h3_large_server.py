#!/usr/bin/env python3
"""Finite, bounded H3 response fixture with an independent QUIC receipt ledger.

Pinned aioquic owns TLS, packet protection, ACKs, recovery and request decoding.
Responses use static QPACK and explicit DATA frames so their exact wire length
is independently checkable. Private sender fields are read only: queued bytes
are never reported as received, and FIN receipt requires aioquic's ACK callback.
This diagnostic peer is deliberately separate from the throughput fixture.
"""
import argparse
import asyncio
import json
import signal
import tempfile
from functools import partial
from pathlib import Path

from aioquic.asyncio import QuicConnectionProtocol, serve
from aioquic.h3.connection import H3Connection
from aioquic.h3.events import HeadersReceived
from aioquic.quic.configuration import QuicConfiguration
from aioquic.quic.events import ConnectionTerminated, ProtocolNegotiated
from cryptography import x509
from cryptography.hazmat.primitives import serialization
from h3_server import certificate

BODY = 2 * 1024 * 1024
CHUNK = 16 * 1024
BUFFER_LIMIT = 64 * 1024
CASES = ('complete', 'truncated', 'no-fin', 'reset', 'timeout')


def varint(n):
    if not 0 <= n < 1 << 30:
        raise ValueError('fixture varint out of range')
    width, tag = (1, 0) if n < 64 else (2, 0x4000) if n < 16384 else (4, 0x80000000)
    return (n | tag).to_bytes(width, 'big')


def headers():
    length = str(BODY).encode()
    # Required Insert Count=0, Delta Base=0, static :status=200,
    # literal content-length with static name index 4, no Huffman coding.
    block = b'\0\0\xd9\x54' + bytes([len(length)]) + length
    return b'\x01' + varint(len(block)) + block


def body(stream, offset, size):
    pattern = bytes((stream + offset + i) % 256 for i in range(256))
    return (pattern * ((size + 255) // 256))[:size]


class Response:
    def __init__(self, protocol, stream, case):
        self.protocol, self.stream, self.case = protocol, stream, case
        self.sender = None
        self.body_queued = 0
        self.frames = 0
        self.peak_buffer = 0
        self.reset_sent = False
        self.target = BODY - 1 if case == 'truncated' else CHUNK * 2 if case in ('reset', 'timeout') else BODY

    def pump(self):
        quic = self.protocol._quic
        if self.sender is None:
            quic.send_stream_data(self.stream, headers())
            # Keep a reference even after QUIC removes a fully retired stream.
            self.sender = quic._streams[self.stream].sender
        sender = self.sender
        while self.body_queued < self.target:
            n = min(CHUNK, self.target - self.body_queued)
            frame = b'\0' + varint(n) + body(self.stream, self.body_queued, n)
            if len(sender._buffer) + len(frame) > BUFFER_LIMIT:
                break
            end = self.body_queued + n == self.target and self.case in ('complete', 'truncated')
            quic.send_stream_data(self.stream, frame, end_stream=end)
            self.body_queued += n
            self.frames += 1
            self.peak_buffer = max(self.peak_buffer, len(sender._buffer))
        # Ensure a partial body was actually acknowledged before resetting it.
        if (self.case == 'reset' and not self.reset_sent
                and self.body_queued == self.target and sender._buffer_start == sender._buffer_stop):
            quic.reset_stream(self.stream, 0x10c)
            self.reset_sent = True
        assert len(sender._buffer) <= BUFFER_LIMIT

    def snapshot(self):
        sender = self.sender
        return dict(stream=self.stream, case=self.case, body_target=self.target,
                    body_queued=self.body_queued, data_frames=self.frames,
                    peak_buffer=self.peak_buffer, reset_sent=self.reset_sent,
                    wire_queued=sender._buffer_stop if sender else 0,
                    wire_acked=sender._buffer_start if sender else 0,
                    fin_offset=sender._buffer_fin if sender else None,
                    fin_acked=sender._acked_fin if sender else False,
                    sender_finished=sender.is_finished if sender else False)


class Ledger:
    def __init__(self, maximum, delay):
        self.maximum, self.delay = maximum, delay
        self.protocols = []
        self.requests = 0
        self.failures = []

    def snapshot(self):
        return dict(body=BODY, chunk=CHUNK, buffer_limit=BUFFER_LIMIT,
                    maximum=self.maximum, requests=self.requests, delay=self.delay,
                    failures=self.failures,
                    connections=[p.snapshot() for p in self.protocols])


class Server(QuicConnectionProtocol):
    def __init__(self, *args, ledger, **kwargs):
        super().__init__(*args, **kwargs)
        self.ledger = ledger
        if len(ledger.protocols) >= ledger.maximum:
            raise ValueError('fixture connection limit exceeded')
        self.connection_id = len(ledger.protocols)
        ledger.protocols.append(self)
        self.http = None
        self.responses = {}
        self.released = False
        self.release_timer = None
        self.closed = None

    def quic_event_received(self, event):
        if isinstance(event, ProtocolNegotiated):
            self.http = H3Connection(self._quic)
        if isinstance(event, ConnectionTerminated):
            self.closed = dict(code=event.error_code, reason=event.reason_phrase)
            if self.release_timer:
                self.release_timer.cancel()
            return
        if self.http is None or self.closed is not None:
            return
        for received in self.http.handle_event(event):
            if not isinstance(received, HeadersReceived):
                continue
            fields = dict(received.headers)
            path = fields.get(b':path', b'').decode()
            case = path.removeprefix('/large/')
            if (path != '/large/' + case or case not in CASES
                    or fields.get(b':method') != b'GET' or not received.stream_ended
                    or received.stream_id in self.responses or self.released
                    or self.ledger.requests >= self.ledger.maximum):
                self.ledger.failures.append('invalid, repeated, late or excess request: ' + path)
                self.close(error_code=0x102, reason_phrase='finite fixture rejected request')
                return
            self.ledger.requests += 1
            self.responses[received.stream_id] = Response(self, received.stream_id, case)
            if self.release_timer is None:
                self.release_timer = self._loop.call_later(self.ledger.delay, self.release)

    def release(self):
        self.released = True
        self.pump()

    def pump(self):
        if self.released and self.closed is None:
            for response in self.responses.values():
                response.pump()
            self.transmit()

    def datagram_received(self, data, addr):
        super().datagram_received(data, addr)
        self.pump()

    def snapshot(self):
        # All server unidirectional streams are long-lived H3 critical streams.
        uni = [dict(stream=s.stream_id, wire_queued=s.sender._buffer_stop,
                    wire_acked=s.sender._buffer_start)
               for s in self._quic._streams.values() if s.stream_id % 4 == 3]
        return dict(connection=self.connection_id, closed=self.closed, uni=uni,
                    responses=[r.snapshot() for r in self.responses.values()])


async def main(args):
    ledger = Ledger(args.requests, args.delay)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    # Exceptions raised by datagram callbacks are otherwise only logged by asyncio.
    def fail(_loop, context):
        ledger.failures.append(str(context.get('exception', context.get('message'))))
        stop.set()
    loop.set_exception_handler(fail)
    with tempfile.TemporaryDirectory(prefix='xdp-h3-large-') as directory:
        cert, key = certificate(directory)
        if args.certificate_file:
            args.certificate_file.write_bytes(x509.load_pem_x509_certificate(
                cert.read_bytes()).public_bytes(serialization.Encoding.DER))
        config = QuicConfiguration(is_client=False, alpn_protocols=['h3'],
                                   max_data=4 << 20, max_stream_data=1 << 20)
        config.load_cert_chain(cert, key)
        server = await serve(args.host, args.port, configuration=config,
                             create_protocol=partial(Server, ledger=ledger))
        port = server._transport.get_extra_info('sockname')[1]
        args.ready_file.write_text(str(port))
        try:
            await asyncio.wait_for(stop.wait(), timeout=30)
        finally:
            args.report.write_text(json.dumps(ledger.snapshot(), indent=2) + '\n')
            server.close()
    if ledger.failures:
        raise ValueError('; '.join(ledger.failures))


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--host', default='198.18.0.2')
    parser.add_argument('--port', type=int, default=8080)
    parser.add_argument('--ready-file', type=Path, required=True)
    parser.add_argument('--certificate-file', type=Path)
    parser.add_argument('--report', type=Path, required=True)
    parser.add_argument('--requests', type=int, choices=range(1, 33), default=8)
    parser.add_argument('--delay', type=float, default=2)
    args = parser.parse_args()
    if not 0 <= args.delay <= 5:
        parser.error('--delay must be between 0 and 5 seconds')
    asyncio.run(main(args))
