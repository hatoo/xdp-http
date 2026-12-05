#!/usr/bin/env python3
"""Independent aioquic wire oracle for the bounded Quinn timing peer."""
import argparse
import asyncio
import json
from pathlib import Path
import ssl
import subprocess
import time

from aioquic.asyncio import QuicConnectionProtocol, connect
from aioquic.buffer import Buffer
from aioquic.quic.configuration import QuicConfiguration
from aioquic.quic.events import StreamDataReceived, StreamReset
import pylsqpack


def audit_wire(streams, count, mode):
    accepted = count // 2 if mode == 'half' else count
    if set(streams) != {3} | set(range(0, accepted * 4, 4)):
        raise ValueError('missing accepted stream or data on rejected/extra stream')
    control = streams[3]
    if control['fin']:
        raise ValueError('critical control stream closed')
    buf = Buffer(data=bytes.fromhex(control['wire']))
    if buf.pull_uint_var() != 0:
        raise ValueError('wrong control stream type')
    frames = []
    while not buf.eof():
        kind = buf.pull_uint_var()
        frames.append((kind, buf.pull_bytes(buf.pull_uint_var())))
    if len(frames) != 2 or frames[0] != (4, b'') or frames[1][0] != 7:
        raise ValueError('unexpected control frame sequence')
    cutoff = Buffer(data=frames[1][1])
    if cutoff.pull_uint_var() != accepted * 4 or not cutoff.eof():
        raise ValueError('incorrect GOAWAY cutoff')
    decoder = pylsqpack.Decoder(0, 0)
    for sid in range(0, accepted * 4, 4):
        stream = streams[sid]
        if not stream['fin']:
            raise ValueError('missing response FIN')
        buf = Buffer(data=bytes.fromhex(stream['wire']))
        if buf.pull_uint_var() != 1:
            raise ValueError('missing HEADERS')
        _, headers = decoder.feed_header(sid, buf.pull_bytes(buf.pull_uint_var()))
        if headers != [(b':status', b'200'), (b'content-length', b'13')]:
            raise ValueError('incorrect independent QPACK decode')
        if buf.pull_uint_var() != 0 or buf.pull_uint_var() != 13:
            raise ValueError('incorrect DATA header')
        if buf.pull_bytes(13) != b'x' * 13 or not buf.eof():
            raise ValueError('incorrect/trailing response body')
    return dict(requests=count, completed=accepted, cancelled=count-accepted,
                response_bytes=sum(len(bytes.fromhex(v['wire'])) for k, v in streams.items() if k != 3))


class Oracle(QuicConnectionProtocol):
    def __init__(self, *args, count, mode, **kwargs):
        super().__init__(*args, **kwargs)
        self.count, self.mode = count, mode
        self.streams = {}
        self.done = asyncio.get_running_loop().create_future()

    def quic_event_received(self, event):
        if isinstance(event, StreamReset) and not self.done.done():
            self.done.set_exception(ValueError('unexpected RESET_STREAM'))
        if not isinstance(event, StreamDataReceived):
            return
        stream = self.streams.setdefault(event.stream_id, dict(wire='', fin=False))
        if stream['fin'] or len(stream['wire']) + len(event.data) * 2 > 512:
            if not self.done.done():
                self.done.set_exception(ValueError('data beyond FIN or bounded wire size'))
            return
        stream['wire'] += event.data.hex()
        stream['fin'] = event.end_stream
        accepted = self.count // 2 if self.mode == 'half' else self.count
        if (not self.done.done() and 3 in self.streams
                and sum(v['fin'] for k, v in self.streams.items() if k != 3) >= accepted):
            try:
                result = audit_wire(self.streams, self.count, self.mode)
            except (ValueError, BufferError):
                # Control may arrive after the accepted FINs; final audit still
                # rejects any invalid frame or missing byte at the deadline.
                return
            self.done.set_result(result)

    def start(self):
        for sid, wire in [(2, b'\0\x04\0'), (6, b'\x02'), (10, b'\x03')]:
            self._quic.send_stream_data(sid, wire)
        for sid in range(0, self.count * 4, 4):
            self._quic.send_stream_data(sid, b'\x01\x10\0\0\xd1\xd7\x50\x09localhost\xc1', end_stream=True)
        self.transmit()


async def exchange(address, count, mode):
    config = QuicConfiguration(is_client=True, alpn_protocols=['h3'], server_name='localhost',
                               max_data=4 << 20, max_stream_data=256)
    config.verify_mode = ssl.CERT_NONE
    host, port = address.rsplit(':', 1)
    async with connect(host, int(port), configuration=config,
                       create_protocol=lambda *a, **kw: Oracle(*a, count=count, mode=mode, **kw)) as client:
        client.start()
        try:
            await asyncio.wait_for(client.done, 20)
            # Give queued packets a round trip before the final strict audit.
            # This is oracle-only work, absent from the measured peer.
            await asyncio.wait_for(client.ping(), 5)
            await asyncio.wait_for(client.ping(), 5)
            counts = audit_wire(client.streams, count, mode)
            result = dict(streams=client.streams, counts=counts, passed=True)
        except Exception as error:
            result = dict(streams=client.streams, passed=False, failure=repr(error))
    if result['passed']:
        # Include any data delivered while the connection was closing.
        try:
            result['counts'] = audit_wire(result['streams'], count, mode)
        except Exception as error:
            result.update(passed=False, failure=repr(error))
    return result


def run(args):
    args.output.mkdir(parents=True, exist_ok=False)
    ready, stop, events = [args.output / name for name in ('ready', 'stop', 'events.jsonl')]
    command = [str(args.peer), '--streams', str(args.streams), '--mode', args.mode,
               '--ready', str(ready), '--stop', str(stop), '--events', str(events)]
    with (args.output / 'peer.log').open('x') as log:
        peer = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT)
        result = None
        try:
            deadline = time.monotonic() + 10
            while not ready.exists() or not ready.read_text().strip():
                if peer.poll() is not None or time.monotonic() > deadline:
                    raise ValueError('peer failed to become ready')
                time.sleep(.01)
            result = asyncio.run(exchange(ready.read_text().strip(), args.streams, args.mode))
        finally:
            stop.touch(exist_ok=False)
            try:
                peer.wait(timeout=10)
            except subprocess.TimeoutExpired:
                peer.kill()
                peer.wait()
                raise
    result.update(command=command, peer_exit=peer.returncode)
    (args.output / 'wire.json').write_text(json.dumps(result, indent=2) + '\n')
    if peer.returncode or not result['passed']:
        raise ValueError('peer or wire audit failed; see preserved logs and wire.json')
    print(json.dumps(result['counts']))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--peer', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--streams', type=int, choices=(8, 512, 4096), default=8)
    parser.add_argument('--mode', choices=('half', 'empty'), default='half')
    run(parser.parse_args())
