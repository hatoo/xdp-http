#!/usr/bin/env python3
"""Build-time response-only fixture for pinned hatoo/hfast (MIT licensed).

This is benchmark infrastructure, never a proposed hfast optimization. Only
HEADERS serialization changes; the existing DATA, credit and stream logic stays.
The independent hyper-h2 peer verifies the actual native server before timing.
"""
import argparse
import hashlib
import json
from pathlib import Path
import socket
import subprocess
import time

import h2.config
import h2.connection
import h2.events
import h2.settings
import hpack

# Protected squash merge of d257e30; identical tested tree. Pin a reachable
# default-branch commit so deleting the merged PR branch cannot break clones.
HFAST_REV = '8629036cb285142d65bb53fffbfbf2853797b75b'
SOURCE_SHA = '3d827be0d13aa0f79d9fde031e183d4cbc87d3379dc23470f32387ea7b5699ee'
MODES = ('whole', 'small', 'near-limit', 'alternating')
BLOCK = b'\x88\x0f\x10\x0atext/plain\x0f\x0d\x02\x31\x33'
BODY = b'Hello, World!'
FIELDS = [(b':status', b'200'), (b'content-type', b'text/plain'),
          (b'content-length', b'13')]


def padding():
    length = 32700
    for _ in range(4):
        fields = [hpack.NeverIndexedHeaderTuple(b'x-pad', b'z' * length)]
        wire = hpack.Encoder().encode(fields, huffman=False)
        if len(BLOCK) + len(wire) == 32760:
            assert hpack.Decoder().decode(BLOCK + wire, raw=True) == FIELDS + fields
            return wire, fields[0]
        length += 32760 - len(BLOCK) - len(wire)
    raise AssertionError('cannot construct near-limit field block')


def prepare(source, mode):
    """Fail closed if upstream changed or a tree has already been patched."""
    path = Path(source) / 'src/h2.rs'
    original = path.read_bytes()
    if hashlib.sha256(original).hexdigest() != SOURCE_SHA:
        raise ValueError('hfast h2.rs does not match the pinned original source')
    if mode not in MODES:
        raise ValueError(mode)
    if mode == 'whole':
        return
    text = original.decode()
    start = text.index('fn headers(out:')
    end = text.index('\n#[inline(always)]\nfn respond(', start)
    large = {'small': 'false', 'near-limit': 'true',
             'alternating': '(stream / 2) % 2 == 1'}[mode]
    replacement = '''fn headers(out: &mut Vec<u8>, stream: u32, block: &[u8]) {
    // C488 benchmark fixture only. The original hfast DATA/credit path is intact.
    const PAD: &[u8] = include_bytes!("h2-fixture-padding.bin");
    let tail: &[u8] = if LARGE { PAD } else { &[] };
    let total = block.len() + tail.len();
    out.reserve(total + 3 * FRAME_HEADER_LEN);
    let mut at = 0;
    while at < total {
        let n = if at == 0 { 8 } else { (total - at).min(16_384) };
        let kind = if at == 0 { HEADERS } else { CONTINUATION };
        let flags = if at + n == total { FLAG_END_HEADERS } else { 0 };
        out.extend_from_slice(&[(n >> 16) as u8, (n >> 8) as u8, n as u8, kind, flags]);
        out.extend_from_slice(&stream.to_be_bytes());
        let end = at + n;
        if at < block.len() {
            out.extend_from_slice(&block[at..end.min(block.len())]);
        }
        if end > block.len() {
            out.extend_from_slice(&tail[at.saturating_sub(block.len())..end - block.len()]);
        }
        at = end;
    }
}
'''.replace('LARGE', large)
    text = text[:start] + replacement + text[end:]
    # Route the original fast path through the same fixture header writer. Its
    # existing DATA bytes and every window debit stay byte-for-byte unchanged.
    start = text.index('    out.reserve(', text.index('fn respond(out:'))
    end = text.index('    let b = BODY.len()', start)
    text = text[:start] + '    headers(out, stream_id, HEADER_BLOCK);\n' + text[end:]
    (path.parent / 'h2-fixture-padding.bin').write_bytes(padding()[0])
    path.write_text(text)


class Wire:
    """Independent frame exposure ledger, in addition to hyper-h2 validation."""
    def __init__(self):
        self.pending = bytearray()
        self.blocks = {}
        self.counts = {}
        self.decoder = hpack.Decoder()
        self.frames = 0
        self.maximum_pending = 0
        self.active = None

    def feed(self, data):
        self.pending.extend(data)
        self.maximum_pending = max(self.maximum_pending, len(self.pending))
        while len(self.pending) >= 9:
            size = int.from_bytes(self.pending[:3], 'big')
            if size > 16384:
                raise ValueError('oversized fixture frame')
            if len(self.pending) < 9 + size:
                break
            kind, flags = self.pending[3:5]
            stream = int.from_bytes(self.pending[5:9], 'big')
            payload = bytes(self.pending[9:9 + size])
            del self.pending[:9 + size]
            self.frames += 1
            if self.active is not None and (kind != 9 or stream != self.active):
                raise ValueError('interleaved header block')
            if kind in (1, 9):
                if kind == 1:
                    if stream in self.blocks or flags & ~4:
                        raise ValueError('duplicate/invalid HEADERS')
                    self.blocks[stream] = bytearray()
                    self.counts[stream] = 0
                elif self.active != stream:
                    raise ValueError('orphan CONTINUATION')
                self.blocks[stream].extend(payload)
                self.counts[stream] += 1
                if len(self.blocks[stream]) > 32768:
                    raise ValueError('fixture block exceeds client bound')
                self.active = None if flags & 4 else stream

    def finish(self, mode, streams):
        if self.pending or self.active or set(self.blocks) != set(streams):
            raise ValueError('incomplete/extra response field blocks')
        for stream in streams:
            large = mode == 'near-limit' or (mode == 'alternating' and stream // 2 % 2)
            expected = FIELDS + ([padding()[1]] if large else [])
            if self.decoder.decode(bytes(self.blocks[stream]), raw=True) != expected:
                raise ValueError('incorrect response fields')
            count = 3 if large else (1 if mode == 'whole' else 2)
            if self.counts[stream] != count:
                raise ValueError('fixture did not exercise the expected assembly path')
        return dict(responses=len(streams), frames=self.frames,
                    header_frames=sum(self.counts.values()),
                    maximum_block=max(map(len, self.blocks.values())),
                    maximum_receive_buffer=self.maximum_pending)


def peer(port, mode, table_zero=False, partial=False):
    conn = h2.connection.H2Connection(h2.config.H2Configuration(client_side=True))
    conn.initiate_connection()
    settings = {h2.settings.SettingCodes.INITIAL_WINDOW_SIZE: 5 if partial else 65535}
    if table_zero:
        settings[h2.settings.SettingCodes.HEADER_TABLE_SIZE] = 0
    conn.update_settings(settings)
    streams = list(range(1, 64, 2))
    for stream in streams:
        conn.send_headers(stream, [(b':method', b'GET'), (b':scheme', b'http'),
                                  (b':authority', b'bench.test'), (b':path', b'/')],
                          end_stream=True)
    bodies = {stream: bytearray() for stream in streams}
    ended, received = set(), set()
    wire = Wire()
    with socket.create_connection(('127.0.0.1', port), timeout=5) as sock:
        sock.settimeout(5)
        sock.sendall(conn.data_to_send())
        while len(ended) < len(streams):
            data = sock.recv(65536)
            if not data:
                raise ValueError('early EOF')
            wire.feed(data)
            for event in conn.receive_data(data):
                if isinstance(event, h2.events.ResponseReceived):
                    if event.stream_id in received:
                        raise ValueError('duplicate response')
                    received.add(event.stream_id)
                elif isinstance(event, h2.events.DataReceived):
                    body = bodies[event.stream_id]
                    body.extend(event.data)
                    if not BODY.startswith(body):
                        raise ValueError('incorrect response body')
                    conn.acknowledge_received_data(event.flow_controlled_length, event.stream_id)
                    if partial and len(body) == 5:
                        conn.increment_flow_control_window(8, event.stream_id)
                elif isinstance(event, h2.events.StreamEnded):
                    if event.stream_id in ended or bodies[event.stream_id] != BODY:
                        raise ValueError('duplicate or incomplete response completion')
                    ended.add(event.stream_id)
                elif isinstance(event, (h2.events.StreamReset, h2.events.ConnectionTerminated)):
                    raise ValueError(f'unexpected protocol error: {event}')
            pending = conn.data_to_send()
            if pending:
                sock.sendall(pending)
        # A PING fence makes extra/truncated frames observable after the last body.
        conn.ping(b'C488done')
        sock.sendall(conn.data_to_send())
        fenced = False
        while not fenced:
            data = sock.recv(65536)
            if not data:
                raise ValueError('EOF before drain fence')
            wire.feed(data)
            for event in conn.receive_data(data):
                if isinstance(event, h2.events.PingAckReceived) and event.ping_data == b'C488done':
                    fenced = True
                else:
                    raise ValueError(f'unexpected event after drain: {event}')
    if received != ended:
        raise ValueError('response lifecycle mismatch')
    return dict(wire.finish(mode, streams), table_zero=table_zero, partial=partial,
                body_bytes=sum(map(len, bodies.values())))


def check(binary, mode, workers):
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        port = sock.getsockname()[1]
    process = subprocess.Popen([str(binary), '--tcp', str(port), '--quic', '0',
                                '--threads', str(workers)], stdout=subprocess.DEVNULL,
                               stderr=subprocess.DEVNULL)
    try:
        for _ in range(200):
            if process.poll() is not None:
                raise RuntimeError('fixture exited during startup')
            try:
                with socket.create_connection(('127.0.0.1', port), timeout=.1):
                    break
            except OSError:
                time.sleep(.02)
        else:
            raise TimeoutError('fixture startup')
        return [peer(port, mode, zero, partial)
                for zero in (False, True) for partial in (False, True)]
    finally:
        process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('prepare', 'check'))
    parser.add_argument('--mode', choices=MODES, required=True)
    parser.add_argument('--source', type=Path)
    parser.add_argument('--binary', type=Path)
    parser.add_argument('--workers', type=int, default=1)
    parser.add_argument('--output', type=Path)
    args = parser.parse_args()
    if args.action == 'prepare':
        prepare(args.source, args.mode)
    else:
        result = dict(mode=args.mode, workers=args.workers,
                      sha256=hashlib.sha256(args.binary.read_bytes()).hexdigest(),
                      cases=check(args.binary, args.mode, args.workers))
        args.output.write_text(json.dumps(result, indent=2) + '\n')
        print(json.dumps(result))


if __name__ == '__main__':
    main()
