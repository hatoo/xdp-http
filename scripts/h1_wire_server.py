#!/usr/bin/env python3
"""Independent, bounded stdlib HTTP/1 wire fixture (Linux TCP peer)."""
import argparse
import asyncio
from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
import signal
import socket
import struct
import time

LIMIT = 32768
CONNECTIONS = 4
HOLD_SECONDS = 1.1  # Beyond the client's one-second request-start window.
BODY = b'hello, world!'


@dataclass(frozen=True)
class Case:
    parts: tuple[bytes, ...]
    outcome: str = 'success'
    ending: str = 'fin'

    @property
    def wire(self):
        return b''.join(self.parts)


def fixed(body=BODY, headers=b''):
    return b'HTTP/1.1 200 OK\r\nContent-Length: ' + str(len(body)).encode() + b'\r\n' + headers + b'\r\n' + body


def split(data, size):
    return tuple(data[i:i + size] for i in range(0, len(data), size))


def large_headers(length):
    prefix = b'HTTP/1.1 200 OK\r\nContent-Length: 131071\r\nX-Pad: '
    return prefix + b'x' * (length - len(prefix) - 4) + b'\r\n\r\n'


CASES = {
    'ordinary': Case((fixed(),)),
    'fragmented': Case(split(fixed(), 7)),
    'informational': Case(split(b'HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 103 Early Hints\r\nLink: </a>\r\n\r\n' + fixed(), 13)),
    'header-limit': Case(split(large_headers(LIMIT), 4093) + split(b'x' * 131071, 16381)),
    'header-near-limit': Case(split(large_headers(LIMIT - 1), 4093) + split(b'x' * 131071, 16381)),
    'chunk-trailers': Case(split(b'HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5;ext=1\r\nhello\r\n8\r\n, world!\r\n0\r\nX-Trailer: yes\r\n\r\n', 11)),
    'close-body': Case(split(b'HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n' + BODY, 9)),
    'header-over-limit': Case(split(large_headers(LIMIT + 1), 4093), 'error'),
    'malformed': Case((b'HTTP/1.1 200 OK\r\nBad Header: x\r\nContent-Length: 0\r\n\r\n',), 'error'),
    'duplicate-length': Case((fixed(headers=b'Content-Length: 13\r\n'),), 'error'),
    'ambiguous-length': Case((fixed(headers=b'Transfer-Encoding: chunked\r\n'),), 'error'),
    'invalid-length': Case((b'HTTP/1.1 200 OK\r\nContent-Length: -1\r\n\r\n',), 'error'),
    'upgrade': Case((b'HTTP/1.1 101 Switching Protocols\r\n\r\n',), 'error'),
    'extra-response': Case((fixed() + fixed(),), 'error'),
    'incomplete-header': Case((b'HTTP/1.1 200 OK\r\nContent-Length: 13\r\n',), 'error'),
    'incomplete-body': Case((fixed()[:-1],), 'error'),
    'incomplete-chunk': Case((b'HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n',), 'error'),
    'reset': Case((), 'error', 'reset'),
    'reset-partial': Case((fixed()[:-1],), 'error', 'reset'),
    'timeout-partial': Case((fixed()[:-1],), 'timeout', 'wait'),
}


def tcp_progress(sock):
    """Read Linux UAPI tcp_info.tcpi_bytes_acked, never infer ACKs from queue size.

    A reset can discard an output queue without acknowledging its bytes.
    The 64-bit counter is at offset 120 in Linux's append-only TCP_INFO ABI.
    """
    info = sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_INFO, 128)
    if len(info) < 128:
        raise ValueError('TCP_INFO lacks tcpi_bytes_acked')
    return info[0], struct.unpack_from('=Q', info, 120)[0]


async def acknowledged(sock, origin, sent, deadline, allow_closed=False):
    while True:
        state, total = tcp_progress(sock)
        count = total - origin
        if count == sent:
            return count
        if count < 0 or count > sent:
            raise ValueError('TCP acknowledged byte counter outside written payload')
        if state == 7:  # TCP_CLOSE after a peer RST can discard unacknowledged data.
            if allow_closed:
                return count
            raise ValueError('peer reset before acknowledging the required prefix')
        if time.monotonic() >= deadline:
            raise TimeoutError('peer payload was not acknowledged')
        await asyncio.sleep(.001)


async def serve(host, port, ready, events, hold=HOLD_SECONDS):
    tasks = set()
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    loop.add_signal_handler(signal.SIGTERM, stop.set)

    async def handle(reader, writer):
        task = asyncio.current_task()
        tasks.add(task)
        row = dict(peer=list(writer.get_extra_info('peername')), path=None,
                   request_bytes=0, sent=0, acknowledged=0, parts=[], acks=[], error=None)
        digest = hashlib.sha256()
        # asyncio can close its descriptor as soon as a reset is received.
        # Keep a separate reference until the final TCP_INFO snapshot is saved.
        sock = writer.get_extra_info('socket').dup()
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        try:
            request = await asyncio.wait_for(reader.readuntil(b'\r\n\r\n'), 5)
            row['request_bytes'] = len(request)
            row['request_sha256'] = hashlib.sha256(request).hexdigest()
            method, path, version = request.split(b'\r\n', 1)[0].decode('ascii').split()
            row['path'] = path
            if method != 'GET' or version != 'HTTP/1.1' or path.removeprefix('/') not in CASES:
                raise ValueError('unexpected request')
            case = CASES[path[1:]]
            row['ending'] = case.ending
            _, origin = tcp_progress(sock)
            row['ack_origin'] = origin
            await asyncio.sleep(hold)
            row['hold_seconds'] = hold
            for index, part in enumerate(case.parts):
                writer.write(part)
                await writer.drain()
                row['sent'] += len(part)
                digest.update(part)
                # After consuming the final fragment the client can reject it,
                # or finish its run, before sending the last ACK. Record the
                # actual count; the client must still account for every byte.
                # Intermediate fragments and our pre-reset prefix require ACKs.
                allow_closed = index == len(case.parts) - 1 and case.ending == 'fin'
                row['acknowledged'] = await acknowledged(
                    sock, origin, row['sent'], time.monotonic() + 2, allow_closed)
                row['parts'].append(len(part))
                row['acks'].append(row['acknowledged'])
            row['wire_sha256'] = digest.hexdigest()
            row['tcp_state'] = tcp_progress(sock)[0]
            if case.ending == 'reset':
                # Deliver a real RST after ACK of the incomplete prefix, not FIN.
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack('ii', 1, 0))
                writer.transport.abort()
            elif case.ending == 'wait':
                try:
                    extra = await asyncio.wait_for(reader.read(1), 5)
                    if extra:
                        raise ValueError('unexpected second request')
                except ConnectionResetError:
                    pass
            else:
                writer.close()
        except Exception as error:
            row['error'] = f'{type(error).__name__}: {error}'
        finally:
            writer.close()
            sock.close()
            # A reset also completes StreamReaderProtocol's close future with
            # an error. Retrieve it even when reader.read already observed the
            # same expected reset, so shutdown cannot leave an orphan exception.
            row['close_reset'] = False
            try:
                await writer.wait_closed()
            except ConnectionResetError:
                row['close_reset'] = True
            with events.open('a') as log:
                log.write(json.dumps(row, sort_keys=True) + '\n')
            tasks.remove(task)

    server = await asyncio.start_server(handle, host, port, limit=16384)
    ready.write_text(str(server.sockets[0].getsockname()[1]) + '\n')
    async with server:
        await stop.wait()
    if tasks:
        await asyncio.wait_for(asyncio.gather(*tasks), 6)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--host', default='198.18.0.2')
    parser.add_argument('--port', type=int, default=8080)
    parser.add_argument('--ready-file', type=Path, required=True)
    parser.add_argument('--events-file', type=Path, required=True)
    args = parser.parse_args()
    asyncio.run(serve(args.host, args.port, args.ready_file, args.events_file))


if __name__ == '__main__':
    main()
