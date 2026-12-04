#!/usr/bin/env python3
"""Independent QPACK/QUIC accounting checks using the actual AF_XDP binary.

Each case uses a fresh network namespace and one stream per connection. The
peer captures emitted STREAM bytes and FINs, including retransmissions. Baseline
mode requires the original false successes and is never candidate validation.
"""
import argparse
import asyncio
from copy import copy
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

import aioquic
from aioquic.asyncio import QuicConnectionProtocol, serve
from aioquic.h3.connection import H3Connection
from aioquic.h3.events import HeadersReceived
from aioquic.quic.configuration import QuicConfiguration
from aioquic.quic.logger import QuicLogger
import pylsqpack

from h3_qpack import BASELINE_CASES, cases
from h3_server import certificate


def audit(row):
    case = cases()[row['case']]
    if row['failures'] or row['cleanup'] != dict(client_reaped=True, communication_joined=True,
                                                server_closed=True, peers_closed=True):
        raise ValueError('peer/client failure or incomplete cleanup')
    values = {}
    for line in row['stdout'].splitlines():
        key, separator, value = line.partition(': ')
        if separator:
            if key in values:
                raise ValueError('duplicate report field')
            values[key] = value
    keys = ('started', 'completed', 'request_errors', 'connect_errors', 'timeouts',
            'latency_samples', 'dispatch_drops', 'threads', 'status_2xx',
            'status_3xx', 'status_4xx', 'status_5xx')
    counts = {key: int(values[key]) for key in keys}
    started, completed, errors = (counts[k] for k in keys[:3])
    if (not started or started != completed + errors or counts['connect_errors']
            or counts['dispatch_drops'] or counts['threads'] != row['workers']
            or counts['latency_samples'] != completed or counts['status_2xx'] != completed
            or any(counts[f'status_{i}xx'] for i in (3, 4, 5))):
        raise ValueError('request/sample/status/drop ledger mismatch')
    for field, total in (('started', started), ('completed', completed), ('latency_samples', completed)):
        parts = [int(values[f'worker_{i}_{field}']) for i in range(row['workers'])]
        if sum(parts) != total or (field == 'started' and not all(parts)):
            raise ValueError('worker ledger mismatch')
    for i in range(row['workers']):
        if values[f'worker_{i}_completed'] != values[f'worker_{i}_latency_samples']:
            raise ValueError('worker latency samples differ')
        if int(values[f'worker_{i}_completed']) > int(values[f'worker_{i}_started']):
            raise ValueError('worker completed more than it started')
    if counts['timeouts'] != (errors if row['case'] == 'stall' else 0):
        raise ValueError('unexpected timeout')
    if row['baseline']:
        if row['case'] not in BASELINE_CASES or completed != started:
            raise ValueError('missing original false-success/control result')
    elif case['mixed']:
        if not completed or not errors:
            raise ValueError('mixed case needs both valid and invalid responses')
    elif (case['status'] is None and completed) or (case['status'] is not None and errors):
        raise ValueError('invalid response earned a sample or valid response failed')
    if row['client_exit'] != (0 if completed else 1):
        raise ValueError('unexpected process exit')
    valid_responses = total_requests = 0
    for peer in row['peers']:
        if len({r['id'] for r in peer['requests']}) != len(peer['requests']):
            raise ValueError('duplicate peer request')
        frames = [f for p in peer['packets'] for f in p['frames']]
        for request in peer['requests']:
            total_requests += 1
            sid = request['id']
            mixed_bad = case['mixed'] and (sid // 4) % 2
            wire = case['mixed_wire'] if mixed_bad else case['wire']
            if request['method'] != 'GET' or request['path'] != '/' + row['case']:
                raise ValueError('wrong independent request')
            seen, fins = {}, set()
            for f in frames:
                if f['frame_type'] != 'stream' or f['stream_id'] != sid:
                    continue
                data = bytes.fromhex(f['data'])
                if len(data) != f['length']:
                    raise ValueError('missing captured bytes')
                for offset, byte in enumerate(data, f['offset']):
                    if offset in seen and seen[offset] != byte:
                        raise ValueError('changed retransmission overlap')
                    seen[offset] = byte
                if f['fin']:
                    fins.add(f['offset'] + len(data))
            if row['case'] == 'stall':
                if seen or fins:
                    raise ValueError('stall unexpectedly answered')
            elif case['reset']:
                resets = [f for f in frames if f['frame_type'] == 'reset_stream' and f['stream_id'] == sid]
                if not resets or any((f['error_code'], f['final_size']) != (0x10c, len(wire)) for f in resets):
                    raise ValueError('missing emitted reset')
            elif (fins != {len(wire)} or len(seen) != len(wire)
                  or bytes(seen.get(i, -1) for i in range(len(wire))) != wire):
                raise ValueError('expected response bytes/FIN were not emitted')
            valid_responses += bool(row['baseline'] or (case['status'] is not None and not mixed_bad))
    if total_requests != started or valid_responses != completed:
        raise ValueError('independent wire ledger differs from client completions')
    return counts | {'peer_requests': total_requests}


async def trial(binary, name, workers, baseline, config, host, port):
    case = cases()[name]
    peers, tasks, failures = [], [], []
    loop = asyncio.get_running_loop()
    previous = loop.get_exception_handler()
    loop.set_exception_handler(lambda _, context: failures.append(str(context)))
    config = copy(config)
    config.quic_logger = QuicLogger()

    class Peer(QuicConnectionProtocol):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.http = H3Connection(self._quic)
            self.requests = []
            self.logger = self._quic._quic_logger
            encode = self.logger.encode_stream_frame
            self.logger.encode_stream_frame = lambda part, stream_id: encode(part, stream_id=stream_id) | {'data': part.data.hex()}
            peers.append(self)

        async def answer(self, sid, wire):
            await asyncio.sleep(case.get('delay', .002))
            if name == 'stall':
                return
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
            try:
                for received in self.http.handle_event(event):
                    if isinstance(received, HeadersReceived):
                        sid = received.stream_id
                        fields = dict(received.headers)
                        self.requests.append(dict(id=sid, method=fields[b':method'].decode(), path=fields[b':path'].decode()))
                        wire = case['mixed_wire'] if case['mixed'] and (sid//4) % 2 else case['wire']
                        tasks.append(asyncio.create_task(self.answer(sid, wire)))
            except Exception as error:
                failures.append(repr(error))

    server = await serve(host, port, configuration=config, create_protocol=Peer)
    command = [str(binary), '--interface', 'xdp-client', '--source', '198.18.0.1/24',
               '--target', host, '--port', str(port), '--connections', str(workers),
               '--http3', '--insecure', '--server-name', 'localhost', '--parallel', '1',
               '--threads', str(workers), '--duration', '1', '--timeout', '3', '--path', '/' + name]
    proc = communication = None
    stdout = stderr = b''
    try:
        proc = await asyncio.create_subprocess_exec(*command, stdout=-1, stderr=-1)
        communication = asyncio.create_task(proc.communicate())
        stdout, stderr = await asyncio.wait_for(asyncio.shield(communication), 20)
        await asyncio.sleep(.05)
    except Exception as error:
        failures.append(repr(error))
    finally:
        if proc is not None and proc.returncode is None:
            proc.kill()
            await proc.wait()
        if communication is not None:
            stdout, stderr = await communication
        for task in tasks:
            if not task.done():
                task.cancel()
        results = await asyncio.gather(*tasks, return_exceptions=True)
        failures.extend(repr(x) for x in results if isinstance(x, Exception))
        ledger = [dict(requests=p.requests, packets=[e['data'] for e in p.logger._events
                       if e['name'] == 'transport:packet_sent']) for p in peers]
        transport = server._transport
        server.close()
        try:
            await asyncio.wait_for(asyncio.gather(*(p.wait_closed() for p in peers)), 5)
        except TimeoutError:
            failures.append('peer shutdown timeout')
        loop.set_exception_handler(previous)
    row = dict(case=name, workers=workers, baseline=baseline, command=command, failures=failures,
               client_exit=proc.returncode if proc else None, stdout=stdout.decode(), stderr=stderr.decode(), peers=ledger,
               cleanup=dict(client_reaped=proc is not None and proc.returncode is not None,
                            communication_joined=communication is not None and communication.done(),
                            server_closed=transport.is_closing(), peers_closed=all(p._closed.is_set() for p in peers)))
    try:
        row.update(counts=audit(row), passed=True)
    except Exception as error:
        row.update(passed=False, failure=repr(error))
    return row


def run_case(args):
    if os.readlink('/proc/self/ns/net') == os.readlink('/proc/1/ns/net'):
        raise ValueError('run in a fresh network namespace')
    args.output.mkdir(parents=True, exist_ok=False)
    with (args.output / 'network.log').open('x') as log:
        def command(*words):
            subprocess.run(words, check=True, stdout=log, stderr=subprocess.STDOUT)
        command('ip', 'link', 'add', 'xdp-client', 'numrxqueues', str(args.workers), 'numtxqueues', str(args.workers),
                'type', 'veth', 'peer', 'name', 'xdp-server', 'numrxqueues', str(args.workers), 'numtxqueues', str(args.workers))
        for interface in ('lo', 'xdp-client', 'xdp-server'):
            command('ip', 'link', 'set', interface, 'up')
        command('ip', 'addr', 'add', '198.18.0.2/24', 'dev', 'xdp-server')
        command('ethtool', '-K', 'xdp-server', 'tx', 'off', 'tso', 'off', 'gso', 'off', 'gro', 'off')
    digest = hashlib.sha256(args.binary.read_bytes()).hexdigest()
    with tempfile.TemporaryDirectory() as directory:
        cert, key = certificate(directory)
        config = QuicConfiguration(is_client=False, alpn_protocols=['h3'], max_data=4 << 20, max_stream_data=1 << 20)
        config.load_cert_chain(cert, key)
        row = asyncio.run(trial(args.binary, args.case, args.workers, args.baseline, config, '198.18.0.2', 8080))
    row.update(binary=str(args.binary), sha256=digest)
    if hashlib.sha256(args.binary.read_bytes()).hexdigest() != digest:
        row.update(passed=False, failure='binary changed')
    (args.output / 'result.json').write_text(json.dumps(row, indent=2) + '\n')
    print(json.dumps({k: v for k, v in row.items() if k not in ('peers', 'stdout', 'stderr')}), flush=True)
    return 0 if row['passed'] else 1


def main():
    if not __debug__ or aioquic.__version__ != '1.3.0' or pylsqpack.__version__ != '0.3.24':
        raise ValueError('requires assertions, aioquic==1.3.0 and pylsqpack==0.3.24')
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--workers', type=int, choices=(1, 2), default=1)
    parser.add_argument('--case', choices=list(cases()))
    parser.add_argument('--baseline', action='store_true')
    args = parser.parse_args()
    args.binary = args.binary.resolve(strict=True)
    args.output = args.output.resolve()
    if args.case:
        return run_case(args)
    args.output.mkdir(parents=True, exist_ok=False)
    for workers in (1, 2):
        for name in BASELINE_CASES if args.baseline else cases():
            subprocess.run(['unshare', '--net', sys.executable, str(Path(__file__).resolve()),
                            '--binary', str(args.binary), '--output', str(args.output / f'w{workers}-{name}'),
                            '--workers', str(workers), '--case', name] + (['--baseline'] if args.baseline else []), check=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
