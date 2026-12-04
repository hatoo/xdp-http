#!/usr/bin/env python3
"""Audit GOAWAY against an explicit AF_XDP binary in fresh namespaces.

Every run has bounded requests and a complete independent wire ledger. Expected
cancellations are reconciled separately from accepted reset/timeout cases.
The intentional drain delay makes these results unsuitable for speed claims.
"""
import argparse
import asyncio
from functools import partial
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

import aioquic
from aioquic.asyncio import serve
from aioquic.buffer import Buffer
from aioquic.quic.configuration import QuicConfiguration
from aioquic.quic.logger import QuicLogger

from check_latency_samples import check
from h3_goaway import CASES, Peer, response
from h3_server import certificate
from smoke_h1_wire import cpu_layout


def stream_bytes(frames, sid):
    seen, fins = {}, set()
    for frame in frames:
        if frame['frame_type'] != 'stream' or frame['stream_id'] != sid:
            continue
        data = bytes.fromhex(frame['data'])
        if len(data) != frame['length'] or frame['offset'] < 0:
            raise ValueError('invalid captured stream bytes')
        for offset, byte in enumerate(data, frame['offset']):
            if offset in seen and seen[offset] != byte:
                raise ValueError('changed retransmission overlap')
            seen[offset] = byte
        if frame['fin']:
            fins.add(frame['offset'] + len(data))
    if seen and set(seen) != set(range(max(seen) + 1)):
        raise ValueError('missing emitted stream prefix')
    return bytes(seen[i] for i in range(len(seen))), fins


def audit(row):
    case = CASES[row['case']]
    workers = row['workers']
    if workers not in (1, 2) or row['failures'] or not all(row['cleanup'].get(k) is True for k in (
            'client_reaped', 'communication_joined', 'tasks_joined', 'server_closed', 'peers_closed')):
        raise ValueError('peer/client failure or incomplete cleanup')
    counts = check(row['stdout'])
    expected = dict(threads=workers, started=len(case.ids)*workers,
                    completed=case.completed*workers, latency_samples=case.completed*workers,
                    request_errors=(len(case.ids)-case.completed)*workers,
                    timeouts=int(case.ending == 'timeout')*workers,
                    status_2xx=case.completed*workers, status_3xx=0, status_4xx=0,
                    status_5xx=0, connect_errors=0, dispatch_drops=0)
    if any(counts[k] != v for k, v in expected.items()):
        raise ValueError(f'client ledger differs: {counts}; expected {expected}')
    if row['client_exit'] != int(case.completed == 0):
        raise ValueError('unexpected client exit')
    for i in range(workers):
        for field, value in [('started', len(case.ids)), ('completed', case.completed),
                             ('latency_samples', case.completed)]:
            if counts[f'worker_{i}_{field}'] != value:
                raise ValueError('per-worker ledger differs')
    if len(row['peers']) != workers:
        raise ValueError('missing or additional peer connection')
    for peer in row['peers']:
        requests = peer['requests']
        if (sorted(r['id'] for r in requests) != list(case.ids)
                or any(r['method'] != 'GET' or r['path'] != '/' + row['case'] for r in requests)):
            raise ValueError('independent request ledger differs')
        if case.sparse and requests[-1]['id'] != 32:
            raise ValueError('missing replacement after sparse completion')
        frames = [frame for packet in peer['packets'] for frame in packet['frames']]
        control, fins = stream_bytes(frames, peer['control'])
        if peer['control'] != 3 or not peer['sent_goaway'] or fins:
            raise ValueError('missing or closed GOAWAY control stream')
        buf = Buffer(data=control)
        if buf.pull_uint_var() != 0:
            raise ValueError('wrong control stream type')
        kinds, cutoffs = [], []
        while not buf.eof():
            kind = buf.pull_uint_var()
            payload = Buffer(data=buf.pull_bytes(buf.pull_uint_var()))
            kinds.append(kind)
            if kind == 4:
                settings = set()
                while not payload.eof():
                    key = payload.pull_uint_var()
                    payload.pull_uint_var()
                    if key in settings:
                        raise ValueError('duplicate peer setting')
                    settings.add(key)
            elif kind == 7:
                cutoffs.append(payload.pull_uint_var())
                if not payload.eof():
                    raise ValueError('extra GOAWAY payload')
        if kinds != [4] + [7]*len(case.cutoffs) or tuple(cutoffs) != case.cutoffs:
            raise ValueError('incorrect emitted SETTINGS/GOAWAY sequence')
        for sid in case.ids:
            wire, fins = stream_bytes(frames, sid)
            size = 13 if case.sparse and sid == 4 else case.body
            expected_wire = response(size)
            if sid not in case.accepted:
                wanted = response(13)[:-7] if case.partial and sid == 12 else b''
                if wire != wanted or fins:
                    raise ValueError('rejected response was unexpectedly completed')
            elif sid == 0 and case.ending == 'reset':
                resets = [f for f in frames if f['frame_type'] == 'reset_stream' and f['stream_id'] == sid]
                if (not resets or fins or wire != expected_wire[:-7]
                        or any((f['error_code'], f['final_size']) != (0x10c, len(expected_wire)-7) for f in resets)):
                    raise ValueError('missing or incorrect accepted-stream reset')
            elif sid == 0 and case.ending == 'timeout':
                if wire != expected_wire[:-7] or fins:
                    raise ValueError('timeout response was complete or missing')
            elif wire != expected_wire or fins != {len(expected_wire)}:
                raise ValueError('accepted response lacks exact body and FIN')
    minimum_bytes = sum(len(response(13 if case.sparse and sid == 4 else case.body))
                        for sid in case.accepted if not (sid == 0 and case.ending != 'fin'))*workers
    if counts['response_bytes'] < minimum_bytes:
        raise ValueError('completed responses have missing byte accounting')
    return counts | dict(goaway_cancellations=(len(case.ids)-len(case.accepted))*workers,
                         accepted_errors=int(case.ending != 'fin')*workers)


async def trial(binary, name, workers, config, placement):
    peers, failures = [], []
    loop = asyncio.get_running_loop()
    previous = loop.get_exception_handler()
    loop.set_exception_handler(lambda _, context: failures.append(str(context)))
    config.quic_logger = QuicLogger()
    server = await serve('198.18.0.2', 8080, configuration=config,
                         create_protocol=partial(Peer, peers=peers, failures=failures))
    clients = placement['clients'][:workers]
    command = ['taskset', '-c', ','.join(map(str, clients)), str(binary),
               '--interface', 'xdp-client', '--source', '198.18.0.1/24',
               '--target', '198.18.0.2', '--port', '8080', '--connections', str(workers),
               '--http3', '--insecure', '--server-name', 'localhost', '--parallel', '8',
               '--threads', str(workers), '--duration', '1', '--timeout', '4', '--path', '/' + name]
    if len(clients) == workers:
        command += ['--cpus', ','.join(map(str, clients))]
    proc = communication = None
    stdout = stderr = b''
    tasks = []
    try:
        proc = await asyncio.create_subprocess_exec(*command, stdout=-1, stderr=-1)
        communication = asyncio.create_task(proc.communicate())
        stdout, stderr = await asyncio.wait_for(asyncio.shield(communication), 15)
        await asyncio.sleep(.05)
    except Exception as error:
        failures.append(repr(error))
    finally:
        if proc is not None and proc.returncode is None:
            proc.kill()
            await proc.wait()
        if communication is not None:
            stdout, stderr = await communication
        tasks = [t for p in peers for t in p.tasks]
        for task in tasks:
            if not task.done():
                failures.append('unfinished response task')
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        ledger = [dict(requests=p.requests, control=p.http._local_control_stream_id,
                       sent_goaway=p.sent_goaway, packets=[e['data'] for e in p.logger._events
                       if e['name'] == 'transport:packet_sent']) for p in peers]
        transport = server._transport
        server.close()
        try:
            await asyncio.wait_for(asyncio.gather(*(p.wait_closed() for p in peers)), 5)
        except TimeoutError:
            failures.append('peer shutdown timeout')
        loop.set_exception_handler(previous)
    row = dict(case=name, workers=workers, command=command, failures=failures,
               client_exit=proc.returncode if proc else None, stdout=stdout.decode(), stderr=stderr.decode(),
               peers=ledger, cleanup=dict(client_reaped=proc is not None and proc.returncode is not None,
                   communication_joined=communication is not None and communication.done(),
                   tasks_joined=all(t.done() for t in tasks), server_closed=transport.is_closing(),
                   peers_closed=all(p._closed.is_set() for p in peers)))
    try:
        row.update(counts=audit(row), passed=True)
    except Exception as error:
        row.update(passed=False, failure=repr(error))
    return row


def run_case(args):
    if os.readlink('/proc/self/ns/net') == os.readlink('/proc/1/ns/net'):
        raise ValueError('requires a fresh network namespace')
    args.output.mkdir(parents=True, exist_ok=False)
    placement = cpu_layout()
    (args.output / 'cpu.json').write_text(json.dumps(placement, indent=2) + '\n')
    with (args.output / 'network.log').open('x') as log:
        def command(*words):
            subprocess.run(words, check=True, stdout=log, stderr=subprocess.STDOUT)
        command('ip', 'link', 'add', 'xdp-client', 'numrxqueues', str(args.workers),
                'numtxqueues', str(args.workers), 'type', 'veth', 'peer', 'name',
                'xdp-server', 'numrxqueues', str(args.workers), 'numtxqueues', str(args.workers))
        for interface in ('lo', 'xdp-client', 'xdp-server'):
            command('ip', 'link', 'set', interface, 'up')
        command('ip', 'addr', 'add', '198.18.0.2/24', 'dev', 'xdp-server')
        for interface in ('xdp-client', 'xdp-server'):
            command('ethtool', '-K', interface, 'tx', 'off', 'tso', 'off', 'gso', 'off', 'gro', 'off')
            command('ethtool', '-k', interface)
    digest = hashlib.sha256(args.binary.read_bytes()).hexdigest()
    affinity = os.sched_getaffinity(0)
    try:
        os.sched_setaffinity(0, {placement['server']})
        with tempfile.TemporaryDirectory() as directory:
            cert, key = certificate(directory)
            config = QuicConfiguration(is_client=False, alpn_protocols=['h3'],
                                       max_data=4 << 20, max_stream_data=1 << 20)
            config.load_cert_chain(cert, key)
            row = asyncio.run(trial(args.binary, args.case, args.workers, config, placement))
    finally:
        os.sched_setaffinity(0, affinity)
    row.update(binary=str(args.binary), sha256=digest, mode='veth generic/SKB copy',
               queues=args.workers, placement=placement)
    if hashlib.sha256(args.binary.read_bytes()).hexdigest() != digest:
        row.update(passed=False, failure='binary changed')
    (args.output / 'result.json').write_text(json.dumps(row, indent=2) + '\n')
    print(json.dumps({k: v for k, v in row.items() if k not in ('peers', 'stdout', 'stderr', 'placement')}), flush=True)
    return 0 if row['passed'] else 1


def main():
    if aioquic.__version__ != '1.3.0':
        raise ValueError('requires aioquic==1.3.0')
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--workers', type=int, choices=(1, 2), default=1)
    parser.add_argument('--case', choices=tuple(CASES))
    args = parser.parse_args()
    args.binary = args.binary.resolve(strict=True)
    args.output = args.output.resolve()
    if args.case:
        return run_case(args)
    args.output.mkdir(parents=True, exist_ok=False)
    digest = hashlib.sha256(args.binary.read_bytes()).hexdigest()
    for workers in (1, 2):
        for name in CASES:
            subprocess.run(['unshare', '--net', sys.executable, str(Path(__file__).resolve()),
                            '--binary', str(args.binary), '--output', str(args.output / f'w{workers}-{name}'),
                            '--workers', str(workers), '--case', name], check=True)
            if hashlib.sha256(args.binary.read_bytes()).hexdigest() != digest:
                raise ValueError('binary changed')
    return 0


if __name__ == '__main__':
    sys.exit(main())
