#!/usr/bin/env python3
"""Run strict H1 wire cases against an explicitly selected AF_XDP binary."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time

from h1_wire_server import CASES, CONNECTIONS, HOLD_SECONDS


def audit(name, status, stdout, events, workers, require_samples=False):
    case = CASES[name]
    fields = {}
    for line in stdout.splitlines():
        key, sep, value = line.partition(': ')
        if sep:
            if key in fields:
                raise ValueError(f'duplicate field {key}')
            fields[key] = value

    def count(key):
        if not re.fullmatch('[0-9]+', fields.get(key, '')):
            raise ValueError(f'missing or invalid count {key}')
        return int(fields[key])

    keys = ('started', 'completed', 'request_errors', 'connect_errors', 'timeouts',
            'response_bytes', 'threads', 'dispatch_drops', 'forwarded_packets',
            'status_2xx', 'status_3xx', 'status_4xx', 'status_5xx')
    counts = {key: count(key) for key in keys}
    success = case.outcome == 'success'
    expected = dict(started=CONNECTIONS, completed=CONNECTIONS if success else 0,
                    request_errors=0 if success else CONNECTIONS, connect_errors=0,
                    timeouts=CONNECTIONS if case.outcome == 'timeout' else 0,
                    threads=workers, dispatch_drops=0,
                    response_bytes=len(case.wire) * CONNECTIONS,
                    status_2xx=CONNECTIONS if success else 0,
                    status_3xx=0, status_4xx=0, status_5xx=0)
    if status != int(not success) or any(counts[k] != v for k, v in expected.items()):
        raise ValueError(f'{name}: unexpected status/counts: {status}, {counts}; expected {expected}')
    worker_fields = set()
    samples = require_samples or 'latency_samples' in fields
    for i in range(workers):
        for field in ('started', 'completed') + (('latency_samples',) if samples else ()):
            key = f'worker_{i}_{field}'
            worker_fields.add(key)
            counts[key] = count(key)
            expected_count = CONNECTIONS // workers if field == 'started' or success else 0
            if counts[key] != expected_count:
                raise ValueError(f'{name}: invalid {key}')
    if {k for k in fields if k.startswith('worker_')} != worker_fields:
        raise ValueError('unexpected/missing worker fields')
    if samples:
        counts['latency_samples'] = count('latency_samples')
        if counts['latency_samples'] != expected['completed']:
            raise ValueError('wrong merged histogram count')
    if len(events) != CONNECTIONS or len({tuple(e['peer']) for e in events}) != CONNECTIONS:
        raise ValueError('missing/duplicate peer connections')
    wire_hash = hashlib.sha256(case.wire).hexdigest()
    for event in events:
        if (event['path'] != '/' + name or event['error'] is not None
                or event['sent'] != len(case.wire)
                or event['wire_sha256'] != wire_hash
                or event['parts'] != [len(part) for part in case.parts]
                or event['ending'] != case.ending
                or event['hold_seconds'] != HOLD_SECONDS
                or event['request_bytes'] <= 0):
            raise ValueError(f'invalid peer wire ledger: {event}')
        cumulative = 0
        if len(event['acks']) != len(case.parts):
            raise ValueError('missing fragment ACK ledger')
        for index, (part, ack) in enumerate(zip(case.parts, event['acks'])):
            previous = cumulative
            cumulative += len(part)
            may_close = (index == len(case.parts) - 1 and case.ending == 'fin'
                         and event['tcp_state'] == 7)
            if (type(ack) is not int or not previous <= ack <= cumulative
                    or (not may_close and ack != cumulative)):
                raise ValueError('unacknowledged required prefix')
        if event['acknowledged'] != (event['acks'][-1] if event['acks'] else 0):
            raise ValueError('inconsistent final ACK count')
    return dict(case=name, workers=workers, status=status, counts=counts,
                explicit_samples=counts.get('latency_samples'), peer_connections=len(events),
                wire_sha256=wire_hash, wire_bytes=len(case.wire) * CONNECTIONS)


def cpu_layout():
    """Select a disjoint server CPU and two client CPUs; retain SMT topology."""
    cpus = sorted(os.sched_getaffinity(0))
    if len(cpus) < 2:
        raise ValueError('H1 wire gate requires disjoint client/server CPU pools')
    topology = {}
    for cpu in cpus:
        root = Path(f'/sys/devices/system/cpu/cpu{cpu}/topology')
        topology[cpu] = {name: (root / name).read_text().strip()
                         for name in ('core_id', 'physical_package_id', 'thread_siblings_list')}
    # Prefer distinct physical cores. A three-vCPU runner can require SMT;
    # preserve the actual selection instead of labelling it physical separation.
    chosen, cores = [], set()
    for cpu in cpus:
        core = (topology[cpu]['physical_package_id'], topology[cpu]['core_id'])
        if core not in cores:
            chosen.append(cpu)
            cores.add(core)
    chosen += [cpu for cpu in cpus if cpu not in chosen]
    return dict(server=chosen[0], clients=chosen[1:3], topology=topology,
                two_workers_share_cpu=len(cpus) == 2)


def run_case(args):
    if os.readlink('/proc/self/ns/net') == os.readlink('/proc/1/ns/net'):
        raise ValueError('run --case in a fresh network namespace')
    out = args.output
    out.mkdir(parents=True, exist_ok=False)
    placement = cpu_layout()
    (out / 'placement.json').write_text(json.dumps(placement, indent=2) + '\n')
    with (out / 'network.log').open('x') as log:
        def command(*argv):
            subprocess.run(argv, check=True, stdout=log, stderr=subprocess.STDOUT)
        command('ip', 'link', 'add', 'xdp-client', 'numrxqueues', str(args.workers),
                'numtxqueues', str(args.workers), 'type', 'veth', 'peer', 'name',
                'xdp-server', 'numrxqueues', str(args.workers), 'numtxqueues', str(args.workers))
        for interface in ('lo', 'xdp-client', 'xdp-server'):
            command('ip', 'link', 'set', interface, 'up')
        command('ip', 'addr', 'add', '198.18.0.2/24', 'dev', 'xdp-server')
        for interface in ('xdp-client', 'xdp-server'):
            command('ethtool', '-K', interface, 'tx', 'off', 'tso', 'off', 'gso', 'off', 'gro', 'off')
            command('ethtool', '-k', interface)
    ready, events_file = out / 'ready', out / 'peer-events.jsonl'
    digest = hashlib.sha256(args.binary.read_bytes()).hexdigest()
    with (out / 'peer.log').open('x') as log:
        peer_command = ['taskset', '-c', str(placement['server']), sys.executable,
                        str(Path(__file__).with_name('h1_wire_server.py')),
                        '--ready-file', str(ready), '--events-file', str(events_file)]
        (out / 'peer-command.json').write_text(json.dumps(peer_command) + '\n')
        server = subprocess.Popen(peer_command, stdout=log, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 10
            while not ready.exists():
                if server.poll() is not None or time.monotonic() >= deadline:
                    raise ValueError('fixture startup failed')
                time.sleep(.01)
            clients = placement['clients'][:args.workers]
            command = ['taskset', '-c', ','.join(map(str, clients)), str(args.binary),
                       '--interface', 'xdp-client', '--source', '198.18.0.1/24',
                       '--target', '198.18.0.2', '--port', '8080', '--connections', str(CONNECTIONS),
                       '--threads', str(args.workers),
                       '--duration', '1', '--timeout', '3', '--path', '/' + args.case]
            if len(clients) == args.workers:
                command += ['--cpus', ','.join(map(str, clients))]
            (out / 'command.json').write_text(json.dumps(command) + '\n')
            result = subprocess.run(command, text=True, capture_output=True, timeout=15)
            (out / 'stdout').write_text(result.stdout)
            (out / 'stderr').write_text(result.stderr)
            (out / 'status').write_text(str(result.returncode) + '\n')
        finally:
            server.terminate()
            try:
                server.wait(timeout=8)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait()
                raise
    if server.returncode != 0 or 'Traceback' in (out / 'peer.log').read_text():
        raise ValueError('fixture failed')
    events = [json.loads(line) for line in events_file.read_text().splitlines()]
    row = audit(args.case, result.returncode, result.stdout, events, args.workers, args.require_samples)
    if hashlib.sha256(args.binary.read_bytes()).hexdigest() != digest:
        raise ValueError('binary changed')
    row.update(binary_sha256=digest, mode='veth generic/SKB copy', queues=args.workers)
    (out / 'result.json').write_text(json.dumps(row, indent=2) + '\n')
    print(json.dumps(row), flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--workers', type=int, choices=(1, 2), default=1)
    parser.add_argument('--case', choices=tuple(CASES))
    parser.add_argument('--require-samples', action='store_true')
    args = parser.parse_args()
    args.binary = args.binary.resolve(strict=True)
    args.output = args.output.resolve()
    if args.case:
        run_case(args)
        return
    args.output.mkdir(parents=True, exist_ok=False)
    digest = hashlib.sha256(args.binary.read_bytes()).hexdigest()
    for workers in (1, 2):
        for name in CASES:
            command = ['unshare', '--net', sys.executable, str(Path(__file__).resolve()),
                       '--binary', str(args.binary), '--output', str(args.output / f'w{workers}-{name}'),
                       '--workers', str(workers), '--case', name]
            if args.require_samples:
                command.append('--require-samples')
            subprocess.run(command, check=True)
            if hashlib.sha256(args.binary.read_bytes()).hexdigest() != digest:
                raise ValueError('binary changed during matrix')


if __name__ == '__main__':
    main()
