#!/usr/bin/env python3
"""Candidate-specific AF_XDP critical-stream closure checks in fresh namespaces."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time

from check_smoke import check

KINDS = ('control', 'encoder', 'decoder', 'unknown', 'empty', 'partial')


def audit(path, status, stdout, stderr, events, workers):
    kind = path.split('/')[2]
    critical = kind in KINDS[:3]
    check('/reset' if critical else '/', status, stdout, workers)
    values = {}
    for line in stdout.splitlines():
        key, separator, value = line.partition(': ')
        if separator:
            if key in values:
                raise ValueError(f'duplicate field {key}')
            values[key] = value
    counts = {key: int(values[key]) for key in (
        'started', 'completed', 'request_errors', 'connect_errors', 'timeouts',
        'dispatch_drops', 'response_bytes', 'status_2xx', 'status_3xx', 'status_4xx', 'status_5xx')}
    if counts['started'] != counts['completed'] + counts['request_errors']:
        raise ValueError('incomplete final drain')
    if sum(counts[f'status_{i}xx'] for i in range(2, 6)) != counts['completed']:
        raise ValueError('invalid response status accounting')
    if critical:
        if 'peer closed a critical HTTP/3 stream' not in stderr:
            raise ValueError('missing critical closure error')
        # A replacement connection can finish its handshake as duration expires,
        # before any request is sent. Only that idle connection may close normally.
        requested = [e for e in events if e['path'] is not None]
        idle = [e for e in events if e['path'] is None]
        if (len(requested) < workers
                or any(e['path'] != path or e['error_code'] != 0x104 for e in requested)
                or any(e['error_code'] != 0x100 or e.get('reason') != 'benchmark complete' for e in idle)):
            raise ValueError('peer did not receive the expected critical/idle closes')
    elif counts['response_bytes'] < 13 * counts['completed']:
        raise ValueError('response body accounting too small')
    return dict(path=path, workers=workers, status=status, counts=counts,
                peer_close_count=len(events), peer_close_codes=sorted({e['error_code'] for e in events}))


def run_case(args):
    if os.readlink('/proc/self/ns/net') == os.readlink('/proc/1/ns/net'):
        raise ValueError('run --case only in a fresh network namespace')
    out = args.output.resolve()
    out.mkdir(parents=True, exist_ok=False)
    with (out / 'network.log').open('x') as log:
        def command(*words):
            subprocess.run(words, check=True, stdout=log, stderr=subprocess.STDOUT)
        command('ip', 'link', 'add', 'xdp-client', 'numrxqueues', str(args.workers),
                'numtxqueues', str(args.workers), 'type', 'veth', 'peer', 'name',
                'xdp-server', 'numrxqueues', str(args.workers), 'numtxqueues', str(args.workers))
        for interface in ('lo', 'xdp-client', 'xdp-server'):
            command('ip', 'link', 'set', interface, 'up')
        command('ip', 'addr', 'add', '198.18.0.2/24', 'dev', 'xdp-server')
        command('ethtool', '-K', 'xdp-server', 'tx', 'off', 'tso', 'off', 'gso', 'off', 'gro', 'off')
    ready = out / 'ready'
    events_file = out / 'peer-events.jsonl'
    with (out / 'peer.log').open('x') as log:
        server = subprocess.Popen([sys.executable, str(Path(__file__).with_name('h3_critical_server.py')),
                                   '--ready-file', str(ready), '--events-file', str(events_file)],
                                  stdout=log, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 10
            while not ready.exists():
                if server.poll() is not None or time.monotonic() >= deadline:
                    raise ValueError('fixture startup failed')
                time.sleep(.01)
            command = [str(args.binary), '--interface', 'xdp-client', '--source', '198.18.0.1/24',
                       '--target', '198.18.0.2', '--port', '8080', '--connections', '2',
                       '--http3', '--insecure', '--server-name', 'localhost', '--parallel', '4',
                       '--threads', str(args.workers), '--duration', '1', '--timeout', '2', '--path', args.case]
            (out / 'command.json').write_text(json.dumps(command) + '\n')
            result = subprocess.run(command, text=True, capture_output=True, timeout=20)
            (out / 'stdout').write_text(result.stdout)
            (out / 'stderr').write_text(result.stderr)
            (out / 'status').write_text(str(result.returncode) + '\n')
            time.sleep(.05)  # Let the independent peer process the final close datagrams.
            events = [json.loads(line) for line in events_file.read_text().splitlines()] if events_file.exists() else []
            row = audit(args.case, result.returncode, result.stdout, result.stderr, events, args.workers)
            row['sha256'] = hashlib.sha256(args.binary.read_bytes()).hexdigest()
            (out / 'result.json').write_text(json.dumps(row, indent=2) + '\n')
            print(json.dumps(row), flush=True)
        finally:
            server.terminate()
            server.wait(timeout=5)
    if 'Traceback' in (out / 'peer.log').read_text():
        raise ValueError('independent fixture raised an exception')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--workers', type=int, choices=(1, 2), default=1)
    parser.add_argument('--case', choices=tuple(f'/closure/{kind}/{end}' for kind in KINDS for end in ('fin', 'reset')))
    args = parser.parse_args()
    args.binary = args.binary.resolve(strict=True)
    args.output = args.output.resolve()
    if args.case:
        run_case(args)
        return
    args.output.mkdir(parents=True, exist_ok=False)
    digest = hashlib.sha256(args.binary.read_bytes()).hexdigest()
    for workers in (1, 2):
        for kind in KINDS:
            for ending in ('fin', 'reset'):
                subprocess.run(['unshare', '--net', sys.executable, str(Path(__file__).resolve()),
                    '--binary', str(args.binary), '--output', str(args.output / f'w{workers}-{kind}-{ending}'),
                    '--workers', str(workers), '--case', f'/closure/{kind}/{ending}'], check=True)
                if hashlib.sha256(args.binary.read_bytes()).hexdigest() != digest:
                    raise ValueError('candidate binary changed')


if __name__ == '__main__':
    main()
