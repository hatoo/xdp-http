#!/usr/bin/env python3
"""Actual-candidate finite large H3 AF_XDP tests, each in a fresh namespace."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time

from check_h3_large import CASES, audit_native


def run_case(args):
    if os.readlink('/proc/self/ns/net') == os.readlink('/proc/1/ns/net'):
        raise ValueError('each case requires a fresh network namespace')
    out = args.output
    out.mkdir(parents=True, exist_ok=False)
    digest = hashlib.sha256(args.binary.read_bytes()).hexdigest()
    with (out / 'network.log').open('x') as log:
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
    ready = out / 'ready'
    report = out / 'peer.json'
    with (out / 'peer.log').open('x') as log:
        server = subprocess.Popen([sys.executable, str(Path(__file__).with_name('h3_large_server.py')),
            '--ready-file', str(ready), '--report', str(report), '--requests', '8', '--delay', '2'],
            stdout=log, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 10
            while not ready.exists():
                if server.poll() is not None or time.monotonic() >= deadline:
                    raise ValueError('large fixture startup failed')
                time.sleep(.01)
            command = [str(args.binary), '--interface', 'xdp-client', '--source', '198.18.0.1/24',
                '--target', '198.18.0.2', '--port', '8080', '--connections', '2', '--http3',
                '--insecure', '--server-name', 'localhost', '--parallel', '4', '--threads', str(args.workers),
                '--duration', '1', '--timeout', '12', '--path', '/large/' + args.case]
            (out / 'command.json').write_text(json.dumps(command) + '\n')
            result = subprocess.run(command, text=True, capture_output=True, timeout=25)
            (out / 'stdout').write_text(result.stdout)
            (out / 'stderr').write_text(result.stderr)
            (out / 'status').write_text(str(result.returncode) + '\n')
            time.sleep(.2)
        finally:
            server.terminate()
            if server.wait(timeout=5) != 0:
                raise ValueError('independent fixture failed; inspect peer.log')
    if 'Traceback' in (out / 'peer.log').read_text():
        raise ValueError('independent fixture raised an exception')
    row = audit_native(json.loads(report.read_text()), args.case, result.returncode, result.stdout, args.workers)
    row.update(binary=str(args.binary), sha256=digest, mode='generic/SKB+copy', queues=args.workers)
    if hashlib.sha256(args.binary.read_bytes()).hexdigest() != digest:
        raise ValueError('candidate binary changed')
    (out / 'result.json').write_text(json.dumps(row, indent=2) + '\n')
    print(json.dumps(row), flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--case', choices=CASES)
    parser.add_argument('--workers', type=int, choices=(1, 2), default=1)
    args = parser.parse_args()
    args.binary = args.binary.resolve(strict=True)
    args.output = args.output.resolve()
    if args.case:
        run_case(args)
        return
    args.output.mkdir(parents=True, exist_ok=False)
    for workers in (1, 2):
        for case in CASES:
            subprocess.run(['unshare', '--net', sys.executable, str(Path(__file__).resolve()),
                '--binary', str(args.binary), '--output', str(args.output / f'w{workers}-{case}'),
                '--workers', str(workers), '--case', case], check=True)


if __name__ == '__main__':
    main()
