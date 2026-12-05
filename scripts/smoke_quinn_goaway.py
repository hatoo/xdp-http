#!/usr/bin/env python3
"""Reconcile a bounded Quinn GOAWAY peer with an explicit AF_XDP client.

Every trial uses a fresh namespace and retains both binary identities, placement,
all client samples/errors, and the peer's independent ledger. This correctness
runner does not claim a timing improvement or qualify hosted SMT placement.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time

from check_latency_samples import check
from smoke_h1_wire import cpu_layout


def audit(stdout, events, streams, mode, workers):
    counts = check(stdout)
    accepted = streams // 2 if mode == 'half' else streams
    configs = [e for e in events if e['event'] == 'config']
    summaries = [e for e in events if e['event'] == 'summary']
    if len(configs) != 1 or len(summaries) != 1 or events[0] != configs[0] or events[-1] != summaries[0]:
        raise ValueError('missing/duplicate/misplaced peer config or summary')
    config, summary = configs[0], summaries[0]
    if (config['streams'], config['mode'], config['response_bytes']) != (streams, mode, 24):
        raise ValueError('wrong peer workload')
    if summary['refused'] or summary['failed'] or not 0 < summary['peak_live'] <= config['max_live']:
        raise ValueError('peer refused/failed work or exceeded its bound')
    phases = {}
    unstarted = []
    for event in events[1:-1]:
        name, ident = event['event'], event['id']
        if name not in ('admitted', 'batch', 'retired', 'unstarted'):
            raise ValueError('incomplete or unknown peer work')
        history = phases.setdefault(ident, [])
        if name == 'unstarted':
            if history != ['admitted'] or event['requests'] != 0:
                raise ValueError('unstarted connection contains request work')
            handshake = (event['phase'], event['control_bytes'], event['transport_close'], event['application_close']) == (
                'handshake', 0, 12, None)
            connected = (event['phase'] == 'connected' and event['control_bytes'] in (0, 3)
                         and event['transport_close'] is None and event['application_close'] == 0x100)
            shutdown = (event.get('shutdown') is True and event['transport_close'] is None
                        and event['application_close'] is None and
                        ((event['phase'] == 'handshake' and event['control_bytes'] == 0)
                         or (event['phase'] == 'connected' and event['control_bytes'] in (0, 3))))
            if not (shutdown or (event.get('shutdown', False) is False and (handshake or connected))):
                raise ValueError('invalid zero-request terminal ledger')
            history.append(name)
            unstarted.append(event)
            continue
        if name != ('admitted', 'batch', 'retired')[min(len(history), 2)] or len(history) == 3:
            raise ValueError('duplicate or unordered connection ledger')
        history.append(name)
        if name == 'retired' and (event['idle'] or event.get('application_close') != 0x100):
            raise ValueError('connection did not retire with H3_NO_ERROR')
        if name == 'batch' and (
                event['requests'], event['accepted'], event['cancelled'], event['cutoff'], event['response_bytes']) != (
                streams, accepted, streams-accepted, accepted*4, accepted*24):
            raise ValueError('wrong batch ledger')
    if (set(phases) != set(range(summary['admitted'])) or len(unstarted) > workers
            or any(h not in (['admitted', 'batch', 'retired'], ['admitted', 'unstarted']) for h in phases.values())):
        raise ValueError('missing connection or final drain ledger')
    connections = len(phases) - len(unstarted)
    if connections < workers:
        raise ValueError('missing completed connection per worker')
    expected = dict(threads=workers, started=connections*streams, completed=connections*accepted,
                    latency_samples=connections*accepted, request_errors=connections*(streams-accepted),
                    timeouts=0, connect_errors=0, dispatch_drops=0,
                    status_2xx=connections*accepted, status_3xx=0, status_4xx=0, status_5xx=0)
    if any(counts[k] != v for k, v in expected.items()):
        raise ValueError(f'client and peer ledgers differ: {counts}; expected {expected}')
    for worker in range(workers):
        started = counts[f'worker_{worker}_started']
        if started == 0 or started % streams or counts[f'worker_{worker}_completed'] != started//streams*accepted:
            raise ValueError('incomplete or inconsistent per-worker batches')
    control_bytes = 9 if accepted*4 >= 16384 else 7
    terminal_bytes = counts['response_bytes'] - connections*(accepted*24+control_bytes)
    if not 0 <= terminal_bytes <= sum(e['control_bytes'] for e in unstarted) or terminal_bytes % 3:
        raise ValueError('incorrect exact response/control byte accounting')
    return counts | dict(peer_connections=connections, unstarted_connections=len(unstarted),
                         unstarted_shutdown=sum(e.get('shutdown', False) for e in unstarted),
                         unstarted_control_bytes=terminal_bytes, goaway_cancellations=expected['request_errors'])


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def run_case(args):
    if os.readlink('/proc/self/ns/net') == os.readlink('/proc/1/ns/net'):
        raise ValueError('requires a fresh network namespace')
    args.output.mkdir(parents=True, exist_ok=False)
    placement = cpu_layout()
    identities = {str(p): digest(p) for p in (args.binary, args.peer)}
    with (args.output / 'network.log').open('x') as log:
        def command(*words):
            subprocess.run(words, check=True, stdout=log, stderr=subprocess.STDOUT)
        command('ip', 'link', 'add', 'xdp-client', 'numrxqueues', str(args.workers),
                'numtxqueues', str(args.workers), 'type', 'veth', 'peer', 'name', 'xdp-server',
                'numrxqueues', str(args.workers), 'numtxqueues', str(args.workers))
        for interface in ('lo', 'xdp-client', 'xdp-server'):
            command('ip', 'link', 'set', interface, 'up')
        command('ip', 'addr', 'add', '198.18.0.2/24', 'dev', 'xdp-server')
        for interface in ('xdp-client', 'xdp-server'):
            command('ethtool', '-K', interface, 'tx', 'off', 'tso', 'off', 'gso', 'off', 'gro', 'off')
            command('ethtool', '-k', interface)
    ready, stop, ledger = [args.output / n for n in ('ready', 'stop', 'events.jsonl')]
    peer_command = ['taskset', '-c', str(placement['server']), str(args.peer), '--bind', '198.18.0.2:8080',
                    '--streams', str(args.streams), '--mode', args.mode,
                    '--ready', str(ready), '--stop', str(stop), '--events', str(ledger)]
    clients = placement['clients'][:args.workers]
    client_command = ['taskset', '-c', ','.join(map(str, clients)), str(args.binary),
                      '--interface', 'xdp-client', '--source', '198.18.0.1/24', '--target', '198.18.0.2',
                      '--port', '8080', '--connections', str(args.workers), '--threads', str(args.workers),
                      '--parallel', str(args.streams), '--duration', str(args.duration), '--timeout', '10',
                      '--http3', '--insecure', '--server-name', 'localhost', '--host', 'localhost']
    if len(clients) == args.workers:
        client_command += ['--cpus', ','.join(map(str, clients))]
    row = dict(binary_sha256=identities, placement=placement, workers=args.workers, streams=args.streams,
               mode=args.mode, duration=args.duration, peer_command=peer_command, client_command=client_command,
               transport='veth generic/SKB copy; offloads disabled', queues=args.workers, passed=False)
    try:
        with (args.output / 'peer.log').open('x') as log:
            peer = subprocess.Popen(peer_command, stdout=log, stderr=subprocess.STDOUT)
            try:
                deadline = time.monotonic() + 10
                while not ready.exists() or not ready.read_text().strip():
                    if peer.poll() is not None or time.monotonic() > deadline:
                        raise ValueError('peer startup failed')
                    time.sleep(.01)
                result = subprocess.run(['/usr/bin/time', '-o', str(args.output / 'cpu.json'),
                                         '-f', '{"user":%U,"system":%S,"elapsed":%e}', *client_command],
                                        capture_output=True, text=True, timeout=args.duration+30)
                row.update(client_exit=result.returncode, stdout=result.stdout, stderr=result.stderr)
            finally:
                stop.touch(exist_ok=False)
                try:
                    peer.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    peer.kill()
                    peer.wait()
                    raise
            row['peer_exit'] = peer.returncode
        if result.returncode or peer.returncode:
            raise ValueError('client or peer process failed')
        row['counts'] = audit(result.stdout, [json.loads(line) for line in ledger.read_text().splitlines()],
                              args.streams, args.mode, args.workers)
        if any(digest(Path(p)) != h for p, h in identities.items()):
            raise ValueError('binary changed during trial')
        row['passed'] = True
    except Exception as error:
        row['failure'] = repr(error)
    (args.output / 'result.json').write_text(json.dumps(row, indent=2) + '\n')
    print(json.dumps({k: v for k, v in row.items() if k not in ('stdout', 'stderr', 'placement')}), flush=True)
    return 0 if row['passed'] else 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--peer', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--streams', type=int, choices=(512, 4096))
    parser.add_argument('--mode', choices=('half', 'empty'), default='half')
    parser.add_argument('--workers', type=int, choices=(1, 2), default=1)
    parser.add_argument('--duration', type=int, choices=range(1, 31), default=1)
    args = parser.parse_args()
    args.binary, args.peer = args.binary.resolve(strict=True), args.peer.resolve(strict=True)
    args.output = args.output.resolve()
    if args.streams:
        return run_case(args)
    args.output.mkdir(parents=True, exist_ok=False)
    for workers in (1, 2):
        for streams in (512, 4096):
            for mode in ('half', 'empty'):
                subprocess.run(['unshare', '--net', sys.executable, str(Path(__file__).resolve()),
                                '--binary', str(args.binary), '--peer', str(args.peer),
                                '--output', str(args.output / f'w{workers}-{streams}-{mode}'),
                                '--workers', str(workers), '--streams', str(streams), '--mode', mode,
                                '--duration', str(args.duration)], check=True)
    return 0


if __name__ == '__main__':
    sys.exit(main())
