#!/usr/bin/env python3
"""Duration-based AF_XDP header trials with independent request/FIN ledgers.

Adapted from hatoo/shb a31db9e benchmarks/h3_header_native.py (MIT) and
this repository's smoke_quinn_goaway.py. Timing requires a separate saturation
gate and repeated own-baseline confirmation; correctness alone is insufficient.
"""
import argparse
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

from check_latency_samples import check
from smoke_h1_wire import cpu_layout
from loss_diagnostics import deltas, snapshot, xdp_statistics

CASES = ('static', 'short', 'h4k', 'h16k', 'raw16k')


def audit(stdout, events, workers, connections, streams, response_bytes):
    counts = check(stdout)
    if counts['completed'] <= 0:
        raise ValueError('no completed responses')
    expected = dict(threads=workers, started=counts['completed'], request_errors=0,
                    connect_errors=0, timeouts=0, dispatch_drops=0,
                    status_2xx=counts['completed'], status_3xx=0, status_4xx=0, status_5xx=0)
    if any(counts[k] != v for k, v in expected.items()):
        raise ValueError('unexpected worker/request/error/status counters')
    if any(counts[f'worker_{i}_completed'] == 0 for i in range(workers)):
        raise ValueError('a worker completed no responses')
    if not events or events[0]['event'] != 'config' or events[-1]['event'] != 'summary':
        raise ValueError('missing ledger endpoints')
    config, summary, rows = events[0], events[-1], events[1:-1]
    if (config['streams'], config['response_bytes']) != (streams, response_bytes):
        raise ValueError('wrong peer workload')
    if (summary['refused'] or summary['failed'] or summary['admitted'] != connections
            or len(rows) != connections or not 1 <= summary['peak_live'] <= config['max_live']):
        raise ValueError('peer failure, reconnect, or connection bound')
    if {r['id'] for r in rows} != set(range(connections)):
        raise ValueError('missing/duplicate connection')
    for row in rows:
        if (row['event'] != 'connection' or not row['normal_close'] or row['requests'] <= 0
                or row['requests'] != row['finished']
                or row['response_bytes'] != row['finished'] * response_bytes):
            raise ValueError('incomplete response or abnormal close')
    if sum(r['finished'] for r in rows) != counts['completed']:
        raise ValueError('peer request/FIN and client sample counts differ')
    # Every persistent connection has exactly one three-byte SETTINGS prelude.
    if counts['response_bytes'] != counts['completed'] * response_bytes + connections * 3:
        raise ValueError('response/control byte totals differ')
    return counts | dict(peer_connections=len(rows), body_bytes=counts['completed'] * 13,
                         peer_lost_packets=sum(r['lost_packets'] for r in rows),
                         peer_sent_packets=sum(r['sent_packets'] for r in rows))


def cpu_pools(client_cpus, peer_cpus, workers):
    placement = cpu_layout()
    clients = ([int(x) for x in client_cpus.split(',')] if client_cpus
               else placement['clients'][:workers])
    peers = ([int(x) for x in peer_cpus.split(',')] if peer_cpus else [placement['server']])
    if (len(clients) != workers or len(set(clients)) != workers or not peers
            or len(set(peers)) != len(peers) or set(clients) & set(peers)
            or not set(clients + peers) <= set(placement['topology'])):
        raise ValueError('invalid or overlapping CPU pools')
    def cores(pool):
        return {(placement['topology'][c]['physical_package_id'],
                 placement['topology'][c]['core_id']) for c in pool}
    placement.update(clients=clients, peers=peers,
                     physical_separation=not bool(cores(clients) & cores(peers)),
                     distinct_client_cores=len(cores(clients)) == workers)
    return placement


def run_case(args):
    from h3_header_wire import digest, fixture, thread_ticks, timing
    if os.readlink('/proc/self/ns/net') == os.readlink('/proc/1/ns/net'):
        raise ValueError('requires a fresh network namespace')
    args.output.mkdir(parents=True, exist_ok=False)
    placement = cpu_pools(args.client_cpus, args.peer_cpus, args.workers)
    identities = {str(p): digest(p) for p in (args.binary, args.peer)}
    wire, _, meta = fixture(args.case)
    response = args.output / 'response.bin'
    response.write_bytes(wire)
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
    peer_command = ['taskset', '-c', ','.join(map(str, placement['peers'])), str(args.peer),
                    '--bind', '198.18.0.2:8080', '--streams', str(args.streams),
                    '--threads', str(len(placement['peers'])), '--max-live', str(args.connections),
                    '--response', str(response), '--ready', str(ready), '--stop', str(stop),
                    '--events', str(ledger)]
    client_command = ['taskset', '-c', ','.join(map(str, placement['clients'])), str(args.binary),
                      '--interface', 'xdp-client', '--source', '198.18.0.1/24', '--target', '198.18.0.2',
                      '--port', '8080', '--connections', str(args.connections), '--threads', str(args.workers),
                      '--cpus', ','.join(map(str, placement['clients'])),
                      '--parallel', str(args.streams), '--duration', str(args.duration), '--timeout', '10',
                      '--http3', '--insecure', '--server-name', 'localhost', '--host', 'localhost']
    row = dict(binary_sha256=identities, fixture=meta, placement=placement, workers=args.workers,
               connections=args.connections, streams=args.streams, duration=args.duration,
               peer_command=peer_command, client_command=client_command,
               transport='veth generic/SKB copy; offloads disabled', queues=args.workers,
               namespace=os.readlink('/proc/self/ns/net'), passed=False)
    def measured(cmd, name):
        return ['/usr/bin/time', '-f', '%U %S %e %M', '-o', str(args.output / (name+'.time')), *cmd]
    try:
        with (args.output / 'peer.log').open('x') as log:
            peer = subprocess.Popen(measured(peer_command, 'peer'), stdout=log, stderr=subprocess.STDOUT,
                                    start_new_session=True)
            try:
                deadline = time.monotonic() + 10
                while not ready.exists() or not ready.read_text().strip():
                    if peer.poll() is not None or time.monotonic() > deadline:
                        raise ValueError('peer startup failed')
                    time.sleep(.01)
                before = thread_ticks(peer.pid)
                if args.loss_diagnostics:
                    row['network_before'] = snapshot()
                start = time.monotonic()
                with (args.output / 'client.stdout').open('x') as stdout, (args.output / 'client.stderr').open('x') as stderr:
                    client_env = os.environ.copy()
                    if args.loss_diagnostics:
                        client_env['XDP_HTTP_LOSS_DIAGNOSTICS'] = '1'
                    client = subprocess.Popen(measured(client_command, 'client'), stdout=stdout, stderr=stderr,
                                              env=client_env,
                                              start_new_session=True)
                    try:
                        client.wait(timeout=args.duration + 30)
                    except subprocess.TimeoutExpired:
                        os.killpg(client.pid, signal.SIGKILL)
                        client.wait()
                        raise
                row['peer_active_wall'] = time.monotonic() - start
                after = thread_ticks(peer.pid)
                row['peer_thread_cpu_seconds'] = {tid:(ticks-before.get(tid, 0))/os.sysconf('SC_CLK_TCK')
                                                   for tid, ticks in after.items()}
                row['client_exit'] = client.returncode
                # Let the peer observe the normal close before stopping its endpoint.
                time.sleep(.1)
                if args.loss_diagnostics:
                    row['network_after_client'] = snapshot()
            finally:
                stop.touch(exist_ok=False)
                try:
                    peer.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    os.killpg(peer.pid, signal.SIGKILL)
                    peer.wait()
                    raise
            row['peer_exit'] = peer.returncode
        if args.loss_diagnostics:
            row['network_after_peer'] = snapshot()
            row['network_delta'] = deltas(row['network_before'], row['network_after_client'])
            row['xdp_statistics'] = xdp_statistics((args.output/'client.stderr').read_text(), args.workers)
            row['diagnostic_only'] = True
        if client.returncode or peer.returncode:
            raise ValueError('client or peer process failed')
        stdout = (args.output / 'client.stdout').read_text()
        row['counts'] = audit(stdout, [json.loads(line) for line in ledger.read_text().splitlines()],
                              args.workers, args.connections, args.streams, len(wire))
        row['report'] = dict(line.split(': ', 1) for line in stdout.splitlines() if ': ' in line)
        row['client_cpu'], row['peer_cpu'] = timing(args.output/'client.time'), timing(args.output/'peer.time')
        if any(digest(p) != h for p, h in identities.items()):
            raise ValueError('binary changed during trial')
        row['passed'] = True
    except Exception as error:
        row['failure'] = repr(error)
    (args.output / 'result.json').write_text(json.dumps(row, indent=2) + '\n')
    print(json.dumps(dict(output=str(args.output), passed=row['passed'],
                          counts=row.get('counts'), failure=row.get('failure'))), flush=True)
    return 0 if row['passed'] else 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--peer', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--case', choices=CASES)
    parser.add_argument('--streams', type=int, default=32)
    parser.add_argument('--connections', type=int, default=8)
    parser.add_argument('--workers', type=int, choices=(1, 2), default=1)
    parser.add_argument('--duration', type=int, choices=range(1, 31), default=1)
    parser.add_argument('--client-cpus')
    parser.add_argument('--peer-cpus')
    parser.add_argument('--loss-diagnostics', action='store_true')
    args = parser.parse_args()
    if not args.workers <= args.connections <= 64 or args.connections % args.workers or not 1 <= args.streams <= 1024:
        parser.error('invalid connection/stream bounds')
    args.binary, args.peer = args.binary.resolve(strict=True), args.peer.resolve(strict=True)
    args.output = args.output.resolve()
    if args.case:
        return run_case(args)
    if args.client_cpus or args.peer_cpus:
        parser.error('explicit placement requires a single --case')
    args.output.mkdir(parents=True, exist_ok=False)
    failed = []
    for workers in (1, 2):
        for case in CASES:
            result = subprocess.run(['unshare', '--net', sys.executable, str(Path(__file__).resolve()),
                                     '--binary', str(args.binary), '--peer', str(args.peer),
                                     '--output', str(args.output / f'w{workers}-{case}'),
                                     '--workers', str(workers), '--streams', str(args.streams),
                                     '--connections', str(args.connections), '--case', case,
                                     '--duration', str(args.duration),
                                     *(['--loss-diagnostics'] if args.loss_diagnostics else [])], check=False)
            if result.returncode:
                failed.append(dict(workers=workers, case=case, exit=result.returncode))
    (args.output / 'suite.json').write_text(json.dumps(dict(failed=failed), indent=2)+'\n')
    return int(bool(failed))


if __name__ == '__main__':
    sys.exit(main())
