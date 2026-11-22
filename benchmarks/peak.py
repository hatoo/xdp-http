#!/usr/bin/env python3
"""Split physical cores equally between hfast and clients, sweep, then confirm peaks."""
import argparse
import json
import os
from pathlib import Path
import statistics
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
COMPARE = Path(__file__).with_name('compare.py')


def topology():
    output = subprocess.check_output(['lscpu', '-p=CPU,CORE,SOCKET'], text=True)
    cores = {}
    allowed = os.sched_getaffinity(0)
    for line in output.splitlines():
        if line.startswith('#'):
            continue
        cpu, core, socket = map(int, line.split(','))
        if cpu in allowed:
            cores.setdefault((socket, core), []).append(cpu)
    return [sorted(cpus) for _, cpus in sorted(cores.items())]


def representatives(cores):
    """Choose one CPU/core with unique CPU % N for hfast's reuseport selector."""
    count = len(cores)
    assigned = {}

    def match(core, visited):
        for cpu in cores[core]:
            residue = cpu % count
            if residue in visited:
                continue
            visited.add(residue)
            if residue not in assigned or match(assigned[residue][0], visited):
                assigned[residue] = (core, cpu)
                return True
        return False

    for core in range(count):
        if not match(core, set()):
            raise ValueError('Cannot choose one CPU per client core covering all hfast reuseport buckets')
    return [cpu for core, cpu in sorted(assigned.values())]


def profiles(cores):
    if len(cores) < 4 or len(cores) % 2:
        raise ValueError('An even number of at least four physical cores is required')
    half = len(cores) // 2
    server, client = cores[:half], cores[half:]
    physical = {'name': 'physical', 'threads': half,
                'server_cpus': [v[0] for v in server], 'client_cpus': representatives(client)}
    values = [physical]
    flat_server = [cpu for core in server for cpu in core]
    flat_client = [cpu for core in client for cpu in core]
    if len(flat_server) != len(flat_client):
        raise ValueError('Both physical-core halves must expose the same number of logical CPUs')
    if len(flat_client) > half:
        if {cpu % len(flat_server) for cpu in flat_client} != set(range(len(flat_server))):
            raise ValueError('SMT client CPUs do not cover all hfast reuseport buckets')
        values.append({'name': 'smt', 'threads': len(flat_client),
                       'server_cpus': flat_server, 'client_cpus': flat_client})
    if max(p['threads'] for p in values) > 64:
        raise ValueError('This preset exceeds xdp-http\'s 64-worker limit')
    return values


def candidates(directory, profile, repeats):
    result_file = directory / 'results.json'
    data = json.loads(result_file.read_text()) if result_file.exists() else []
    groups = {}
    for row in data:
        groups.setdefault((row['tool'], row['threads'], row['connections']), []).append(row)
    valid = []
    for (tool, threads, connections), rows in groups.items():
        if len(rows) != repeats:
            continue
        valid.append({'tool': tool, 'profile': profile['name'], 'threads': threads,
                      'connections': connections,
                      'median_rps': statistics.median(v['rps'] for v in rows),
                      'min_rps': min(v['rps'] for v in rows), 'max_rps': max(v['rps'] for v in rows),
                      'median_p99_us': statistics.median(v['p99_us'] for v in rows),
                      'client_cpu_seconds': statistics.median(v['client_cpu_seconds'] for v in rows),
                      'server_cpu_seconds': statistics.median(v['server_cpu_seconds'] for v in rows),
                      'directory': str(directory)})
    return valid


def measure(args, profile, connections, output, duration):
    command = [sys.executable, str(COMPARE), '--server', 'hfast', '--continue-on-error',
               '--thread-counts', str(profile['threads']),
               '--connection-counts', ','.join(map(str, connections)),
               '--client-cpus', ','.join(map(str, profile['client_cpus'])),
               '--server-cpus', ','.join(map(str, profile['server_cpus'])),
               '--duration', str(duration), '--repeats', str(args.repeats), '--output', str(output)]
    subprocess.run(command, check=True)
    return candidates(output, profile, args.repeats)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--plan', action='store_true', help='Print the CPU split without running anything')
    parser.add_argument('--duration', type=int, default=5)
    parser.add_argument('--confirm-duration', type=int, default=15)
    parser.add_argument('--repeats', type=int, default=3)
    parser.add_argument('--connections', type=lambda x: [int(v) for v in x.split(',')], default=[64,256,1024,4096,8192])
    parser.add_argument('--output', default=str(ROOT / 'benchmark-results' / ('peak-' + time.strftime('%Y%m%d-%H%M%S'))))
    args = parser.parse_args()
    if min(args.duration, args.confirm_duration, args.repeats) < 1 or any(not 1 <= c <= 32000 for c in args.connections):
        parser.error('durations/repeats must be positive and connection counts must be 1..32000')
    layout = profiles(topology())
    print(json.dumps(layout, indent=2), flush=True)
    if args.plan:
        return
    if os.geteuid() != 0:
        parser.error('Run with sudo to create isolated benchmark namespaces')
    out = Path(args.output).resolve()
    out.mkdir(parents=True, exist_ok=False)
    (out / 'plan.json').write_text(json.dumps({'profiles': layout, 'arguments': vars(args)}, indent=2))
    try:
        sweep = []
        for profile in layout:
            sweep += measure(args, profile, args.connections, out / profile['name'], args.duration)
            (out / 'sweep.json').write_text(json.dumps(sweep, indent=2))
        if any(not any(v['tool'] == tool for v in sweep) for tool in ['shb', 'xdp']):
            raise RuntimeError('No fully valid configuration for one or both tools; inspect failures.json')
        winners = {tool: max((v for v in sweep if v['tool'] == tool), key=lambda v: v['median_rps'])
                   for tool in ['shb', 'xdp']}
        (out / 'selected.json').write_text(json.dumps(winners, indent=2))
        confirmed = []
        # Rerun BOTH clients at each selected configuration, so matching-condition
        # comparisons accompany the independently selected per-tool peaks.
        for name, c in sorted({(v['profile'], v['connections']) for v in winners.values()}):
            profile = next(p for p in layout if p['name'] == name)
            confirmed += measure(args, profile, [c], out / f'confirm-{name}-c{c}', args.confirm_duration)
        (out / 'confirmed.json').write_text(json.dumps(confirmed, indent=2))
        lines = ['# Throughput search with equal physical-core budgets', '',
                 f'Sweep: {args.duration}s × {args.repeats}; confirmation: {args.confirm_duration}s × {args.repeats}.',
                 'Each side owns half the physical cores. Physical and SMT worker layouts are tested.', '',
                 '## Sweep winners (highest median among tested configurations)', '',
                 '| Tool | Layout | Workers | Connections | Median RPS |', '| --- | --- | ---: | ---: | ---: |']
        for tool, v in winners.items():
            lines.append(f"| {tool} | {v['profile']} | {v['threads']} | {v['connections']} | {v['median_rps']:,.0f} |")
        lines += ['', '## Longer confirmation runs', '',
                  '| Tool | Layout | Workers | Connections | Median RPS | Min–max RPS | p99 µs |',
                  '| --- | --- | ---: | ---: | ---: | ---: | ---: |']
        for v in confirmed:
            lines.append(f"| {v['tool']} | {v['profile']} | {v['threads']} | {v['connections']} | {v['median_rps']:,.0f} | {v['min_rps']:,.0f}–{v['max_rps']:,.0f} | {v['median_p99_us']:,.0f} |")
        for tool, winner in winners.items():
            if not any((v['tool'], v['profile'], v['connections']) == (tool, winner['profile'], winner['connections']) for v in confirmed):
                lines += ['', f'WARNING: {tool}\'s selected peak did not pass every confirmation trial. It is not a confirmed peak.']
            if winner['connections'] in (min(args.connections), max(args.connections)):
                lines += ['', f'WARNING: {tool}\'s sweep winner lies at the connection-range boundary; extend the sweep before claiming a ceiling.']
        lines += ['', 'Only configurations with all measured trials accepted are ranked. Rejected trials remain in failures.json.',
                  'These are measured peaks within the tested grid, not a proven global maximum.',
                  'WSL/veth, generic/SKB + copy, offloads disabled. Process affinity does not isolate host interrupts or the Windows scheduler.',
                  'Server worker CPU times and AF_XDP forwarding counts are saved in each trial result.',
                  'hfast retains CPU-modulo reuseport steering; the client CPU choices cover every server bucket but do not guarantee uniform utilization.']
        summary = '\n'.join(lines) + '\n'
        (out / 'SUMMARY.md').write_text(summary)
        print(summary, flush=True)
        print(f'Results: {out}', flush=True)
    finally:
        if 'SUDO_UID' in os.environ:
            for path in [out, *out.rglob('*')]:
                os.chown(path, int(os.environ['SUDO_UID']), int(os.environ['SUDO_GID']))


if __name__ == '__main__':
    main()
