#!/usr/bin/env python3
"""Own-baseline AF_XDP assembly comparison; never ranks incomplete/noisy runs.

Uses compare.trial's fresh namespaces and fixed worker affinity. All builds and
independent fixture checks must finish first. This script never builds anything.
"""
import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import statistics
import subprocess
import sys
from types import SimpleNamespace

import compare

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'scripts'))
from check_latency_samples import check as check_samples

MODES = ('whole', 'small', 'near-limit', 'alternating')


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def write(path, value):
    path.write_text(json.dumps(value, indent=2, allow_nan=False) + '\n')


def audit(tool, output, threads):
    result = compare.parse_result(tool, output, threads)
    if tool == 'xdp':
        counts = check_samples(output)
        if any(counts[name] for name in ('request_errors', 'connect_errors',
                                        'timeouts', 'dispatch_drops')):
            raise ValueError('unexpected error/timeout/drop')
        result['counts'] = counts
    else:
        raw = json.loads(output)
        result['requests'] = raw['requests']
        result['latency'] = raw['latencySeconds']
        # shb duration budgets can include requests never resolved at shutdown.
        # Keep that ledger explicit; shb is a separate control, not the gain.
        result['unresolved_budget'] = raw['requestBudget']['unresolved']
        result['latency_samples'] = raw['latencySamples']
        if (result['latency_samples'] != raw['requests']['ok']
                or raw['requests']['total'] != raw['requests']['ok'] + raw['requests']['errors']
                or result['unresolved_budget'] < 0
                or raw['requestBudget']['used'] != raw['requests']['total'] + result['unresolved_budget']):
            raise ValueError('shb sample/request budget ledger mismatch')
    for key in ('rps', 'p50_us', 'p99_us'):
        if not math.isfinite(result[key]) or result[key] <= 0:
            raise ValueError(f'invalid measurement: {key}')
    return result


def select_topology(rows, allow_smt=False):
    cores = {}
    for row in rows:
        cores.setdefault((row['package'], row['core']), row['cpu'])
    physical = list(cores.values())
    if len(physical) < 2:
        if not allow_smt or len(rows) < 2:
            raise RuntimeError('need two visible cores, or explicit --allow-smt with two logical CPUs')
        return dict(rows=rows, server_cpus=[rows[0]['cpu']], client_cpus=[rows[1]['cpu']],
                    worker_counts=[1], shared_physical_core=True,
                    skipped_two_workers='only two logical CPUs on one visible physical core')
    n = 2 if len(physical) >= 4 else 1
    return dict(rows=rows, server_cpus=physical[:n], client_cpus=physical[n:2*n],
                worker_counts=[1, 2] if n == 2 else [1],
                shared_physical_core=False,
                skipped_two_workers=None if n == 2 else 'fewer than four visible physical cores')


def topology(allow_smt=False):
    rows = []
    for cpu in sorted(os.sched_getaffinity(0)):
        path = Path(f'/sys/devices/system/cpu/cpu{cpu}/topology')
        rows.append(dict(cpu=cpu, core=int((path / 'core_id').read_text()),
                         package=int((path / 'physical_package_id').read_text()),
                         siblings=(path / 'thread_siblings_list').read_text().strip()))
    return select_topology(rows, allow_smt)


def trial(spec):
    args = SimpleNamespace(**spec)
    out = Path(args.output)
    out.mkdir(parents=True, exist_ok=False)
    # GNU time measures the actual client, not the setup/peer Python process.
    original_command = compare.client_command
    compare.client_command = lambda a, cpus: [
        '/usr/bin/time', '-f', '{"user_seconds":%U,"system_seconds":%S,"max_rss_kib":%M}',
        '-o', str(out / 'client-resource.json'), *original_command(a, cpus)]
    original_parse = compare.parse_result
    try:
        compare.trial(args)
    finally:
        compare.client_command = original_command
        compare.parse_result = original_parse
    result = audit(args.tool, (out / 'stdout.log').read_text(), args.threads)
    result.update(json.loads((out / 'result.json').read_text()))
    result['resource'] = json.loads((out / 'client-resource.json').read_text())
    if result['resource']['max_rss_kib'] <= 0:
        raise ValueError('missing client maximum RSS')
    # Preserve requested mode, binary identity and trial duration next to results.
    result.update(mode=args.mode, label=args.label, round=args.round, phase=args.phase,
                  binary_sha256=digest(args.xdp if args.tool == 'xdp' else args.shb))
    write(out / 'audited.json', result)


def paired(rows):
    pairs = {}
    for row in rows:
        key = row['round']
        if row['label'] not in ('A', 'B') or row['label'] in pairs.setdefault(key, {}):
            raise ValueError('duplicate/invalid pair label')
        pairs[key][row['label']] = row
    if set(pairs) != {0, 1, 2} or any(set(pair) != {'A', 'B'} for pair in pairs.values()):
        raise ValueError('three complete independent pairs required')
    ratios = [pairs[i]['B']['rps'] / pairs[i]['A']['rps'] for i in range(3)]
    return pairs, ratios


def control_summary(rows):
    _, ratios = paired(rows)
    if len({row['binary_sha256'] for row in rows}) != 1:
        raise ValueError('identical-binary control has different binaries')
    median = statistics.median(ratios)
    return dict(ratios=ratios, median=median,
                passed=abs(median - 1) <= .015 and max(abs(x - 1) for x in ratios) <= .03,
                gate='abs median paired difference <=1.5%; every pair <=3%')


def comparison_summary(rows):
    pairs, ratios = paired(rows)
    metrics = {}
    for label in ('A', 'B'):
        values = [pairs[i][label] for i in range(3)]
        metrics[label] = {key: statistics.median(row[key] for row in values)
                          for key in ('rps', 'p50_us', 'p99_us', 'client_cpu_seconds')}
        metrics[label]['max_rss_kib'] = max(row['resource']['max_rss_kib'] for row in values)
    return dict(ratios=ratios, median_gain=statistics.median(ratios)-1, metrics=metrics,
                all_pairs_above_three_percent=all(ratio > 1.03 for ratio in ratios),
                p99_ratio=metrics['B']['p99_us']/metrics['A']['p99_us'],
                rss_delta_kib=metrics['B']['max_rss_kib']-metrics['A']['max_rss_kib'])


def campaign(args):
    if os.geteuid() != 0:
        raise ValueError('run as root in the dedicated benchmark runner')
    out = args.output.resolve()
    out.mkdir(parents=True, exist_ok=False)
    placement = topology(args.allow_smt)
    paths = [args.baseline, args.candidate, args.shb,
             *(args.server_dir / f'hfast-{mode}' for mode in MODES)]
    hashes = {str(path): digest(path) for path in paths}
    write(out / 'metadata.json', dict(arguments={key: str(v) for key, v in vars(args).items()},
          topology=placement, binaries=hashes, kernel=os.uname().release,
          xdp='generic/SKB, copy, fresh veth namespaces; tx/tso/gso/gro disabled',
          softirq='not pinned; per-CPU /proc/softirqs snapshots recorded for each trial',
          control_gate='abs median <=1.5%, every pair <=3%; no automatic retries',
          acceptance='>=3% and uncertainty plus independent hosted confirmation; no automatic acceptance'))
    all_rows = []

    def run_one(mode, workers, phase, label, index, duration, tool='xdp', identical=False):
        selected = args.baseline if label == 'A' or identical else args.candidate
        name = f'{phase}-{mode}-t{workers}-{index}-{label}-{tool}'
        directory = out / name
        spec = dict(parent_netns=os.readlink('/proc/self/ns/net'), output=str(directory),
                    tool=tool, server='hfast', protocol='h2', threads=workers,
                    connections=args.connections, parallel=args.parallel, duration=duration,
                    client_cpus=','.join(map(str, placement['client_cpus'])),
                    server_cpus=','.join(map(str, placement['server_cpus'])),
                    xdp=str(selected), shb=str(args.shb),
                    hfast=str(args.server_dir / f'hfast-{mode}'), nginx='/usr/sbin/nginx',
                    shb_batch_linger=1, mode=mode, label=label, round=index, phase=phase)
        spec_path = out / (name + '.json')
        write(spec_path, spec)
        (out / (name + '-softirqs-before.txt')).write_text(Path('/proc/softirqs').read_text())
        command = ['unshare', '--net', sys.executable, str(Path(__file__).resolve()),
                   '--trial-spec', str(spec_path)]
        print(name, flush=True)
        with (out / (name + '.log')).open('w') as log:
            subprocess.run(command, check=True, stdout=log, stderr=subprocess.STDOUT,
                           timeout=duration+45)
        (out / (name + '-softirqs-after.txt')).write_text(Path('/proc/softirqs').read_text())
        row = json.loads((directory / 'audited.json').read_text())
        all_rows.append(row)
        write(out / 'results.json', all_rows)
        return row

    def pairs(mode, workers, phase, identical=False):
        for label in ('A', 'B'):
            run_one(mode, workers, phase+'-warmup', label, 0, 1, identical=identical)
        rows = []
        for index, order in enumerate((('A', 'B'), ('B', 'A'), ('A', 'B'))):
            for label in order:
                rows.append(run_one(mode, workers, phase, label, index, args.duration,
                                    identical=identical))
        return rows

    summary = dict(decision='AWAITING_PERFORMANCE_VALIDATION', comparisons=[], controls=[])
    try:
        # Exercise the actual candidate even if later timing controls fail.
        # These short guards are correctness evidence only, never gain samples.
        for workers in placement['worker_counts']:
            for mode in MODES:
                for label in ('A', 'B'):
                    run_one(mode, workers, 'correctness', label, 0, 1)
                run_one(mode, workers, 'correctness', 'A', 0, 1, tool='shb')
        for workers in placement['worker_counts']:
            control = control_summary(pairs('small', workers, 'control', identical=True))
            summary['controls'].append(dict(workers=workers, **control))
            write(out / 'summary.json', summary)
            if not control['passed']:
                summary['limitation'] = 'Hosted identical-binary controls failed; no candidate timing/automatic retry.'
                break
            for mode in MODES:
                run_one(mode, workers, 'shb-warmup', 'A', 0, 1, tool='shb')
                run_one(mode, workers, 'shb-control', 'A', 0, args.duration, tool='shb')
                result = comparison_summary(pairs(mode, workers, 'comparison'))
                run_one(mode, workers, 'shb-control', 'A', 1, args.duration, tool='shb')
                summary['comparisons'].append(dict(mode=mode, workers=workers, **result))
                write(out / 'summary.json', summary)
        else:
            summary['limitation'] = 'One hosted campaign only; independent confirmation and full evidence review required.'
        if hashes != {str(path): digest(path) for path in paths}:
            raise ValueError('immutable binary changed during campaign')
    except BaseException as error:
        summary['failure'] = repr(error)
        raise
    finally:
        write(out / 'summary.json', summary)
    print(json.dumps(summary, indent=2))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--trial-spec', type=Path)
    parser.add_argument('--baseline', type=Path)
    parser.add_argument('--candidate', type=Path)
    parser.add_argument('--shb', type=Path)
    parser.add_argument('--server-dir', type=Path)
    parser.add_argument('--output', type=Path)
    parser.add_argument('--duration', type=int, default=5)
    parser.add_argument('--connections', type=int, default=64)
    parser.add_argument('--parallel', type=int, default=32)
    parser.add_argument('--allow-smt', action='store_true',
                        help='Explicitly permit disjoint logical CPUs sharing one visible core; record the limitation')
    args = parser.parse_args()
    if args.trial_spec:
        trial(json.loads(args.trial_spec.read_text()))
    else:
        for name in ('baseline', 'candidate', 'shb', 'server_dir', 'output'):
            value = getattr(args, name)
            if value is None:
                parser.error(f'--{name.replace("_", "-")} is required')
            setattr(args, name, value.resolve())
        if args.duration < 1 or args.connections < 2 or not 1 <= args.parallel <= 4096:
            parser.error('invalid workload')
        campaign(args)


if __name__ == '__main__':
    main()
