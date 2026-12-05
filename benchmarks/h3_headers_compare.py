#!/usr/bin/env python3
"""Saturation-gated, alternating own-baseline header trials in fresh namespaces.

This script retains every trial and a conservative review decision. It never
publishes a claim or treats a successful correctness check as a measured gain.
"""
import argparse
import json
from pathlib import Path
import statistics
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
from smoke_h3_headers import CASES


def clean_transport(row):
    return (row['passed'] and row['placement']['physical_separation']
            and row['counts']['peer_lost_packets'] == 0)


def saturation(row):
    if not clean_transport(row):
        return False
    cpu = row['client_cpu']
    if (cpu['wall_seconds'] <= 0 or row['peer_active_wall'] <= 0
            or not row['peer_thread_cpu_seconds']):
        return False
    busy = (cpu['user_seconds'] + cpu['system_seconds']) / cpu['wall_seconds']
    peer = max(row['peer_thread_cpu_seconds'].values()) / row['peer_active_wall']
    return busy >= .90 and peer <= .75


def stream_count(value):
    count = int(value)
    if not 1 <= count <= 1024:
        raise argparse.ArgumentTypeError('streams must be between 1 and 1024')
    return count


def summarize(rows):
    result = {}
    for phase in ('primary', 'confirmation'):
        result[phase] = {}
        for case in CASES:
            selected = [r for r in rows if r['phase'] == phase and r['case'] == case]
            rates = {variant: [float(r['result']['report']['rps']) for r in selected if r['variant'] == variant]
                     for variant in ('baseline', 'candidate')}
            if any(len(values) != 3 for values in rates.values()):
                raise ValueError('missing repeated trials')
            if any({r['repeat'] for r in selected if r['variant'] == variant} != {0, 1, 2}
                   for variant in rates):
                raise ValueError('missing or duplicate repeat identifiers')
            base, candidate = rates['baseline'], rates['candidate']
            result[phase][case] = dict(rps=rates, gain_percent=(statistics.median(candidate)/statistics.median(base)-1)*100,
                                       separated_percent=(min(candidate)/max(base)-1)*100,
                                       clean=all(clean_transport(r['result']) for r in selected),
                                       saturated=all(saturation(r['result']) for r in selected))
    affected = [result[p][c] for p in result for c in ('h4k', 'h16k')]
    controls = [result[p][c] for p in result for c in ('static', 'short', 'raw16k')]
    result['eligible_for_review'] = (all(r['saturated'] and r['gain_percent'] >= 3 and r['separated_percent'] >= 3
                                         for r in affected)
                                     and all(r['clean'] and abs(r['gain_percent']) <= 5 for r in controls))
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--baseline', type=Path, required=True)
    parser.add_argument('--candidate', type=Path, required=True)
    parser.add_argument('--peer', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--streams', type=stream_count, default=32,
                        help='identical concurrency per connection for both versions (default: 32)')
    args = parser.parse_args()
    args.output = args.output.resolve()
    args.output.mkdir(parents=True, exist_ok=False)
    script = Path(__file__).resolve().parents[1] / 'scripts/smoke_h3_headers.py'
    rows = []
    def trial(phase, case, variant, repeat, duration):
        out = args.output / f'{phase}-{case}-{variant}-{repeat}'
        subprocess.run(['unshare', '--net', sys.executable, str(script),
                        '--binary', str(getattr(args, variant).resolve()), '--peer', str(args.peer.resolve()),
                        '--output', str(out), '--case', case, '--duration', str(duration),
                        '--workers', '1', '--connections', '8', '--streams', str(args.streams)], check=True)
        row = dict(phase=phase, case=case, variant=variant, repeat=repeat,
                   result=json.loads((out/'result.json').read_text()))
        rows.append(row)
        return row['result']
    screens = []
    for case in ('h4k', 'h16k'):
        for variant in ('baseline', 'candidate'):
            trial('screen-warmup', case, variant, 0, 1)
            screens.append(trial('screen', case, variant, 0, 4))
    if not all(saturation(row) for row in screens):
        decision = dict(decision='AWAITING_PERFORMANCE_VALIDATION',
                        reason='saturation, peer capacity, physical separation, or loss gate failed',
                        screen_saturation=[saturation(row) for row in screens])
    else:
        for phase, cases in (('primary', CASES), ('confirmation', tuple(reversed(CASES)))):
            for case in cases:
                order = ('baseline', 'candidate') if phase == 'primary' else ('candidate', 'baseline')
                for variant in order:
                    trial(phase+'-warmup', case, variant, 0, 1)
                for repeat in range(3):
                    for variant in order if repeat % 2 == 0 else tuple(reversed(order)):
                        trial(phase, case, variant, repeat, 4)
        summary = summarize(rows)
        decision = dict(decision='REVIEW_REQUIRED' if summary['eligible_for_review'] else 'AWAITING_PERFORMANCE_VALIDATION',
                        summary=summary)
    decision['streams'] = args.streams
    decision['trials'] = rows
    (args.output/'decision.json').write_text(json.dumps(decision, indent=2)+'\n')
    print(json.dumps({k:v for k,v in decision.items() if k != 'trials'}))


if __name__ == '__main__':
    main()
