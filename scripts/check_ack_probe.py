#!/usr/bin/env python3
"""Reconcile every diagnostic packet and ACK before summarizing exposure."""
import argparse
import json
from pathlib import Path


def check(row):
    keys = ('calls', 'pushed', 'pushed_ack_only', 'retired', 'retired_ack_only',
            'lost', 'lost_ack_only', 'disposed', 'disposed_ack_only', 'seen',
            'seen_ack_only', 'suffix_moves', 'stable_retained_moves', 'max_flight',
            'max_cohort', 'max_stored', 'sparse_calls')
    if row['stride'] != 1 or any(type(row[k]) is not int or row[k] < 0 for k in keys):
        raise ValueError('invalid or sampled probe counts')
    if row['pushed'] != row['retired'] + row['lost'] + row['disposed']:
        raise ValueError('packet ownership does not reconcile')
    if row['pushed_ack_only'] != row['retired_ack_only'] + row['lost_ack_only'] + row['disposed_ack_only']:
        raise ValueError('ACK-only ownership does not reconcile')
    for key in ('pushed', 'retired', 'lost', 'disposed', 'seen'):
        if row[key + '_ack_only'] > row[key]:
            raise ValueError('ACK-only subset exceeds packet population')
    for name, total in (('flight', row['seen']), ('cohort', row['retired'])):
        hist = row[name + '_histogram_256_overflow']
        if len(hist) != 257 or any(type(v) is not int or v < 0 for v in hist) or sum(hist) != row['calls']:
            raise ValueError('missing ACK calls')
        minimum = sum(i * n for i, n in enumerate(hist))
        if total < minimum or (not hist[-1] and total != minimum):
            raise ValueError('histogram does not reconcile')
        if hist[-1] and row['max_' + name] < 256:
            raise ValueError('invalid overflow maximum')
    if (row['sparse_calls'] > row['calls'] or row['max_cohort'] > row['max_flight']
            or row['max_flight'] > row['max_stored'] or row['stable_retained_moves'] > row['suffix_moves']):
        raise ValueError('inconsistent diagnostic maxima or moves')


def summarize(root):
    results = []
    for case in sorted(root.glob('w*-*')):
        native = json.loads((case / 'result.json').read_text())
        rows = [json.loads(line.removeprefix('C448_ACK '))
                for line in (case / 'stderr').read_text().splitlines() if line.startswith('C448_ACK ')]
        if len(rows) != native['workers']:
            raise ValueError('missing or additional worker probe reports')
        for row in rows:
            check(row)
        sum_key = lambda key: sum(row[key] for row in rows)
        results.append(dict(case=native['case'], workers=native['workers'], sha256=native['sha256'],
            calls=sum_key('calls'), wide_flight_calls=sum(sum(r['flight_histogram_256_overflow'][32:]) for r in rows),
            wide_cohort_calls=sum(sum(r['cohort_histogram_256_overflow'][32:]) for r in rows),
            max_flight=max(r['max_flight'] for r in rows), max_cohort=max(r['max_cohort'] for r in rows),
            max_stored=max(r['max_stored'] for r in rows), suffix_moves=sum_key('suffix_moves'),
            stable_retained_moves=sum_key('stable_retained_moves'), retired=sum_key('retired'),
            retired_ack_only=sum_key('retired_ack_only'), pushed=sum_key('pushed'),
            disposed=sum_key('disposed'), disposed_ack_only=sum_key('disposed_ack_only'),
            sparse_calls=sum_key('sparse_calls'), rows=rows))
    if len(results) != 10:
        raise ValueError('expected all five cases with one and two workers')
    return results


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('root', type=Path)
    args = parser.parse_args()
    print(json.dumps(summarize(args.root), indent=2))
