#!/usr/bin/env python3
"""Audit explicit histogram counts; optionally wrap a native smoke candidate.

The existing smoke checker remains responsible for each fixture's expected exit
status and error mode. An audit failure returns 2, never the expected negative
case's exit status 1. Counts are never inferred from completion totals.
"""
import argparse
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys


def check(output):
    values = {}
    for line in output.splitlines():
        key, separator, value = line.partition(': ')
        if separator:
            if key in values:
                raise ValueError(f'duplicate report field: {key}')
            values[key] = value

    def count(key):
        if key not in values:
            raise ValueError(f'missing report field: {key}')
        if not re.fullmatch(r'[0-9]+', values[key]):
            raise ValueError(f'invalid unsigned count: {key}={values[key]}')
        return int(values[key])

    threads = count('threads')
    if not 1 <= threads <= 64:
        raise ValueError(f'invalid worker count: {threads}')
    required = {
        'started', 'completed', 'latency_samples', 'request_errors',
        'connect_errors', 'timeouts', 'response_bytes', 'forwarded_packets',
        'dispatch_drops', 'status_2xx', 'status_3xx', 'status_4xx', 'status_5xx',
    }
    worker_fields = {f'worker_{i}_{field}' for i in range(threads)
                     for field in ('started', 'completed', 'latency_samples')}
    unexpected = {key for key in values if key.startswith('worker_')} - worker_fields
    if unexpected:
        raise ValueError(f'unexpected worker fields: {sorted(unexpected)}')
    counts = {key: count(key) for key in sorted(required | worker_fields)}
    for i in range(threads):
        completed = counts[f'worker_{i}_completed']
        if counts[f'worker_{i}_latency_samples'] != completed:
            raise ValueError(f'worker {i}: latency samples do not match completions')
        if completed > counts[f'worker_{i}_started']:
            raise ValueError(f'worker {i}: completed more requests than started')
    for field in ('started', 'completed', 'latency_samples'):
        if sum(counts[f'worker_{i}_{field}'] for i in range(threads)) != counts[field]:
            raise ValueError(f'{field}: worker sum does not match merged count')
    if counts['latency_samples'] != counts['completed']:
        raise ValueError('merged latency samples do not match completions')
    if counts['started'] != counts['completed'] + counts['request_errors']:
        raise ValueError('requests did not fully drain')
    if counts['timeouts'] > counts['request_errors']:
        raise ValueError('timeouts exceed request errors')
    if sum(counts[f'status_{i}xx'] for i in range(2, 6)) != counts['completed']:
        raise ValueError('status counts do not match completions')
    return dict(threads=threads, **counts)


def run_candidate(binary, args):
    binary = Path(binary).resolve(strict=True)
    digest = hashlib.sha256(binary.read_bytes()).hexdigest()
    options = argparse.ArgumentParser(add_help=False)
    options.add_argument('--threads', type=int, default=1)
    options.add_argument('--path', default='/')
    options.add_argument('--http2', action='store_true')
    options.add_argument('--http3', action='store_true')
    selected, _ = options.parse_known_args(args)
    result = subprocess.run([str(binary), *args], capture_output=True, text=True)
    sys.stdout.write(result.stdout)
    sys.stdout.flush()
    sys.stderr.write(result.stderr)
    if result.returncode not in (0, 1):
        raise ValueError(f'candidate failed with unexpected exit status {result.returncode}')
    counts = check(result.stdout)
    if counts['threads'] != selected.threads:
        raise ValueError('reported worker count differs from command')
    if counts['dispatch_drops'] != 0:
        raise ValueError('native smoke lost dispatch packets')
    if hashlib.sha256(binary.read_bytes()).hexdigest() != digest:
        raise ValueError('candidate binary changed during native smoke')
    # This line is evidence in the raw native log, including the actual process
    # status for negative cases; the smoke script still checks its own oracle.
    print('LATENCY_AUDIT ' + json.dumps(dict(
        binary=str(binary), sha256=digest, status=result.returncode,
        protocol='h3' if selected.http3 else 'h2' if selected.http2 else 'h1',
        path=selected.path, counts=counts,
    ), sort_keys=True), file=sys.stderr, flush=True)
    return result.returncode


def main():
    try:
        if len(sys.argv) > 2 and sys.argv[1] == '--run':
            return run_candidate(sys.argv[2], sys.argv[3:])
        if len(sys.argv) != 1:
            raise ValueError('usage: check_latency_samples.py [--run BINARY ARGUMENTS...]')
        print(json.dumps(check(sys.stdin.read()), sort_keys=True))
        return 0
    except (OSError, ValueError) as error:
        print(f'latency audit failed: {error}', file=sys.stderr)
        return 2


if __name__ == '__main__':
    sys.exit(main())
