#!/usr/bin/env python3
"""Check statistics separately from process exit status, including startup errors."""
import sys


def check(path, status, output, threads=1):
    values = dict(line.split(': ', 1) for line in output.splitlines() if ': ' in line)
    required = {'started', 'completed', 'request_errors', 'connect_errors', 'timeouts', 'status_2xx', 'threads', 'dispatch_drops'}
    if path.startswith('/huffman-'):
        required.add('latency_samples')
        required.update(f'worker_{i}_latency_samples' for i in range(threads))
    required.update(f'worker_{i}_{field}' for i in range(threads) for field in ('started', 'completed'))
    missing = required - values.keys()
    if missing:
        raise ValueError(f'{path}: missing HTTP statistics ({", ".join(sorted(missing))}); '
                         f'generator exited {status}, possibly during startup. See stderr above.')
    v = {key: int(values[key]) for key in required}
    success_paths = ('/', '/chunked', '/close', '/interim', '/continuation', '/trailers', '/large', '/valid-204', '/valid-304',
                     '/huffman-valid', '/huffman-raw', '/huffman-static', '/huffman-large')
    if path in ('/length-mixed', '/huffman-mixed'):
        # The CLI exits successfully if any response completed; request errors
        # remain explicit and must account for every unsuccessful stream.
        valid = (status == 0 and v['completed'] > 0 and v['request_errors'] > 0
                 and v['connect_errors'] == 0 and v['timeouts'] == 0
                 and v['started'] == v['completed'] + v['request_errors']
                 and v['completed'] == v['status_2xx'])
    elif path in success_paths:
        expected_status = int(values.get('status_3xx', -1)) if path == '/valid-304' else v['status_2xx']
        valid = (status == 0 and v['completed'] > 0 and v['request_errors'] == 0
                 and v['connect_errors'] == 0 and v['timeouts'] == 0
                 and v['started'] == v['completed'] == expected_status)
    else:
        valid = (status == 1 and v['completed'] == 0 and v['request_errors'] > 0
                 and v['connect_errors'] == 0 and v['started'] == v['request_errors']
                 and (v['timeouts'] > 0 if path == '/stall' else v['timeouts'] == 0))
    valid = valid and all(v[f'worker_{i}_started'] > 0 for i in range(threads))
    if path in success_paths or path in ('/length-mixed', '/huffman-mixed'):
        valid = valid and all(v[f'worker_{i}_completed'] > 0 for i in range(threads))
    valid = valid and sum(v[f'worker_{i}_started'] for i in range(threads)) == v['started']
    valid = valid and sum(v[f'worker_{i}_completed'] for i in range(threads)) == v['completed']
    valid = valid and v['threads'] == threads and v['dispatch_drops'] == 0
    if path.startswith('/huffman-'):
        valid = valid and v['latency_samples'] == v['completed']
        valid = valid and all(v[f'worker_{i}_latency_samples'] == v[f'worker_{i}_completed'] for i in range(threads))
    if not valid:
        raise ValueError(f'{path}: unexpected exit status {status} or statistics: {v}')


if __name__ == '__main__':
    try:
        check(sys.argv[1], int(sys.argv[2]), sys.stdin.read(), int(sys.argv[3]))
    except ValueError as error:
        sys.exit(str(error))
