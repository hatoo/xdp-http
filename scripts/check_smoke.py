#!/usr/bin/env python3
"""Check statistics separately from process exit status, including startup errors."""
import sys


def check(path, status, output):
    values = dict(line.split(': ', 1) for line in output.splitlines() if ': ' in line)
    required = {'started', 'completed', 'request_errors', 'connect_errors', 'timeouts', 'status_2xx'}
    missing = required - values.keys()
    if missing:
        raise ValueError(f'{path}: missing HTTP statistics ({", ".join(sorted(missing))}); '
                         f'generator exited {status}, possibly during startup. See stderr above.')
    v = {key: int(values[key]) for key in required}
    if path in ('/', '/chunked', '/close'):
        valid = (status == 0 and v['completed'] > 0 and v['request_errors'] == 0
                 and v['connect_errors'] == 0 and v['timeouts'] == 0
                 and v['started'] == v['completed'] == v['status_2xx'])
    else:
        valid = (status == 1 and v['completed'] == 0 and v['request_errors'] > 0
                 and v['connect_errors'] == 0 and v['started'] == v['request_errors']
                 and (v['timeouts'] > 0 if path == '/stall' else v['timeouts'] == 0))
    if not valid:
        raise ValueError(f'{path}: unexpected exit status {status} or statistics: {v}')


if __name__ == '__main__':
    try:
        check(sys.argv[1], int(sys.argv[2]), sys.stdin.read())
    except ValueError as error:
        sys.exit(str(error))
