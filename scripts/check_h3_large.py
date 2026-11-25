#!/usr/bin/env python3
"""Fail-closed finite response/FIN/receipt and native histogram accounting."""
import argparse
import json
from pathlib import Path

from check_latency_samples import check

BODY = 2 * 1024 * 1024
CHUNK = 16 * 1024
CASES = ('complete', 'truncated', 'no-fin', 'reset', 'timeout')


def audit_peer(peer, case, requests):
    if case not in CASES or not 1 <= requests <= 32:
        raise ValueError('invalid finite workload')
    if (peer['failures'] or peer['body'] != BODY or peer['chunk'] != CHUNK
            or peer['buffer_limit'] != 65536 or peer['requests'] != requests
            or peer['maximum'] != requests):
        raise ValueError('invalid fixture configuration or request ledger')
    connections = peer['connections']
    if not connections or len({c['connection'] for c in connections}) != len(connections):
        raise ValueError('duplicate or absent connections')
    rows = [r for c in connections for r in c['responses']]
    if len(rows) != requests:
        raise ValueError('missing or additional request receipts')
    for conn in connections:
        ids = [r['stream'] for r in conn['responses']]
        if not ids or len(set(ids)) != len(ids) or any(i < 0 or i % 4 for i in ids):
            raise ValueError('invalid request stream identities')
    target = BODY - 1 if case == 'truncated' else 2 * CHUNK if case in ('reset', 'timeout') else BODY
    frames = (target + CHUNK - 1) // CHUNK
    # HEADERS is 14 bytes; a full 16384-byte DATA chunk has a 5-byte prefix.
    # The last truncated chunk is 16383 bytes, with a 3-byte prefix.
    wire = 14 + target + frames * 5 - (2 if case == 'truncated' else 0)
    for row in rows:
        if (row['case'] != case or row['body_target'] != target
                or row['body_queued'] != target or row['data_frames'] != frames
                or row['wire_queued'] != wire
                or not 0 <= row['wire_acked'] <= wire
                or not 0 < row['peak_buffer'] <= 65536):
            raise ValueError('invalid body, wire length, receipt or buffer bound')
        # All data must be independently ACKed, even in the negative cases.
        if row['wire_acked'] != wire:
            raise ValueError('peer has not received all data acknowledgments')
        if case in ('complete', 'truncated'):
            if row['fin_offset'] != wire or not row['fin_acked'] or not row['sender_finished'] or row['reset_sent']:
                raise ValueError('missing FIN acknowledgment or unexpected reset')
        elif row['fin_offset'] is not None or row['fin_acked']:
            raise ValueError('unexpected FIN in a negative case')
        if row['reset_sent'] != (case == 'reset'):
            raise ValueError('incorrect reset ledger')
    uni_wire = 0
    for conn in connections:
        uni = conn['uni']
        if len(uni) != 3 or len({s['stream'] for s in uni}) != 3:
            raise ValueError('missing or duplicate H3 critical stream ledgers')
        for stream in uni:
            if stream['stream'] % 4 != 3 or stream['wire_queued'] != stream['wire_acked']:
                raise ValueError('unacknowledged critical stream bytes')
            uni_wire += stream['wire_queued']
    return dict(requests=requests, body_bytes=target * requests,
                response_stream_bytes=wire * requests, critical_stream_bytes=uni_wire,
                received_wire_bytes=wire * requests + uni_wire,
                fin_receipts=sum(r['fin_acked'] for r in rows),
                peak_stream_buffer=max(r['peak_buffer'] for r in rows))


def audit_native(peer, case, status, stdout, workers):
    ledger = audit_peer(peer, case, 8)
    if len(peer['connections']) != 2 or any(len(c['responses']) != 4 for c in peer['connections']):
        raise ValueError('expected two connections with four requests each')
    counts = check(stdout)
    if (counts['threads'] != workers or counts['started'] != 8
            or counts['connect_errors'] or counts['dispatch_drops']):
        raise ValueError('wrong finite workload, connect errors or dispatch drops')
    expected_completed = 8 if case == 'complete' else 0
    expected_timeout = 8 if case in ('no-fin', 'timeout') else 0
    if (status != (0 if expected_completed else 1)
            or counts['completed'] != expected_completed
            or counts['request_errors'] != 8 - expected_completed
            or counts['timeouts'] != expected_timeout
            or counts['status_2xx'] != expected_completed
            or counts['latency_samples'] != expected_completed
            or counts['response_bytes'] != ledger['received_wire_bytes']):
        raise ValueError('incorrect native completion, bytes, timeout or sample accounting')
    if any(counts[f'worker_{i}_started'] != 8 // workers for i in range(workers)):
        raise ValueError('not every worker ran its finite request quota')
    return dict(case=case, workers=workers, ledger=ledger, counts=counts)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('root', type=Path)
    args = parser.parse_args()
    rows = []
    for case in CASES:
        peer = json.loads((args.root / case / 'peer.json').read_text())
        rows.append(dict(case=case, **audit_peer(peer, case, 2)))
    print(json.dumps(rows, indent=2))
