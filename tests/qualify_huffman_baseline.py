"""Require actual AF_XDP false-success reproduction on the pinned old client.

Run as root in a fresh outer network namespace; each smoke case owns another
namespace. This is an original-code failure control, never a benchmark score.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
from check_smoke import check
from h2_huffman import HUFFMAN_BAD_PATHS


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    digest = hashlib.sha256(binary.read_bytes()).hexdigest()
    args.output.mkdir(parents=True, exist_ok=False)
    rows = []
    for workers in (1, 2):
        for path in HUFFMAN_BAD_PATHS:
            env = os.environ | {'XDP_HTTP_BIN': str(binary), 'XDP_HTTP_H2': '1',
                                'XDP_HTTP_THREADS': str(workers)}
            result = subprocess.run(['unshare', '--net', 'bash', 'scripts/smoke.sh', '--case', path],
                                    env=env, text=True, capture_output=True, timeout=30)
            label = f'w{workers}-{path[1:]}'
            (args.output / f'{label}.stdout').write_text(result.stdout)
            (args.output / f'{label}.stderr').write_text(result.stderr)
            # The negative-case checker must reject a client that exits zero
            # with fully successful samples; startup/timeouts/drops cannot pass.
            assert result.returncode == 1, (label, result.returncode, result.stderr)
            assert 'unexpected exit status 0 or statistics' in result.stderr, result.stderr
            assert f'{digest}  {binary}' in result.stderr
            check('/huffman-valid', 0, result.stdout, workers)
            fields = dict(line.split(': ', 1) for line in result.stdout.splitlines() if ': ' in line)
            rows.append(dict(path=path, workers=workers,
                             false_samples=int(fields['latency_samples']),
                             completed=int(fields['completed']), errors=int(fields['request_errors'])))
            print(label, rows[-1]['false_samples'], flush=True)
    assert hashlib.sha256(binary.read_bytes()).hexdigest() == digest
    (args.output / 'summary.json').write_text(json.dumps(dict(binary=str(binary), sha256=digest,
        cases=rows, false_samples=sum(r['false_samples'] for r in rows)), indent=2) + '\n')


if __name__ == '__main__':
    main()
