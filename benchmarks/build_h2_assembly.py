#!/usr/bin/env python3
"""Freeze exact revisions into separate Cargo targets, then verify native peers."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

from h2_assembly_fixture import HFAST_REV, MODES, prepare, check

BASELINE = 'b8bb52686107ffcbd782d9421dff4507f0ff1809'
CANDIDATE = 'f5f9df4f84cf0a57e319986e0488a79c69daf8b2'
SHB = 'dc01457b67a4ff7a98c031ec0f87975d7af3568f'


def run(command, **kwargs):
    return subprocess.run(list(map(str, command)), check=True, **kwargs)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--workspace', type=Path, required=True)
    parser.add_argument('--xdp-repository', type=Path, required=True)
    parser.add_argument('--hfast-repository', type=Path)
    parser.add_argument('--shb-repository', type=Path)
    parser.add_argument('--toolchain', default='1.100.0')
    parser.add_argument('--fixtures-only', action='store_true')
    args = parser.parse_args()
    root = args.workspace.resolve()
    root.mkdir(parents=True, exist_ok=False)
    (root / 'bin').mkdir()
    (root / 'evidence').mkdir()
    records = []
    env = dict(os.environ, CARGO_BUILD_JOBS='2', CARGO_INCREMENTAL='0')
    # No caller RUSTFLAGS, target-dir or RUSTC_WRAPPER can change just one side.
    for key in ('RUSTFLAGS', 'CARGO_ENCODED_RUSTFLAGS', 'CARGO_TARGET_DIR', 'RUSTC_WRAPPER'):
        env.pop(key, None)
    repos = dict(xdp=args.xdp_repository.resolve())
    for name in ('hfast', 'shb'):
        if args.fixtures_only and name == 'shb':
            continue
        supplied = getattr(args, name + '_repository')
        repos[name] = supplied.resolve() if supplied else root / (name + '-repository')
        if not supplied:
            run(['git', 'clone', '--quiet', 'https://github.com/hatoo/' + name, repos[name]])
    configurations = [('hfast-' + mode, 'hfast', HFAST_REV, mode) for mode in MODES]
    if not args.fixtures_only:
        configurations += [('xdp-A', 'xdp', BASELINE, None),
                           ('xdp-B', 'xdp', CANDIDATE, None), ('shb', 'shb', SHB, None)]
    # Validate every exact pin before starting any expensive build.
    for _, repo, revision, _ in configurations:
        run(['git', '-C', repos[repo], 'cat-file', '-e', revision + '^{commit}'])
    for name, repo, revision, mode in configurations:
        source = root / ('source-' + name)
        target = root / ('target-' + name)
        run(['git', '-C', repos[repo], 'worktree', 'add', '--detach', source, revision])
        if mode:
            prepare(source, mode)
        patch = run(['git', '-C', source, 'diff', '--binary'], text=True,
                    stdout=subprocess.PIPE).stdout
        (root / 'evidence' / (name + '.patch')).write_text(patch)
        if mode and mode != 'whole':
            shutil.copy2(source / 'src/h2-fixture-padding.bin', root / 'evidence' / (name + '-padding.bin'))
        with (root / 'evidence' / (name + '-build.log')).open('w') as log:
            run(['cargo', '+' + args.toolchain, 'build', '--locked', '--release',
                 '--target-dir', target], cwd=source, env=env, stdout=log, stderr=subprocess.STDOUT)
        binary = root / 'bin' / name
        shutil.copy2(target / 'release' / ('xdp-http' if repo == 'xdp' else repo), binary)
        binary.chmod(0o555)
        record = dict(name=name, revision=revision, binary=str(binary),
                      sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),
                      patch_sha256=hashlib.sha256(patch.encode()).hexdigest(),
                      target=str(target), mode=mode)
        records.append(record)
        (root / 'evidence/binaries.json').write_text(json.dumps(records, indent=2) + '\n')
        if mode:
            for workers in (1, 2):
                cases = check(binary, mode, workers)
                (root / 'evidence' / f'peer-{mode}-t{workers}.json').write_text(
                    json.dumps(dict(record, workers=workers, cases=cases), indent=2) + '\n')
        print(json.dumps(record), flush=True)
    for command, name in [(['rustc', '+' + args.toolchain, '-Vv'], 'rustc.txt'),
                          (['uname', '-a'], 'kernel.txt'),
                          (['lscpu', '-e=CPU,CORE,SOCKET,ONLINE'], 'topology.txt')]:
        with (root / 'evidence' / name).open('w') as file:
            run(command, stdout=file)


if __name__ == '__main__':
    main()
