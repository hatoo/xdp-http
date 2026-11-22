#!/usr/bin/python3 -I
"""Installed as /usr/local/sbin/xdp-http-dev; intentionally trusts project code."""
import json
import os
from pathlib import Path
import sys

CONFIG = Path('/etc/xdp-http-dev.json')
PATH = '/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin'


def command(config, args):
    """Dispatch fixed entry points; benchmark options are passed as argv."""
    mode, *options = args
    root = Path(config['repository'])
    if mode in ('smoke', 'smoke-h2'):
        if options:
            raise ValueError(f'{mode} takes no arguments')
        return ['/usr/bin/unshare', '--net', '/bin/bash', str(root / 'scripts/smoke.sh')]
    if mode in ('compare', 'peak'):
        return ['/usr/bin/python3', str(root / 'benchmarks' / f'{mode}.py'), *options]
    raise ValueError(f'Unknown command: {mode}')


def environment(config, mode):
    env = {'PATH': PATH, 'LANG': 'C.UTF-8',
           'SUDO_USER': config['user'], 'SUDO_UID': str(config['uid']),
           'SUDO_GID': str(config['gid'])}
    if mode == 'smoke-h2':
        env['XDP_HTTP_H2'] = '1'
        env['XDP_HTTP_H2_PYTHON'] = config['h2_python']
    return env


def main():
    args = sys.argv[1:]
    if not args or args == ['--help']:
        print('Usage: sudo -n xdp-http-dev {status|smoke|smoke-h2|compare [OPTIONS]|peak [OPTIONS]}')
        return
    if os.geteuid() != 0:
        raise ValueError('Run via sudo -n /usr/local/sbin/xdp-http-dev')
    info = CONFIG.stat()
    if info.st_uid != 0 or info.st_mode & 0o022:
        raise ValueError('Configuration must be root-owned and not group/world writable')
    config = json.loads(CONFIG.read_text())
    if args == ['status']:
        print(f"Ready: uid={os.geteuid()}, repository={config['repository']}")
        for name, path in [('release binary', Path(config['repository']) / 'target/release/xdp-http'),
                           ('HTTP/2 fixture Python', Path(config['h2_python']))]:
            print(f'{name}: {path} ({"present" if path.is_file() else "missing"})')
        return
    argv = command(config, args)
    if args[0] == 'smoke-h2' and not Path(config['h2_python']).is_file():
        raise ValueError('HTTP/2 fixture Python missing; see README.md setup instructions')
    os.chdir(config['repository'])
    os.execve(argv[0], argv, environment(config, args[0]))


if __name__ == '__main__':
    try:
        main()
    except (ValueError, OSError) as error:
        sys.exit(str(error))
