#!/usr/bin/env python3
"""Install the explicitly trusted development runner and its NOPASSWD rule."""
import argparse
import json
import os
from pathlib import Path
import pwd
import re
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
RUNNER = Path('/usr/local/sbin/xdp-http-dev')
CONFIG = Path('/etc/xdp-http-dev.json')
RULE = Path('/etc/sudoers.d/xdp-http-dev')


def atomic_install(path, content, mode):
    fd, name = tempfile.mkstemp(prefix=f'.{path.name}-', dir=path.parent)
    try:
        with os.fdopen(fd, 'wb') as out:
            out.write(content)
            os.fchmod(out.fileno(), mode)
            os.fchown(out.fileno(), 0, 0)
        os.replace(name, path)
    finally:
        if os.path.exists(name):
            os.unlink(name)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--check', action='store_true', help='Validate generated configuration without installing (no sudo needed)')
    parser.add_argument('--user', default=os.environ.get('SUDO_USER') or pwd.getpwuid(os.getuid()).pw_name)
    parser.add_argument('--h2-python', type=Path)
    args = parser.parse_args()
    account = pwd.getpwnam(args.user)
    if account.pw_uid == 0 or not re.fullmatch(r'[a-z_][a-z0-9_-]*[$]?', args.user):
        parser.error('Specify a non-root local username with --user')
    if not args.check and os.geteuid() != 0:
        parser.error('Installation requires sudo; --check does not')
    python = args.h2_python or Path(account.pw_dir) / '.local/share/xdp-http/h2-venv/bin/python'
    # Keep the venv executable path: resolving its symlink loses the venv.
    python = python.absolute()
    if not python.is_file():
        parser.error(f'Fixture Python missing: {python}; see README.md')
    config = {'repository': str(ROOT), 'user': account.pw_name,
              'uid': account.pw_uid, 'gid': account.pw_gid, 'h2_python': str(python)}
    rule = (f'# Trusted development code in {ROOT}; this is effectively root access.\n'
            f'{account.pw_name} ALL=(root) NOPASSWD: {RUNNER}\n')
    with tempfile.NamedTemporaryFile(mode='w', prefix='xdp-http-sudoers-') as temporary:
        temporary.write(rule)
        temporary.flush()
        subprocess.run(['/usr/sbin/visudo', '-cf', temporary.name], check=True)
    compile((ROOT / 'scripts/dev_runner.py').read_text(), str(RUNNER), 'exec')
    print(f'User: {account.pw_name}\nRepository: {ROOT}\nFixture Python: {python}')
    print('This permits running editable project scripts/binaries as root, including benchmark options.')
    if args.check:
        print('Configuration validated; nothing installed.')
        return
    # Refuse a broken pre-existing sudo configuration before making changes.
    subprocess.run(['/usr/sbin/visudo', '-c'], check=True)
    RUNNER.parent.mkdir(parents=True, exist_ok=True)
    RULE.parent.mkdir(mode=0o755, parents=True, exist_ok=True)
    atomic_install(RUNNER, (ROOT / 'scripts/dev_runner.py').read_bytes(), 0o755)
    atomic_install(CONFIG, (json.dumps(config, indent=2) + '\n').encode(), 0o644)
    atomic_install(RULE, rule.encode(), 0o440)
    subprocess.run(['/usr/sbin/visudo', '-c'], check=True)
    print('Installed. Check: sudo -n /usr/local/sbin/xdp-http-dev status')


if __name__ == '__main__':
    main()
