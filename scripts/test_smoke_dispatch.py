"""Exercise real smoke.sh recursion with fake networking and client statistics.

These unprivileged dispatch contracts do NOT validate AF_XDP or HTTP protocols.
The real check_smoke.py still checks every synthetic success/expected failure.
"""
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import tempfile
import unittest

import dev_runner


SCRIPTS = Path(__file__).resolve().parent
STUB = r'''#!/usr/bin/python3
import json, os, pathlib, signal, sys
name = pathlib.Path(sys.argv[0]).name
args = sys.argv[1:]
env = os.environ
protocol = 'h3' if env.get('XDP_HTTP_H3') == '1' else 'h2' if env.get('XDP_HTTP_H2') == '1' else 'h1'
def record(kind, **extra):
    event = dict(kind=kind, args=args, protocol=protocol,
                 binary=env.get('XDP_HTTP_BIN'), **extra)
    fd = os.open(env['DISPATCH_TRACE'], os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
    try:
        os.write(fd, (json.dumps(event) + '\n').encode())
    finally:
        os.close(fd)
if name == 'readlink':
    if args in (['/proc/self/ns/net'], ['/proc/1/ns/net']):
        print('test-namespace' if 'self' in args[0] else 'host-namespace')
    else:
        os.execv('/usr/bin/readlink', ['readlink', *args])
elif name == 'unshare':
    assert args[:3] == ['--net', 'bash', 'scripts/smoke.sh'], args
    record('namespace')
    os.execvpe('bash', args[1:], env)
elif name in ('ip', 'ethtool'):
    record(name)
elif name in ('python3', 'fixture-python'):
    if args == ['-']:
        sys.stdin.read()  # Fake the TCP fixture readiness probe, never connect.
    elif args[:1] == ['-c']:
        assert args[1] in ('import h2', 'import aioquic'), args
    elif args[0] in ('scripts/server.py', 'scripts/h2_server.py', 'scripts/h3_server.py'):
        record('fixture')
        if '--ready-file' in args:
            pathlib.Path(args[args.index('--ready-file') + 1]).write_text('ready')
        signal.pause()  # The real smoke.sh EXIT trap terminates and reaps us.
    else:
        assert args[0] == 'scripts/check_smoke.py', args
        os.execv('/usr/bin/python3', ['python3', *args])
else:
    assert name.startswith(('candidate', 'xdp-http')), name
    threads = int(args[args.index('--threads') + 1])
    path = args[args.index('--path') + 1]
    record('client', executable=str(pathlib.Path(sys.argv[0]).resolve()), threads=threads, path=path)
    if path == env.get('DISPATCH_FAIL_CASE'):
        sys.exit(139)
    negative = path in ('/truncated', '/reset', '/stall', '/length-103', '/length-204', '/length-trailer', '/length-continuation')
    negative = negative or path.startswith(('/huffman-eos-', '/huffman-padding-', '/huffman-overlong-', '/huffman-truncated-')) or path == '/huffman-trailer'
    mixed = path in ('/length-mixed', '/huffman-mixed')
    completed = 0 if negative else threads if mixed else threads * 2
    print(f'threads: {threads}\ndispatch_drops: 0\nstarted: {threads * 2}\ncompleted: {completed}')
    print(f'request_errors: {threads * 2 - completed}\nconnect_errors: 0')
    print(f'timeouts: {threads * 2 if path == "/stall" else 0}\nstatus_2xx: {0 if path == "/valid-304" else completed}')
    print(f'status_3xx: {completed if path == "/valid-304" else 0}')
    print(f'latency_samples: {completed}')
    for i in range(threads):
        print(f'worker_{i}_started: 2\nworker_{i}_completed: {completed // threads}')
        print(f'worker_{i}_latency_samples: {completed // threads}')
    sys.exit(1 if negative else 0)
'''


class SmokeDispatchTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix='xdp smoke dispatch ')
        self.addCleanup(temporary.cleanup)
        workspace = Path(temporary.name)
        self.root = workspace / 'configured checkout'
        self.root.mkdir()
        (self.root / 'scripts').mkdir()
        for name in ('smoke.sh', 'check_smoke.py'):
            shutil.copy2(SCRIPTS / name, self.root / 'scripts' / name)
        self.commands = self.root / 'fake commands'
        self.commands.mkdir()
        for name in ('readlink', 'unshare', 'ip', 'ethtool', 'python3', 'fixture-python'):
            self.executable(self.commands / name, STUB)
        self.default = self.root / 'target/release/xdp-http'
        self.default.parent.mkdir(parents=True)
        self.executable(self.default, STUB + '\n# default binary\n')
        # The selected worktree/frozen binary can live outside the fixture repo.
        self.candidate = workspace / 'candidate $(touch SHOULD_NOT_EXIST); with spaces'
        self.executable(self.candidate, STUB + '\n# candidate binary\n')
        self.trace = self.root / 'trace.jsonl'
        self.config = {'repository': str(self.root), 'user': 'test',
                       'uid': os.getuid(), 'gid': os.getgid(),
                       'h2_python': str(self.commands / 'fixture-python')}

    @staticmethod
    def executable(path, content):
        path.write_text(content)
        path.chmod(0o755)

    def run_smoke(self, mode='smoke', binary=None, fail=None, case=None):
        options = [] if binary is None else ['--xdp', str(binary)]
        argv, selected = dev_runner.command(self.config, [mode, *options])
        env = dev_runner.environment(self.config, mode, selected)
        # Substitute OS/network boundaries only. Shell dispatch and the checker
        # execute unchanged; this harness never creates namespaces or interfaces.
        env.update(PATH=f'{self.commands}:{env["PATH"]}', DISPATCH_TRACE=str(self.trace),
                   XDP_HTTP_H3_PYTHON=self.config['h2_python'])
        if fail is not None:
            env['DISPATCH_FAIL_CASE'] = fail
        shell_argv = argv[2:] + ([] if case is None else ['--case', case])
        process = subprocess.Popen(shell_argv, env=env, cwd=self.root, text=True,
                                   stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                   start_new_session=True)
        try:
            stdout, stderr = process.communicate(timeout=60)
        finally:
            # Also reap fake servers/child shells if a broken dispatch times out.
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.communicate()
        result = subprocess.CompletedProcess(process.args, process.returncode, stdout, stderr)
        events = [json.loads(line) for line in self.trace.read_text().splitlines()] if self.trace.exists() else []
        self.assertFalse((self.root / 'SHOULD_NOT_EXIST').exists())
        return result, events

    def assert_matrix(self, result, events, expected_binary, protocols):
        self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
        paths = {'h1': ('/', '/chunked', '/close', '/truncated', '/reset', '/stall'),
                 'h2': ('/', '/interim', '/continuation', '/trailers', '/large', '/truncated', '/reset', '/stall',
                        '/length-103', '/length-204', '/length-trailer', '/length-continuation',
                        '/length-mixed', '/valid-204', '/valid-304'),
                 'h3': ('/', '/interim', '/trailers', '/large', '/truncated', '/reset', '/stall')}
        paths['h2'] += tuple(f'/huffman-{fault}-{field}{suffix}'
                             for fault in ('eos', 'padding', 'overlong', 'truncated')
                             for field in ('name', 'value') for suffix in ('', '-continuation'))
        paths['h2'] += ('/huffman-trailer', '/huffman-valid', '/huffman-raw', '/huffman-static', '/huffman-large', '/huffman-mixed')
        expected = [(protocol, workers, path) for protocol in protocols
                    for workers in (1, 2) for path in paths[protocol]]
        clients = [event for event in events if event['kind'] == 'client']
        self.assertEqual([(e['protocol'], e['threads'], e['path']) for e in clients], expected)
        resolved = str(expected_binary.resolve())
        self.assertTrue(all(e['binary'] == resolved for e in events))
        self.assertTrue(all(e['executable'] == resolved for e in clients))
        for event in clients:
            self.assertEqual('--http2' in event['args'], event['protocol'] == 'h2')
            self.assertEqual('--http3' in event['args'], event['protocol'] == 'h3')
        digest = hashlib.sha256(expected_binary.read_bytes()).hexdigest()
        self.assertEqual(result.stderr.count(f'{digest}  {resolved}\n'), len(expected))
        namespaces = [event for event in events if event['kind'] == 'namespace']
        # Full smoke has a protocol namespace outside each case namespace.
        self.assertEqual(len(namespaces), len(expected) + (3 if len(protocols) == 3 else 0))

    def test_default_binary_reaches_all_protocols_and_workers(self):
        result, events = self.run_smoke()
        self.assert_matrix(result, events, self.default, ('h1', 'h2', 'h3'))

    def test_explicit_binary_reaches_all_protocols_and_workers(self):
        link = self.root / 'candidate link'
        link.symlink_to(self.candidate)
        result, events = self.run_smoke(binary=link)
        self.assert_matrix(result, events, self.candidate, ('h1', 'h2', 'h3'))

    def test_h2_only_keeps_candidate_and_case_matrix(self):
        result, events = self.run_smoke(mode='smoke-h2', binary=self.candidate)
        self.assert_matrix(result, events, self.candidate, ('h2',))

    def test_binary_with_trailing_newline_is_not_a_different_executable(self):
        binary = Path(str(self.candidate) + '\n')
        self.executable(binary, STUB + '\n# distinct binary with newline\n')
        result, events = self.run_smoke(binary=binary, case='/')
        self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
        clients = [event for event in events if event['kind'] == 'client']
        self.assertEqual(len(clients), 1)
        self.assertEqual(clients[0]['executable'], str(binary))
        self.assertEqual(clients[0]['binary'], str(binary))
        digest = hashlib.sha256(binary.read_bytes()).hexdigest()
        self.assertIn(digest, result.stderr)

    def test_client_startup_failure_stops_suite(self):
        result, events = self.run_smoke(mode='smoke-h2', binary=self.candidate, fail='/reset')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('missing HTTP statistics', result.stderr)
        self.assertNotIn('smoke tests passed', result.stdout)
        clients = [event for event in events if event['kind'] == 'client']
        self.assertEqual(clients[-1]['path'], '/reset')
        self.assertTrue(all(event['threads'] == 1 for event in clients))

    def test_missing_default_stops_before_namespace_or_interface_setup(self):
        self.default.unlink()
        result, events = self.run_smoke()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('not an executable file', result.stderr)
        self.assertEqual(events, [])


if __name__ == '__main__':
    unittest.main()
