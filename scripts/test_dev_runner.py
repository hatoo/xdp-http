import json
import os
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
import dev_runner


class RunnerTests(unittest.TestCase):
    config = {'repository': '/tmp/project with spaces', 'user': 'tester',
              'uid': 1000, 'gid': 1000, 'h2_python': '/tmp/fixture/bin/python'}

    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix='xdp runner ')
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.binary = self.root / 'candidate $(false); with spaces'
        self.binary.write_text('#!/bin/sh\nexit 0\n')
        self.binary.chmod(0o755)

    def test_smoke_always_starts_in_a_new_network_namespace(self):
        for mode in ('smoke', 'smoke-h2'):
            self.assertEqual(dev_runner.command(self.config, [mode]),
                             (['/usr/bin/unshare', '--net', '/bin/bash',
                               '/tmp/project with spaces/scripts/smoke.sh'], None))

    def test_rejects_unknown_commands_and_smoke_arguments(self):
        for args in (['bash'], ['smoke', '--case', '/'], ['smoke-h2', 'extra']):
            with self.assertRaises(ValueError):
                dev_runner.command(self.config, args)

    def test_benchmark_arguments_are_not_shell_code(self):
        for mode in ('compare', 'peak'):
            argv, binary = dev_runner.command(self.config, [mode, '--output', '$(touch /tmp/not-executed)'])
            self.assertEqual(argv, ['/usr/bin/python3',
                                   f'/tmp/project with spaces/benchmarks/{mode}.py',
                                   '--output', '$(touch /tmp/not-executed)'])
            self.assertIsNone(binary)

    def test_environment_does_not_inherit_caller_overrides(self):
        with patch.dict('os.environ', {'PATH': '/tmp', 'PYTHONPATH': '/tmp',
                                     'XDP_HTTP_BIN': '/tmp/program', 'XDP_HTTP_H2': '1'}):
            env = dev_runner.environment(self.config, 'smoke')
        self.assertNotIn('PYTHONPATH', env)
        self.assertNotIn('XDP_HTTP_BIN', env)
        self.assertNotIn('XDP_HTTP_H2', env)
        self.assertEqual(env['SUDO_UID'], '1000')
        env = dev_runner.environment(self.config, 'smoke-h2')
        self.assertEqual(env['XDP_HTTP_H2'], '1')
        self.assertEqual(env['XDP_HTTP_H2_PYTHON'], self.config['h2_python'])

    def test_explicit_binary_is_resolved_and_kept_out_of_shell_arguments(self):
        link = self.root / 'candidate link'
        link.symlink_to(self.binary)
        for mode in ('smoke', 'smoke-h2'):
            with self.subTest(mode=mode):
                argv, binary = dev_runner.command(self.config, [mode, '--xdp', str(link)])
                self.assertEqual(binary, str(self.binary))
                self.assertEqual(argv, dev_runner.command(self.config, [mode])[0])
                with patch.dict(os.environ, {'XDP_HTTP_BIN': '/wrong', 'LD_PRELOAD': '/wrong',
                                             'XDP_HTTP_H3': '1', 'XDP_HTTP_THREADS': '99'}):
                    env = dev_runner.environment(self.config, mode, binary)
                self.assertEqual(env['XDP_HTTP_BIN'], str(self.binary))
                self.assertNotIn('LD_PRELOAD', env)
                self.assertNotIn('XDP_HTTP_H3', env)
                self.assertNotIn('XDP_HTTP_THREADS', env)
                self.assertEqual(env['PATH'], dev_runner.PATH)

    def test_invalid_smoke_options(self):
        invalid = [ ['--xdp'], ['--xdp', ''], ['--xdp', 'relative'],
                    ['--xdp=' + str(self.binary)], ['--xd', str(self.binary)],
                    ['--xdp', str(self.binary), 'extra'],
                    ['--xdp', str(self.binary), '--xdp', str(self.binary)],
                    ['--xdp', str(self.root / 'missing')], ['--xdp', str(self.root)] ]
        plain = self.root / 'not executable'
        plain.write_text('data')
        plain.chmod(0o644)
        broken = self.root / 'broken'
        broken.symlink_to(self.root / 'missing')
        loop = self.root / 'loop'
        loop.symlink_to(loop)
        invalid.extend(['--xdp', str(path)] for path in (plain, broken, loop))
        for mode in ('smoke', 'smoke-h2'):
            for options in invalid:
                with self.subTest(mode=mode, options=options), self.assertRaises(ValueError):
                    dev_runner.command(self.config, [mode, *options])

    def test_main_passes_only_explicit_selection_to_execve(self):
        config = dict(self.config, h2_python=sys.executable)
        config_file = Mock()
        config_file.stat.return_value = SimpleNamespace(st_uid=0, st_mode=0o100644)
        config_file.read_text.return_value = json.dumps(config)
        for mode in ('smoke', 'smoke-h2'):
            for options in ([], ['--xdp', str(self.binary)]):
                with self.subTest(mode=mode, options=options), \
                     patch.object(dev_runner, 'CONFIG', config_file), \
                     patch.object(sys, 'argv', ['xdp-http-dev', mode, *options]), \
                     patch('os.geteuid', return_value=0), patch('os.chdir') as chdir, \
                     patch('os.execve') as execute, \
                     patch.dict(os.environ, {'XDP_HTTP_BIN': '/wrong'}):
                    dev_runner.main()
                    chdir.assert_called_once_with(config['repository'])
                    execute.assert_called_once()
                    executable, argv, env = execute.call_args.args
                    self.assertEqual(executable, '/usr/bin/unshare')
                    self.assertEqual(argv, ['/usr/bin/unshare', '--net', '/bin/bash',
                                            config['repository'] + '/scripts/smoke.sh'])
                    self.assertEqual(env.get('XDP_HTTP_BIN'), str(self.binary) if options else None)
                    self.assertEqual(env.get('XDP_HTTP_H2'), '1' if mode == 'smoke-h2' else None)

    def test_invalid_selection_never_executes_or_changes_directory(self):
        config_file = Mock()
        config_file.stat.return_value = SimpleNamespace(st_uid=0, st_mode=0o100644)
        config_file.read_text.return_value = json.dumps(self.config)
        with patch.object(dev_runner, 'CONFIG', config_file), \
             patch.object(sys, 'argv', ['xdp-http-dev', 'smoke', '--xdp', '/missing']), \
             patch('os.geteuid', return_value=0), patch('os.chdir') as chdir, \
             patch('os.execve') as execute, self.assertRaises(ValueError):
            dev_runner.main()
        execute.assert_not_called()
        chdir.assert_not_called()
