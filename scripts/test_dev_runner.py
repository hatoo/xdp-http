import unittest
from unittest.mock import patch
import dev_runner


class RunnerTests(unittest.TestCase):
    config = {'repository': '/tmp/project with spaces', 'user': 'tester',
              'uid': 1000, 'gid': 1000, 'h2_python': '/tmp/fixture/bin/python'}

    def test_smoke_always_starts_in_a_new_network_namespace(self):
        for mode in ('smoke', 'smoke-h2'):
            self.assertEqual(dev_runner.command(self.config, [mode]),
                             ['/usr/bin/unshare', '--net', '/bin/bash',
                              '/tmp/project with spaces/scripts/smoke.sh'])

    def test_rejects_unknown_commands_and_smoke_arguments(self):
        for args in (['bash'], ['smoke', '--case', '/'], ['smoke-h2', 'extra']):
            with self.assertRaises(ValueError):
                dev_runner.command(self.config, args)

    def test_benchmark_arguments_are_not_shell_code(self):
        for mode in ('compare', 'peak'):
            argv = dev_runner.command(self.config, [mode, '--output', '$(touch /tmp/not-executed)'])
            self.assertEqual(argv, ['/usr/bin/python3',
                                   f'/tmp/project with spaces/benchmarks/{mode}.py',
                                   '--output', '$(touch /tmp/not-executed)'])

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
