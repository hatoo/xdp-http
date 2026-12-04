import unittest
from check_smoke import check


def stats(started=2, completed=0, errors=2, timeouts=0):
    return (f'threads: 1\ndispatch_drops: 0\nstarted: {started}\ncompleted: {completed}\nrequest_errors: {errors}\n'
            f'worker_0_started: {started}\nworker_0_completed: {completed}\nconnect_errors: 0\ntimeouts: {timeouts}\nstatus_2xx: {completed}\n')


class CheckSmokeTests(unittest.TestCase):
    def test_metadata_success_failure_and_mixed_accounting(self):
        for path in ('/length-103', '/length-204', '/length-trailer', '/length-continuation'):
            check(path, 1, stats())
            with self.assertRaises(ValueError):
                check(path, 0, stats(completed=2, errors=0))
            with self.assertRaises(ValueError):
                check(path, 1, stats(timeouts=2))
        check('/valid-204', 0, stats(completed=2, errors=0))
        good304 = stats(completed=2, errors=0).replace('status_2xx: 2', 'status_2xx: 0') + 'status_3xx: 2\n'
        check('/valid-304', 0, good304)
        with self.assertRaises(ValueError):
            check('/valid-304', 0, stats(completed=2, errors=0))
        check('/length-mixed', 0, stats(completed=1, errors=1))
        with self.assertRaises(ValueError):
            check('/length-mixed', 1, stats(completed=1, errors=1))
        for output in (stats(), stats(completed=2, errors=0), stats(completed=1, errors=2),
                       stats(completed=1, errors=1, timeouts=1)):
            with self.assertRaises(ValueError):
                check('/length-mixed', 0, output)

    def test_startup_failure_is_not_an_expected_request_error(self):
        with self.assertRaisesRegex(ValueError, 'missing HTTP statistics'):
            check('/truncated', 1, '')

    def test_valid_results(self):
        for path in ('/', '/chunked', '/close', '/continuation-mixed', '/continuation-trailers'):
            check(path, 0, stats(completed=2, errors=0))
            with self.assertRaises(ValueError):
                check(path, 0, stats(completed=1, errors=1))
        for path in ('/truncated', '/reset'):
            check(path, 1, stats())
        check('/stall', 1, stats(timeouts=2))

    def test_worker_count_and_dispatch_drops(self):
        output = stats(completed=2, errors=0).replace('threads: 1', 'threads: 2') + 'worker_1_started: 0\nworker_1_completed: 0\n'
        with self.assertRaises(ValueError):
            check('/', 0, output, threads=2)
        output = output.replace('worker_0_started: 2', 'worker_0_started: 1').replace('worker_0_completed: 2', 'worker_0_completed: 1').replace('worker_1_started: 0', 'worker_1_started: 1').replace('worker_1_completed: 0', 'worker_1_completed: 1')
        check('/', 0, output, threads=2)
        with self.assertRaises(ValueError):
            check('/', 0, output, threads=1)
        with self.assertRaises(ValueError):
            check('/', 0, output.replace('dispatch_drops: 0', 'dispatch_drops: 1'), threads=2)

    def test_wrong_failure_mode_is_rejected(self):
        with self.assertRaises(ValueError):
            check('/truncated', 1, stats(timeouts=2))
        with self.assertRaises(ValueError):
            check('/stall', 1, stats())
        with self.assertRaises(ValueError):
            check('/reset', 139, stats())


if __name__ == '__main__':
    unittest.main()
