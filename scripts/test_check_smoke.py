import unittest
from check_smoke import check


def stats(started=2, completed=0, errors=2, timeouts=0):
    return (f'started: {started}\ncompleted: {completed}\nrequest_errors: {errors}\n'
            f'connect_errors: 0\ntimeouts: {timeouts}\nstatus_2xx: {completed}\n')


class CheckSmokeTests(unittest.TestCase):
    def test_startup_failure_is_not_an_expected_request_error(self):
        with self.assertRaisesRegex(ValueError, 'missing HTTP statistics'):
            check('/truncated', 1, '')

    def test_valid_results(self):
        for path in ('/', '/chunked', '/close'):
            check(path, 0, stats(completed=2, errors=0))
        for path in ('/truncated', '/reset'):
            check(path, 1, stats())
        check('/stall', 1, stats(timeouts=2))

    def test_wrong_failure_mode_is_rejected(self):
        with self.assertRaises(ValueError):
            check('/truncated', 1, stats(timeouts=2))
        with self.assertRaises(ValueError):
            check('/stall', 1, stats())
        with self.assertRaises(ValueError):
            check('/reset', 139, stats())


if __name__ == '__main__':
    unittest.main()
