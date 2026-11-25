import unittest
from smoke_critical import audit


def report(completed=0, errors=8, timeouts=0):
    fields = dict(started=8, completed=completed, request_errors=errors,
                  connect_errors=0, timeouts=timeouts, status_2xx=completed,
                  status_3xx=0, status_4xx=0, status_5xx=0, threads=2,
                  dispatch_drops=0, response_bytes=13 * completed,
                  worker_0_started=4, worker_1_started=4,
                  worker_0_completed=completed // 2, worker_1_completed=completed // 2)
    return ''.join(f'{key}: {value}\n' for key, value in fields.items())


class ClosureOracle(unittest.TestCase):
    path = '/closure/control/reset'
    reason = 'peer closed a critical HTTP/3 stream'

    def events(self, code=0x104):
        return [dict(path=self.path, error_code=code)] * 2

    def test_requires_error_and_independent_close_code(self):
        audit(self.path, 1, report(), self.reason, self.events(), 2)
        for reason, events in [('', self.events()), (self.reason, []), (self.reason, self.events(0x100))]:
            with self.assertRaises(ValueError):
                audit(self.path, 1, report(), reason, events, 2)

    def test_cannot_accept_startup_failures_timeouts_or_successful_critical_responses(self):
        for status, text in [(2, report()), (1, ''), (1, report(timeouts=8)), (0, report(8, 0))]:
            with self.assertRaises(ValueError):
                audit(self.path, status, text, self.reason, self.events(), 2)

    def test_idle_replacement_may_close_normally_only_without_a_request(self):
        idle = dict(path=None, error_code=0x100, reason='benchmark complete')
        audit(self.path, 1, report(), self.reason, self.events() + [idle], 2)
        for invalid in [dict(idle, path=self.path), dict(idle, error_code=0x104),
                        dict(idle, reason='unexpected'), dict(idle, error_code=0x01)]:
            with self.assertRaises(ValueError):
                audit(self.path, 1, report(), self.reason, self.events() + [invalid], 2)
        for missing in [[idle], self.events()[:1] + [idle]]:
            with self.assertRaises(ValueError):
                audit(self.path, 1, report(), self.reason, missing, 2)

    def test_unknown_closed_streams_require_complete_success(self):
        for kind in ('unknown', 'empty', 'partial'):
            path = f'/closure/{kind}/fin'
            audit(path, 0, report(8, 0), '', [], 2)
            with self.assertRaises(ValueError):
                audit(path, 1, report(), '', [], 2)

    def test_rejects_duplicate_fields_drops_worker_skips_and_invalid_statuses(self):
        good = report()
        for text in [good + 'started: 8\n', good.replace('dispatch_drops: 0', 'dispatch_drops: 1'),
                     good.replace('worker_1_started: 4', 'worker_1_started: 0'),
                     good.replace('status_5xx: 0', 'status_5xx: 1')]:
            with self.assertRaises(ValueError):
                audit(self.path, 1, text, self.reason, self.events(), 2)


if __name__ == '__main__':
    unittest.main()
