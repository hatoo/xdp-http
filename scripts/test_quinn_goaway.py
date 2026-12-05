import copy
import unittest

from smoke_quinn_goaway import audit


class LedgerTests(unittest.TestCase):
    def setUp(self):
        self.fields = dict(threads=1, started=512, completed=256, latency_samples=256,
                           request_errors=256, connect_errors=0, timeouts=0, response_bytes=6151,
                           forwarded_packets=0, dispatch_drops=0, status_2xx=256, status_3xx=0,
                           status_4xx=0, status_5xx=0, worker_0_started=512, worker_0_completed=256,
                           worker_0_latency_samples=256)
        self.events = [dict(event='config', streams=512, mode='half', response_bytes=24, max_live=256),
                       dict(event='admitted', id=0),
                       dict(event='batch', id=0, requests=512, accepted=256, cancelled=256,
                            cutoff=1024, response_bytes=6144),
                       dict(event='retired', id=0, idle=False, application_close=0x100),
                       dict(event='summary', admitted=1, refused=0, failed=0, peak_live=1)]

    def run_audit(self, events=None, fields=None):
        output = '\n'.join(f'{k}: {v}' for k, v in (fields or self.fields).items())
        return audit(output, events or self.events, 512, 'half', 1)

    def test_exact_ledger(self):
        self.assertEqual(self.run_audit()['goaway_cancellations'], 256)

    def test_missing_samples(self):
        for key in ('latency_samples', 'worker_0_latency_samples'):
            fields = self.fields | {key: 255}
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.run_audit(fields=fields)

    def test_errors_and_drops(self):
        for key in ('request_errors', 'connect_errors', 'timeouts', 'dispatch_drops'):
            fields = self.fields | {key: self.fields[key]+1}
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.run_audit(fields=fields)

    def test_missing_duplicate_and_partial_peer_work(self):
        for index in range(1, 4):
            events = self.events[:index]+self.events[index+1:]
            with self.subTest(missing=index), self.assertRaises(ValueError):
                self.run_audit(events=events)
            events = self.events[:index]+[self.events[index]]+self.events[index:]
            with self.subTest(duplicate=index), self.assertRaises(ValueError):
                self.run_audit(events=events)
        events = copy.deepcopy(self.events)
        events[2]['event'] = 'partial'
        with self.assertRaises(ValueError):
            self.run_audit(events=events)

    def test_wrong_cutoff_or_response(self):
        for key in ('requests', 'accepted', 'cancelled', 'cutoff', 'response_bytes'):
            events = copy.deepcopy(self.events)
            events[2][key] += 1
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.run_audit(events=events)

    def test_bound_and_failures(self):
        for key, value in [('admitted', 2), ('refused', 1), ('failed', 1), ('peak_live', 257)]:
            events = copy.deepcopy(self.events)
            events[-1][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.run_audit(events=events)

    def test_idle_or_incorrect_close_is_not_retirement(self):
        for extra in (dict(idle=True), dict(application_close=None), dict(application_close=0)):
            events = copy.deepcopy(self.events)
            events[3].update(extra)
            with self.subTest(extra=extra), self.assertRaises(ValueError):
                self.run_audit(events=events)

    def test_extra_response_bytes_are_not_ignored(self):
        with self.assertRaises(ValueError):
            self.run_audit(fields=self.fields | dict(response_bytes=6152))

    def terminal(self, **changes):
        events = copy.deepcopy(self.events)
        event = dict(event='unstarted', id=1, phase='handshake', requests=0,
                     control_bytes=0, transport_close=12, application_close=None) | changes
        events[-1]['admitted'] = 2
        events[-1:-1] = [dict(event='admitted', id=1), event]
        return events

    def test_terminal_handshake_is_explicit_and_has_no_requests(self):
        counts = self.run_audit(events=self.terminal())
        self.assertEqual((counts['unstarted_connections'], counts['started']), (1, 512))
        for extra in (dict(requests=1), dict(transport_close=2), dict(control_bytes=3)):
            with self.subTest(extra=extra), self.assertRaises(ValueError):
                self.run_audit(events=self.terminal(**extra))

    def test_unstarted_bound_and_client_errors_remain_strict(self):
        events = self.terminal()
        events[-1]['admitted'] = 3
        events[-1:-1] = [dict(event='admitted', id=2), events[-2] | dict(id=2)]
        with self.assertRaises(ValueError):
            self.run_audit(events=events)
        with self.assertRaises(ValueError):
            self.run_audit(events=self.terminal(), fields=self.fields | dict(connect_errors=1))

    def test_connected_terminal_control_bytes_are_explicit(self):
        events = self.terminal(phase='connected', control_bytes=3, transport_close=None, application_close=256)
        for extra in (0, 3):
            counts = self.run_audit(events=events, fields=self.fields | dict(response_bytes=6151+extra))
            self.assertEqual(counts['unstarted_control_bytes'], extra)
        for extra in (1, 6):
            with self.subTest(extra=extra), self.assertRaises(ValueError):
                self.run_audit(events=events, fields=self.fields | dict(response_bytes=6151+extra))

    def test_unfinished_zero_request_handshake_is_not_a_completed_close(self):
        events = self.terminal(transport_close=None, shutdown=True)
        counts = self.run_audit(events=events)
        self.assertEqual((counts['peer_connections'], counts['unstarted_shutdown'], counts['completed']), (1, 1, 256))
        for extra in (dict(requests=1), dict(control_bytes=1), dict(shutdown=False), dict(transport_close=2)):
            events = self.terminal(transport_close=None, shutdown=True)
            events[-2].update(extra)
            with self.subTest(extra=extra), self.assertRaises(ValueError):
                self.run_audit(events=events)


if __name__ == '__main__':
    unittest.main()
