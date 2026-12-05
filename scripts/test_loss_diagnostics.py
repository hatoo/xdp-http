import copy
import json
import unittest
from unittest.mock import patch

from loss_diagnostics import (LINK_COUNTERS, UDP_COUNTERS, XDP_COUNTERS, deltas,
                              link_stats, snapshot, udp_snmp, xdp_statistics)


class CounterTests(unittest.TestCase):
    def row(self, worker=0, length=48, errno=None):
        return dict(worker=worker, queue=worker, free_tx=2048, pending_tx=0, refill=0, packets=0,
                    socket=dict(returned_bytes=length, errno=errno,
                                **{key: i+1 if errno is None and length >= (i+1)*8 else None
                                   for i, key in enumerate(XDP_COUNTERS)}))

    def parse(self, rows, workers=1):
        return xdp_statistics('unrelated stderr\n' + '\n'.join(
            'XDP_LOSS_DIAGNOSTICS '+json.dumps(r) for r in rows), workers)

    def test_full_short_and_failed_results(self):
        for length in range(49):
            row = self.row(length=length)
            self.assertEqual(self.parse([row]), [row])
        row = self.row(length=None, errno=92)
        self.assertEqual(self.parse([row]), [row])
        rows = [self.row(1), self.row(0)]
        self.assertEqual(self.parse(rows, 2), rows[::-1])

    def test_missing_duplicate_and_fabricated_values_fail(self):
        for rows, workers in [([], 1), ([self.row(), self.row()], 2), ([self.row(1)], 1)]:
            with self.assertRaises(ValueError):
                self.parse(rows, workers)
        for length, field, value in [(24, 'rx_ring_full', 0), (48, 'rx_dropped', None),
                                     (48, 'tx_invalid_descs', -1), (48, 'rx_dropped', True)]:
            row = self.row(length=length)
            row['socket'][field] = value
            with self.assertRaises(ValueError):
                self.parse([row])
        row = self.row(length=None, errno=92)
        row['socket']['rx_dropped'] = 0
        with self.assertRaises(ValueError):
            self.parse([row])

    def test_snmp_missing_values_are_unknown(self):
        values = udp_snmp('Ip: A\nIp: 1\nUdp: InErrors RcvbufErrors\nUdp: 4 3\n')
        self.assertEqual(values['InErrors'], 4)
        self.assertEqual(values['RcvbufErrors'], 3)
        self.assertIsNone(values['MemErrors'])
        for text in ('', 'Udp: A A\nUdp: 1 2', 'Udp: A B\nUdp: 1', 'Udp: A\nUdp: -1'):
            with self.assertRaises(ValueError):
                udp_snmp(text)

    def test_link_missing_and_32bit_values_are_unknown(self):
        row = [dict(ifname='veth', stats64=dict(rx=dict(packets=5, dropped=2)))]
        values = link_stats(json.dumps(row), 'veth')
        self.assertEqual(values['rx_dropped'], 2)
        self.assertIsNone(values['tx_dropped'])
        row[0]['stats'] = row[0].pop('stats64')
        self.assertTrue(all(v is None for v in link_stats(json.dumps(row), 'veth').values()))
        with self.assertRaises(ValueError):
            link_stats(json.dumps(row), 'wrong')

    def test_counter_deltas_preserve_unknown_and_reset(self):
        before = {'udp': dict(counters={k:10 for k in UDP_COUNTERS}),
                  **{i:dict(counters={f'{d}_{k}':10 for d in ('rx', 'tx') for k in LINK_COUNTERS})
                     for i in ('xdp-client', 'xdp-server')}}
        after = copy.deepcopy(before)
        after['udp']['counters'].update(InErrors=13, RcvbufErrors=None, SndbufErrors=9)
        after['xdp-client']['counters'] = None
        values = deltas(before, after)
        self.assertEqual(values['udp']['InErrors'], 3)
        self.assertEqual(values['udp']['InDatagrams'], 0)
        self.assertIsNone(values['udp']['RcvbufErrors'])
        self.assertIsNone(values['udp']['SndbufErrors'])
        self.assertTrue(all(v is None for v in values['xdp-client'].values()))

    def test_capture_errors_remain_explicit(self):
        with patch('loss_diagnostics.Path.read_text', side_effect=OSError('unavailable')), \
             patch('loss_diagnostics.subprocess.check_output', side_effect=OSError('unavailable')):
            rows = snapshot()
        self.assertEqual(len(rows), 4)
        for row in rows.values():
            self.assertIn('unavailable', row['error'])
            self.assertIsNone(row.get('counters'))


if __name__ == '__main__':
    unittest.main()
