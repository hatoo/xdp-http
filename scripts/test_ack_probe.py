import copy
from pathlib import Path
import tempfile
import unittest

from ack_flight_probe import create, replace_once
from check_ack_probe import check


def row():
    flight, cohort = [0] * 257, [0] * 257
    flight[3] = cohort[2] = 1
    return dict(stride=1, calls=1, pushed=3, pushed_ack_only=2,
                retired=2, retired_ack_only=1, lost=0, lost_ack_only=0,
                disposed=1, disposed_ack_only=1, seen=3, seen_ack_only=2,
                suffix_moves=3, stable_retained_moves=1,
                max_flight=3, max_cohort=2, max_stored=3, sparse_calls=0,
                flight_histogram_256_overflow=flight, cohort_histogram_256_overflow=cohort)


class ProbeTests(unittest.TestCase):
    def test_packet_and_histogram_conservation(self):
        check(row())
        for field in ('pushed', 'pushed_ack_only', 'retired', 'retired_ack_only',
                      'lost', 'lost_ack_only', 'disposed', 'disposed_ack_only',
                      'seen', 'seen_ack_only', 'calls', 'stride'):
            broken = row()
            broken[field] += 5
            with self.subTest(field=field), self.assertRaises(ValueError): check(broken)

    def test_histogram_and_subset_mutants(self):
        for name in ('flight', 'cohort'):
            broken = row()
            broken[name + '_histogram_256_overflow'][0] += 1
            with self.assertRaises(ValueError): check(broken)
        for field, value in (('max_cohort', 4), ('max_flight', 4),
                             ('sparse_calls', 2), ('stable_retained_moves', 4)):
            broken = row()
            broken[field] = value
            with self.subTest(field=field), self.assertRaises(ValueError): check(broken)

    def test_no_unknown_source_patch_and_no_input_mutation(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'src/quic').mkdir(parents=True)
            recovery = root / 'src/quic/recovery.rs'
            recovery.write_text('unreviewed code')
            with self.assertRaisesRegex(ValueError, 'reviewed baseline'):
                create(root, root / 'probe')
            self.assertFalse((root / 'probe').exists())
            self.assertEqual(recovery.read_text(), 'unreviewed code')
        for text in ('absent', 'double double'):
            with self.assertRaises(ValueError): replace_once(text, 'double', 'new')
        self.assertEqual(replace_once('once', 'once', 'new'), 'new')


if __name__ == '__main__':
    unittest.main()
