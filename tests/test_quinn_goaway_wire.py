import copy
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
from quinn_goaway_oracle import audit_wire


class WireTests(unittest.TestCase):
    def setUp(self):
        self.streams = {3: dict(wire='000400070110', fin=False)}
        self.streams.update({sid: dict(wire='01070000d954023133000d'+'78'*13, fin=True)
                             for sid in (0, 4, 8, 12)})

    def test_valid(self):
        self.assertEqual(audit_wire(self.streams, 8, 'half')['completed'], 4)

    def test_rejected_response(self):
        self.streams[16] = copy.deepcopy(self.streams[0])
        with self.assertRaises(ValueError):
            audit_wire(self.streams, 8, 'half')

    def test_missing_fin_or_critical_fin(self):
        for sid, fin in [(0, False), (3, True)]:
            streams = copy.deepcopy(self.streams)
            streams[sid]['fin'] = fin
            with self.subTest(sid=sid), self.assertRaises(ValueError):
                audit_wire(streams, 8, 'half')

    def test_corrupt_content_length_or_body(self):
        for wire in ['01070000d954023132000d'+'78'*13, '01070000d954023133000d'+'79'*13]:
            streams = copy.deepcopy(self.streams)
            streams[0]['wire'] = wire
            with self.subTest(wire=wire), self.assertRaises(ValueError):
                audit_wire(streams, 8, 'half')

    def test_wrong_goaway(self):
        self.streams[3]['wire'] = '000400070114'
        with self.assertRaises(ValueError):
            audit_wire(self.streams, 8, 'half')


if __name__ == '__main__':
    unittest.main()
