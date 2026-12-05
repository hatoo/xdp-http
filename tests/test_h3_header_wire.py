"""Full-wire oracle regressions, adapted from hatoo/shb a31db9e (MIT)."""
import copy
from pathlib import Path
import sys
import unittest
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import h3_header_wire as peer


class WireTests(unittest.TestCase):
    def test_all_fixtures_decode_independently(self):
        for case in peer.CASES:
            wire, _, meta = peer.fixture(case)
            streams = {3: dict(wire='000400', fin=False), 0: dict(wire=wire.hex(), fin=True)}
            self.assertEqual(peer.audit_wire(streams, 1, case)['response_bytes'], meta['response_bytes'])

    def test_body_headers_fin_and_control_mutations(self):
        for case in peer.CASES:
            wire, _, _ = peer.fixture(case)
            valid = {3: dict(wire='000400', fin=False), 0: dict(wire=wire.hex(), fin=True)}
            for sid, key, value in [(0, 'fin', False), (3, 'fin', True), (3, 'wire', '000400070100'),
                                    (0, 'wire', (wire[:-1]+b'y').hex()),
                                    (0, 'wire', wire[:-1].hex()), (0, 'wire', (wire+b'x').hex()),
                                    (0, 'wire', (b'\0'+wire[1:]).hex())]:
                with self.subTest(case=case, sid=sid, key=key):
                    rows = copy.deepcopy(valid)
                    rows[sid][key] = value
                    with self.assertRaises(ValueError):
                        peer.audit_wire(rows, 1, case)
            with self.assertRaises(ValueError):
                peer.audit_wire({**valid, 4: valid[0]}, 1, case)


if __name__ == '__main__':
    unittest.main()
