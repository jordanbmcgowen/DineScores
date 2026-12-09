"""institution_kind (dinescores_pipeline.py) against the shared cases in
tests/fixtures/facility_kinds.json; node tests/test_facility_kind.mjs checks
the JS mirror (src/facilityKind.js) against the same file."""
import json
import os
import unittest

import dinescores_pipeline as p

HERE = os.path.dirname(os.path.abspath(__file__))
CASES = json.load(open(os.path.join(HERE, 'fixtures', 'facility_kinds.json')))['cases']


class FacilityKindTest(unittest.TestCase):
    def test_cases(self):
        for name, ftype, state, expected in CASES:
            with self.subTest(name=name, ftype=ftype):
                self.assertEqual(p.institution_kind(name, ftype, state), expected)

    def test_kinds_have_labels(self):
        for _, _, _, expected in CASES:
            if expected:
                self.assertIn(expected, p.FACILITY_KINDS)

    def test_record_kind_prefers_the_fetchers_kind(self):
        self.assertEqual(p.record_facility_kind({'name': 'Grace Commons', 'facility_kind': 'care'}), 'care')
        self.assertEqual(p.record_facility_kind({'name': 'Lincoln Elementary'}), 'school')
        self.assertEqual(p.record_facility_kind({'name': 'Grace Commons', 'facility_type': 'Hospital'}),
                         'hospital')
        self.assertEqual(p.record_facility_kind({'name': 'Taco Joint'}), '')

    def test_excluded_institutions(self):
        self.assertTrue(p.institution_excluded('Dallas County Jail Kitchen'))
        self.assertTrue(p.institution_excluded('Juvenile Detention Center School'))
        self.assertTrue(p.institution_excluded('St. Vincent Food Pantry'))
        self.assertFalse(p.institution_excluded('Lincoln Elementary'))
        self.assertFalse(p.institution_excluded('Mercy Hospital Cafe'))

    def test_js_mirror_has_the_same_patterns(self):
        js = open(os.path.join(HERE, '..', 'src', 'facilityKind.js')).read()
        for _, rx in p._KIND_PATTERNS:
            self.assertIn('/' + rx.pattern + '/i', js)
        self.assertIn('/' + p._KIND_NOISE_RE.pattern + '/gi', js)
        self.assertIn('/' + p._KIND_TX_ISD_RE.pattern + '/i', js)
        for kind, label in p.FACILITY_KINDS.items():
            self.assertIn(f"{kind}: '{label}'", js)


if __name__ == '__main__':
    unittest.main()
