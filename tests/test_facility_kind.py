"""institution_kind (dinescores_pipeline.py) against the shared cases in
tests/fixtures/facility_kinds.json; node tests/test_facility_kind.mjs checks
the JS mirror (src/facilityKind.js) against the same file."""
import json
import os
import unittest
from unittest import mock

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


class KindsOnlyBackfillTest(unittest.TestCase):
    """The refresh workflow's kinds_only input (2026-12-09)."""

    def setUp(self):
        self.saved = (p._FRESHNESS, dict(p._RUN_GROUPS))
        p._FRESHNESS = {'groups': {'Chicago': {'latest': '2026-12-06'}},
                        'sources': {'Chicago Data Portal': {'group': 'Chicago', 'latest': '2026-12-06'}}}

    def tearDown(self):
        p._FRESHNESS = self.saved[0]
        p._RUN_GROUPS.clear()
        p._RUN_GROUPS.update(self.saved[1])

    def test_needs_a_backfill_chunk(self):
        with mock.patch.dict(os.environ, {'BACKFILL_KINDS_ONLY': 'true'}, clear=False):
            os.environ.pop('BACKFILL_UNTIL_DATE', None)
            self.assertFalse(p._kinds_only())
            os.environ['BACKFILL_UNTIL_DATE'] = '2026-12-09'
            self.assertTrue(p._kinds_only())
            os.environ['BACKFILL_KINDS_ONLY'] = 'false'
            self.assertFalse(p._kinds_only())
            os.environ.pop('BACKFILL_UNTIL_DATE')

    def test_ships_only_kinds_and_moves_no_freshness(self):
        records = [{'name': 'Taco Joint', 'source': 'Chicago Data Portal', 'inspection_date': '2026-12-08'},
                   {'name': 'Lincoln Elementary', 'source': 'Chicago Data Portal', 'inspection_date': '2026-12-07'}]
        with mock.patch.dict(os.environ, {'BACKFILL_KINDS_ONLY': 'true', 'BACKFILL_UNTIL_DATE': '2026-12-09'}):
            p._record_group('Chicago', records)
        run = p._RUN_GROUPS['Chicago']
        self.assertEqual((run['status'], run['records'], run['latest']), ('ok', 1, '2026-12-07'))
        self.assertEqual(p._FRESHNESS['sources']['Chicago Data Portal']['latest'], '2026-12-06')
        self.assertEqual(p._FRESHNESS['groups']['Chicago']['latest'], '2026-12-06')
        with mock.patch.dict(os.environ, {'BACKFILL_UNTIL_DATE': '2026-12-09'}):
            p._record_group('Chicago', records)          # an ordinary chunk still moves it
        self.assertEqual(p._FRESHNESS['sources']['Chicago Data Portal']['latest'], '2026-12-08')


if __name__ == '__main__':
    unittest.main()
