"""Kent County MI (Grand Rapids): a Hedgehog tenant on the county's own host
whose checklists list cited items only. Fixtures captured 2026-12-06."""
import json
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402

FIX = os.path.join(os.path.dirname(__file__), 'fixtures', 'kent_mi')
CFG = dp.HH_PORTALS['kentmi']
CROSS_SHA256 = '7BCB0F2F2D1031A6AF8D61BAA835D2835A3B8BCC26D94A3B048B1655FB81298C'


def _portal():
    with open(os.path.join(FIX, 'portal.json'), encoding='utf-8') as f:
        return json.load(f)


class KentCountyMITest(unittest.TestCase):

    def setUp(self):
        self._saved = (dict(dp._FRESHNESS_HOLDS), dict(dp._GROUP_STATUS), dict(dp._GROUP_NOTES),
                       dp._FETCH_DEADLINE, dict(dp._HH_STREAK), dict(dp._HH_BLOCKED))
        dp._FRESHNESS_HOLDS.clear()
        dp._GROUP_STATUS.clear()
        dp._FETCH_DEADLINE = None

    def tearDown(self):
        (holds, status, notes, dp._FETCH_DEADLINE, streak, blocked) = self._saved
        for target, saved in ((dp._FRESHNESS_HOLDS, holds), (dp._GROUP_STATUS, status),
                              (dp._GROUP_NOTES, notes), (dp._HH_STREAK, streak), (dp._HH_BLOCKED, blocked)):
            target.clear()
            target.update(saved)

    def _run(self, portal, since='2026-05-01'):
        def fake(slug, path, body=None, timeout=None):
            self.assertEqual(slug, 'kentmi')
            if path == 'disclosure/program/facilities':
                return {'result': portal['list'] * 600}   # the size check wants a whole county
            if '/inspectionDetails/' in path:
                return portal['details'][path.split('/facility/')[1].split('/')[0]]
            return portal['checks'][path.rsplit('/', 1)[1]]
        with mock.patch.object(dp, '_hh_json', side_effect=fake), mock.patch.object(dp, 'HH_DELAY', 0):
            return dp.fetch_kent_mi(since_date=since)

    def test_fetch(self):
        out = self._run(_portal())
        got = sorted((r['name'], r['inspection_date'], r['risk_score'], r['total_violations']) for r in out)
        self.assertEqual(got, [
            ('China Buffet and Grill', '2026-05-04', 70, 14),
            ('China Buffet and Grill', '2026-11-12', 88, 6),
            ('Kent City Elementary School', '2026-05-04', 100, 0),      # a school kitchen, since 2026-12-09
            ('Kent City Elementary School', '2026-11-17', 100, 0),
            ('Long John Silvers #70153', '2026-06-04', 100, 0),
            ('Long John Silvers #70153', '2026-12-01', 100, 0),
            ('Westside Social', '2026-05-11', 99, 1),
            ('Westside Social', '2026-12-01', 92, 3),
        ])
        rec = next(r for r in out if r['name'] == 'Westside Social' and r['inspection_date'] == '2026-12-01')
        self.assertEqual((rec['state'], rec['source']), ('MI', 'Kent County Health Department (MI)'))
        self.assertEqual(rec['priority_violations'], 1)
        self.assertTrue(rec['source_id'].startswith('kentmi_'))
        # China Buffet's empty routine visit of 2026-05-14 had a follow-up a
        # week later: not a clean visit, held. The school ships, tagged.
        hold = str(dp._FRESHNESS_HOLDS.get(CFG['source']))
        self.assertIn('2026-05-14', hold)
        self.assertEqual({dp.record_facility_kind(r) for r in out if 'Elementary' in r['name']}, {'school'})

    def test_most_visits_empty_holds_the_empty_ones(self):
        portal = _portal()
        # every visit's checklist comes back empty
        portal['checks'] = {k: [] for k in portal['checks']}
        many = dict(portal)
        fac = portal['list'][0]
        many['list'], many['details'] = [], {}
        for n in range(25):
            f = dict(fac, id=f'f{n}', facilityName=f'Diner {n}', lastInspectionDate='2026-11-20T10:00:00-05:00')
            many['list'].append(f)
            many['details'][f'f{n}'] = [{'id': f'i{n}', 'inspectionDate': '2026-11-20T10:00:00-05:00',
                                         'inspectionType': 'Risk Based Inspection', 'inspectionReason': ' Routine'}]
            many['checks'][f'i{n}'] = []
        out = self._run(many, since='2026-11-01')
        self.assertEqual(out, [])
        self.assertEqual(dp._GROUP_STATUS[CFG['group']][0], 'error')

    def test_ca_bundle(self):
        path = dp._hh_verify('kentmi')
        self.assertTrue(path.endswith(os.path.join('data', 'certs', 'kent_county_ca_bundle.pem')))
        with open(path, encoding='utf-8') as f:
            text = f.read()
        self.assertIn('gd_tls_root-r1-cross-g2.crt', text)
        self.assertIn(':'.join(CROSS_SHA256[i:i + 2] for i in range(0, 64, 2))[:47], text.replace('\n# ', ''))
        self.assertIs(dp._hh_verify('lincoln'), True)
        with mock.patch.object(dp.requests, 'get') as get:
            get.return_value = mock.Mock(status_code=200, json=lambda: [])
            dp._hh_json('kentmi', 'x/')
        self.assertEqual(get.call_args.kwargs['verify'], path)

    def test_registered(self):
        self.assertIn(CFG['source'], jev_reader.SOURCE_TIER_SCORE_SOURCES)
        self.assertIn(CFG['source'], jev_reader.SOURCE_TIER_SOURCES)
        with open(os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows',
                               'refresh-data.yml')) as f:
            sunday = next(l for l in f.read().splitlines() if l.strip().startswith('SUNDAY='))
        self.assertIn('kentmi', sunday.replace('"', ' ').split())


class MichiganTenantsTest(unittest.TestCase):
    """Barry-Eaton, Calhoun, District 4 and Jackson County MI: Kent County's rules."""

    def test_configs(self):
        slugs = ('bedhd', 'calhounmi', 'dhd4', 'jacksonmi')
        for slug in slugs:
            cfg = dp.HH_PORTALS[slug]
            self.assertTrue(cfg['empty_is_clean'], slug)
            self.assertEqual(cfg['state'], 'MI')
            self.assertIn(cfg['source'], jev_reader.SOURCE_TIER_SCORE_SOURCES)
        prefixes = [c['prefix'] for c in dp.HH_PORTALS.values()]
        self.assertEqual(len(prefixes), len(set(prefixes)))
        # a follow-up is named by the type on District 4, by the reason elsewhere
        self.assertTrue(dp.HH_FOLLOWUP_RE.search('Follow Up'))
        self.assertTrue(dp.HH_FOLLOWUP_RE.search('Risk Based Inspection Follow-up'))
        self.assertFalse(dp.HH_FOLLOWUP_RE.search('Risk Based Inspection Routine'))
        self.assertTrue(dp.HH_PORTALS['dhd4']['ship_type_re'].search('Routine'))
        self.assertFalse(dp.HH_PORTALS['dhd4']['ship_type_re'].search('Pre-Opening'))
        cand, _ = dp._hh_candidates(dp.HH_PORTALS['dhd4'], {'id': 'f'}, [
            {'id': 'a', 'inspectionDate': '2026-10-01T10:00:00-04:00', 'inspectionType': 'Routine'},
            {'id': 'b', 'inspectionDate': '2026-10-08T10:00:00-04:00', 'inspectionType': 'Follow Up'},
            {'id': 'c', 'inspectionDate': '2026-11-20T10:00:00-05:00', 'inspectionType': 'Routine'},
        ], '2026-09-01', __import__('collections').Counter())
        self.assertEqual([(c['id'], c['followup_soon']) for c in cand], [('a', True), ('c', False)])
        with open(os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows',
                               'refresh-data.yml')) as f:
            sunday = next(l for l in f.read().splitlines() if l.strip().startswith('SUNDAY=')).replace('"', ' ')
        for slug in ('barryeaton', 'calhounmi', 'dhd4', 'jacksonmi'):
            self.assertIn(slug, sunday.split())

    def test_bhsj(self):
        # Branch-Hillsdale-St. Joseph: the row's hasInfractions flag, not the
        # empty list, says whether a visit with no cited item is clean
        cfg = dp.HH_PORTALS['bhsj']
        self.assertIn(cfg['source'], jev_reader.SOURCE_TIER_SCORE_SOURCES)
        self.assertIn(cfg['source'], jev_reader.SOURCE_TIER_SOURCES)
        cand, _ = dp._hh_candidates(cfg, {'id': 'f'}, [
            {'id': 'a', 'inspectionDate': '2026-10-01T10:00:00-04:00', 'inspectionType': 'Risk Based Inspection',
             'inspectionReason': ' Routine', 'hasInfractions': False},
            {'id': 'b', 'inspectionDate': '2026-10-08T10:00:00-04:00', 'inspectionType': 'Risk Based Inspection',
             'inspectionReason': ' Routine', 'hasInfractions': True},
            {'id': 'c', 'inspectionDate': '2026-10-15T10:00:00-04:00', 'inspectionType': 'Risk Based Inspection',
             'inspectionReason': 'Follow-up', 'hasInfractions': False},
        ], '2026-09-01', __import__('collections').Counter())
        self.assertEqual([c['id'] for c in cand], ['a', 'b'])
        self.assertTrue(dp._hh_clean_is_believable(cfg, cand[0], []))
        self.assertFalse(dp._hh_clean_is_believable(cfg, cand[1], []))
        with open(os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows',
                               'refresh-data.yml')) as f:
            sunday = next(l for l in f.read().splitlines() if l.strip().startswith('SUNDAY=')).replace('"', ' ')
        self.assertIn('bhsj', sunday.split())


if __name__ == '__main__':
    unittest.main()
