"""Houston on the health department's Hedgerow portal (fetch_houston_portal):
grease traps and enforcement files left out, only the new system's visits
shipped, places kept on their stored ids, the old feed's copy superseded.
Fixtures captured 2026-12-27."""
import copy
import json
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import dinescores_pipeline as dp  # noqa: E402

FIX = os.path.join(os.path.dirname(__file__), 'fixtures', 'houston_portal')
ROOT = os.path.join(os.path.dirname(__file__), '..')


def _portal():
    with open(os.path.join(FIX, 'portal.json'), encoding='utf-8') as f:
        return json.load(f)


class HoustonPortalTest(unittest.TestCase):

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

    def _run(self, portal, since='2026-11-10'):
        def fake(slug, path, body=None, timeout=None):
            self.assertEqual(slug, 'houstonhh')
            if path == 'disclosure/program/facilities':
                return {'result': portal['list'] if not body.get('pageNumber') else []}
            if '/inspectionDetails/' in path:
                return portal['details'][path.split('/facility/')[1].split('/')[0]]
            return portal['checks'][path.rsplit('/', 1)[1]]
        with mock.patch.object(dp, '_hh_json', side_effect=fake), mock.patch.object(dp, 'HH_DELAY', 0):
            return dp.fetch_houston_portal(since_date=since)

    def test_fetch(self):
        out = self._run(_portal())
        got = sorted((r['name'], r['address'], r['inspection_date'], r['inspection_type'],
                      r['risk_score'], r['total_violations']) for r in out)
        self.assertEqual(got, EXPECTED)
        for r in out:
            self.assertEqual((r['city'], r['state'], r['source']), ('Houston', 'TX', 'Houston Health Department'))
            self.assertIsNone(r['original_score'])            # the department publishes no score
            self.assertTrue(r['source_id'].startswith('hhd_'))
            self.assertEqual(r['supersedes_source_id'], 'hou_')
            self.assertTrue(r['source_url'].startswith('https://hhd-portal-prod.hedgerowsoftware.com/#/'))

    def test_left_out(self):
        names = {r['name'] for r in self._run(_portal())}
        # a grease trap and an enforcement file are not kitchens; the hotel's
        # only new-system visits are site calls ('Visit')
        for name in ('Jetero Market', 'Illegal Establishment Operation', 'Four Seasons Hotel Houston'):
            self.assertFalse(any(name.lower() in n.lower() for n in names), name)

    def test_empty_checklist_with_points_is_held(self):
        portal = _portal()
        methodist = next(f['id'] for f in portal['list'] if f['facilityName'].startswith('THE METHODIST'))
        visit = next(i for i in portal['details'][methodist] if i['inspectionType'] == 'Routine')
        clean = self._run(copy.deepcopy(portal))
        self.assertTrue(any(r['name'].startswith('The Methodist') and r['risk_score'] == 100 for r in clean))
        visit['hazardScore'] = 5
        held = self._run(portal)
        self.assertFalse(any(r['name'].startswith('The Methodist') for r in held))
        self.assertTrue(dp._FRESHNESS_HOLDS)

    def test_pest_title_reworded(self):
        out = self._run(_portal())
        lines = [v[2] for r in out for v in r['violations']]
        self.assertFalse(any(t.lower().startswith('insects, rodents') for t in lines))
        self.assertIn('Pests and animals: Observed gap at the bottom of the the exterior exit door of the '
                      'storage room, leaving gaps that may allow the entry of insects and rodents', lines)

    def test_staff_names_out_of_comments(self):
        # the portal's comments name staff with no clue the shared scrub
        # reads ("employee (<name>)"); the names here are made up
        portal = _portal()
        item = next(i for v in portal['checks'].values() for i in v
                    if i.get('cannedComments') and i['description'] == 'Food separated & protected')
        item['cannedComments'][0]['observationComment'] = (
            'Observed expired food handler certificates (Dolores, German, Wendell). '
            'Person in charge (PIC) Ignacio stated the cook was new')
        lines = [v[2] for r in self._run(portal) for v in r['violations']]
        got = next(t for t in lines if 'certificates' in t)
        self.assertTrue(got.startswith('Food separated & protected: '))     # the form's title stays
        self.assertIn('certificates ([name], [name], [name])', got)
        self.assertIn('Person in charge (PIC) staff stated', got)       # the shared scrub's word
        for name in ('Dolores', 'German', 'Wendell', 'Ignacio'):
            self.assertNotIn(name, got)

    def test_unname(self):
        un = dp._hou_unname
        self.assertEqual(un('Observed employee (Rosalind) not wearing a hair restraint'),
                         'Observed employee ([name]) not wearing a hair restraint')
        self.assertEqual(un('Observed PIC (Anwar Haddad) with a Food Handler Certificate'),
                         'Observed PIC ([name]) with a Food Handler Certificate')
        self.assertEqual(un('Observed 2 employees (ramon, Dolores) with expired certificates'),
                         'Observed 2 employees ([name], [name]) with expired certificates')
        # what is not a name stays word for word, capitals and all
        for plain in ('Observed (1) live German cockroach crawling on the wall (Back of Kitchen Area)',
                      'OBSERVED RAW SHELL EGGS STORED OVER KIMCHI IN PREP AREA REFRIGERATOR. DISCONTINUE.',
                      'Observed the expired City of Houston Food Dealer\'s Permit. Per GM, renewal is pending',
                      'Observed no certified food service manager (FSM) on duty',
                      'Observed (rice, flour, bread, cookies, etc.) without labels',
                      'Ice machine QUARANTINED until cleaned', ''):
            self.assertEqual(un(plain), plain)

    def test_wichita_falls_unname(self):
        # the same net on Wichita Falls' comments, with its own word list
        # (the names here are made up)
        un = dp._wfalls_unname
        self.assertIs(dp.HH_PORTALS['wichitafalls']['comment_fn'], un)
        # the shared scrub writes 'staff' for the tail of a list it knows
        self.assertEqual(un('Employees Odalys, Bertram, Quinlan could not provide food handler cards'),
                         'Employees [name], staff could not provide food handler cards')
        # a made-up name one typing slip from a word is still a name here
        self.assertNotIn('Deonta', un('Gloves were changed by Deonta before handling raw chicken'))
        self.assertEqual(un('Jasmine V, Odalys could not provide valid cards'),
                         '[name], [name] could not provide valid cards')
        self.assertEqual(un('UPDATE: Bertram via phone stated the part was ordered'),
                         'UPDATE: [name] via phone stated the part was ordered')
        for plain in ('Observed multiple flies in the kitchen area, Terminix is used for pest control',
                      'Thermometer not observed (Hotpoint freezer in the back)',
                      'Jasmine rice stored on the floor of the walk-in cooler',
                      'The Wichita Falls-Wichita County Public Health District requires a CFM'):
            self.assertEqual(un(plain), plain)

    def test_address(self):
        split = dp._hou_split_address
        self.assertEqual(split('3407 MONTROSE BLVD, B3A HOUISTON TX 77006'),
                         ('3407 MONTROSE BLVD', 'Houston', 'TX', '77006'))
        self.assertEqual(split('11800 ASTORIA BLVD, HOUSTON, TX 77089'),
                         ('11800 ASTORIA BLVD', 'Houston', 'TX', '77089'))
        self.assertEqual(split('7136 Clarewood Dr'), ('7136 Clarewood Dr', 'Houston', 'TX', ''))
        self.assertEqual(split('18220 TOMBALL PKWY HOUSTON TX 77070'),
                         ('18220 TOMBALL PKWY', 'Houston', 'TX', '77070'))
        self.assertEqual(split('22999 HIGHWAY 59 KINGWOOD TX 77339'),
                         ('22999 HIGHWAY 59', 'Houston', 'TX', '77339'))
        for junk in ('., TX', ', HOUSTON TX', ''):
            self.assertIsNone(split(junk), junk)

    def test_coarse_point_ships_no_pin(self):
        skipped = __import__('collections').defaultdict(int)
        row = {'id': 'x', 'facilityName': 'TACO STAND', 'siteAddress': '1 MAIN ST, HOUSTON TX 77002',
               'latitude': 29.75, 'longitude': -95.36, 'lastInspectionDate': '2026-12-01'}
        fac = dp._hh_facility(dp.HH_PORTALS['houstonhh'], row, skipped)
        self.assertEqual((fac['lat'], fac['lng']), (None, None))
        row.update(latitude=29.7530612, longitude=-95.3612)
        fac = dp._hh_facility(dp.HH_PORTALS['houstonhh'], row, skipped)
        self.assertEqual((fac['lat'], fac['lng']), (29.7530612, -95.3612))
        self.assertEqual(fac['name'], 'Taco Stand')

    def test_stored_spelling(self):
        # the table maps the row's key to the spelling the place is stored
        # under, so its restaurant id does not change
        places = dp._hou_places()
        self.assertGreaterEqual(len(places), dp.HOU_PLACES_MIN)
        for key, (name, address, city) in list(places.items())[:200]:
            self.assertEqual(dp._kkm_key(name, address, city), key)

    def test_weekly_list(self):
        with open(os.path.join(ROOT, '.github', 'workflows', 'refresh-data.yml'), encoding='utf-8') as f:
            sunday = next(line for line in f if 'SUNDAY="' in line).split('"')[1].split()
        self.assertIn('houstonportal', sunday)
        self.assertNotIn('houston', sunday)       # the old feed: both would store each visit twice


EXPECTED = [
    # one bar, two reports of one day (the department filed both)
    ('Club Viral', '7136 Clarewood Dr', '2026-11-20', 'Routine', 39, 36),
    ('Club Viral', '7136 Clarewood Dr', '2026-11-20', 'Routine', 67, 21),
    ('Il Me Jung Restaurant', '10017 Long Point Rd', '2026-12-10', 'Re-inspection', 84, 7),
    ("Richard's Liquors", '2545 Kirby Dr', '2026-12-18', 'Routine', 95, 4),
    # cited nothing and scored 0 points: the clean visit
    ('The Methodist Hospital (Vip Kitchen)', '6565 Fannin St', '2026-12-02', 'Routine', 100, 0),
]


if __name__ == '__main__':
    unittest.main()
