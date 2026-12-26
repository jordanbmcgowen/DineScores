"""Portal tenants whose date filter is ignored, read as permit lists
('permit_list' in an MHD config: Toledo-Lucas, Lake and Geauga counties OH,
St. Clair County MI), and Cleveland, read in bucket mode.

The portal here is a stand-in that answers as the real ones measured on
2026-12-24: a search string is a LIKE pattern over the name and over 'street
city zip' (spaces any run of characters), the date filter is ignored, an
inspectionID sort gives one end of the ordering and an answer stops at 225
rows. Places are made up."""
import os
import re
import sys
import unittest
import uuid
from datetime import datetime, timedelta
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import dinescores_pipeline as dp  # noqa: E402

CAP = dp.MHD_QUERY_CAP


def _guid(n):
    return str(uuid.UUID(int=(n * 2654435761) % (1 << 128) + n)).upper()


def _permit(n, zip5, day='2026-12-10', name=None, city='Toledo', state='OH', program='Food',
            ptype='Commercial FSO < 25000 sq. ft. - Risk Level 3', purpose='Standard', zip_in_address=True):
    return {'inspectionID': _guid(n), 'establishmentName': name or f'Sample Kitchen {n}',
            'addressLine1': f'{1000 + n} Example Blvd', 'city': city, 'state': state, 'zip': zip5,
            'inspectionDate': f'{day}T00:00:00.000Z', 'purpose': purpose, 'programName': program,
            'permitType': ptype, 'inspectionType': None, 'score': 0,
            '_zip_searchable': zip_in_address}


class _Portal:
    """The search as measured: a LIKE over the name, and over the address
    with its ZIP (not on every tenant: `_zip_searchable`), capped, sortable,
    the date range ignored."""

    def __init__(self, permits, fail_terms=()):
        self.permits = permits
        self.fail_terms = set(fail_terms)
        self.calls = []

    def search(self, session, path, date_range, search_str='', purpose='', sort=None, label=''):
        self.calls.append((search_str, (sort or {}).get('field'), (sort or {}).get('direction')))
        if search_str in self.fail_terms:
            return None
        rx = re.compile('.*'.join(re.escape(tok).replace('_', '.') for tok in search_str.split()), re.I)
        rows = [p for p in self.permits
                if rx.search(p['establishmentName'])
                or rx.search(f"{p['addressLine1']} {p['city']} {p['zip'] if p['_zip_searchable'] else ''}")]
        field = (sort or {}).get('field')
        if field:
            rows.sort(key=lambda p: str(p.get(field) or ''), reverse=(sort.get('direction') == 'desc'))
        return rows[:CAP]


class PermitCase(unittest.TestCase):

    def setUp(self):
        self._saved = (dp._FRESHNESS, dp._MHD_PORTAL_BLOCKED, dp._FETCH_DEADLINE,
                       dp.SKIP_KNOWN_INSPECTIONS, set(dp._MHD_DEADLINE_CUT))
        dp._FRESHNESS = {'sources': {}, 'groups': {}}
        dp._MHD_PORTAL_BLOCKED = False
        dp._FETCH_DEADLINE = None
        dp.SKIP_KNOWN_INSPECTIONS = False
        p = mock.patch.object(dp.time, 'sleep')
        p.start()
        self.addCleanup(p.stop)

    def tearDown(self):
        (dp._FRESHNESS, dp._MHD_PORTAL_BLOCKED, dp._FETCH_DEADLINE,
         dp.SKIP_KNOWN_INSPECTIONS, cut) = self._saved
        dp._MHD_DEADLINE_CUT.clear()
        dp._MHD_DEADLINE_CUT.update(cut)

    def listing(self, permits, terms, **kw):
        portal = _Portal(permits, **kw)
        with mock.patch.object(dp, '_mhd_search_all_pages', side_effect=portal.search):
            out = dp._mhd_permit_rows(object(), 'tenant', terms, label='Sample County')
        return out, portal

    def fetch(self, permits, slug, since, until=None, **kw):
        portal = _Portal(permits, **kw)
        config = dp.MHD_METRO_JURISDICTIONS[slug]
        with mock.patch.object(dp, '_mhd_search_all_pages', side_effect=portal.search):
            out = dp._fetch_mhd_jurisdiction_api(object(), slug, config, since_date=since,
                                                 until_date=until, fetch_violations=False)
        return out, portal


class SplitTests(PermitCase):

    def test_a_zip_prefix_splits_by_its_next_digit(self):
        self.assertEqual(dp._mhd_permit_children('436', {}), [f'436{d}' for d in '0123456789'])
        self.assertEqual(dp._mhd_permit_children('4360', {})[0], '43600')

    def test_a_zip_splits_by_zip_plus_four_where_the_rows_carry_one(self):
        rows = {str(n): {'zip': '92801-1234'} for n in range(10)}
        self.assertEqual(dp._mhd_permit_children('92801', rows)[3], '92801-3')

    def test_a_zip_with_no_plus_four_splits_by_a_digit_of_the_address(self):
        rows = {str(n): {'zip': '43615'} for n in range(10)}
        self.assertEqual(dp._mhd_permit_children('43615', rows), [f'{d} 43615' for d in '0123456789'])
        self.assertEqual(dp._mhd_permit_children('3 43615', rows)[7], '37 43615')
        self.assertEqual(dp._mhd_permit_children('371 43615', rows), [])       # three digits, then give up

    def test_a_name_term_cannot_be_split(self):
        self.assertEqual(dp._mhd_permit_children('a', {}), [])
        self.assertEqual(len(dp.MHD_PERMIT_NAME_TERMS), 36)


class ListingTests(PermitCase):

    def test_a_prefix_under_the_cap_is_one_search(self):
        permits = [_permit(n, '43412') for n in range(60)]
        (rows, short), portal = self.listing(permits, ['434'])
        self.assertEqual((len(rows), short), (60, []))
        self.assertEqual(portal.calls, [('434', 'inspectionID', 'asc')])

    def test_a_county_is_listed_whole_through_its_zip_prefixes(self):
        permits = ([_permit(n, f'436{n % 24:02d}') for n in range(1500)]            # 24 Toledo ZIPs
                   + [_permit(5000 + n, '43615') for n in range(600)]                # one ZIP past both ends
                   + [_permit(9000 + n, '43537', city='Maumee') for n in range(140)])
        (rows, short), portal = self.listing(permits, ['434', '435', '436'])
        self.assertEqual({r['inspectionID'] for r in rows}, {p['inspectionID'] for p in permits})
        self.assertEqual(short, [])
        self.assertIn('3 43615', {c[0] for c in portal.calls})                     # split by a street digit

    def test_a_small_tenant_is_listed_by_the_name_terms_where_its_zips_do_not_match(self):
        names = ['Arby\'s', 'KFC', 'Bob Evans', '7 Brew', 'Dairy Queen', 'CVS #12', 'Wendy\'s', 'Subway']
        permits = [_permit(n, '44060', name=f'{names[n % len(names)]} {n}', city='Mentor',
                           zip_in_address=n % 2 == 0) for n in range(150)]
        (by_zip, _), _ = self.listing(permits, ['440'])
        self.assertEqual(len(by_zip), 75)                                          # the ZIP misses half
        (rows, short), portal = self.listing(permits, list(dp.MHD_PERMIT_NAME_TERMS))
        self.assertEqual({r['inspectionID'] for r in rows}, {p['inspectionID'] for p in permits})
        self.assertEqual(short, [])

    def test_a_name_term_that_fills_both_ends_is_reported_short(self):
        permits = [_permit(n, '44060', name=f'Sample Kitchen {n}') for n in range(700)]
        (rows, short), _ = self.listing(permits, ['a', 'z'])
        self.assertEqual(short, ['a'])
        self.assertEqual(len(rows), 2 * CAP)

    def test_a_search_that_cannot_be_read_stops_the_listing(self):
        permits = [_permit(n, '43604') for n in range(20)]
        out, _ = self.listing(permits, ['434', '436'], fail_terms=['436'])
        self.assertIsNone(out)


class FetchTests(PermitCase):

    def test_toledo_keeps_the_rows_dated_in_its_window(self):
        today = datetime.now()
        day = lambda back: (today - timedelta(days=back)).strftime('%Y-%m-%d')
        permits = ([_permit(n, '43604', day=day(3)) for n in range(30)]
                   + [_permit(100 + n, '43606', day=day(200)) for n in range(40)]       # before the window
                   + [_permit(200 + n, '43604', day=day(2), program='Recreational Water',
                              ptype='Swimming Pool') for n in range(5)]
                   + [_permit(300 + n, '43537', day=day(1), city='Maumee') for n in range(6)]
                   + [_permit(400, '43604', day=day(1), ptype='Mobile FSO - High Risk'),
                      _permit(401, '43604', day=day(1), purpose='Pre-licensing')])
        out, portal = self.fetch(permits, 'oh_toledolucas', since=day(10))
        self.assertEqual(len(out), 36)
        self.assertEqual({r['city'] for r in out}, {'Toledo', 'Maumee'})
        self.assertEqual({r['source'] for r in out}, {'Toledo-Lucas County OH Health Dept'})
        self.assertEqual({r['metro'] for r in out}, {'Toledo'})
        self.assertEqual({c[0] for c in portal.calls}, {'434', '435', '436'})          # one listing, not one a day

    def test_a_backfill_chunk_ends_at_its_until_date(self):
        permits = [_permit(n, '43604', day=f'2026-{1 + n % 12:02d}-15') for n in range(120)]
        out, _ = self.fetch(permits, 'oh_toledolucas', since='2026-03-01', until='2026-05-31')
        self.assertEqual(sorted({r['inspection_date'][:7] for r in out}), ['2026-03', '2026-04', '2026-05'])

    def test_an_unread_listing_ships_nothing_and_raises(self):
        permits = [_permit(n, '43604') for n in range(20)]
        with self.assertRaises(RuntimeError):
            self.fetch(permits, 'oh_toledolucas', since='2026-12-01', fail_terms=['435'])

    def test_st_clair_ships_the_postal_town_and_routine_visits(self):
        today = datetime.now().strftime('%Y-%m-%d')
        def mk(n, z, city, **kw):
            kw = dict({'ptype': 'Fixed Est / Commissary (Y)', 'purpose': 'Routine'}, **kw)
            return _permit(n, z, day=today, city=city, state='MI', **kw)
        permits = [mk(1, '48060', 'Port Huron City'), mk(2, '48001', 'Clay'), mk(3, '48079', 'Saint Clair City'),
                   mk(4, '48074', 'Kimball'), mk(5, '48060', 'Port Huron', purpose='Pre-opening'),
                   mk(6, '48060', 'Port Huron', ptype='STFU'),
                   mk(7, '48060', 'Port Huron', ptype='Fixed Est / Commissary (Charitable)'),
                   mk(8, '48040', 'Marysville', ptype='Fixed Est / Commissary (Schools)',
                      name='Sample Elementary School')]
        out, _ = self.fetch(permits, 'st-clair-county', since=today)
        self.assertEqual(sorted(r['city'] for r in out),
                         ['Algonac', 'Marysville', 'Port Huron', 'Smiths Creek', 'St. Clair'])
        self.assertEqual({r['state'] for r in out}, {'MI'})

    def test_lake_county_reads_the_name_terms(self):
        today = datetime.now().strftime('%Y-%m-%d')
        permits = [_permit(n, '44060', day=today, name=f'Sample Diner {n}', city='Mentor', zip_in_address=False)
                   for n in range(40)]
        out, portal = self.fetch(permits, 'oh_lake', since=today)
        self.assertEqual(len(out), 40)
        self.assertEqual({c[0] for c in portal.calls}, set(dp.MHD_PERMIT_NAME_TERMS))


class ConfigTests(unittest.TestCase):

    def test_the_permit_list_tenants_are_one_group_read_twice_a_week(self):
        keys = dp._mhd_metro_keys(['mhdpermits'])
        self.assertEqual(set(keys), {'oh_toledolucas', 'oh_lake', 'oh_geauga', 'st-clair-county'})
        self.assertEqual(list(dp._mhd_metro_groups(keys)), [dp.MHD_PERMIT_GROUP])
        with open(os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows', 'refresh-data.yml')) as f:
            text = f.read()
        for label in ('SUNDAY', 'THURSDAY'):
            line = re.search(rf'^\s*{label}="([^"]*)"', text, re.M).group(1).split()
            self.assertIn('mhdpermits', line, label)

    def test_cleveland_is_an_ohio_district_read_in_bucket_mode(self):
        cfg = dp.MHD_METRO_JURISDICTIONS['oh_cleveland']
        self.assertEqual(cfg['group'], dp.MHD_OHIO_GROUP)
        self.assertEqual(cfg['search_terms'], ['441', 'Cleveland'])
        self.assertNotIn('permit_list', cfg)
        self.assertEqual(cfg['metro'], 'Cleveland')
        self.assertIn('oh_cleveland', dp._mhd_metro_keys(['ohio']))
        self.assertIn('oh_vanwert', dp._mhd_metro_keys(['ohio']))
        self.assertIn('wv:wv-hardy', dp._mhd_metro_keys(['westvirginia']))

    def test_the_new_tenants_are_scored_on_their_form(self):
        import jev_reader
        for slug in ('oh_cleveland', 'oh_toledolucas', 'oh_lake', 'oh_geauga', 'oh_vanwert',
                     'st-clair-county', 'wv:wv-hardy'):
            label = f"{dp.MHD_METRO_JURISDICTIONS[slug]['display_name']} Health Dept"
            self.assertEqual(jev_reader.tier_policy(label), 'fixed', slug)

    def test_a_lane_refuses_them(self):
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'scripts'))
        import refresh_lane
        for slug in ('mhdpermits', 'toledo', 'clevelandoh', 'oh_cleveland', 'stclairmi'):
            self.assertTrue(refresh_lane.shared_reason(slug, dp), slug)


if __name__ == '__main__':
    unittest.main()
