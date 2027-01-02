"""Tests for the MyHealthDepartment pseudo-jurisdiction and bucket machinery:
the Tennessee metros carved out of the statewide 'tennessee' slug (one
searchStr x purpose query per day, unioned by inspectionID, city allowlist)
and Gwinnett's programName allowlist. No network: _mhd_search_page and the
portal session are mocked."""
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402


def _row(iid, name='Degthai', addr='1 Main St', city='Nashville',
         program='Food Service Establishment', purpose='Routine',
         date='2026-10-06T00:00:00.000Z', score=95, state='TN'):
    """A raw searchInspections row shaped like the portal's (fields the
    parser reads, as captured 2026-10-10)."""
    return {'inspectionID': iid, 'inspectionDate': date, 'score': score,
            'inspectionType': f'{program} Inspection', 'purpose': purpose,
            'establishmentName': name, 'addressLine1': addr, 'addressLine2': '',
            'city': city, 'state': state, 'zip': '37203', 'scoreDisplay': '',
            'permitID': f'P-{iid}', 'permitType': 'Commercial Food <51',
            'programName': program, 'programCode': '605'}


# The 2026-11-22 entries (Texas, Montana and the states around them).
NOV22_KEYS = ('montana', 'aaphd', 'net', 'orangecotx', 'cheyenne-laramie', 'casper-natrona',
              'tetonwy', 'firstdistrict', 'mo-stlouis', 'mo-jackson', 'colorado', 'pueblo',
              'mesacountyco', 'broomfield')


class FakeSearch:
    """Stand-in for _mhd_search_page: records every call and answers from a
    table keyed by (date_range, search_str, purpose) -> rows, served in
    pages of MHD_PAGE_SIZE."""

    def __init__(self, table):
        self.table = table
        self.calls = []

    def __call__(self, session, path, date_range_str, start_offset, retry_count=0,
                 search_str='', purpose='', sort=None):
        self.calls.append({'path': path, 'date': date_range_str, 'start': start_offset,
                           'search_str': search_str, 'purpose': purpose, 'sort': sort})
        rows = self.table.get((date_range_str, search_str, purpose), [])
        return rows[start_offset:start_offset + dp.MHD_PAGE_SIZE]


def _run(key, config, fake, **kw):
    kw.setdefault('fetch_violations', False)
    with mock.patch.object(dp, '_mhd_search_page', side_effect=fake), \
         mock.patch.object(dp.time, 'sleep'):
        return dp._fetch_mhd_jurisdiction_api(None, key, config, **kw)


class PathTests(unittest.TestCase):
    def test_pseudo_jurisdiction_resolves_to_its_portal_slug(self):
        cfg = dp.MHD_METRO_JURISDICTIONS['tennessee:nashville']
        self.assertEqual(dp._mhd_path('tennessee:nashville', cfg), 'tennessee')

    def test_plain_jurisdiction_is_its_own_path(self):
        self.assertEqual(dp._mhd_path('gwinnett', dp.MHD_METRO_JURISDICTIONS['gwinnett']),
                         'gwinnett')
        self.assertEqual(dp._mhd_path('dallas', dp.DFW_JURISDICTIONS['dallas']), 'dallas')
        self.assertEqual(dp._mhd_path('dallas', None), 'dallas')

    def test_every_colon_key_carries_a_path(self):
        for key, cfg in dp.MHD_METRO_JURISDICTIONS.items():
            if ':' in key:
                self.assertNotIn(':', dp._mhd_path(key, cfg), key)


class SearchPagePayloadTests(unittest.TestCase):
    def _session(self, captured):
        resp = mock.Mock(status_code=200)
        resp.json.return_value = []
        resp.raise_for_status.return_value = None
        session = mock.Mock()

        def post(url, json=None, timeout=None):
            captured.append((url, json))
            return resp
        session.post.side_effect = post
        return session

    def test_bucket_query_fields(self):
        captured = []
        dp._mhd_search_page(self._session(captured), 'tennessee',
                            '2026-10-06 to 2026-10-06', 25,
                            search_str='Nashville', purpose='Routine')
        (url, payload), = captured
        self.assertEqual(url, dp.MHD_BASE_URL)
        self.assertEqual(payload['task'], 'searchInspections')
        data = payload['data']
        self.assertEqual(data['path'], 'tennessee')
        self.assertEqual(data['searchStr'], 'Nashville')
        self.assertEqual(data['filters'], {'date': '2026-10-06 to 2026-10-06',
                                           'purpose': 'Routine'})
        self.assertEqual(data['start'], 25)
        self.assertEqual(data['count'], dp.MHD_PAGE_SIZE)
        # The two fields the portal misbehaves on must stay empty/zero.
        self.assertEqual(data['programName'], '')
        self.assertEqual((data['lat'], data['lng']), (0, 0))

    def test_default_query_is_the_plain_date_search(self):
        captured = []
        dp._mhd_search_page(self._session(captured), 'gwinnett',
                            '2026-10-03 to 2026-10-09', 0)
        data = captured[0][1]['data']
        self.assertEqual(data['path'], 'gwinnett')
        self.assertEqual(data['searchStr'], '')
        self.assertEqual(data['filters']['purpose'], '')


class BucketModeTests(unittest.TestCase):
    D6 = '2026-10-06 to 2026-10-06'
    D7 = '2026-10-07 to 2026-10-07'

    def setUp(self):
        self.cfg = dp._mhd_tn_bucket('Testville', ['Testville', 'Madison'])
        self.table = {
            (self.D6, 'Testville', 'Routine'): [
                _row('X1', city='Testville'),
                # a 'Testville' row in the Madison neighbourhood: both terms
                # return it, it must ship once
                _row('X2', name='Madison Grill', addr='9 Madison Pike', city='Testville'),
                _row('X3', name='Ink', city='Testville', program='Tattoo Studios'),
            ],
            (self.D6, 'Testville', 'Follow-Up'): [
                _row('X4', purpose='Follow-Up', city='Testville', score=72),
            ],
            (self.D6, 'Madison', 'Routine'): [
                _row('X2', name='Madison Grill', addr='9 Madison Pike', city='Testville'),
                _row('X5', city='Madison'),
                # substring match on the ADDRESS, wrong city
                _row('X6', name='Waffle Stop', addr='2400 Madison St', city='Clarksville'),
            ],
            (self.D7, 'Testville', 'Routine'): [
                _row('X7', city='TESTVILLE', date='2026-10-07T00:00:00.000Z', score=88),
            ],
        }
        self.fake = FakeSearch(self.table)
        self.records = _run('tennessee:testville', self.cfg, self.fake,
                            since_date='2026-10-06', until_date='2026-10-07')

    def test_one_query_per_day_term_purpose_against_the_real_path(self):
        combos = {(c['date'], c['search_str'], c['purpose']) for c in self.fake.calls}
        self.assertEqual(combos, {
            (d, t, p) for d in (self.D6, self.D7)
            for t in ('Testville', 'Madison') for p in ('Routine', 'Follow-Up')})
        self.assertEqual(len(self.fake.calls), 8, 'short pages: one page per query')
        self.assertTrue(all(c['path'] == 'tennessee' for c in self.fake.calls))
        self.assertTrue(all(c['start'] == 0 for c in self.fake.calls))

    def test_union_by_inspection_id(self):
        ids = [r['source_id'] for r in self.records]
        self.assertEqual(ids.count('X2'), 1)

    def test_city_allowlist_drops_an_address_match(self):
        self.assertNotIn('X6', [r['source_id'] for r in self.records])
        self.assertIn('X5', [r['source_id'] for r in self.records])

    def test_city_allowlist_is_case_insensitive(self):
        self.assertIn('X7', [r['source_id'] for r in self.records])

    def test_programs_allowlist_drops_tattoo_studios(self):
        self.assertNotIn('X3', [r['source_id'] for r in self.records])
        self.assertEqual({r['source_id'] for r in self.records},
                         {'X1', 'X2', 'X4', 'X5', 'X7'})

    def test_record_fields(self):
        by_id = {r['source_id']: r for r in self.records}
        rec = by_id['X4']
        self.assertEqual(rec['source'], 'Tennessee DOH (Testville) Health Dept')
        self.assertEqual(rec['metro'], 'Testville')
        self.assertEqual(rec['state'], 'TN')
        self.assertEqual(rec['purpose'], 'Follow-Up')
        self.assertEqual(rec['inspection_date'], '2026-10-06')
        # score_scale '100': the official score IS the risk score
        self.assertEqual((rec['original_score'], rec['risk_score']), (72, 72))
        self.assertEqual(rec['source_url'],
                         'https://inspections.myhealthdepartment.com/tennessee/inspection/'
                         '?inspectionID=X4')
        self.assertEqual(dp.make_restaurant_id(rec['name'], rec['address'], rec['city']),
                         dp.make_restaurant_id('Degthai', '1 Main St', 'Testville'))

    def test_a_follow_up_says_so_in_its_type(self):
        by_id = {r['source_id']: r for r in self.records}
        self.assertEqual(by_id['X4']['inspection_type'],
                         'Food Service Establishment Inspection (Follow-Up)')
        self.assertEqual(by_id['X1']['inspection_type'], 'Food Service Establishment Inspection')

    def test_bucket_mode_never_bisects(self):
        with mock.patch.object(dp, '_mhd_fetch_window') as fw:
            _run('tennessee:testville', self.cfg, FakeSearch(self.table),
                 since_date='2026-10-06', until_date='2026-10-06')
        fw.assert_not_called()


class SkipKnownTests(unittest.TestCase):
    """--skip-known-inspections lists (restaurant, day) pairs from data.js,
    which keeps one report a day: a day the search lists twice for one
    restaurant (X1 routine and X4 follow-up, Degthai in Testville) is read
    again whole, a single known report is not (X5)."""
    D6, D7 = BucketModeTests.D6, BucketModeTests.D7

    def setUp(self):
        saved = set(dp.SKIP_KNOWN_INSPECTIONS)
        self.addCleanup(lambda: (dp.SKIP_KNOWN_INSPECTIONS.clear(),
                                 dp.SKIP_KNOWN_INSPECTIONS.update(saved)))
        dp.SKIP_KNOWN_INSPECTIONS.clear()
        dp.SKIP_KNOWN_INSPECTIONS.update({
            (dp.make_restaurant_id('Degthai', '1 Main St', 'Testville'), '2026-10-06'),
            (dp.make_restaurant_id('Degthai', '1 Main St', 'Madison'), '2026-10-06'),
        })
        BucketModeTests.setUp(self)   # the same table and run

    def test_a_known_day_listed_twice_is_read_again_whole(self):
        self.assertEqual({r['source_id'] for r in self.records}, {'X1', 'X2', 'X4', 'X7'})

    def test_drop_known_counts(self):
        recs = [{'k': ('a', 'd1')}, {'k': ('a', 'd1')}, {'k': ('b', 'd1')}, {'k': ('c', 'd1')}]
        dp.SKIP_KNOWN_INSPECTIONS.clear()
        dp.SKIP_KNOWN_INSPECTIONS.update({('a', 'd1'), ('b', 'd1')})
        kept, dropped = dp._drop_known(recs, lambda r: r['k'])
        self.assertEqual(([r['k'][0] for r in kept], dropped), (['a', 'a', 'c'], 1))


class OnlyPurposesTests(unittest.TestCase):
    """A backfill chunk with MHD_ONLY_PURPOSES reads that purpose alone and
    keeps a follow-up whose (restaurant, day) data.js already lists: X4 is
    Degthai's follow-up on a known day, listed alone when only follow-ups
    are searched. Outside a chunk the variable is ignored."""
    D6, D7 = BucketModeTests.D6, BucketModeTests.D7

    def _run(self, env):
        saved = set(dp.SKIP_KNOWN_INSPECTIONS)
        self.addCleanup(lambda: (dp.SKIP_KNOWN_INSPECTIONS.clear(),
                                 dp.SKIP_KNOWN_INSPECTIONS.update(saved)))
        dp.SKIP_KNOWN_INSPECTIONS.clear()
        dp.SKIP_KNOWN_INSPECTIONS.add(
            (dp.make_restaurant_id('Degthai', '1 Main St', 'Testville'), '2026-10-06'))
        with mock.patch.dict(os.environ, env):
            for k in ('BACKFILL_UNTIL_DATE', 'MHD_ONLY_PURPOSES'):
                if k not in env:
                    os.environ.pop(k, None)
            BucketModeTests.setUp(self)
        return self.fake.calls, {r['source_id'] for r in self.records}

    def test_a_chunk_reads_follow_ups_alone_and_keeps_known_days(self):
        calls, ids = self._run({'BACKFILL_UNTIL_DATE': '2026-10-07', 'MHD_ONLY_PURPOSES': 'Follow-Up'})
        self.assertEqual({c['purpose'] for c in calls}, {'Follow-Up'})
        self.assertEqual(len(calls), 4)
        self.assertEqual(ids, {'X4'})

    def test_ignored_outside_a_chunk(self):
        calls, ids = self._run({'MHD_ONLY_PURPOSES': 'Follow-Up'})
        self.assertEqual({c['purpose'] for c in calls}, {'Routine', 'Follow-Up'})
        self.assertEqual(dp._mhd_only_purposes(), set())


class CapTests(unittest.TestCase):
    def test_capped_bucket_warns_and_is_kept(self):
        day = '2026-10-06 to 2026-10-06'
        cfg = dp._mhd_tn_bucket('Bigtown', ['Bigtown'])
        big = [_row(f'B{i:03d}', name=f'Place {i}', city='Bigtown')
               for i in range(dp.MHD_QUERY_CAP)]
        fake = FakeSearch({(day, 'Bigtown', 'Routine'): big})
        with self.assertLogs(dp.log, level='WARNING') as logs:
            records = _run('tennessee:bigtown', cfg, fake,
                           since_date='2026-10-06', until_date='2026-10-06')
        self.assertEqual(len(records), dp.MHD_QUERY_CAP)
        self.assertTrue(any('INCOMPLETE' in line for line in logs.output), logs.output)
        self.assertTrue(any('hit the 225 record cap' in line for line in logs.output))
        # paging stopped at the cap; the portal rejects offsets >= 225
        self.assertEqual(max(c['start'] for c in fake.calls), dp.MHD_QUERY_CAP - dp.MHD_PAGE_SIZE)

    def test_search_all_pages_stops_before_the_cap_after_a_long_first_page(self):
        # Gwinnett serves 28-43 rows on the first page; no offset >= 225 may
        # ever be requested.
        rows = [_row(f'G{i}', city='Duluth', state='GA', program='Food') for i in range(240)]
        calls = []

        def fake(session, path, date_range, start, retry_count=0, search_str='', purpose='',
                 sort=None):
            calls.append(start)
            if start == 0:
                return rows[:43]
            return rows[start:start + 25]
        with mock.patch.object(dp, '_mhd_search_page', side_effect=fake), \
             mock.patch.object(dp.time, 'sleep'):
            out = dp._mhd_search_all_pages(None, 'gwinnett', '2026-10-05 to 2026-10-09')
        self.assertGreaterEqual(len(out), dp.MHD_QUERY_CAP)
        self.assertLess(max(calls), dp.MHD_QUERY_CAP)


class GwinnettTests(unittest.TestCase):
    def test_programs_filter_keeps_food_and_drops_tourist(self):
        cfg = dp.MHD_METRO_JURISDICTIONS['gwinnett']
        day = '2026-10-08 to 2026-10-08'
        rows = [
            _row('F1', name="AUNTIE ANNE'S", city='Lawrenceville', state='GA', program='Food'),
            _row('T1', name='Comfort Inn', city='Conyers', state='GA', program='Tourist'),
            _row('P1', name='Swim Club', city='Duluth', state='GA', program='Pools'),
            _row('B1', name='Ink Lab', city='Norcross', state='GA', program='Body Art'),
        ]
        fake = FakeSearch({(day, '', ''): rows})
        records = _run('gwinnett', cfg, fake, since_date='2026-10-08', until_date='2026-10-08')
        self.assertEqual([r['source_id'] for r in records], ['F1'])
        rec = records[0]
        self.assertEqual(rec['source'], 'Gwinnett County Health Dept')
        self.assertEqual(rec['metro'], '')
        self.assertEqual(rec['state'], 'GA')
        self.assertIn('/gwinnett/inspection/?inspectionID=F1', rec['source_url'])
        # plain mode: the date search with no searchStr / purpose
        self.assertTrue(all(c['path'] == 'gwinnett' and c['search_str'] == ''
                            and c['purpose'] == '' for c in fake.calls))

    def test_tourist_would_pass_the_generic_food_check(self):
        # Documents why the programs allowlist exists.
        self.assertTrue(dp._mhd_is_food_record(_row('T1', program='Tourist', state='GA')))

    def test_a_tattoo_campground_hotel_or_pool_type_is_not_a_kitchen(self):
        # the types the 2026-12-27 grades export held at places listed as
        # restaurants, under a food programName or none
        for itype in ('Body Art Inspection (2025 Code)', 'Body Art Inspection (2025 Code) (Follow-up)',
                      'Body Art Routine Inspection', 'Tattoo Studios Inspection',
                      'Organized Campgrounds Inspection', 'Hotels Motels Inspection', 'HotelReport',
                      'Tourist/Lodging Pool'):
            row = _row('X', program='Food Service Establishment')
            row['inspectionType'] = itype
            self.assertFalse(dp._mhd_is_food_record(row), itype)
        # a type that names food is a kitchen, whatever else it names
        for itype in ('Child Care Food Service', 'Summer Camp Food Service (Follow-Up)',
                      'Hotel Restaurant Routine', 'Food Service Establishment Inspection'):
            row = _row('X')
            row['inspectionType'] = itype
            self.assertTrue(dp._mhd_is_food_record(row), itype)
        # the programName alone still decides nothing here (the allowlist does)
        row = _row('X', program='Tattoo Studios')
        row['inspectionType'] = 'Routine'
        self.assertTrue(dp._mhd_is_food_record(row))


class DetailPathTests(unittest.TestCase):
    def test_detail_url_uses_the_real_path(self):
        captured = []
        resp = mock.Mock(status_code=200, text='<html><p class="observations-text"></p></html>')
        session = mock.Mock()

        def get(url, params=None, timeout=None):
            captured.append((url, params))
            return resp
        session.get.side_effect = get
        out = dp._mhd_fetch_inspection_detail(session, 'tennessee', 'ABC-123')
        self.assertEqual(out, [])
        self.assertEqual(captured, [(f'{dp.MHD_BASE_URL}tennessee/inspection/',
                                     {'inspectionID': 'ABC-123'})])

    def test_detail_phase_receives_the_path_and_the_display_label(self):
        cfg = dp._mhd_tn_bucket('Testville', ['Testville'])
        day = '2026-10-06 to 2026-10-06'
        fake = FakeSearch({(day, 'Testville', 'Routine'): [_row('X1', city='Testville')]})
        seen = {}

        def fake_bulk(path, records, trust_official_score=True, label=None, **kw):
            seen.update(path=path, label=label, n=len(records),
                        trust=trust_official_score)
            return len(records), []
        with mock.patch.object(dp, '_mhd_fetch_details_bulk', side_effect=fake_bulk):
            records = _run('tennessee:testville', cfg, fake, fetch_violations=True,
                           since_date='2026-10-06', until_date='2026-10-06')
        self.assertEqual(seen, {'path': 'tennessee', 'label': 'Tennessee DOH (Testville)',
                                'n': 1, 'trust': True})
        self.assertEqual(len(records), 1)

    def test_unreadable_detail_pages_still_drop_the_inspection(self):
        cfg = dp._mhd_tn_bucket('Testville', ['Testville'])
        day = '2026-10-06 to 2026-10-06'
        fake = FakeSearch({(day, 'Testville', 'Routine'): [_row('X1', city='Testville'),
                                                           _row('X2', city='Testville')]})

        def fake_bulk(path, records, trust_official_score=True, label=None, **kw):
            return 1, [records[1]]
        with mock.patch.object(dp, '_mhd_fetch_details_bulk', side_effect=fake_bulk):
            records = _run('tennessee:testville', cfg, fake, fetch_violations=True,
                           since_date='2026-10-06', until_date='2026-10-06')
        self.assertEqual([r['source_id'] for r in records], ['X1'])


class SlugGroupTests(unittest.TestCase):
    def test_slug_groups_resolve(self):
        self.assertEqual(dp.MHD_METRO_SLUG_GROUPS['nashville'], ['tennessee:nashville'])
        self.assertEqual(dp.MHD_METRO_SLUG_GROUPS['memphis'], ['tennessee:memphis'])
        self.assertEqual(dp.MHD_METRO_SLUG_GROUPS['knoxville'], ['tennessee:knoxville'])
        self.assertEqual(dp.MHD_METRO_SLUG_GROUPS['chattanooga'], ['tennessee:chattanooga'])
        self.assertEqual(dp.MHD_METRO_SLUG_GROUPS['gwinnett'], ['gwinnett'])
        self.assertEqual(set(dp.MHD_METRO_SLUG_GROUPS['tennessee']),
                         {'tennessee:nashville', 'tennessee:memphis',
                          'tennessee:knoxville', 'tennessee:chattanooga'})

    def test_every_group_key_exists_in_the_table(self):
        for slug, keys in dp.MHD_METRO_SLUG_GROUPS.items():
            for k in keys:
                self.assertIn(k, dp.MHD_METRO_JURISDICTIONS, f'{slug} -> {k}')

    def test_cli_resolution_dedupes_across_slugs_and_raw_keys(self):
        keys = dp._mhd_metro_keys(['nashville', 'tennessee', 'gwinnett',
                                   'tennessee:memphis', 'chicago'])
        self.assertEqual(len(keys), len(set(keys)))
        self.assertEqual(set(keys), {'gwinnett', 'tennessee:nashville', 'tennessee:memphis',
                                     'tennessee:knoxville', 'tennessee:chattanooga'})
        self.assertEqual(dp._mhd_metro_keys(['nashville']), ['tennessee:nashville'])
        self.assertEqual(dp._mhd_metro_keys(['portland', 'chicago']),
                         dp.MHD_METRO_SLUG_GROUPS['portland'])
        self.assertEqual(dp._mhd_metro_keys(['chicago']), [])

    def test_new_slugs_count_as_portal_sources(self):
        for slug in ('nashville', 'memphis', 'knoxville', 'chattanooga', 'tennessee',
                     'gwinnett', 'tennessee:nashville'):
            self.assertTrue(dp._wants_portal_sources([slug]), slug)
        self.assertFalse(dp._wants_portal_sources(['chicago']))

    def test_tennessee_configs(self):
        for key in dp.MHD_METRO_SLUG_GROUPS['tennessee']:
            cfg = dp.MHD_METRO_JURISDICTIONS[key]
            self.assertEqual(cfg['path'], 'tennessee')
            self.assertEqual(cfg['window_days'], 1)
            self.assertEqual(cfg['purposes'], ['Routine', 'Follow-Up'])
            self.assertEqual(cfg['programs'], ['Food Service Establishment'])
            self.assertEqual(cfg['score_scale'], '100')
            self.assertEqual(cfg['search_terms'], cfg['city_allow'])
            self.assertIn(cfg['default_city'], cfg['city_allow'])
            self.assertEqual(cfg['metro'], cfg['default_city'])
            self.assertTrue(cfg['display_name'].startswith('Tennessee DOH ('))
        names = [dp.MHD_METRO_JURISDICTIONS[k]['display_name']
                 for k in dp.MHD_METRO_SLUG_GROUPS['tennessee']]
        self.assertEqual(len(set(names)), 4, 'per-bucket source labels keep freshness honest')

    def test_city_normalisation(self):
        self.assertEqual(dp._mhd_norm_city('  NASHVILLE '), 'nashville')
        self.assertEqual(dp._mhd_norm_city('Soddy-Daisy'), dp._mhd_norm_city('Soddy Daisy'))
        self.assertEqual(dp._mhd_norm_city('Mt. Juliet'), dp._mhd_norm_city('Mt Juliet'))
        self.assertEqual(dp._mhd_norm_city(None), '')


if __name__ == '__main__':
    unittest.main()


class ConnectionQuotaTests(unittest.TestCase):
    """The portal allows ~250 searches per TCP connection; see
    MHD_SEARCHES_PER_CONNECTION."""

    def _resp(self, status, body=None):
        r = mock.Mock()
        r.status_code = status
        r.json = mock.Mock(return_value=body if body is not None else [])
        r.raise_for_status = mock.Mock()
        return r

    def test_first_403_reconnects_and_retries_without_waiting(self):
        session = mock.Mock()
        session._mhd_searches = 0
        session._mhd_reconnected = False
        session.post = mock.Mock(side_effect=[self._resp(403), self._resp(200, [{'inspectionID': 'x'}])])
        with mock.patch.object(dp.time, 'sleep') as sleep:
            out = dp._mhd_search_page(session, 'tennessee', '2026-10-06 to 2026-10-06', 0,
                                      search_str='Nashville', purpose='Routine')
        self.assertEqual(out, [{'inspectionID': 'x'}])
        self.assertEqual(session.post.call_count, 2)
        session.close.assert_called_once()
        sleep.assert_not_called()
        self.assertFalse(dp._MHD_PORTAL_BLOCKED)

    def test_second_403_goes_to_the_retry_ladder(self):
        session = mock.Mock()
        session._mhd_searches = 0
        session._mhd_reconnected = False
        session.post = mock.Mock(side_effect=[self._resp(403), self._resp(403), self._resp(200, [])])
        with mock.patch.object(dp.time, 'sleep') as sleep:
            out = dp._mhd_search_page(session, 'tennessee', '2026-10-06 to 2026-10-06', 0)
        self.assertEqual(out, [])
        self.assertEqual(session.post.call_count, 3)
        self.assertEqual(sleep.call_count, 1)   # one 30 s wait, then success

    def _blocked_session(self, answers):
        session = mock.Mock()
        session._mhd_searches = 0
        session._mhd_reconnected = False
        session.post = mock.Mock(side_effect=answers)
        return session

    def _cooldown_state(self, used=0, deadline=None):
        saved = (dp._MHD_PORTAL_BLOCKED, dp._MHD_COOLDOWNS_USED, dp._FETCH_DEADLINE)
        self.addCleanup(lambda: setattr(dp, '_MHD_PORTAL_BLOCKED', saved[0]))
        self.addCleanup(lambda: setattr(dp, '_MHD_COOLDOWNS_USED', saved[1]))
        self.addCleanup(lambda: setattr(dp, '_FETCH_DEADLINE', saved[2]))
        dp._MHD_PORTAL_BLOCKED, dp._MHD_COOLDOWNS_USED, dp._FETCH_DEADLINE = False, used, deadline

    def test_a_search_403_through_the_ladder_waits_out_a_ban_once(self):
        # 2026-11-22: a burst of detail pages, then 403 on the next search
        # through the whole ladder; the breaker wrote off DFW and 15 metros.
        self._cooldown_state()
        ladder = [self._resp(403)] * (2 + dp.MHD_MAX_RETRIES)   # reconnect + first try + retries
        session = self._blocked_session(ladder + [self._resp(200, [{'inspectionID': 'x'}])])
        with mock.patch.object(dp.time, 'sleep') as sleep:
            out = dp._mhd_search_page(session, 'dallas', '2026-11-20 to 2026-11-20', 0)
        self.assertEqual(out, [{'inspectionID': 'x'}])
        self.assertFalse(dp._MHD_PORTAL_BLOCKED)
        self.assertEqual(dp._MHD_COOLDOWNS_USED, 1)
        self.assertIn(mock.call(dp.MHD_BAN_COOLDOWN), sleep.call_args_list)

    def test_a_search_block_that_outlasts_the_cooldown_still_trips_the_breaker(self):
        self._cooldown_state()
        session = self._blocked_session([self._resp(403)] * 50)
        with mock.patch.object(dp.time, 'sleep') as sleep:
            self.assertIsNone(dp._mhd_search_page(session, 'dallas', '2026-11-20 to 2026-11-20', 0))
        self.assertTrue(dp._MHD_PORTAL_BLOCKED)
        self.assertEqual(dp._MHD_COOLDOWNS_USED, 1)                 # one cooldown per search, not a loop
        self.assertEqual(sleep.call_args_list.count(mock.call(dp.MHD_BAN_COOLDOWN)), 1)

    def test_no_cooldown_without_budget_or_deadline_room(self):
        for used, deadline in ((dp.MHD_BAN_COOLDOWNS, None), (0, dp.time.time() + 60)):
            self._cooldown_state(used=used, deadline=deadline)
            session = self._blocked_session([self._resp(403)] * 50)
            with mock.patch.object(dp.time, 'sleep') as sleep:
                self.assertIsNone(dp._mhd_search_page(session, 'dallas', '2026-11-20 to 2026-11-20', 0))
            self.assertTrue(dp._MHD_PORTAL_BLOCKED)
            self.assertNotIn(mock.call(dp.MHD_BAN_COOLDOWN), sleep.call_args_list)

    def test_connections_rotate_every_n_searches(self):
        session = mock.Mock()
        session._mhd_searches = 0
        session._mhd_reconnected = False
        session.post = mock.Mock(return_value=self._resp(200, []))
        with mock.patch.object(dp, 'MHD_SEARCHES_PER_CONNECTION', 5):
            for _ in range(12):
                dp._mhd_search_page(session, 'dallas', '2026-10-06 to 2026-10-06', 0)
        self.assertEqual(session.close.call_count, 2)


# ─── 2026-11 expansion: stable sorting, one-day windows, fetch groups, the
# new jurisdictions (Fort Bend, Arapahoe, Douglas CO, Cuyahoga, the 33 VDH
# districts). Fixtures under tests/fixtures/mhd/ are rows and detail blocks
# trimmed from the live portal captures of 2026-11-02/03 (public records,
# kept verbatim; detail pages cut down to the score header and the
# observations block, which is what the parser reads).

import json  # noqa: E402

FIXTURES = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'fixtures', 'mhd')


def _fixture_rows(name):
    with open(os.path.join(FIXTURES, name), encoding='utf-8') as f:
        return json.load(f)


def _fixture_html(name):
    with open(os.path.join(FIXTURES, name), encoding='utf-8') as f:
        return f.read()


def _guid(n, head='00000000'):
    """A distinct GUID-shaped inspectionID for row `n`."""
    return f'{head}-0000-0000-0000-{n:012d}'


class FailingSearch(FakeSearch):
    """FakeSearch that answers None (a permanent failure) for some dates."""

    def __init__(self, table, fail_dates=()):
        super().__init__(table)
        self.fail_dates = set(fail_dates)

    def __call__(self, session, path, date_range_str, start_offset, retry_count=0,
                 search_str='', purpose='', sort=None):
        if date_range_str in self.fail_dates:
            self.calls.append({'path': path, 'date': date_range_str, 'start': start_offset,
                               'search_str': search_str, 'purpose': purpose, 'sort': sort})
            return None
        return super().__call__(session, path, date_range_str, start_offset, retry_count,
                                search_str, purpose, sort)


class SortThreadingTests(unittest.TestCase):
    """The per-config sort reaches the search payload. Measured 2026-11-03:
    the portal's own order ('sort': {}) pages unstably and the weekly 7-day
    read lost 3-13% of each jurisdiction's rows; sorting on inspectionID
    gave complete, disjoint pages everywhere."""

    def _session(self, captured):
        resp = mock.Mock(status_code=200)
        resp.json.return_value = []
        resp.raise_for_status.return_value = None
        session = mock.Mock()

        def post(url, json=None, timeout=None):
            captured.append((url, json))
            return resp
        session.post.side_effect = post
        return session

    def test_sort_reaches_the_payload(self):
        captured = []
        dp._mhd_search_page(self._session(captured), 'fbceh', '2026-10-20 to 2026-10-20', 25,
                            sort={'field': 'inspectionID', 'direction': 'asc'})
        data = captured[0][1]['data']
        self.assertEqual(data['sort'], {'field': 'inspectionID', 'direction': 'asc'})
        self.assertEqual(data['start'], 25)

    def test_no_sort_sends_the_empty_dict(self):
        # Orange County's newest-225 poll depends on the unsorted query.
        captured = []
        dp._mhd_search_page(self._session(captured), 'orange-county', '', 0)
        self.assertEqual(captured[0][1]['data']['sort'], {})

    def test_default_sort_is_the_stable_inspection_id_order(self):
        self.assertEqual(dp.MHD_DEFAULT_SORT, {'field': 'inspectionID', 'direction': 'asc'})
        self.assertEqual(dp.MHD_WINDOW_DAYS, 1)

    def test_plain_jurisdiction_reads_one_day_at_a_time_with_the_stable_sort(self):
        cfg = dp.MHD_METRO_JURISDICTIONS['gwinnett']
        table = {(f'2026-10-{d:02d} to 2026-10-{d:02d}', '', ''):
                 [_row(f'G{d}', city='Duluth', state='GA', program='Food')]
                 for d in range(5, 12)}
        fake = FakeSearch(table)
        records = _run('gwinnett', cfg, fake, since_date='2026-10-05T00:00:00',
                       until_date='2026-10-11')
        self.assertEqual({r['source_id'] for r in records}, {f'G{d}' for d in range(5, 12)})
        self.assertEqual({c['date'] for c in fake.calls},
                         {f'2026-10-{d:02d} to 2026-10-{d:02d}' for d in range(5, 12)})
        self.assertTrue(all(c['sort'] == dp.MHD_SORT_INSPECTION_ID for c in fake.calls))

    def test_bucket_configs_keep_the_portal_order(self):
        cfg = dp._mhd_tn_bucket('Testville', ['Testville'])
        day = '2026-10-06 to 2026-10-06'
        fake = FakeSearch({(day, 'Testville', 'Routine'): [_row('X1', city='Testville')]})
        _run('tennessee:testville', cfg, fake, since_date='2026-10-06', until_date='2026-10-06')
        self.assertTrue(fake.calls)
        self.assertTrue(all(c['sort'] is None for c in fake.calls))

    def test_a_config_can_opt_out_or_choose_its_own_sort(self):
        day = '2026-10-08 to 2026-10-08'
        base = dict(dp.MHD_METRO_JURISDICTIONS['gwinnett'])
        rows = [_row('F1', city='Lawrenceville', state='GA', program='Food')]
        fake = FakeSearch({(day, '', ''): rows})
        _run('gwinnett', {**base, 'sort': None}, fake, since_date='2026-10-08', until_date='2026-10-08')
        self.assertTrue(all(c['sort'] is None for c in fake.calls))
        fake = FakeSearch({(day, '', ''): rows})
        custom = {'field': 'establishmentName', 'direction': 'desc'}
        _run('gwinnett', {**base, 'sort': custom}, fake, since_date='2026-10-08', until_date='2026-10-08')
        self.assertTrue(all(c['sort'] == custom for c in fake.calls))

    def test_a_multi_day_window_config_warns_about_the_per_permit_collapse(self):
        cfg = {**dp.MHD_METRO_JURISDICTIONS['gwinnett'], 'window_days': 7}
        fake = FakeSearch({})
        with self.assertLogs(dp.log, level='WARNING') as logs:
            _run('gwinnett', cfg, fake, since_date='2026-10-05', until_date='2026-10-11')
        self.assertTrue(any('latest inspection' in line for line in logs.output), logs.output)
        self.assertEqual(len(fake.calls), 1, 'one 7-day window, as configured')


class SortGuardTests(unittest.TestCase):
    """Sorted pages must fit together as one stable sequence; a row repeated
    across pages fails the query (None) instead of shipping the window
    short. The order of the keys is deliberately NOT checked: Gwinnett's
    sorted pages are disjoint and complete but not in GUID order (its first
    page runs 45-60 rows), so an order check would fail a correct read."""

    def test_pages_in_order_are_consistent(self):
        pages = [[{'inspectionID': _guid(i)} for i in range(1, 26)],
                 [{'inspectionID': _guid(i)} for i in range(26, 30)]]
        self.assertEqual(dp._mhd_pages_consistent(pages, dp.MHD_SORT_INSPECTION_ID), '')

    def test_disjoint_pages_out_of_key_order_are_still_consistent(self):
        # Gwinnett: a long first page and no key order, yet complete
        pages = [[{'inspectionID': _guid(i)} for i in (7, 3, 9, 1)],
                 [{'inspectionID': _guid(i)} for i in (2, 8)]]
        self.assertEqual(dp._mhd_pages_consistent(pages, dp.MHD_SORT_INSPECTION_ID), '')

    def test_a_row_repeated_across_pages_is_a_repeat(self):
        pages = [[{'inspectionID': _guid(i)} for i in range(1, 26)],
                 [{'inspectionID': _guid(25)}, {'inspectionID': _guid(26)}]]
        self.assertEqual(dp._mhd_pages_consistent(pages, dp.MHD_SORT_INSPECTION_ID), 'repeat')
        self.assertEqual(dp._mhd_pages_consistent(pages, {'field': 'establishmentName',
                                                          'direction': 'asc'}), 'repeat')

    def test_rows_without_an_id_are_ignored(self):
        pages = [[{'inspectionID': _guid(1)}, {'permitID': 'P'}], [{'inspectionID': _guid(2)}]]
        self.assertEqual(dp._mhd_pages_consistent(pages, dp.MHD_SORT_INSPECTION_ID), '')

    def _paged(self, pages):
        def fake(session, path, date_range, start, retry_count=0, search_str='', purpose='',
                 sort=None):
            idx = start // dp.MHD_PAGE_SIZE
            return pages[idx] if idx < len(pages) else []
        return fake

    def test_search_all_pages_fails_on_a_repeated_row_when_sorted(self):
        pages = [[_row(_guid(i)) for i in range(1, 26)], [_row(_guid(25)), _row(_guid(26))]]
        with mock.patch.object(dp, '_mhd_search_page', side_effect=self._paged(pages)), \
             mock.patch.object(dp.time, 'sleep'), \
             self.assertLogs(dp.log, level='ERROR') as logs:
            out = dp._mhd_search_all_pages(None, 'fbceh', '2026-10-20 to 2026-10-20',
                                           sort=dp.MHD_SORT_INSPECTION_ID, label='Fort Bend County')
        self.assertIsNone(out)
        self.assertTrue(any('repeat' in line and 'Fort Bend County' in line for line in logs.output))

    def test_an_inconsistent_read_is_retried_once_before_failing(self):
        bad = [[_row(_guid(i)) for i in range(1, 26)], [_row(_guid(25)), _row(_guid(26))]]
        good = [[_row(_guid(i)) for i in range(1, 26)], [_row(_guid(26)), _row(_guid(27))]]
        attempts = []

        def fake(session, path, date_range, start, retry_count=0, search_str='', purpose='',
                 sort=None):
            if start == 0:
                attempts.append(1)
            pages = bad if len(attempts) == 1 else good
            idx = start // dp.MHD_PAGE_SIZE
            return pages[idx] if idx < len(pages) else []
        with mock.patch.object(dp, '_mhd_search_page', side_effect=fake), \
             mock.patch.object(dp.time, 'sleep'), \
             self.assertLogs(dp.log, level='WARNING') as logs:
            out = dp._mhd_search_all_pages(None, 'fbceh', '2026-10-20 to 2026-10-20',
                                           sort=dp.MHD_SORT_INSPECTION_ID)
        self.assertEqual(len(out), 27, 'the re-read settled it')
        self.assertEqual(len(attempts), 2)
        self.assertTrue(any('re-reading' in line for line in logs.output))

    def test_search_all_pages_fails_after_the_retry_is_also_inconsistent(self):
        pages = [[_row(_guid(i)) for i in range(1, 26)], [_row(_guid(25)), _row(_guid(26))]]
        calls = []

        def fake(session, path, date_range, start, retry_count=0, search_str='', purpose='',
                 sort=None):
            calls.append(start)
            idx = start // dp.MHD_PAGE_SIZE
            return pages[idx] if idx < len(pages) else []
        with mock.patch.object(dp, '_mhd_search_page', side_effect=fake), \
             mock.patch.object(dp.time, 'sleep'):
            out = dp._mhd_search_all_pages(None, 'fbceh', '2026-10-20 to 2026-10-20',
                                           sort=dp.MHD_SORT_INSPECTION_ID)
        self.assertIsNone(out)
        self.assertEqual(calls.count(0), dp.MHD_SORTED_READ_ATTEMPTS)

    def test_search_all_pages_without_a_sort_keeps_the_old_contract(self):
        # Unsorted callers dedupe by inspectionID themselves; the guard is off.
        pages = [[_row(_guid(i)) for i in range(1, 26)], [_row(_guid(25)), _row(_guid(26))]]
        with mock.patch.object(dp, '_mhd_search_page', side_effect=self._paged(pages)), \
             mock.patch.object(dp.time, 'sleep'):
            out = dp._mhd_search_all_pages(None, 'fbceh', '2026-10-20 to 2026-10-20')
        self.assertEqual(len(out), 27)

    def test_a_consistent_sorted_read_returns_every_row(self):
        pages = [[_row(_guid(i)) for i in range(1, 26)], [_row(_guid(26)), _row(_guid(27))]]
        with mock.patch.object(dp, '_mhd_search_page', side_effect=self._paged(pages)), \
             mock.patch.object(dp.time, 'sleep'):
            out = dp._mhd_search_all_pages(None, 'fbceh', '2026-10-20 to 2026-10-20',
                                           sort=dp.MHD_SORT_INSPECTION_ID)
        self.assertEqual(len(out), 27)

    def test_a_single_sorted_page_needs_no_guard(self):
        pages = [[_row(_guid(i)) for i in range(1, 10)]]
        with mock.patch.object(dp, '_mhd_search_page', side_effect=self._paged(pages)), \
             mock.patch.object(dp.time, 'sleep'):
            out = dp._mhd_search_all_pages(None, 'fbceh', '2026-10-20 to 2026-10-20',
                                           sort=dp.MHD_SORT_INSPECTION_ID)
        self.assertEqual(len(out), 9)


class WindowFailureTests(unittest.TestCase):
    """A window that cannot be read completely never ships the jurisdiction
    short and quiet: without the breaker or the deadline it raises (the
    group goes red) and holds the source at the window."""

    def setUp(self):
        self.saved = (dict(dp._FRESHNESS_HOLDS), dp._MHD_PORTAL_BLOCKED, dp._FETCH_DEADLINE,
                      set(dp._MHD_DEADLINE_CUT))
        dp._FRESHNESS_HOLDS.clear()
        dp._MHD_PORTAL_BLOCKED = False
        dp._FETCH_DEADLINE = None
        dp._MHD_DEADLINE_CUT.clear()
        self.cfg = dp.MHD_METRO_JURISDICTIONS['gwinnett']
        self.d1, self.d2 = '2026-10-05 to 2026-10-05', '2026-10-06 to 2026-10-06'
        self.table = {(self.d1, '', ''): [_row('G1', city='Duluth', state='GA', program='Food')],
                      (self.d2, '', ''): [_row('G2', city='Duluth', state='GA', program='Food')]}

    def tearDown(self):
        holds, blocked, deadline, cut = self.saved
        dp._FRESHNESS_HOLDS.clear()
        dp._FRESHNESS_HOLDS.update(holds)
        dp._MHD_PORTAL_BLOCKED = blocked
        dp._FETCH_DEADLINE = deadline
        dp._MHD_DEADLINE_CUT.clear()
        dp._MHD_DEADLINE_CUT.update(cut)

    def test_an_unreadable_window_raises_and_holds_the_source_at_it(self):
        fake = FailingSearch(self.table, fail_dates=[self.d2])
        with self.assertRaises(RuntimeError) as ctx:
            _run('gwinnett', self.cfg, fake, since_date='2026-10-05', until_date='2026-10-06')
        self.assertIn('2026-10-06', str(ctx.exception))
        holds = dp._FRESHNESS_HOLDS.get('Gwinnett County Health Dept', {})
        # _hold_window_start: the next lookback starts exactly at the window
        self.assertEqual(list(holds), [f'2026-10-{6 + 1 + dp.FRESHNESS_OVERLAP_DAYS:02d}|'])
        self.assertEqual(list(holds.values()), [(False, False)], 'held, never counted')

    def test_a_breaker_cut_window_ships_what_was_read(self):
        fake = FailingSearch(self.table, fail_dates=[self.d2])
        dp._MHD_PORTAL_BLOCKED = True
        records = _run('gwinnett', self.cfg, fake, since_date='2026-10-05', until_date='2026-10-06')
        self.assertEqual([r['source_id'] for r in records], ['G1'])
        self.assertEqual(dp._FRESHNESS_HOLDS, {})

    def test_a_deadline_cut_never_raises(self):
        fake = FailingSearch(self.table, fail_dates=[self.d2])
        dp._FETCH_DEADLINE = 1.0   # long past
        records = _run('gwinnett', self.cfg, fake, since_date='2026-10-05', until_date='2026-10-06')
        self.assertEqual(records, [])
        self.assertIn('Gwinnett County', dp._MHD_DEADLINE_CUT)


class ExcludeTests(unittest.TestCase):
    def test_exclude_patterns_compile_from_the_config(self):
        pats = dp._mhd_exclude_patterns({'exclude': {'addressLine1': r'^\^?\s*Mobile Unit'}})
        self.assertEqual([f for f, _ in pats], ['addressLine1'])
        self.assertEqual(dp._mhd_exclude_patterns({}), [])
        self.assertEqual(dp._mhd_row_rejection({'addressLine1': '^Mobile Unit'}, exclude=pats),
                         'excluded')
        self.assertEqual(dp._mhd_row_rejection({'addressLine1': '5050 S Federal Blvd'},
                                               exclude=pats), '')

    def test_arapahoe_drops_mobile_units_child_care_and_body_art(self):
        cfg = dp.MHD_METRO_JURISDICTIONS['acph']
        rows = _fixture_rows('search_acph.json')
        day = '2026-10-27 to 2026-11-02'
        fake = FakeSearch({(day, '', ''): rows})
        records = _run('acph', {**cfg, 'window_days': 7}, fake,
                       since_date='2026-10-27', until_date='2026-11-02')
        self.assertEqual([r['name'] for r in records], ['Boba City 2'])
        rec = records[0]
        self.assertEqual(rec['source'], 'Arapahoe County Health Dept')
        self.assertEqual((rec['state'], rec['metro']), ('CO', ''))
        # the risk-index total is a demerit count: kept as the official
        # number, risk recomputed from the detail page (placeholder until then)
        self.assertEqual(rec['original_score'], 52)
        self.assertEqual(rec['risk_score'], max(0, 100 - 2 * 52))
        self.assertEqual(rec['city'], 'Englewood')

    def test_arapahoe_detail_phase_does_not_trust_the_demerit_total(self):
        cfg = dp.MHD_METRO_JURISDICTIONS['acph']
        rows = [r for r in _fixture_rows('search_acph.json') if r['establishmentName'] == 'Boba City 2']
        day = '2026-10-30 to 2026-10-30'
        rows[0]['inspectionDate'] = '2026-10-30T00:00:00.000Z'
        fake = FakeSearch({(day, '', ''): rows})
        seen = {}

        def fake_bulk(path, records, trust_official_score=True, label=None, **kw):
            seen.update(path=path, trust=trust_official_score, label=label)
            return len(records), []
        with mock.patch.object(dp, '_mhd_fetch_details_bulk', side_effect=fake_bulk):
            _run('acph', cfg, fake, fetch_violations=True,
                 since_date='2026-10-30', until_date='2026-10-30')
        self.assertEqual(seen, {'path': 'acph', 'trust': False, 'label': 'Arapahoe County'})


class GroupTests(unittest.TestCase):
    def test_groups_follow_the_config_with_the_default(self):
        groups = dp._mhd_metro_groups(['gwinnett', 'ccbh', 'fbceh', 'va-richmond'])
        self.assertEqual(list(groups), ['MHD metros', 'MHD metros (midweek)'])
        self.assertEqual(list(groups['MHD metros']), ['gwinnett', 'fbceh'])
        self.assertEqual(list(groups['MHD metros (midweek)']), ['ccbh', 'va-richmond'])
        self.assertIs(groups['MHD metros']['gwinnett'], dp.MHD_METRO_JURISDICTIONS['gwinnett'])
        self.assertEqual(dp._mhd_metro_groups([]), {})

    def test_every_entry_runs_in_a_known_group(self):
        names = {str(c.get('group') or dp.MHD_DEFAULT_GROUP)
                 for c in dp.MHD_METRO_JURISDICTIONS.values()}
        self.assertEqual(names, {'MHD metros', 'MHD metros (midweek)', 'MHD Ohio counties',
                                 'MHD West Virginia counties', 'MHD metros (Thursday)',
                                 'MHD Oregon counties', 'MHD permit lists'})
        self.assertEqual(dp.MHD_DEFAULT_GROUP, 'MHD metros')

    def test_existing_entries_stay_in_mhd_metros(self):
        for key in ('multco-eh', 'epcph', 'gwinnett', 'tennessee:nashville', 'yolocountyeh'):
            self.assertNotIn('group', dp.MHD_METRO_JURISDICTIONS[key], key)
        groups = dp._mhd_metro_groups(dp._mhd_metro_keys(['portland', 'tennessee', 'gwinnett']))
        self.assertEqual(list(groups), ['MHD metros'])

    def test_heavy_jurisdictions_run_midweek(self):
        midweek = {k for k, c in dp.MHD_METRO_JURISDICTIONS.items()
                   if c.get('group') == 'MHD metros (midweek)'}
        self.assertEqual(midweek, {'ccbh'} | {k for k in dp.MHD_METRO_JURISDICTIONS
                                             if k.startswith('va-')} | set(NOV22_KEYS)
                         | {'soh', 'scph', 'pchd'})
        for key in ('fbceh', 'acph', 'dchd'):
            self.assertEqual(dp.MHD_METRO_JURISDICTIONS[key]['group'], 'MHD metros')

    def test_display_names_are_unique_across_both_tables(self):
        names = ([c['display_name'] for c in dp.MHD_METRO_JURISDICTIONS.values()]
                 + [c['display_name'] for c in dp.DFW_JURISDICTIONS.values()])
        self.assertEqual(len(names), len(set(names)))
        labels = {f"{n} Health Dept" for n in names}
        self.assertNotIn(dp.OMAHA_SOURCE, labels, "Omaha's label is 'Douglas County Health Dept'")


class ExpansionConfigTests(unittest.TestCase):
    NEW = ('fbceh', 'acph', 'dchd', 'ccbh')

    def _va_keys(self):
        return [k for k in dp.MHD_METRO_JURISDICTIONS if k.startswith('va-')]

    def test_new_entries_set_every_dfw_default_explicitly(self):
        for key in self.NEW + tuple(self._va_keys()):
            cfg = dp.MHD_METRO_JURISDICTIONS[key]
            for field in ('display_name', 'default_city', 'state', 'score_scale', 'metro',
                          'programs', 'group'):
                self.assertIn(field, cfg, f'{key} lacks {field}')
            self.assertNotEqual(cfg['metro'], 'DFW', key)
            self.assertNotIn('path', cfg, key)
            self.assertNotIn('search_terms', cfg, key)

    def test_fort_bend(self):
        cfg = dp.MHD_METRO_JURISDICTIONS['fbceh']
        self.assertEqual(cfg, {'display_name': 'Fort Bend County', 'default_city': 'Richmond',
                               'state': 'TX', 'score_scale': '100', 'metro': '',
                               'programs': ['Food'], 'group': 'MHD metros'})
        self.assertEqual(dp.MHD_METRO_SLUG_GROUPS['fortbend'], ['fbceh'])

    def test_arapahoe(self):
        cfg = dp.MHD_METRO_JURISDICTIONS['acph']
        self.assertEqual((cfg['display_name'], cfg['default_city'], cfg['state'], cfg['score_scale'],
                          cfg['metro'], cfg['programs'], cfg['group']),
                         ('Arapahoe County', 'Aurora', 'CO', 'demerit', '', ['Retail Food'],
                          'MHD metros'))
        self.assertIn('addressLine1', cfg['exclude'])
        self.assertEqual(dp.MHD_METRO_SLUG_GROUPS['arapahoe'], ['acph'])

    def test_douglas_county_co_is_not_omaha(self):
        cfg = dp.MHD_METRO_JURISDICTIONS['dchd']
        self.assertEqual((cfg['display_name'], cfg['default_city'], cfg['state'], cfg['score_scale'],
                          cfg['metro'], cfg['programs'], cfg['group']),
                         ('Douglas County CO', 'Castle Rock', 'CO', 'demerit', '', ['Retail Food'],
                          'MHD metros'))
        self.assertNotEqual(f"{cfg['display_name']} Health Dept", dp.OMAHA_SOURCE)
        self.assertEqual(dp.MHD_METRO_SLUG_GROUPS['douglas'], ['dchd'])

    def test_cuyahoga(self):
        cfg = dp.MHD_METRO_JURISDICTIONS['ccbh']
        self.assertEqual(cfg, {'display_name': 'Cuyahoga County', 'default_city': 'Parma',
                               'state': 'OH', 'score_scale': 'none', 'metro': 'Cleveland',
                               'programs': ['Food'], 'tiers': 'ohio-form',
                               'group': 'MHD metros (midweek)'})
        self.assertNotIn('window_days', cfg, 'one-day windows: a 2-day window collapses re-inspections')
        self.assertEqual(dp.MHD_METRO_SLUG_GROUPS['cuyahoga'], ['ccbh'])

    def test_virginia_districts(self):
        keys = self._va_keys()
        self.assertEqual(len(keys), 33)
        self.assertNotIn('va-fairfax', keys, 'Fairfax County is its own source and not on the portal')
        names = [dp.MHD_METRO_JURISDICTIONS[k]['display_name'] for k in keys]
        self.assertEqual(len(set(names)), 33, 'per-district source labels keep freshness honest')
        self.assertNotIn('VDH Fairfax', names)
        self.assertIn('VDH Lord Fairfax', names, 'the Winchester-area district, not Fairfax County')
        for k in keys:
            cfg = dp.MHD_METRO_JURISDICTIONS[k]
            self.assertTrue(cfg['display_name'].startswith('VDH '), k)
            self.assertEqual((cfg['state'], cfg['score_scale'], cfg['programs'], cfg['lag_days'],
                              cfg['group']),
                             ('VA', 'none', ['Food Establishment'], 14, 'MHD metros (midweek)'), k)
            self.assertEqual(dp._mhd_path(k, cfg), k, 'each district is its own portal slug')
        self.assertEqual(dp._mhd_va_district('Testham', 'Testville', 'Metro'),
                         {'display_name': 'VDH Testham', 'default_city': 'Testville', 'state': 'VA',
                          'score_scale': 'none', 'metro': 'Metro',
                          'programs': ['Food Establishment'], 'lag_days': 14,
                          'tiers': 'wv-form', 'group': 'MHD metros (midweek)'})
        self.assertEqual(dp._mhd_va_district('Testham', 'Testville')['metro'], '')

    def test_virginia_slug_groups_and_metros(self):
        groups = dp.MHD_METRO_SLUG_GROUPS
        self.assertEqual(groups['richmond'], ['va-richmond', 'va-henrico', 'va-chesterfield',
                                              'va-chickahominy'])
        self.assertEqual(groups['hamptonroads'], ['va-virginia-beach', 'va-norfolk', 'va-chesapeake',
                                                  'va-portsmouth', 'va-hampton', 'va-peninsula',
                                                  'va-western-tidewater'])
        self.assertEqual(groups['nova'], ['va-arlington', 'va-alexandria', 'va-loudoun',
                                          'va-prince-william'])
        self.assertEqual(set(groups['virginia']), set(self._va_keys()))
        metro_of = {'richmond': 'Richmond', 'hamptonroads': 'Hampton Roads', 'nova': 'Northern Virginia'}
        for slug, metro in metro_of.items():
            for k in groups[slug]:
                self.assertEqual(dp.MHD_METRO_JURISDICTIONS[k]['metro'], metro, k)
        chipped = {k for slug in metro_of for k in groups[slug]}
        for k in self._va_keys():
            if k not in chipped:
                self.assertEqual(dp.MHD_METRO_JURISDICTIONS[k]['metro'], '', k)
        self.assertEqual(len(dp._mhd_metro_keys(['virginia'])), 33)
        self.assertEqual(len(dp._mhd_metro_keys(['richmond', 'virginia', 'nova'])), 33)
        self.assertEqual(dp._mhd_metro_keys(['richmond']), groups['richmond'])

    def test_new_slugs_count_as_portal_sources(self):
        for slug in ('fortbend', 'arapahoe', 'douglas', 'cuyahoga', 'richmond', 'hamptonroads',
                     'nova', 'virginia', 'fbceh', 'va-norfolk'):
            self.assertTrue(dp._wants_portal_sources([slug]), slug)


class ExpansionParseTests(unittest.TestCase):
    """Rows and detail blocks captured from the new jurisdictions."""

    KEYS = {'name', 'address', 'city', 'state', 'zip', 'latitude', 'longitude', 'inspection_date',
            'original_score', 'risk_score', 'priority_violations', 'priority_foundation_violations',
            'core_violations', 'total_violations', 'violations', 'inspection_type', 'results',
            'source', 'source_url', 'source_id', 'metro', 'facility_type'}

    def _records(self, key, fixture, since, until):
        cfg = dp.MHD_METRO_JURISDICTIONS[key]
        fake = FakeSearch({(f'{since} to {until}', '', ''): _fixture_rows(fixture)})
        return _run(key, {**cfg, 'window_days': 400}, fake, since_date=since, until_date=until)

    def test_fort_bend_official_score_and_pools_filter(self):
        records = self._records('fbceh', 'search_fbceh.json', '2026-10-06', '2026-11-02')
        self.assertEqual(sorted(r['name'] for r in records),
                         ['Hacienda Don Jose 2 Llc', 'Nirmanz Food Boutique', 'Ohl Style Beef Jerky'])
        rec = next(r for r in records if r['name'].startswith('Hacienda'))
        self.assertEqual((rec['original_score'], rec['risk_score']), (72, 72))
        self.assertEqual(rec['source'], 'Fort Bend County Health Dept')
        self.assertEqual(rec['source_id'], '2AACA469-B955-42B5-948A-047BCFDF1B1C')
        self.assertEqual(rec['source_url'], 'https://inspections.myhealthdepartment.com/fbceh/'
                                            'inspection/?inspectionID=2AACA469-B955-42B5-948A-047BCFDF1B1C')
        self.assertEqual((rec['state'], rec['metro']), ('TX', ''))
        self.assertIsNone(rec['latitude'])
        self.assertIsNone(rec['longitude'])
        self.assertEqual(dp.calculate_vetted_grade(rec['risk_score']), 'C')
        self.assertEqual(set(rec) - {'purpose'}, self.KEYS)

    def test_douglas_demerit_rows(self):
        records = self._records('dchd', 'search_dchd.json', '2026-10-26', '2026-11-02')
        by = {r['name']: r for r in records}
        self.assertEqual(set(by), {'Dumpling Kitchen', 'Cold Stone Creamery'}, 'child care dropped')
        self.assertEqual(by['Dumpling Kitchen']['original_score'], 30)
        self.assertEqual(by['Dumpling Kitchen']['risk_score'], 100 - 2 * 30)
        self.assertEqual(by['Dumpling Kitchen']['source'], 'Douglas County CO Health Dept')
        self.assertEqual(by['Dumpling Kitchen']['city'], 'Castle Rock')
        self.assertEqual(by['Cold Stone Creamery']['original_score'], 0)

    def test_cuyahoga_rows(self):
        records = self._records('ccbh', 'search_ccbh.json', '2026-10-26', '2026-11-02')
        self.assertEqual([r['name'] for r in records], ['Speedway #4043'], 'schools and body art dropped')
        rec = records[0]
        self.assertEqual((rec['original_score'], rec['risk_score']), (None, 70))
        self.assertEqual((rec['state'], rec['metro'], rec['source']),
                         ('OH', 'Cleveland', 'Cuyahoga County Health Dept'))

    def test_cuyahoga_null_state_falls_back_to_ohio(self):
        row = dict(next(r for r in _fixture_rows('search_ccbh.json') if r['programName'] == 'Food'))
        row['state'] = None
        rec = dp._parse_mhd_record(row, 'ccbh', 'Cuyahoga County', 'Parma', 'OH', 'none', 'Cleveland')
        self.assertEqual(rec['state'], 'OH')

    def test_virginia_rows(self):
        records = self._records('va-arlington', 'search_va_arlington.json', '2026-10-14', '2026-10-20')
        self.assertEqual(len(records), 3)
        by = {r['source_id']: r for r in records}
        rec = by['8ED6A912-A4F7-45F2-AD82-D75C447E2A4F']
        self.assertEqual(rec['inspection_date'], '2026-10-20', 'MM/DD/YYYY parsed')
        self.assertEqual(rec['name'], 'Don Tito')
        self.assertEqual((rec['original_score'], rec['risk_score']), (None, 70))
        self.assertEqual((rec['state'], rec['metro'], rec['source']),
                         ('VA', 'Northern Virginia', 'VDH Arlington Health Dept'))
        self.assertTrue(rec['source_url'].startswith(
            'https://inspections.myhealthdepartment.com/va-arlington/inspection/?inspectionID='))
        self.assertEqual(rec['inspection_type'], 'Full Service Restaurant')
        self.assertEqual(set(rec) - {'purpose'}, self.KEYS)
        self.assertEqual(dp.make_restaurant_id(rec['name'], rec['address'], rec['city']),
                         dp.make_restaurant_id('Don Tito', '3165 Wilson Blvd', 'Arlington'))

    def test_detail_pages_parse(self):
        counts = {'detail_fbceh_score72.html': 19, 'detail_acph_result.html': 3,
                  'detail_dchd_score30.html': 4, 'detail_ccbh.html': 6,
                  'detail_va_henrico.html': 2, 'detail_va_clean.html': 0}
        for name, n in counts.items():
            obs = dp._mhd_parse_detail_html(_fixture_html(name))
            self.assertIsInstance(obs, list, name)
            self.assertEqual(len(obs), n, name)
            for text in obs:
                self.assertLessEqual(len(text), dp.LINE_TEXT_MAX)
                self.assertNotIn('\n', text)
        self.assertIn('Observed staff washing dishes and not sanitizing them',
                      dp._mhd_parse_detail_html(_fixture_html('detail_va_henrico.html'))[0])

    def test_an_item_marked_out_with_no_comment_ships_its_title(self):
        # Tennessee prints a bare 'NN:' for an OUT item the inspector wrote
        # nothing under; the title comes from the compliance grid. Item 99
        # is bare but not OUT in the grid, so it ships nothing.
        obs = dp._mhd_parse_detail_html(_fixture_html('detail_tn_followup_titles.html'))
        self.assertEqual(obs, [
            '37: Contamination prevented during food preparation, storage and display',
            '38: Insects, rodents, and animals not present',
            '45: Food and nonfood-contact surfaces cleanable, properly designed, constructed, and used',
            '46: Warewashing facilities, installed, maintained, used, test strips',
            '47: Nonfood-contact surfaces clean',
            '52: Wastewater properly disposed',
            '53: Physical facilities installed, maintained, and clean',
        ])
        self.assertTrue(all(isinstance(t, dp._MHDTitleLine) for t in obs))
        # a title is never a finding of its own: no F, no C, and the pest
        # item reads as the registered cited-pest title
        self.assertIsNone(dp._text_cap('|||'.join(obs)))
        import jev_reader
        self.assertEqual(jev_reader.cited_pest_item(obs[1]), 'pests_unspecified')
        # an inspector's words still win: a page with text keeps it as before
        self.assertEqual(len(dp._mhd_parse_detail_html(_fixture_html('detail_ccbh.html'))), 6)

    def test_item_titles_take_safe_wording(self):
        for title, want in (('Insects, rodents, and animals not present', dp.MHD_PEST_ITEM_TITLE),
                            ('Presence of live insects, rodents, and other pests', dp.MHD_PEST_ITEM_TITLE),
                            ('Sewage and waste water properly disposed', dp.MHD_SEWAGE_ITEM_TITLE),
                            ('  Nonfood-contact surfaces clean. ', 'Nonfood-contact surfaces clean')):
            self.assertEqual(dp._mhd_item_title(title), want, title)
            self.assertIsNone(dp._text_cap(f'38: {dp._mhd_item_title(title)}'), title)
        self.assertEqual(dp._mhd_out_item_titles('<p class="observations-text">37: </p>'), {})

    def test_a_title_line_is_never_rewritten(self):
        texts = dp._MHDObservations(
            dp._mhd_parse_detail_html(_fixture_html('detail_tn_followup_titles.html')))

        class Session:
            pass
        rec = {'source_id': 'X', 'original_score': 95, 'risk_score': 95}
        with mock.patch.object(dp, '_mhd_fetch_inspection_detail', return_value=texts), \
             mock.patch.object(dp, '_mhd_session', return_value=Session()), \
             mock.patch.object(dp.time, 'sleep'):
            fetched, failed = dp._mhd_fetch_details_bulk(
                'tennessee', [rec], rewrite_line=lambda t: 'REWRITTEN')
        self.assertEqual((fetched, failed), (1, []))
        self.assertEqual(rec['total_violations'], 7)
        self.assertEqual(rec['violations'][0][2],
                         '37: Contamination prevented during food preparation, storage and display')
        self.assertEqual(rec['risk_score'], 95)   # the state's score stands

    def test_tennessee_lines_take_the_form_items_tier_and_keep_the_score(self):
        cfg = dp.MHD_METRO_JURISDICTIONS['tennessee:rest']
        self.assertEqual(cfg['tiers'], 'wv-form')
        texts = dp._MHDObservations(
            dp._mhd_parse_detail_html(_fixture_html('detail_tn_followup_titles.html')))

        class Session:
            pass
        rec = {'source_id': 'X', 'original_score': 95, 'risk_score': 95}
        with mock.patch.object(dp, '_mhd_fetch_inspection_detail', return_value=texts), \
             mock.patch.object(dp, '_mhd_session', return_value=Session()), \
             mock.patch.object(dp.time, 'sleep'):
            dp._mhd_fetch_details_bulk(
                'tennessee', [rec], tier_of=dp.MHD_TIER_READERS[cfg['tiers']],
                form_score_of=dp.MHD_FORM_SCORERS[cfg['tiers']])
        tiers = {v[2].split(':')[0]: v[1] for v in rec['violations']}
        self.assertEqual(tiers['37'], 'core')     # keywords said priority
        self.assertEqual(tiers['52'], 'priority')
        self.assertEqual(rec['risk_score'], 95)

    def test_scores_from_the_detail_pass_for_no_score_jurisdictions(self):
        # 'none' / 'demerit': the risk score is calc_risk_score over the lines
        texts = dp._mhd_parse_detail_html(_fixture_html('detail_ccbh.html'))
        violations = [dp.classify_violation(t) for t in texts]
        score, pv, pfv, cv = dp.calc_risk_score(violations)
        self.assertEqual(pv + pfv + cv, 6)
        self.assertTrue(all(v[1] in ('priority', 'priority_foundation', 'core') for v in violations))
        self.assertTrue(0 <= score <= 100)


class LagNoteTests(unittest.TestCase):
    """The group's source-lag note comes from the newest row any of its
    jurisdictions' searches returned, after a complete read."""

    def setUp(self):
        self.saved = (dict(dp._MHD_NEWEST_SEEN), dict(dp._GROUP_NOTES))
        dp._MHD_NEWEST_SEEN.clear()
        dp._GROUP_NOTES.clear()
        self.cfg = dp.MHD_METRO_JURISDICTIONS['gwinnett']
        self.old = '2026-01-15 to 2026-01-15'
        self.table = {(self.old, '', ''): [_row('G1', city='Duluth', state='GA', program='Food',
                                                date='2026-01-15T00:00:00.000Z'),
                                           _row('P1', city='Duluth', state='GA', program='Pools',
                                                date='2026-01-16T00:00:00.000Z')]}
        # a pool row counts for "what the source holds" even though it is
        # not shipped; to make it land on its own day move it into the table
        self.table[('2026-01-16 to 2026-01-16', '', '')] = [self.table[(self.old, '', '')].pop()]

    def tearDown(self):
        seen, notes = self.saved
        dp._MHD_NEWEST_SEEN.clear()
        dp._MHD_NEWEST_SEEN.update(seen)
        dp._GROUP_NOTES.clear()
        dp._GROUP_NOTES.update(notes)

    def test_a_complete_read_records_the_newest_row_and_the_group_is_noted(self):
        records = _run('gwinnett', self.cfg, FakeSearch(self.table), since_date='2026-01-15')
        self.assertEqual([r['source_id'] for r in records], ['G1'])
        self.assertEqual(dp._MHD_NEWEST_SEEN['Gwinnett County'], '2026-01-16')
        dp._mhd_group_lag_note('MHD metros', {'gwinnett': self.cfg}, [])
        self.assertIn('MHD metros', dp._GROUP_NOTES)
        self.assertIn('2026-01-16', dp._GROUP_NOTES['MHD metros'])

    def test_a_group_with_a_jurisdiction_not_fetched_leaves_no_note(self):
        dp._MHD_NEWEST_SEEN['Gwinnett County'] = '2026-01-16'
        dp._mhd_group_lag_note('MHD metros', {'gwinnett': self.cfg}, ['Plano (deadline)'])
        self.assertEqual(dp._GROUP_NOTES, {})

    def test_the_group_note_uses_the_newest_jurisdiction(self):
        dp._MHD_NEWEST_SEEN['Gwinnett County'] = '2026-01-16'
        dp._MHD_NEWEST_SEEN['Multnomah County'] = (dp.datetime.now()).strftime('%Y-%m-%d')
        dp._mhd_group_lag_note('MHD metros', {'gwinnett': self.cfg,
                                              'multco-eh': dp.MHD_METRO_JURISDICTIONS['multco-eh']}, [])
        self.assertEqual(dp._GROUP_NOTES, {}, 'one current jurisdiction: the group is not lagging')

    def test_a_bounded_read_leaves_no_newest(self):
        _run('gwinnett', self.cfg, FakeSearch(self.table), since_date='2026-01-15', limit=1)
        self.assertNotIn('Gwinnett County', dp._MHD_NEWEST_SEEN)
        _run('gwinnett', self.cfg, FakeSearch(self.table), since_date='2026-01-15',
             until_date='2026-01-20')
        self.assertNotIn('Gwinnett County', dp._MHD_NEWEST_SEEN, 'the window did not reach today')
        dp._mhd_group_lag_note('MHD metros', {'gwinnett': self.cfg}, [])
        self.assertEqual(dp._GROUP_NOTES, {})

    def test_row_dates(self):
        self.assertEqual(dp._mhd_row_date({'inspectionDate': '2026-10-20T00:00:00.000Z'}), '2026-10-20')
        self.assertEqual(dp._mhd_row_date({'inspectionDate': '10/20/2026'}), '2026-10-20')
        # an epoch in milliseconds is read as UTC whatever the local clock
        # (1760918400000 is 2025-10-20T00:00:00Z; a US clock reads it as the 19th)
        self.assertEqual(dp._mhd_row_date({'inspectionDate': 1760918400000}), '2025-10-20')
        with mock.patch.dict(os.environ, {'TZ': 'America/Chicago'}):
            import time as _time
            _time.tzset()
            try:
                self.assertEqual(dp._mhd_row_date({'inspectionDate': 1760918400000}), '2025-10-20')
            finally:
                os.environ.pop('TZ', None)
                _time.tzset()
        self.assertEqual(dp._mhd_row_date({'inspectionDate': None}), '')
        self.assertEqual(dp._mhd_row_date({}), '')


class LimitAndHoldTests(unittest.TestCase):
    def setUp(self):
        self.saved_holds = dict(dp._FRESHNESS_HOLDS)
        self.saved_failed = dict(dp._MHD_DETAIL_FAILED)
        dp._FRESHNESS_HOLDS.clear()
        dp._MHD_DETAIL_FAILED.clear()

    def tearDown(self):
        dp._FRESHNESS_HOLDS.clear()
        dp._FRESHNESS_HOLDS.update(self.saved_holds)
        dp._MHD_DETAIL_FAILED.clear()
        dp._MHD_DETAIL_FAILED.update(self.saved_failed)

    def test_limit_stops_the_search_after_enough_records(self):
        cfg = dp.MHD_METRO_JURISDICTIONS['gwinnett']
        d1, d2 = '2026-10-05 to 2026-10-05', '2026-10-06 to 2026-10-06'
        fake = FakeSearch({(d1, '', ''): [_row('G1', city='Duluth', state='GA', program='Food'),
                                          _row('G2', city='Duluth', state='GA', program='Food')],
                           (d2, '', ''): [_row('G3', city='Duluth', state='GA', program='Food')]})
        records = _run('gwinnett', cfg, fake, since_date='2026-10-05', until_date='2026-10-06',
                       limit=1)
        self.assertEqual(len(records), 1)
        self.assertEqual({c['date'] for c in fake.calls}, {d1}, 'no search past the limit')

    def test_an_unreadable_detail_page_drops_and_holds_that_inspection(self):
        cfg = dp.MHD_METRO_JURISDICTIONS['fbceh']
        day = '2026-10-20 to 2026-10-20'
        rows = [_row('F1', city='Katy', state='TX', program='Food', date='2026-10-20T00:00:00.000Z'),
                _row('F2', city='Katy', state='TX', program='Food', date='2026-10-20T00:00:00.000Z')]
        fake = FakeSearch({(day, '', ''): rows})

        def fake_bulk(path, records, trust_official_score=True, label=None, **kw):
            return 1, [records[1]]
        with mock.patch.object(dp, '_mhd_fetch_details_bulk', side_effect=fake_bulk):
            records = _run('fbceh', cfg, fake, fetch_violations=True,
                           since_date='2026-10-20', until_date='2026-10-20')
        self.assertEqual([r['source_id'] for r in records], ['F1'])
        self.assertEqual(dp._FRESHNESS_HOLDS, {'Fort Bend County Health Dept': {'2026-10-20|F2': (True, False)}},
                         'the dropped inspection holds the source, counted (it was tried)')
        self.assertEqual(dp._MHD_DETAIL_FAILED, {}, 'one page of two is a flaky page, not a failed phase')


# ── fix pass 2026-11-03 ──────────────────────────────────────────────────────

class FakeDetailSession:
    """A session whose GET answers one canned response for every detail page
    (status, body), recording the requests."""

    def __init__(self, status=200, text=''):
        self.status, self.text = status, text
        self.calls = []

    def get(self, url, params=None, timeout=None):
        self.calls.append((url, dict(params or {})))
        return mock.Mock(status_code=self.status, text=self.text)

    def post(self, *a, **kw):
        raise AssertionError('no search expected here')

    def close(self):
        pass


class InspectionPageMarkerTests(unittest.TestCase):
    """A 200 that is not an inspection page is not a read (the parser would
    read the welcome/landing page as a CLEAN inspection: risk 100 on the
    no-score and demerit jurisdictions)."""

    def test_every_detail_fixture_is_an_inspection_page(self):
        for name in ('detail_acph_result.html', 'detail_ccbh.html', 'detail_dchd_score30.html',
                     'detail_fbceh_score72.html', 'detail_va_clean.html', 'detail_va_henrico.html'):
            self.assertTrue(dp._mhd_is_inspection_page(_fixture_html(name)), name)
        # Frisco's template renders the observations from inline JS
        self.assertTrue(dp._mhd_is_inspection_page(
            '<script>var itemNum = "30"; var comments = `<p>Observed ...</p>`;</script>'))

    def test_a_clean_inspection_page_is_still_read_as_clean(self):
        html = _fixture_html('detail_va_clean.html')
        session = FakeDetailSession(200, html)
        self.assertEqual(dp._mhd_fetch_inspection_detail(session, 'va-norfolk', 'X1'), [])

    def test_the_welcome_and_landing_pages_are_not_inspection_pages(self):
        for name in ('detail_welcome_page.html', 'detail_landing_page.html'):
            html = _fixture_html(name)
            self.assertFalse(dp._mhd_is_inspection_page(html), name)
            self.assertEqual(dp._mhd_parse_detail_html(html), [], 'what the parser would have shipped')
            session = FakeDetailSession(200, html)
            with mock.patch.object(dp.time, 'sleep'):
                self.assertIsNone(dp._mhd_fetch_inspection_detail(session, 'va-richmond', 'X1'), name)
        self.assertIsNone(dp._mhd_fetch_inspection_detail(FakeDetailSession(200, ''), 'plano', 'X2'))
        self.assertIsNone(dp._mhd_fetch_inspection_detail(FakeDetailSession(200, '<html></html>'), 'plano', 'X3'))

    def test_a_non_200_is_still_not_a_read(self):
        with mock.patch.object(dp.time, 'sleep'):
            self.assertIsNone(dp._mhd_fetch_inspection_detail(FakeDetailSession(404, 'gone'), 'plano', 'X1'))
            self.assertIsNone(dp._mhd_fetch_inspection_detail(FakeDetailSession(500, 'oops'), 'plano', 'X1'))


class DetailMassFailureTests(unittest.TestCase):
    """Detail pages that mostly fail for a reason other than a ban or the
    deadline are reported, so the group goes red instead of 'ok' on the
    other jurisdictions' records while the held records are given up."""

    def setUp(self):
        self.saved = (dict(dp._FRESHNESS_HOLDS), dict(dp._MHD_DETAIL_FAILED), dp._MHD_PORTAL_BLOCKED,
                      dp._MHD_DETAIL_BANNED, dp._MHD_DETAIL_BLOCK_STREAK, dp._FETCH_DEADLINE,
                      set(dp._MHD_DEADLINE_CUT), dict(dp._GROUP_STATUS))
        dp._FRESHNESS_HOLDS.clear()
        dp._MHD_DETAIL_FAILED.clear()
        dp._MHD_PORTAL_BLOCKED = False
        dp._MHD_DETAIL_BANNED = False
        dp._MHD_DETAIL_BLOCK_STREAK = 0
        dp._FETCH_DEADLINE = None
        dp._MHD_DEADLINE_CUT.clear()
        self.cfg = dp.MHD_METRO_JURISDICTIONS['va-richmond']
        self.day = '2026-10-20 to 2026-10-20'
        self.rows = [_row(f'R{i}', name=f'Cafe {i}', addr=f'{i} Main St', city='Richmond', state='VA',
                          program='Food Establishment', date='10/20/2026', score=0) for i in range(1, 4)]

    def tearDown(self):
        (holds, failed, blocked, banned, streak, deadline, cut, status) = self.saved
        dp._FRESHNESS_HOLDS.clear()
        dp._FRESHNESS_HOLDS.update(holds)
        dp._MHD_DETAIL_FAILED.clear()
        dp._MHD_DETAIL_FAILED.update(failed)
        dp._MHD_PORTAL_BLOCKED = blocked
        dp._MHD_DETAIL_BANNED = banned
        dp._MHD_DETAIL_BLOCK_STREAK = streak
        dp._FETCH_DEADLINE = deadline
        dp._MHD_DEADLINE_CUT.clear()
        dp._MHD_DEADLINE_CUT.update(cut)
        dp._GROUP_STATUS.clear()
        dp._GROUP_STATUS.update(status)

    def test_the_rule(self):
        f = dp._mhd_detail_mass_failure
        self.assertFalse(f(0, 0))
        self.assertFalse(f(0, 30))
        self.assertTrue(f(1, 1), 'every page tried failed')
        self.assertTrue(f(3, 3))
        self.assertFalse(f(1, 3), 'one flaky page of three: held and re-read, not a red run')
        self.assertFalse(f(2, 3), 'below the minimum only a total failure counts')
        self.assertFalse(f(10, 20))
        self.assertTrue(f(11, 20), 'more than half of at least MHD_DETAIL_MASS_FAILURE_MIN')
        self.assertEqual(dp.MHD_DETAIL_MASS_FAILURE_MIN, 20)

    def _fetch_with(self, session, **kw):
        fake = FakeSearch({(self.day, '', ''): self.rows})
        skipped = []
        with mock.patch.object(dp, '_mhd_search_page', side_effect=fake), \
             mock.patch.object(dp, '_mhd_session', return_value=session), \
             mock.patch.object(dp.time, 'sleep'):
            records = dp.fetch_dfw({'va-richmond': self.cfg}, since_date='2026-10-20',
                                   until_date='2026-10-20', fetch_violations=True, skipped=skipped, **kw)
        return records, skipped, session

    def test_every_detail_page_a_welcome_page_drops_holds_and_reports(self):
        records, skipped, session = self._fetch_with(
            FakeDetailSession(200, _fixture_html('detail_welcome_page.html')))
        self.assertEqual(records, [], 'nothing shipped as clean')
        holds = dp._FRESHNESS_HOLDS['VDH Richmond City Health Dept']
        self.assertEqual(holds, {f'2026-10-20|R{i}': (True, False) for i in range(1, 4)},
                         'each inspection held on its own, counted (it was tried)')
        self.assertEqual(dp._MHD_DETAIL_FAILED, {'VDH Richmond City': (3, 3)})
        self.assertEqual(skipped, ['VDH Richmond City (error: 3/3 detail pages unreadable)'])
        # tried once and retried once, nothing more
        self.assertEqual(len(session.calls), 6)
        self.assertTrue(all(u == f'{dp.MHD_BASE_URL}va-richmond/inspection/' for u, _ in session.calls))

    def test_every_detail_page_a_404_drops_holds_and_reports(self):
        records, skipped, _ = self._fetch_with(FakeDetailSession(404, 'not here'))
        self.assertEqual(records, [])
        self.assertEqual(set(dp._FRESHNESS_HOLDS['VDH Richmond City Health Dept']),
                         {f'2026-10-20|R{i}' for i in range(1, 4)})
        self.assertEqual(skipped, ['VDH Richmond City (error: 3/3 detail pages unreadable)'])

    def test_readable_clean_pages_ship_and_report_nothing(self):
        records, skipped, _ = self._fetch_with(FakeDetailSession(200, _fixture_html('detail_va_clean.html')))
        self.assertEqual(sorted(r['source_id'] for r in records), ['R1', 'R2', 'R3'])
        self.assertTrue(all(r['risk_score'] == 100 and r['violations'] == [] for r in records))
        self.assertEqual((skipped, dp._MHD_DETAIL_FAILED, dp._FRESHNESS_HOLDS), ([], {}, {}))

    def test_a_deadline_cut_detail_phase_is_skipped_not_failed(self):
        # the deadline passes right after the search: the detail phase is
        # never tried, so the records hold uncounted and the report says deadline
        deadline_after_search = {'n': 0}
        real_past = dp._past_deadline

        def past():
            deadline_after_search['n'] += 1
            return deadline_after_search['n'] > 2
        with mock.patch.object(dp, '_past_deadline', side_effect=past):
            records, skipped, _ = self._fetch_with(FakeDetailSession(200, 'never read'))
        self.assertEqual(records, [])
        self.assertEqual(dp._MHD_DETAIL_FAILED, {})
        self.assertEqual(skipped, ['VDH Richmond City (deadline)'])
        self.assertIs(dp._past_deadline, real_past)

    def test_main_reports_the_group_as_an_error(self):
        # the shape main() turns the skipped entry into
        not_fetched = ['VDH Richmond City (error: 3/3 detail pages unreadable)']
        self.assertFalse(any('(deadline)' in x for x in not_fetched))
        self.assertTrue(not_fetched)   # -> status 'error', detail 'fetch failed: not fetched — ...'


class SearchBodyTests(unittest.TestCase):
    """A 200 whose body is not a result list ({"err": true, "msg": "bad
    request"}: a path the portal does not know, an offset past the cap) is an
    UNREAD window, never an empty day."""

    def setUp(self):
        self.saved = (dict(dp._FRESHNESS_HOLDS), dp._MHD_PORTAL_BLOCKED, dp._FETCH_DEADLINE)
        dp._FRESHNESS_HOLDS.clear()
        dp._MHD_PORTAL_BLOCKED = False
        dp._FETCH_DEADLINE = None

    def tearDown(self):
        holds, blocked, deadline = self.saved
        dp._FRESHNESS_HOLDS.clear()
        dp._FRESHNESS_HOLDS.update(holds)
        dp._MHD_PORTAL_BLOCKED = blocked
        dp._FETCH_DEADLINE = deadline

    @staticmethod
    def _session(body):
        session = mock.Mock()
        resp = mock.Mock(status_code=200)
        resp.json.return_value = body
        resp.raise_for_status.return_value = None
        session.post.return_value = resp
        return session

    def test_an_error_object_is_an_unread_page(self):
        with mock.patch.object(dp.time, 'sleep'):
            self.assertIsNone(dp._mhd_search_page(self._session({'err': True, 'msg': 'bad request'}),
                                                  'no-such-jurisdiction', '2026-10-21 to 2026-10-21', 0))
            self.assertIsNone(dp._mhd_search_page(self._session(None), 'fbceh', '2026-10-21 to 2026-10-21', 0))
        self.assertFalse(dp._MHD_PORTAL_BLOCKED, 'a rejected request is not a block')

    def test_an_empty_list_is_an_empty_day_and_a_list_is_the_page(self):
        rows = [_row('F1', city='Katy', state='TX', program='Food')]
        with mock.patch.object(dp.time, 'sleep'):
            self.assertEqual(dp._mhd_search_page(self._session([]), 'fbceh', '2026-10-25 to 2026-10-25', 0), [])
            self.assertEqual(dp._mhd_search_page(self._session(rows), 'fbceh', '2026-10-21 to 2026-10-21', 0), rows)

    def test_the_jurisdiction_fails_closed_on_an_error_object(self):
        cfg = dp.MHD_METRO_JURISDICTIONS['fbceh']
        session = self._session({'err': True, 'msg': 'bad request'})
        with mock.patch.object(dp.time, 'sleep'):
            with self.assertRaises(RuntimeError) as ctx:
                dp._fetch_mhd_jurisdiction_api(session, 'fbceh', cfg, since_date='2026-10-21',
                                               until_date='2026-10-21', fetch_violations=False)
        self.assertIn('2026-10-21', str(ctx.exception))
        self.assertEqual(list(dp._FRESHNESS_HOLDS), ['Fort Bend County Health Dept'])
        self.assertEqual(list(dp._FRESHNESS_HOLDS['Fort Bend County Health Dept'].values()), [(False, False)])


class DeadPestTitleTests(unittest.TestCase):
    """Fort Bend's observation lines are Food Code wording; its item-38 text
    ("Dead or trapped birds, insects, rodents, and other pests shall be
    removed ...") read to the regex as "dead ... rodents" and forced F's on
    county-scored 97s. A list that names every kind names none."""

    FB = ('38: 6-501.112 Dead or trapped birds, insects, rodents, and other pests shall be removed from '
          'control devices and the premises at a frequency that prevents their accumulation, decomposition, '
          'or the attraction of pests. Pg. 191')

    def test_fort_bend_item_38_keeps_the_official_grade(self):
        import jev_reader as jr
        for code in ('6-501.112', '6-501.111'):
            line = self.FB.replace('6-501.112', code)
            self.assertFalse(dp.has_active_pest_or_sewage(line), line)
            self.assertEqual(dp.calculate_vetted_grade(97, line), 'A')
            self.assertEqual(dp.calculate_vetted_grade(84, line), 'B')
            # the Jev path resolves the bare title deterministically: a pest
            # finding of unnamed kind, no F
            self.assertEqual(jr.cited_pest_item(line), 'pests_unspecified', line)
        # the same text under the outer-openings code runs on into that rule's
        # wording: not a whole-line title (Jev reads it), but no regex F either
        tail = self.FB.replace('6-501.112', '6-202.15(A)') + (' Outer openings, if kept open for ventilation '
                                                               'or other purposes, shall be protected against '
                                                               'the entry of insects and rodents')
        self.assertIsNone(jr.cited_pest_item(tail))
        self.assertFalse(dp.has_active_pest_or_sewage(tail))
        self.assertEqual(dp.calculate_vetted_grade(70, tail), 'C')

    def test_the_same_wording_elsewhere(self):
        for line in ('6-501.112 Removing Dead or Trapped Birds, Insects, Rodents and other Pest',   # Delaware
                     'Remove dead or trapped birds; insects; rodents; and other pests.',           # Fort Worth
                     '34: 3. Dead insects, rodents and other pests have not been removed from the facility. '
                     'OBSERVED DEAD CRICKET UNDER THREE COMPARTMENT SINK.',                          # Dallas
                     'Dead or trapped birds, insects, rodents, and other pests shall be removed from control '
                     'devices and the PREMISES at a frequency that prevents their accumulation, decomposition, '
                     'or the attraction of pests.'):                                                # Detroit
            self.assertFalse(dp.has_active_pest_or_sewage(line), line)

    def test_a_named_finding_still_forces_the_f(self):
        for line in ('34: 3. Dead insects, rodents and other pests have not been removed from the facility. '
                     'OBSERVED DEAD ROACHES UNDER THE SINK',
                     'Dead mice found in the dry storage area',
                     'Observed dead roaches, insects, rodents and other pests',
                     'INSECTS, RODENTS, & ANIMALS NOT PRESENT: Found live cockroaches in rear storage room',
                     'Evidence of rodents or insects observed',                     # Montgomery County
                     'Rodents and other pests observed in the kitchen. Fresh droppings found near the mice bait'):
            self.assertTrue(dp.has_active_pest_or_sewage(line), line)
        # dead pests cap the grade at C since 2026-11-27; live ones and droppings still force the F
        self.assertEqual(dp.calculate_vetted_grade(97, 'Dead mice found in the dry storage area'), 'C')
        self.assertEqual(dp.calculate_vetted_grade(97, 'Found live cockroaches in rear storage room'), 'F')
        self.assertEqual(dp.calculate_vetted_grade(97, 'Fresh droppings found near the mice bait'), 'F')

    def test_the_regex_is_in_the_grading_path(self):
        import inspect
        self.assertIn('DEAD_PEST_TITLE_RE', inspect.getsource(dp.has_active_pest_or_sewage))


class Nov22FilterTests(unittest.TestCase):
    """The row filters the 2026-11-22 entries added: inspection_types,
    purpose_allow, the purpose* fallback, city_map, observation_exclude and
    the 'tx-demerit' scale."""

    def test_row_purpose_falls_back_to_the_split_fields(self):
        self.assertEqual(dp._mhd_row_purpose({'purpose': ' Routine '}), 'Routine')
        self.assertEqual(dp._mhd_row_purpose({'purpose': '', 'purpose_retail_food': 'Follow-Up',
                                              'purpose_childcare': ''}), 'Follow-Up')
        self.assertEqual(dp._mhd_row_purpose({'purpose': '', 'purpose1': '', 'purpose2': 'Pre-Opening'}),
                         'Pre-Opening')
        self.assertEqual(dp._mhd_row_purpose({'purpose': None}), '')
        self.assertEqual(dp._mhd_row_purpose({}), '')
        # `purpose` wins over a split field, and other keys are not purposes
        self.assertEqual(dp._mhd_row_purpose({'purpose': 'Routine', 'purpose2': 'Complaint'}), 'Routine')
        self.assertEqual(dp._mhd_row_purpose({'InspectionType': 'Routine'}), '')

    def test_rejection_reasons_and_their_order(self):
        row = {'programName': 'Food Hygiene', 'inspectionType': 'VENDED WATER/ICE INSPECTION',
               'purpose': 'Other', 'city': 'Amarillo'}
        rej = dp._mhd_row_rejection
        self.assertEqual(rej(row), '')
        self.assertEqual(rej(row, programs={'pools'}), 'program')
        self.assertEqual(rej(row, programs={'food hygiene'},
                             inspection_types={'general food inspection'}), 'type')
        self.assertEqual(rej(row, inspection_types={'vended water/ice inspection'},
                             purpose_allow={'routine'}), 'purpose')
        self.assertEqual(rej(row, purpose_allow={'other'}, city_allow={'canyon'}), 'city')
        self.assertEqual(rej(row, purpose_allow={'other'}), '')
        # a row with no purpose at all is not on an allowlist
        self.assertEqual(rej({'programName': 'RETAIL FOOD'}, purpose_allow={'routine'}), 'purpose')

    def test_shared_exclude_patterns(self):
        import re
        mobile = re.compile(dp.MHD_MOBILE_PERMIT_RE)
        for kept in ('RETAIL FOOD SMALL 2 or less employees', 'Full Service', 'Automobile Dealer Cafe'):
            self.assertIsNone(mobile.search(kept), kept)
        for dropped in ('MOBILE FOOD LARGE', 'Mobile Unit (full service food)', 'Mobile Food Unit',
                        'Full Service Mobile - 6300', 'Mobile Unit - low priority'):
            self.assertIsNotNone(mobile.search(dropped), dropped)
        preop = re.compile(dp.MHD_PREOPENING_PURPOSE_RE)
        for dropped in ('Pre-opening', 'Pre-Opening', 'Pre-Operational', 'Pre-Op', 'Preopening',
                        'Opening', ' opening '):
            self.assertIsNotNone(preop.search(dropped), dropped)
        for kept in ('Routine', 'Follow-Up', 'Re-inspection', 'Re-Inspection', 'Complaint', 'Other',
                     'Reopening', ''):
            self.assertIsNone(preop.search(kept), kept)

    def test_tx_demerit_scale(self):
        row = _row('N1', score=22, state='TX')
        rec = dp._parse_mhd_record(row, 'net', 'Smith County TX', 'Tyler', 'TX', 'tx-demerit', '')
        self.assertEqual((rec['original_score'], rec['risk_score']), (22, 78))
        self.assertEqual(dp.calculate_vetted_grade(rec['risk_score']), 'C')
        clean = dp._parse_mhd_record(_row('N2', score=0, state='TX'), 'net', 'Smith County TX',
                                     'Tyler', 'TX', 'tx-demerit', '')
        self.assertEqual((clean['original_score'], clean['risk_score']), (0, 100))
        bad = dp._parse_mhd_record(_row('N3', score=140, state='TX'), 'net', 'Smith County TX',
                                   'Tyler', 'TX', 'tx-demerit', '')
        self.assertEqual(bad['risk_score'], 0)
        none = dp._parse_mhd_record(_row('N4', score=None, state='TX'), 'net', 'Smith County TX',
                                    'Tyler', 'TX', 'tx-demerit', '')
        self.assertEqual((none['original_score'], none['risk_score']), (None, 70))
        self.assertEqual(dp.MHD_TRUSTED_SCORE_SCALES, frozenset({'100', 'tx-demerit', 'points', 'neg-points'}))
        # the plain demerit mapping is untouched
        plain = dp._parse_mhd_record(_row('N5', score=22, state='TX'), 'frisco', 'Frisco', 'Frisco',
                                     'TX', 'demerit', 'DFW')
        self.assertEqual(plain['risk_score'], 100 - 2 * 22)

    def _detail_call(self, key, row):
        cfg = dp.MHD_METRO_JURISDICTIONS[key]
        day = dp._mhd_row_date(row)
        fake = FakeSearch({(f'{day} to {day}', '', ''): [row]})
        seen = {}

        def fake_bulk(path, records, trust_official_score=True, label=None, **kw):
            seen.update(path=path, trust=trust_official_score, label=label, kw=kw)
            return len(records), []
        with mock.patch.object(dp, '_mhd_fetch_details_bulk', side_effect=fake_bulk):
            _run(key, cfg, fake, fetch_violations=True, since_date=day, until_date=day)
        return seen

    def test_detail_phase_trusts_the_official_scales_only(self):
        net = self._detail_call('net', _fixture_rows('search_net.json')[0])
        self.assertEqual((net['path'], net['trust'], net['label'], net['kw']),
                         ('net', True, 'Smith County TX', {}))
        ama = self._detail_call('aaphd', _fixture_rows('search_aaphd.json')[0])
        self.assertEqual((ama['trust'], ama['kw']), (True, {}))
        with mock.patch.object(dp, '_mhd_prove_clean', side_effect=lambda p, recs, label: recs) as proof:
            mt = self._detail_call('montana', _fixture_rows('search_montana.json')[0])
        self.assertEqual((mt['trust'], mt['kw']),
                         (False, {'tier_of': dp._wv_form_tier, 'form_score_of': dp._wv_form_score}))
        self.assertEqual(proof.call_count, 1, 'Montana proves its zero-observation inspections')
        self.assertEqual(proof.call_args.args[0], 'montana')
        pueblo = self._detail_call('pueblo', _fixture_rows('search_pueblo.json')[0])
        self.assertEqual(pueblo['trust'], False, 'the Colorado risk index is recomputed')

    def test_only_montana_asks_for_the_clean_proof(self):
        with_proof = [k for k, c in dp.MHD_METRO_JURISDICTIONS.items() if c.get('clean_proof')]
        self.assertEqual(with_proof, ['montana'])
        self.assertEqual(dp.MHD_METRO_JURISDICTIONS['montana']['clean_proof'], 'printable-grid')
        with mock.patch.object(dp, '_mhd_prove_clean') as proof:
            self._detail_call('aaphd', _fixture_rows('search_aaphd.json')[0])
            self._detail_call('pueblo', _fixture_rows('search_pueblo.json')[0])
        self.assertEqual(proof.call_count, 0)

    def test_observation_exclude_reaches_the_detail_phase_only_where_set(self):
        seen = self._detail_call('cheyenne-laramie', _fixture_rows('search_cheyenne_laramie.json')[0])
        self.assertEqual(seen['trust'], False)
        self.assertEqual(sorted(seen['kw']), ['drop_lines', 'form_score_of', 'tier_of'])
        self.assertIs(seen['kw']['tier_of'], dp._fda13_item_tier)
        self.assertTrue(seen['kw']['drop_lines'].search('999: 999 Proper cold holding temperatures.'))
        self.assertIsNone(seen['kw']['drop_lines'].search('35: 4.1 Labels missing on items in freezer.'))
        with_filter = [k for k, c in dp.MHD_METRO_JURISDICTIONS.items() if c.get('observation_exclude')]
        # San Luis Obispo's cross-reference items 53 and 54 (tests/test_slo_form.py)
        self.assertEqual(with_filter, ['cheyenne-laramie', 'ca-san-luis-county'])

    def test_drop_lines_removes_the_comment_line_before_scoring(self):
        import re
        texts = dp._mhd_parse_detail_html(_fixture_html('detail_cheyenne_999.html'))
        self.assertEqual(len(texts), 3)
        self.assertTrue(texts[-1].startswith('999: 999 '))

        class Session:
            pass
        rec = {'source_id': 'X', 'original_score': None, 'risk_score': 70}
        with mock.patch.object(dp, '_mhd_fetch_inspection_detail', return_value=list(texts)), \
             mock.patch.object(dp, '_mhd_session', return_value=Session()), \
             mock.patch.object(dp.time, 'sleep'):
            fetched, failed = dp._mhd_fetch_details_bulk(
                'cheyenne-laramie', [rec], trust_official_score=False,
                drop_lines=re.compile(r'^999:'))
        self.assertEqual((fetched, failed), (1, []))
        self.assertEqual(rec['total_violations'], 2)
        self.assertFalse(any(v[2].startswith('999:') for v in rec['violations']))
        self.assertEqual(rec['risk_score'], dp.calc_risk_score(
            [dp.classify_violation(t) for t in texts[:2]])[0])
        # a page holding nothing but the comment line is a clean inspection, and it was read
        clean = {'source_id': 'Y', 'original_score': None, 'risk_score': 70}
        with mock.patch.object(dp, '_mhd_fetch_inspection_detail', return_value=[texts[-1]]), \
             mock.patch.object(dp, '_mhd_session', return_value=Session()), \
             mock.patch.object(dp.time, 'sleep'):
            fetched, failed = dp._mhd_fetch_details_bulk(
                'cheyenne-laramie', [clean], trust_official_score=False,
                drop_lines=re.compile(r'^999:'))
        self.assertEqual((fetched, failed, clean['total_violations'], clean['risk_score']),
                         (1, [], 0, 100))
        # without the filter the line counts (every other jurisdiction's behaviour)
        plain = {'source_id': 'Z', 'original_score': None, 'risk_score': 70}
        with mock.patch.object(dp, '_mhd_fetch_inspection_detail', return_value=list(texts)), \
             mock.patch.object(dp, '_mhd_session', return_value=Session()), \
             mock.patch.object(dp.time, 'sleep'):
            dp._mhd_fetch_details_bulk('x', [plain], trust_official_score=False)
        self.assertEqual(plain['total_violations'], 3)

    def test_result_from_score_display_only_for_verdict_words(self):
        base = _row('R1', state='CO')
        for display, want in (('Pass', 'Pass'), ('Closed', 'Closed'),
                              ('Re-Inspection Required', 'Re-Inspection Required'),
                              ('A', ''), ('B', ''), ('', ''), (None, '')):
            rec = dp._parse_mhd_record({**base, 'scoreDisplay': display}, 'colorado', 'Colorado CDPHE',
                                       'Glenwood Springs', 'CO', 'demerit', '')
            self.assertEqual(rec['results'], want, display)
        # the portal's own `result` field wins (Arapahoe)
        rec = dp._parse_mhd_record({**base, 'result': 'Closed', 'scoreDisplay': 'Pass'}, 'acph',
                                   'Arapahoe County', 'Aurora', 'CO', 'demerit', '')
        self.assertEqual(rec['results'], 'Closed')


class Nov22ConfigTests(unittest.TestCase):
    def test_every_entry_sets_the_defaults_explicitly(self):
        for key in NOV22_KEYS:
            cfg = dp.MHD_METRO_JURISDICTIONS[key]
            for field in ('display_name', 'default_city', 'state', 'score_scale', 'metro',
                          'programs', 'group'):
                self.assertIn(field, cfg, f'{key} lacks {field}')
            self.assertEqual(cfg['group'], 'MHD metros (midweek)', key)
            self.assertEqual(cfg['metro'], '', key)
            self.assertTrue(cfg['programs'], key)
            self.assertNotIn('path', cfg, key)
            self.assertNotIn('search_terms', cfg, key)
            self.assertNotIn('window_days', cfg, f'{key}: one-day windows')
            self.assertNotIn('sort', cfg, f'{key}: the default inspectionID sort')
            self.assertIn(cfg['score_scale'], ('100', 'tx-demerit', 'demerit', 'none'), key)
            for field, rx in (cfg.get('exclude') or {}).items():
                import re
                re.compile(rx)
                self.assertIn(field, ('purpose', 'permitType'), key)

    def test_scales(self):
        scale = {k: dp.MHD_METRO_JURISDICTIONS[k]['score_scale'] for k in NOV22_KEYS}
        self.assertEqual(scale, {
            'montana': 'none', 'aaphd': '100', 'net': 'tx-demerit', 'orangecotx': '100',
            'cheyenne-laramie': 'none', 'casper-natrona': 'none', 'tetonwy': 'none',
            'firstdistrict': '100', 'mo-stlouis': '100', 'mo-jackson': 'none',
            'colorado': 'demerit', 'pueblo': 'demerit', 'mesacountyco': 'demerit',
            'broomfield': 'demerit'})

    def test_states_and_labels(self):
        state = {k: dp.MHD_METRO_JURISDICTIONS[k]['state'] for k in NOV22_KEYS}
        self.assertEqual(state, {
            'montana': 'MT', 'aaphd': 'TX', 'net': 'TX', 'orangecotx': 'TX',
            'cheyenne-laramie': 'WY', 'casper-natrona': 'WY', 'tetonwy': 'WY',
            'firstdistrict': 'ND', 'mo-stlouis': 'MO', 'mo-jackson': 'MO', 'colorado': 'CO',
            'pueblo': 'CO', 'mesacountyco': 'CO', 'broomfield': 'CO'})
        names = {k: dp.MHD_METRO_JURISDICTIONS[k]['display_name'] for k in NOV22_KEYS}
        # Orange County is the California county's group; 'Colorado' alone
        # would read as the whole state; Teton and Jackson exist in other states
        self.assertEqual(names['orangecotx'], 'Orange County TX')
        self.assertEqual(names['colorado'], 'Colorado CDPHE')
        self.assertEqual(names['tetonwy'], 'Teton County WY')
        self.assertEqual(names['mo-jackson'], 'Jackson County MO')
        self.assertEqual(names['net'], 'Smith County TX')
        self.assertNotIn('Orange County', names.values())

    def test_montana_ships_inspection_reports_only(self):
        cfg = dp.MHD_METRO_JURISDICTIONS['montana']
        self.assertEqual(cfg['programs'], ['RETAIL FOOD'])
        self.assertEqual(cfg['purpose_allow'], ['Routine', 'Follow-up'])
        self.assertNotIn('Other', cfg['purpose_allow'], "'Other' rows are placeholders, never reports")
        self.assertEqual(cfg['score_scale'], 'none')

    def test_amarillo_and_minot_filter_on_the_inspection_type(self):
        self.assertEqual(dp.MHD_METRO_JURISDICTIONS['aaphd']['inspection_types'],
                         ['GENERAL FOOD INSPECTION'])
        self.assertEqual(dp.MHD_METRO_JURISDICTIONS['aaphd']['programs'], ['Food Hygiene'])
        fd = dp.MHD_METRO_JURISDICTIONS['firstdistrict']
        self.assertEqual(fd['inspection_types'], ['FOOD ESTABLISHMENT'])
        self.assertEqual(fd['programs'], ['FOOD ESTABLISHMENT', 'CHILDCARE / SCHOOL', 'LODGING'])

    def test_slug_groups(self):
        groups = dp.MHD_METRO_SLUG_GROUPS
        self.assertEqual(groups['amarillo'], ['aaphd'])
        self.assertEqual(groups['tyler'], ['net'])
        self.assertEqual(groups['orangecountytx'], ['orangecotx'])
        self.assertEqual(groups['wyoming'], ['cheyenne-laramie', 'casper-natrona', 'tetonwy'])
        self.assertEqual(groups['cheyenne'], ['cheyenne-laramie'])
        self.assertEqual(groups['casper'], ['casper-natrona'])
        self.assertEqual(groups['jacksonhole'], ['tetonwy'])
        self.assertEqual(groups['minot'], ['firstdistrict'])
        self.assertEqual(groups['stlouis'], ['mo-stlouis'])
        self.assertEqual(groups['jacksoncountymo'], ['mo-jackson'])
        self.assertEqual(groups['coloradostate'], ['colorado'])
        self.assertEqual(groups['grandjunction'], ['mesacountyco'])
        # table keys are CLI slugs too
        self.assertEqual(dp._mhd_metro_keys(['montana', 'pueblo', 'broomfield']),
                         ['montana', 'pueblo', 'broomfield'])
        self.assertNotEqual(groups['orangecountytx'], ['orange-county'])
        self.assertNotIn('orangecounty', groups, "'orangecounty' is the California poll's slug")
        cli = ['montana', 'amarillo', 'tyler', 'orangecountytx', 'wyoming', 'minot', 'stlouis',
               'jacksoncountymo', 'coloradostate', 'pueblo', 'grandjunction', 'broomfield']
        self.assertEqual(set(dp._mhd_metro_keys(cli)), set(NOV22_KEYS))
        self.assertEqual(list(dp._mhd_metro_groups(dp._mhd_metro_keys(cli))), ['MHD metros (midweek)'])
        for slug in cli:
            self.assertTrue(dp._wants_portal_sources([slug]), slug)

    def test_the_midweek_workflow_list_fetches_every_entry(self):
        import re
        path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                            '.github', 'workflows', 'refresh-data.yml')
        text = open(path).read()
        midweek = re.search(r'MIDWEEK="([^"]+)"', text).group(1).split()
        sunday = re.search(r'SUNDAY="([^"]+)"', text).group(1).split()
        self.assertEqual(set(NOV22_KEYS) - set(dp._mhd_metro_keys(midweek)), set())
        self.assertEqual(set(dp._mhd_metro_keys(sunday)) & set(NOV22_KEYS), set())
        mid_keys = dp._mhd_metro_keys(midweek)
        self.assertEqual({k for k, c in dp.MHD_METRO_JURISDICTIONS.items()
                          if c.get('group') in ('MHD metros (midweek)', 'MHD Oregon counties')},
                         set(mid_keys))


class Nov22ParseTests(unittest.TestCase):
    """Rows captured 2026-11-22 from the new jurisdictions (comments blanked)."""

    def _records(self, key, fixture):
        cfg = dp.MHD_METRO_JURISDICTIONS[key]
        rows = _fixture_rows(fixture)
        fake = FakeSearch({('2026-10-01 to 2026-11-20', '', ''): rows})
        return _run(key, {**cfg, 'window_days': 400}, fake,
                    since_date='2026-10-01', until_date='2026-11-20')

    def test_montana_keeps_routine_and_follow_up_only(self):
        rows = _fixture_rows('search_montana.json')
        self.assertEqual({(r['programName'], r['purpose']) for r in rows} >= {
            ('RETAIL FOOD', 'Routine'), ('RETAIL FOOD', 'Other'), ('RETAIL FOOD', 'Follow-up'),
            ('RETAIL FOOD', 'Pre-opening')}, True)
        records = self._records('montana', 'search_montana.json')
        self.assertEqual(sorted((r['name'], r['purpose']) for r in records),
                         [('Macs Market', 'Routine'), ('Mazevo Coffee', 'Follow-up')])
        rec = next(r for r in records if r['name'] == 'Macs Market')
        self.assertEqual((rec['city'], rec['state'], rec['metro'], rec['source']),
                         ('Libby', 'MT', '', 'Montana Health Dept'))
        self.assertEqual((rec['original_score'], rec['risk_score']), (None, 70),
                         'no score: neutral until the detail pass')
        self.assertTrue(rec['source_url'].startswith(
            'https://inspections.myhealthdepartment.com/montana/inspection/?inspectionID='))
        dropped = {r['establishmentName'] for r in rows} - {'MACS MARKET', 'MAZEVO COFFEE'}
        self.assertEqual(len(dropped), 5, 'the Other placeholder, the pre-opening visit, the mobile '
                                          'unit, the manufacturer and the hotel')

    def test_amarillo_drops_the_other_forms(self):
        rows = _fixture_rows('search_aaphd.json')
        self.assertEqual({r['inspectionType'] for r in rows} - {'GENERAL FOOD INSPECTION'},
                         {'VENDED WATER/ICE INSPECTION', 'GROUP CARE INSPECTION (INSTITUTIONAL)',
                          'RECREATIONAL WATER INSPECTION'})
        records = self._records('aaphd', 'search_aaphd.json')
        self.assertEqual([r['name'] for r in records], ['La Chiquita Bakery'])
        rec = records[0]
        self.assertEqual((rec['original_score'], rec['risk_score'], rec['city'], rec['state']),
                         (95, 95, 'Amarillo', 'TX'))
        self.assertEqual(rec['source'], 'Amarillo Health Dept')
        # the vended-water row scores 30 on another scale: shipped, it would be an F
        water = next(r for r in rows if r['inspectionType'] == 'VENDED WATER/ICE INSPECTION')
        self.assertEqual(water['programName'], 'Food Hygiene')
        self.assertEqual(dp.calculate_vetted_grade(int(water['score'])), 'F')

    def test_smith_county_demerits_and_purpose(self):
        records = self._records('net', 'search_net.json')
        by = {r['name']: r for r in records}
        self.assertEqual(set(by), {'Culture Etx', 'The Foundry Coffee House',
                                   'Lindale Early Childhood Center'}, 'child care dropped')
        self.assertEqual((by['Culture Etx']['original_score'], by['Culture Etx']['risk_score']), (22, 78))
        self.assertEqual(by['The Foundry Coffee House']['risk_score'], 97)
        self.assertEqual(by['Lindale Early Childhood Center']['risk_score'], 100)
        self.assertEqual(by['Culture Etx']['purpose'], 'Routine', 'read from purpose_retail_food')
        self.assertEqual(by['Culture Etx']['source'], 'Smith County TX Health Dept')

    def test_orange_county_texas_string_scores(self):
        records = self._records('orangecotx', 'search_orangecotx.json')
        by = {r['name']: r for r in records}
        self.assertEqual(by['Mongolian Grill And Sushi']['original_score'], 61)
        self.assertEqual(by['Mongolian Grill And Sushi']['risk_score'], 61)
        self.assertEqual(by['Precious Child Daycare']['risk_score'], 100)
        self.assertEqual({r['source'] for r in records}, {'Orange County TX Health Dept'})
        self.assertEqual({r['state'] for r in records}, {'TX'})

    def test_wyoming_rows(self):
        chey = self._records('cheyenne-laramie', 'search_cheyenne_laramie.json')
        self.assertEqual([r['name'] for r in chey], ['Dazbog Coffee #39'], 'school and pool dropped')
        self.assertEqual((chey[0]['original_score'], chey[0]['risk_score']), (None, 70))
        casper = self._records('casper-natrona', 'search_casper_natrona.json')
        self.assertEqual(len(casper), 1, 'hotel and mobile unit dropped')
        self.assertEqual(casper[0]['source'], 'Casper-Natrona County Health Dept')
        teton = self._records('tetonwy', 'search_tetonwy.json')
        self.assertEqual([r['name'] for r in teton], ['Jackson Hole Middle School'])
        self.assertEqual(teton[0]['state'], 'WY', "'Wyoming' spelled out falls back to the default")

    def test_minot_keeps_food_establishment_inspections_of_every_program(self):
        records = self._records('firstdistrict', 'search_firstdistrict.json')
        self.assertEqual(sorted(r['name'] for r in records),
                         ['Meg-A-Latte Llc', 'Tadpole Childcare Center'])
        by = {r['name']: r for r in records}
        self.assertEqual(by['Meg-A-Latte Llc']['risk_score'], 96)
        self.assertEqual(by['Tadpole Childcare Center']['risk_score'], 100)
        self.assertEqual({r['inspection_type'] for r in records}, {'FOOD ESTABLISHMENT'})

    def test_st_louis_is_one_city(self):
        rows = _fixture_rows('search_mo_stlouis.json')
        self.assertEqual({r['city'] for r in rows} >= {'SAINT LOUIS', 'St Louis', 'St. Louis'}, True)
        records = self._records('mo-stlouis', 'search_mo_stlouis.json')
        self.assertEqual(len(records), 3, 'the Opening visit and the truck dropped')
        self.assertEqual({r['city'] for r in records}, {'St. Louis'})
        rec = next(r for r in records if r['original_score'] == 83)
        self.assertEqual(rec['risk_score'], 83)
        self.assertEqual(rec['results'], '', "the city's letter is not a result")
        self.assertEqual(dp.calculate_vetted_grade(83), 'B')
        self.assertEqual(dp.make_restaurant_id(rec['name'], rec['address'], rec['city']),
                         dp.make_restaurant_id(rec['name'], rec['address'], 'St. Louis'))

    def test_jackson_county_city_spellings(self):
        records = self._records('mo-jackson', 'search_mo_jackson.json')
        self.assertEqual(len(records), 3, 'pre-opening, lodging and the mobile unit dropped')
        self.assertEqual(sorted({r['city'] for r in records} - {'Blue Springs', 'Raytown', 'Grandview',
                                                               'Grain Valley', 'Oak Grove'}),
                         ["Lee's Summit"])
        self.assertEqual({r['state'] for r in records}, {'MO'})
        cfg = dp.MHD_METRO_JURISDICTIONS['mo-jackson']
        cmap = {dp._mhd_norm_city(k): v for k, v in cfg['city_map'].items()}
        self.assertEqual(cmap[dp._mhd_norm_city("Lee'S Summit")], "Lee's Summit")
        self.assertEqual(cmap[dp._mhd_norm_city('LEES SUMMIT')], "Lee's Summit")
        self.assertEqual(cmap[dp._mhd_norm_city('Blue Spring')], 'Blue Springs')

    def test_colorado_state_rows(self):
        records = self._records('colorado', 'search_colorado.json')
        by = {r['name']: r for r in records}
        self.assertEqual(len(records), 3, 'pre-operational, opening and the mobile unit dropped')
        closed = by['Himalayan Cuisine']
        self.assertEqual((closed['original_score'], closed['results']), (117, 'Closed'))
        self.assertEqual(closed['risk_score'], 0, 'placeholder until the detail pass recomputes it')
        self.assertEqual(closed['source'], 'Colorado CDPHE Health Dept')
        self.assertIn('Cañon City', {r['city'] for r in records})
        passed = next(r for r in records if r['original_score'] == 20)
        self.assertEqual(passed['results'], 'Pass')

    def test_colorado_counties(self):
        pueblo = self._records('pueblo', 'search_pueblo.json')
        self.assertEqual([r['name'] for r in pueblo], ['Black Eyed Pea'])
        self.assertEqual((pueblo[0]['original_score'], pueblo[0]['results']),
                         (52, 'Re-Inspection Required'))
        mesa = self._records('mesacountyco', 'search_mesacountyco.json')
        self.assertEqual([r['name'] for r in mesa], ['Grand Vista Hotel'],
                         "the taco truck (address 'Mesa County') and the school-age child care dropped")
        self.assertEqual((mesa[0]['original_score'], mesa[0]['results'], mesa[0]['source']),
                         (74, 'Re-Inspection Required', 'Mesa County Health Dept'))
        broom = self._records('broomfield', 'search_broomfield.json')
        self.assertEqual([r['name'] for r in broom], ['The Wonder Grill'])

    def test_detail_pages_parse(self):
        counts = {'detail_montana.html': 3, 'detail_cheyenne_999.html': 3,
                  'detail_aaphd_score95.html': 4, 'detail_net_demerit3.html': 1,
                  'detail_mo_jackson.html': 1, 'detail_colorado_closed.html': 9,
                  'detail_mo_stlouis_score83.html': 7}
        for name, n in counts.items():
            html = _fixture_html(name)
            self.assertTrue(dp._mhd_is_inspection_page(html), name)
            obs = dp._mhd_parse_detail_html(html)
            self.assertEqual(len(obs), n, name)
            for text in obs:
                self.assertLessEqual(len(text), dp.LINE_TEXT_MAX)
                self.assertNotIn('\n', text)

    def test_montana_code_text_never_forces_an_f_on_its_own(self):
        obs = dp._mhd_parse_detail_html(_fixture_html('detail_montana.html'))
        pest = next(t for t in obs if t.startswith('38:'))
        self.assertIn('Mouse poop observed', pest)
        self.assertIn('Corrective Actions: 6-501.111', pest)
        # the Food Code section Montana prints after every pest observation
        rule = pest[pest.index('Corrective Actions:'):]
        self.assertFalse(dp.has_active_pest_or_sewage(rule),
                         'the rule text alone names every pest and none')
        self.assertFalse(dp.has_active_pest_or_sewage(
            '38: Back door propped open. ' + rule))
        self.assertTrue(dp.has_active_pest_or_sewage(
            '38: Rodent droppings on the floor of the dry storage room. ' + rule))


def _synthetic_pdf(texts):
    """A minimal one-page PDF whose content stream shows each text as its own
    run (BT .. Tm (text) Tj ET), the shape the stdlib reader reads."""
    ops = b''.join(b'BT /F1 9 Tf 1 0 0 1 %d %d Tm (%s) Tj ET\n'
                   % (40 + 60 * (i % 6), 700 - 14 * (i // 6), t.encode('latin-1'))
                   for i, t in enumerate(texts))
    objs = [b'<< /Type /Catalog /Pages 2 0 R >>',
            b'<< /Type /Pages /Kids [3 0 R] /Count 1 >>',
            b'<< /Type /Page /Parent 2 0 R /Resources << /Font << /F1 5 0 R >> >> /Contents 4 0 R >>',
            b'<< /Length %d >>\nstream\n' % len(ops) + ops + b'\nendstream',
            b'<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>']
    return b'%PDF-1.4\n' + b''.join(b'%d 0 obj\n%s\nendobj\n' % (i + 1, o)
                                     for i, o in enumerate(objs)) + b'%%EOF\n'


HEADER_RUNS = ['Facility Name', 'MACS MARKET', 'Loc Add', '710 MINERAL AVE', 'City', 'LIBBY',
               'County', 'Lincoln County', 'Lic Number', '12345']
GRID_RUNS = ['IN'] * 14 + ['N/A'] * 5 + ['N/O'] * 2


class CleanProofTests(unittest.TestCase):
    """Montana: a zero-observation inspection ships only when its printable
    report shows the compliance grid (_mhd_prove_clean)."""

    def setUp(self):
        dp._FRESHNESS_HOLDS.clear()
        dp._MHD_DETAIL_FAILED.clear()
        dp._MHD_DEADLINE_CUT.clear()
        self.addCleanup(dp._FRESHNESS_HOLDS.clear)
        self.addCleanup(dp._MHD_DETAIL_FAILED.clear)
        self.addCleanup(dp._MHD_DEADLINE_CUT.clear)

    def test_grid_marks_on_an_itemised_report(self):
        self.assertEqual(dp._mhd_printable_grid_marks(_synthetic_pdf(HEADER_RUNS + GRID_RUNS)), 21)

    def test_a_logged_paper_report_has_no_grid(self):
        self.assertEqual(dp._mhd_printable_grid_marks(_synthetic_pdf(HEADER_RUNS)), 0)
        # words that merely contain a mark are not marks
        self.assertEqual(dp._mhd_printable_grid_marks(
            _synthetic_pdf(HEADER_RUNS + ['INSPECTION', 'OUTSIDE', 'Time in', 'ROUTINE'])), 0)

    def test_unreadable_bodies_are_not_a_missing_grid(self):
        marks = dp._mhd_printable_grid_marks
        self.assertIsNone(marks(b''))
        self.assertIsNone(marks(b'error retrieving printable - error code g243qrfg34'))
        self.assertIsNone(marks(b'<html><body>My Health Department</body></html>'))
        self.assertIsNone(marks(_synthetic_pdf([])), 'a PDF with no text was not read')
        self.assertIsNone(marks(_synthetic_pdf(['Page', '1'])), 'too little text to be the form')

    def _rec(self, sid, date='2026-11-10', violations=()):
        return {'source_id': sid, 'inspection_date': date, 'source': 'Montana Health Dept',
                'violations': list(violations), 'name': sid}

    def _prove(self, records, pdfs):
        calls = []

        def fake_fetch(session, path, inspection_id, retry_count=0):
            calls.append((path, inspection_id))
            return pdfs.get(inspection_id)
        with mock.patch.object(dp, '_mhd_fetch_printable', side_effect=fake_fetch), \
             mock.patch.object(dp, '_mhd_session', return_value=object()), \
             mock.patch.object(dp.time, 'sleep'):
            kept = dp._mhd_prove_clean('montana', records, 'Montana')
        return kept, calls

    def test_only_zero_observation_records_are_checked(self):
        cited = self._rec('CITED', violations=[['pest_control', 'priority', '38: Mouse poop observed']])
        clean = self._rec('CLEAN')
        logged = self._rec('LOGGED')
        kept, calls = self._prove([cited, clean, logged], {
            'CLEAN': _synthetic_pdf(HEADER_RUNS + GRID_RUNS), 'LOGGED': _synthetic_pdf(HEADER_RUNS)})
        self.assertEqual([r['source_id'] for r in kept], ['CITED', 'CLEAN'])
        self.assertEqual(sorted(calls), [('montana', 'CLEAN'), ('montana', 'LOGGED')])
        self.assertEqual(dp._FRESHNESS_HOLDS, {}, 'a report without a grid is dropped for good, not held')
        self.assertEqual(dp._MHD_DETAIL_FAILED, {})

    def test_an_unread_printable_drops_and_holds(self):
        a, b = self._rec('A', '2026-11-10'), self._rec('B', '2026-11-12')
        kept, _ = self._prove([a, b], {'A': None, 'B': _synthetic_pdf(HEADER_RUNS + GRID_RUNS)})
        self.assertEqual([r['source_id'] for r in kept], ['B'])
        self.assertEqual(dp._FRESHNESS_HOLDS, {'Montana Health Dept': {'2026-11-10|A': (True, False)}})
        self.assertEqual(dp._MHD_DETAIL_FAILED, {}, 'one of two is not a mass failure')

    def test_the_portals_error_body_is_unread_not_gridless(self):
        a = self._rec('A')
        kept, _ = self._prove([a], {'A': b'error retrieving printable - error code g243qrfg34'})
        self.assertEqual(kept, [])
        self.assertIn('2026-11-10|A', dp._FRESHNESS_HOLDS['Montana Health Dept'])

    def test_mass_failure_reports_the_jurisdiction(self):
        records = [self._rec(f'R{i:02d}') for i in range(20)]
        kept, _ = self._prove(records, {})
        self.assertEqual(kept, [])
        self.assertEqual(dp._MHD_DETAIL_FAILED, {'Montana': (20, 20)})
        self.assertEqual(len(dp._FRESHNESS_HOLDS['Montana Health Dept']), 20)

    def test_the_deadline_holds_without_counting(self):
        a = self._rec('A')
        with mock.patch.object(dp, '_past_deadline', return_value=True):
            kept, calls = self._prove([a], {'A': _synthetic_pdf(HEADER_RUNS + GRID_RUNS)})
        self.assertEqual((kept, calls), ([], []))
        self.assertEqual(dp._FRESHNESS_HOLDS, {'Montana Health Dept': {'2026-11-10|A': (False, False)}})
        self.assertIn('Montana', dp._MHD_DEADLINE_CUT)
        self.assertEqual(dp._MHD_DETAIL_FAILED, {})

    def test_nothing_to_prove_makes_no_request(self):
        cited = self._rec('CITED', violations=[['x', 'core', '45: floor']])
        kept, calls = self._prove([cited], {})
        self.assertEqual((kept, calls), ([cited], []))

    def test_printable_request_shape(self):
        class Resp:
            status_code = 200
            content = b'%PDF-1.5 body'
            headers = {}

        class Session:
            def __init__(self):
                self.calls = []

            def get(self, url, params=None, timeout=None):
                self.calls.append((url, params))
                return Resp()
        s = Session()
        self.assertEqual(dp._mhd_fetch_printable(s, 'montana', 'ABC'), b'%PDF-1.5 body')
        self.assertEqual(s.calls, [('https://inspections.myhealthdepartment.com/montana/print/',
                                    {'task': 'getPrintable', 'path': 'montana', 'pKey': 'ABC,ABC'})])
        Resp.content = b'error retrieving printable - error code g243qrfg34'
        self.assertIsNone(dp._mhd_fetch_printable(s, 'montana', 'ABC'))
        Resp.status_code, Resp.content = 500, b'%PDF-1.5'
        self.assertIsNone(dp._mhd_fetch_printable(s, 'montana', 'ABC'))


class UnscoredZeroTests(unittest.TestCase):
    """A published score of 0 on a 0-100 scale is a visit the agency did not
    score: graded from its observations, left out when it cites nothing."""
    DAY = '2026-11-10 to 2026-11-10'

    def setUp(self):
        self.cfg = dp.MHD_METRO_JURISDICTIONS['orangecotx']
        self.assertEqual(self.cfg['score_scale'], '100')
        saved = dict(dp._FRESHNESS_HOLDS)
        dp._FRESHNESS_HOLDS.clear()
        self.addCleanup(lambda: (dp._FRESHNESS_HOLDS.clear(), dp._FRESHNESS_HOLDS.update(saved)))

    def _rows(self, *specs):
        return [_row(iid, name=f'Cafe {iid}', addr=f'{n} Main St', city='Orange', state='TX',
                     program='Food', purpose=purpose,
                     date='2026-11-10T00:00:00.000Z', score=score)
                for n, (iid, score, purpose) in enumerate(specs, 1)]

    def _fetch(self, rows, texts=None, cfg=None, key='orangecotx'):
        fake = FakeSearch({(self.DAY, '', ''): rows})

        def fake_bulk(path, records, trust_official_score=True, label=None, **kw):
            for rec in records:
                violations = [dp.classify_violation(t) for t in (texts or {}).get(rec['source_id'], [])]
                rec['violations'] = [list(v) for v in violations]
                if not trust_official_score or rec.get('original_score') is None:
                    rec['risk_score'] = dp.calc_risk_score(violations)[0]
            return len(records), []
        with mock.patch.object(dp, '_mhd_fetch_details_bulk', side_effect=fake_bulk):
            return _run(key, cfg or self.cfg, fake, fetch_violations=texts is not None,
                        since_date='2026-11-10', until_date='2026-11-10')

    def test_a_zero_with_nothing_cited_does_not_ship(self):
        rows = self._rows(('S97', '97', 'Routine'), ('V0', '0', 'Visit'), ('F0', 0, 'Follow-Up'))
        recs = self._fetch(rows, texts={})
        self.assertEqual([(r['source_id'], r['original_score'], r['risk_score']) for r in recs],
                         [('S97', 97, 97)])
        self.assertEqual(dict(dp._FRESHNESS_HOLDS), {}, 'an unscored visit is not an unread one')

    def test_a_zero_with_observations_is_graded_from_them(self):
        rows = self._rows(('S61', 61, 'Routine'), ('Z0', 0, 'Complaint'))
        texts = {'Z0': ['Raw chicken stored above ready-to-eat salad in the walk-in cooler',
                        'Floor under the fryer is dirty']}
        recs = {r['source_id']: r for r in self._fetch(rows, texts=texts)}
        self.assertEqual(recs['S61']['risk_score'], 61)
        z = recs['Z0']
        self.assertIsNone(z['original_score'])
        self.assertEqual(z['risk_score'], dp.calc_risk_score([dp.classify_violation(t) for t in texts['Z0']])[0])
        self.assertTrue(0 < z['risk_score'] < 100)
        self.assertEqual(len(z['violations']), 2)

    def test_search_only_runs_leave_zeros_out(self):
        recs = self._fetch(self._rows(('S90', 90, 'Routine'), ('V0', 0, 'Visit')))
        self.assertEqual([r['source_id'] for r in recs], ['S90'])

    def test_a_window_of_mostly_zeros_raises(self):
        n = dp.DFW_HOLE_UNSCORED_MIN
        rows = self._rows(*[(f'Z{i}', 0, 'Routine') for i in range(n)], ('S95', 95, 'Routine'))
        with self.assertRaisesRegex(RuntimeError, 'no score or a published 0'):
            self._fetch(rows, texts={})
        # a few zeros among scored rows are ordinary
        rows = self._rows(*[(f'Z{i}', 0, 'Visit') for i in range(3)],
                          *[(f'S{i}', 90, 'Routine') for i in range(n)])
        self.assertEqual(len(self._fetch(rows, texts={})), n)

    def test_other_scales_keep_their_zero(self):
        net = dp.MHD_METRO_JURISDICTIONS['net']                 # tx-demerit: 0 demerits is a perfect form
        rows = [_row('N0', name='Cafe N0', city='Tyler', state='TX', program='Food',
                     date='2026-11-10T00:00:00.000Z', score=0)]
        recs = self._fetch(rows, texts={}, cfg=net, key='net')
        self.assertEqual([(r['original_score'], r['risk_score']) for r in recs], [(0, 100)])
        demerit = dp.MHD_METRO_JURISDICTIONS['broomfield']       # demerit: recomputed from the page
        rows = [_row('B0', name='Cafe B0', city='Broomfield', state='CO', program=demerit['programs'][0],
                     date='2026-11-10T00:00:00.000Z', score=0)]
        recs = self._fetch(rows, texts={}, cfg=demerit, key='broomfield')
        self.assertEqual(len(recs), 1)
        self.assertEqual(recs[0]['risk_score'], 100)


class UnscoredNullTests(UnscoredZeroTests):
    """A row with NO score on a tenant that scores its visits is a visit the
    agency did not score, like the published 0 (2026-12-25): graded from its
    observations, left out when it cites nothing, never a placeholder C at 70
    (a search-only read) or a made-up 100 (a read page listing nothing)."""

    def test_a_null_with_nothing_cited_does_not_ship(self):
        rows = self._rows(('S97', '97', 'Routine'), ('N1', None, 'Complaint'), ('N2', '', 'Routine'))
        recs = self._fetch(rows, texts={})
        self.assertEqual([(r['source_id'], r['original_score'], r['risk_score']) for r in recs],
                         [('S97', 97, 97)])
        self.assertEqual(dict(dp._FRESHNESS_HOLDS), {}, 'an unscored visit is not an unread one')

    def test_search_only_runs_never_ship_the_placeholder(self):
        recs = self._fetch(self._rows(('S90', 90, 'Routine'), ('N1', None, 'Routine')))
        self.assertEqual([(r['source_id'], r['risk_score']) for r in recs], [('S90', 90)])
        self.assertNotIn(70, [r['risk_score'] for r in recs])

    def test_a_null_with_observations_is_graded_from_them(self):
        rows = self._rows(('S88', 88, 'Routine'), ('N1', None, 'Complaint'))
        texts = {'N1': ['Raw chicken stored above ready-to-eat salad in the walk-in cooler']}
        recs = {r['source_id']: r for r in self._fetch(rows, texts=texts)}
        n = recs['N1']
        self.assertIsNone(n['original_score'])
        self.assertEqual(n['risk_score'], dp.calc_risk_score([dp.classify_violation(t) for t in texts['N1']])[0])
        self.assertEqual(len(n['violations']), 1)

    def test_a_window_of_mostly_nulls_raises(self):
        n = dp.DFW_HOLE_UNSCORED_MIN
        rows = self._rows(*[(f'N{i}', None, 'Routine') for i in range(n)], ('S95', 95, 'Routine'))
        with self.assertRaisesRegex(RuntimeError, 'no score or a published 0'):
            self._fetch(rows, texts={})

    def test_every_scored_scale_treats_a_null_as_unscored(self):
        for key, city, state in (('net', 'Tyler', 'TX'),                 # tx-demerit
                                 ('bfhd', 'Kennewick', 'WA'),            # points
                                 ('ca-san-luis-county', 'Paso Robles', 'CA')):   # neg-points
            cfg = dp.MHD_METRO_JURISDICTIONS[key]
            self.assertIn(cfg['score_scale'], dp.MHD_TRUSTED_SCORE_SCALES)
            program = (cfg.get('programs') or ['Food'])[0]
            rows = [dict(_row('N1', name='Cafe N1', city=city, state=state, program=program,
                              date='2026-11-10T00:00:00.000Z', score=None),
                         **{'purpose': 'Routine', 'histPurpose': 'Routine Inspection'})]
            self.assertEqual(self._fetch(rows, texts={}, cfg=cfg, key=key), [], key)

    def test_a_tenant_that_never_scores_keeps_its_clean_visits(self):
        cfg = dp.MHD_METRO_JURISDICTIONS['ccbh']                 # 'none': the form publishes no score
        self.assertEqual(cfg['score_scale'], 'none')
        rows = [_row('C1', name='Cafe C1', city='Cleveland', state='OH', program=cfg['programs'][0],
                     purpose='Standard', date='2026-11-10T00:00:00.000Z', score=None)]
        rows[0]['permitType'] = 'Commercial Food Service'
        recs = self._fetch(rows, texts={}, cfg=cfg, key='ccbh')
        self.assertEqual([(r['source_id'], r['risk_score']) for r in recs], [('C1', 100)])


class FortWorthNonFoodTests(unittest.TestCase):
    """Fort Worth's child care sanitation and lodging forms are not food
    inspections (2026-12-25); its child care KITCHEN form is and ships."""

    def test_the_forms_are_left_out(self):
        cfg = dp.DFW_JURISDICTIONS['fort-worth-texas']
        for field, pattern in dp.DFW_EVENT_EXCLUDE.items():
            self.assertEqual(cfg['exclude'][field], pattern, 'the event-booth rule still holds')
        types = {'Child Care Facility': False, 'Childcare Tier 1 (licensed for 12-99 children)': False,
                 'Childcare Tier 3  (licensed for 175+ children)': False,
                 'Hotels/Motels (Limited Service)': False, 'Hotels/Motels (Full Service)': False,
                 'Child Care Kitchen': True, 'Restaurant': True, 'Snack Bar': True, 'Grocery Store': True}
        rows = []
        for n, t in enumerate(types, 1):
            r = _row(f'FW{n}', name=f'Place {n}', city='Fort Worth', state='TX', program='Food',
                     date='2026-11-10T00:00:00.000Z', score=4)
            r['inspectionType'] = t
            rows.append(r)
        fake = FakeSearch({('2026-11-10 to 2026-11-10', '', ''): rows})
        recs = _run('fort-worth-texas', cfg, fake, since_date='2026-11-10', until_date='2026-11-10')
        self.assertEqual(sorted(r['inspection_type'] for r in recs),
                         sorted(t for t, kept in types.items() if kept))


class ColoradoTierTests(unittest.TestCase):
    """Colorado lines are scored on the state's Priority / Priority
    Foundation / Core designation: printed on CDPHE's lines, carried by the
    cited library section on Pueblo's, Mesa County's and Broomfield's."""
    CDPHE = [
        '38: Insects, rodents and animals not present . This is a Core item 6-501.111(A-B), and (D) - '
        'Controlling Pests (C) Pests were present in the establishment. Observed fruit flies at the bar.',
        '10: Adequate handwashing sinks properly supplied and accessible . This is a Priority Foundation '
        'item 6-301.12 - Hand Drying Provision (Pf) (Corrected on Site) A handwashing sink within the '
        'facility lacks readily available paper towels.',
        '22: Proper cold holding temperatures . This is a Priority item 3-501.16 (A)(2) - TCS Food, Cold '
        'Holding (P) Food item(s) were cold-holding at internal temperatures greater than 41°F.',
        '37: Food properly labeled; original container . This is a Core item 3-602.12(C) - Major Food '
        'Allergens as an Ingredient in Unpackaged Food (C) (Repeat) Consumers were not notified.',
    ]

    def test_the_table(self):
        sizes = {t: len(s) for t, s in dp._CO_SECTIONS_BY_TIER.items()}
        self.assertEqual(sizes, {'priority': 52, 'priority_foundation': 61, 'core': 71})
        self.assertEqual(len(dp.CO_SECTION_TIERS), 184, 'no section sits under two tiers')
        self.assertEqual(set(dp.CO_SECTION_TIERS.values()), {'priority', 'priority_foundation', 'core'})
        for sec in dp.CO_SECTION_TIERS:
            self.assertEqual(sec, ' '.join(sec.split()), 'keys are matched against whitespace-collapsed lines')
        self.assertEqual(dp.MHD_TIER_READERS, {'colorado': dp._co_tier, 'tx-form': dp._tx_form_tier,
                                               'ohio-form': dp._oh_form_tier,
                                               'wv-form': dp._wv_form_tier,
                                               'wa-form': dp._wa_form_tier,
                                               'ca-form': dp._ca_form_tier,
                                               'il-form': dp._il_form_tier,
                                               'mo13-form': dp._mo13_form_tier,
                                               'fda13-items': dp._fda13_item_tier,
                                               'ca-form-items': dp._ca_form_tier,
                                               'nc-form': dp._ncm_form_tier,
                                               'aph-form': dp._aph_form_tier,
                                               'jhd-form': dp._jhd_form_tier,
                                               # held, used by no config yet (SACP_CONFIG)
                                               'sac-form': dp._sacp_form_tier})

    def test_cdphe_states_the_tier(self):
        self.assertEqual([dp._co_line_tier(t) for t in self.CDPHE],
                         ['core', 'priority_foundation', 'priority', 'core'])
        # the keyword reading is harsher on three of the four: that was the bug
        keyword = [dp.classify_violation(t)[1] for t in self.CDPHE]
        self.assertEqual(keyword.count('priority'), 3)
        self.assertNotEqual(keyword, [dp._co_line_tier(t) for t in self.CDPHE])

    def test_a_closure_line_states_no_tier(self):
        line = ('57: Imminent Health Hazard Closure . This is a item - Imminent Health Hazard Closure '
                'Water line break. No running water.')
        self.assertIsNone(dp._co_line_tier(line))

    def test_the_phrase_is_read_from_the_heading_only(self):
        late = '55: ' + 'x' * 300 + ' This is a Priority item'
        self.assertIsNone(dp._co_line_tier(late))

    def test_county_lines_take_the_tier_of_the_cited_section(self):
        cases = {
            '22: 3-501.16 (A)(2) Food item(s) that require temperature control for safety were cold '
            'holding at internal temperatures greater than 41°F.': 'priority',
            '38: 6-202.13 Observed fly strips placed above countertops in the kitchen.': 'core',
            '10: 6-301.11 1. Hand washing sinks were observed being used for activities that were not '
            'hand washing.': 'priority_foundation',
            '48: 4-302.14 A test kit or other device that accurately measures the concentration of '
            'sanitizing solution was not available at time of inspection.': 'priority_foundation',
            '38: 6-501.111(A-B), and (D) Pests were present in the establishment.': 'core',
            '38: 6-501.111(C) Pest control records were not kept.': 'priority_foundation',
            '23: 3-501.18 The kitchen walk-in cooler contained multiple preassembled pizzas with an '
            'expiration date of September 22, 2026.': 'priority',
            '6-501.112': 'core',
        }
        for line, tier in cases.items():
            self.assertEqual(dp._co_line_tier(line), tier, line)

    def test_an_unknown_citation_keeps_the_keyword_tier(self):
        for line in (
                # sections the state's lines never cited in the window the table was read from
                '53: 6-501.19 A toilet room located on the premises was not completely enclosed.',
                '18: 3-401.12(A),(B), and (D) Raw liquid eggs were not allowed to stand covered.',
                # another paragraph of a section the table holds only in part
                '16: 4-602.11(B) Surfaces of utensils were not cleaned between uses.',
                '1: 2-101.11(X) No person in charge.',
                '22: 3-501.16 (C) Eggs were received warm.',
                # Broomfield: the item number and the observation, no section
                '37: No method of notification of major food allergens is provided to consumers.',
                '', None):
            self.assertIsNone(dp._co_line_tier(line), line)
        # Broomfield writes a colon after the section it does cite
        self.assertEqual(dp._co_line_tier('13: 2-301.14: An employee did not wash hands.'), 'priority')

    def _bulk(self, texts, **kw):
        class Session:
            pass
        rec = {'source_id': 'X', 'original_score': 46, 'risk_score': 8}
        with mock.patch.object(dp, '_mhd_fetch_inspection_detail', return_value=list(texts)), \
             mock.patch.object(dp, '_mhd_session', return_value=Session()), \
             mock.patch.object(dp.time, 'sleep'):
            self.assertEqual(dp._mhd_fetch_details_bulk('colorado', [rec], trust_official_score=False, **kw),
                             (1, []))
        return rec

    def test_the_detail_phase_scores_on_the_stated_tier(self):
        rec = self._bulk(self.CDPHE, tier_of=dp._co_tier)
        self.assertEqual([v[1] for v in rec['violations']],
                         ['core', 'priority_foundation', 'priority', 'core'])
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'],
                          rec['core_violations']), (1, 1, 2))
        self.assertEqual(rec['risk_score'], 100 - 5 - 2 - 2)
        # the category is still the keyword's (chips), and the text is untouched
        self.assertEqual([v[0] for v in rec['violations']],
                         [dp.classify_violation(t)[0] for t in self.CDPHE])
        self.assertEqual([v[2] for v in rec['violations']], self.CDPHE)
        # without the reader the same page is keyword-scored, as on every other portal
        plain = self._bulk(self.CDPHE)
        self.assertEqual(plain['risk_score'],
                         dp.calc_risk_score([dp.classify_violation(t) for t in self.CDPHE])[0])
        self.assertLess(plain['risk_score'], rec['risk_score'])

    def test_a_line_that_states_nothing_takes_its_form_items_usual_tier(self):
        texts = ['37: No method of notification of major food allergens is provided to consumers.',
                 '38: 6-501.111(A-B), and (D) Pests were present in the establishment.',
                 '22: Sliced tomatoes (43-47F) were stored above 41F in the cold top refrigerator.',
                 '2: A certified food protection manager was not on staff.',
                 '29: The HACCP plan for the sushi rice was not on file.',
                 'The floor under the fryer was soiled.']
        rec = self._bulk(texts, tier_of=dp._co_tier)
        tiers = [v[1] for v in rec['violations']]
        self.assertEqual(tiers[:4], ['core', 'core', 'priority', 'core'])
        # item 29 has no majority tier and a line with no item number has no item: keywords
        self.assertEqual(tiers[4:], [dp.classify_violation(t)[1] for t in texts[4:]])
        self.assertEqual(rec['risk_score'], dp.calc_risk_score([(None, t, None) for t in tiers])[0])
        # the keyword reading of the same four lines is harsher: that is what this replaces
        keyword = [dp.classify_violation(t)[1] for t in texts[:4]]
        self.assertGreater(sum(k == 'priority' for k in keyword), 1)

    def test_the_item_table(self):
        sizes = {t: len(i) for t, i in dp._CO_ITEMS_BY_TIER.items()}
        self.assertEqual(sum(sizes.values()), len(dp.CO_ITEM_TIERS), 'no item sits under two tiers')
        self.assertEqual(len(dp.CO_ITEM_TIERS), 49)
        self.assertEqual(set(dp.CO_ITEM_TIERS.values()), {'priority', 'priority_foundation', 'core'})
        self.assertTrue(all(1 <= i <= 56 for i in dp.CO_ITEM_TIERS))
        for item in (7, 26, 29, 34, 57, 999):
            self.assertNotIn(item, dp.CO_ITEM_TIERS, 'seen once, no majority tier, or not a form item')
        self.assertEqual((dp.CO_ITEM_TIERS[22], dp.CO_ITEM_TIERS[2], dp.CO_ITEM_TIERS[10]),
                         ('priority', 'core', 'priority_foundation'))

    def test_co_tier_says_where_the_tier_came_from(self):
        self.assertEqual(dp._co_tier(self.CDPHE[0]), ('core', 'stated'))
        self.assertEqual(dp._co_tier('22: 3-501.16 (A)(2) Tomatoes were held at 47F.'), ('priority', 'stated'))
        self.assertEqual(dp._co_tier('13: Three dented cans of oyster sauce were on the shelf.'),
                         ('priority_foundation', 'item'))
        # a stated tier wins over the item's usual one (item 10 is usually Priority Foundation)
        self.assertEqual(dp._co_tier('10: 6-301.14 The hand sink at the bar lacked signage.'), ('core', 'stated'))
        self.assertEqual(dp._co_item_tier('10: 6-301.14 The hand sink at the bar lacked signage.'),
                         'priority_foundation')
        for line in ('29: The HACCP plan was not on file.', '57: Imminent Health Hazard Closure . This is a item - x',
                     '999: 999 General comments.', '4.7: 4.7.4 Combined chlorine was above 1.0 ppm.',
                     'No number at all.', '', None):
            self.assertEqual(dp._co_tier(line), (None, None), line)

    def test_the_fixture_page(self):
        obs = dp._mhd_parse_detail_html(_fixture_html('detail_colorado_closed.html'))
        tiers = [dp._co_line_tier(t) for t in obs]
        self.assertEqual(len(tiers), 9)
        for text, tier in zip(obs, tiers):
            m = dp.CO_STATED_TIER_RE.search(text)
            self.assertEqual(tier, dp.CO_TIER_NAMES[m.group(1).lower()] if m else None, text[:80])
        self.assertGreaterEqual(sum(1 for t in tiers if t), 8)

    def test_the_ten_colorado_portals_ask_for_it(self):
        with_tiers = sorted(k for k, c in dp.MHD_METRO_JURISDICTIONS.items()
                            if c.get('tiers') == 'colorado')
        # the only other tier reader on this table is Ohio's form (tests/test_ohio_form.py)
        self.assertEqual({c['tiers'] for c in dp.MHD_METRO_JURISDICTIONS.values() if c.get('tiers')},
                         {'colorado', 'ohio-form', 'wv-form', 'wa-form', 'ca-form', 'il-form', 'mo13-form',
                          'ca-form-items', 'fda13-items', 'tx-form', 'nc-form', 'aph-form',
                          'jhd-form', 'sac-form'})
        self.assertEqual(with_tiers, sorted(['broomfield', 'colorado', 'mesacountyco', 'pueblo', 'acph', 'dchd',
                                             'epcph', 'larimer-county-health', 'weldcounty', 'adcogoveh']))
        self.assertEqual(sorted(k for k, c in dp.DFW_JURISDICTIONS.items() if c.get('tiers')),
                         ['fort-worth-texas', 'frisco'])       # the Texas form's item tiers, not Colorado's
        for key in with_tiers:
            cfg = dp.MHD_METRO_JURISDICTIONS[key]
            self.assertEqual((cfg['tiers'], cfg['state'], cfg['score_scale']), ('colorado', 'CO', 'demerit'), key)

    def test_front_range_portals_ship_retail_food_only(self):
        # the same slugs carry child care, body art, waste tyres and pools (probed 2026-11-25)
        for key in ('acph', 'dchd', 'epcph', 'larimer-county-health', 'weldcounty', 'adcogoveh'):
            self.assertEqual(dp.MHD_METRO_JURISDICTIONS[key]['programs'], ['Retail Food'], key)
        cfg = dp.MHD_METRO_JURISDICTIONS['epcph']
        rows = []
        for n, (program, itype) in enumerate([('Retail Food', 'Retail Food'), ('Waste Tire', 'Waste Tire Generator'),
                                              ('Child Care', 'Child Care - Routine'), ('Body Art', 'Body Art')]):
            row = _row(f'E{n}', name=f'Place {n}', addr=f'{n + 1} Main St', city='Colorado Springs', state='CO',
                       program=program, date='2026-11-10T00:00:00.000Z', score=10)
            row['inspectionType'] = itype
            rows.append(row)
        fake = FakeSearch({('2026-11-10 to 2026-11-10', '', ''): rows})
        recs = _run('epcph', cfg, fake, since_date='2026-11-10', until_date='2026-11-10')
        self.assertEqual([r['source_id'] for r in recs], ['E0'])

    def test_el_paso_county_prints_the_designation_after_the_title(self):
        cases = {
            '15: 3-304.15(A) 3-304.15(A) Gloves, Use Limitation (P). If used, single-use gloves shall be '
            'used for only one task.': 'priority',
            '21: 3-501.16 (A)(1) 3-501.16(A)(1) TCS Food, Hot Holding (P). Time/Temperature Control for '
            'Safety Food shall be maintained at 135°F or above.': 'priority',
            '36: 4-204.112(A),(B), and (D) 4-204.112(A), (B), and (D) Temperature Measuring Devices-Design '
            '& Placement (C).Cold or hot holding equipment shall be designed to include a thermometer.': 'core',
            # the bracket belongs to the provision the line quotes, not the section it is filed under
            '23: 3-501.18 3-501.17 Ready-To-Eat Time/Temperature Control for Safety Food, Date Marking (Pf). '
            'Refrigerated, Ready-To-Eat food held for more than 24 hours shall be marked.': 'priority_foundation',
            '16: 4-602.11(C) 4-601.11(A) Equipment, Food-Contact Surfaces, Nonfood-Contact Surfaces, and '
            'Utensils (Pf). Equipment food-contact surfaces and utensils shall be clean.': 'priority_foundation',
            # a section the table does not hold, read from the bracket alone
            '51: 5-203.14 5-203.14 Backflow Prevention Device, When Required (P). A plumbing system shall '
            'be installed to preclude backflow.': 'priority',
        }
        for line, tier in cases.items():
            self.assertEqual(dp._co_line_tier(line), tier, line[:70])
        self.assertEqual(dp.CO_SECTION_TIERS['3-501.18'], 'priority')
        self.assertNotIn('5-203.14', dp.CO_SECTION_TIERS)
        # no bracket: the section it opens with (the table), as on Pueblo's lines
        self.assertEqual(dp._co_line_tier('52: 5-402.11 5-402.11 Backflow Preven'), 'priority')

    def test_a_paragraph_letter_is_not_a_designation(self):
        for line in ('37: Allergen notice missing, see 3-602.12(C). Discussed with the manager.',
                     '24: Time control, see 3-501.19(A)(C). Logs were not kept.',
                     '10: The sink (P). was blocked by boxes.',
                     '7.9.1(A)(1) Observed jackets on the floor (C). Education provided.'):
            self.assertIsNone(dp._co_line_tier(line), line)

    def test_the_reader_reaches_the_detail_phase(self):
        seen = {}

        def fake_bulk(path, records, trust_official_score=True, label=None, **kw):
            seen[path] = kw
            return len(records), []
        for key, fixture in (('colorado', 'search_colorado.json'), ('pueblo', 'search_pueblo.json'),
                             ('aaphd', 'search_aaphd.json')):
            cfg = dp.MHD_METRO_JURISDICTIONS[key]
            row = _fixture_rows(fixture)[0]
            day = dp._mhd_row_date(row)
            fake = FakeSearch({(f'{day} to {day}', '', ''): [row]})
            with mock.patch.object(dp, '_mhd_fetch_details_bulk', side_effect=fake_bulk):
                _run(key, cfg, fake, fetch_violations=True, since_date=day, until_date=day)
        self.assertIs(seen['colorado']['tier_of'], dp._co_tier)
        self.assertIs(seen['pueblo']['tier_of'], dp._co_tier)
        self.assertNotIn('tier_of', seen['aaphd'])

    def test_an_unknown_reader_name_raises(self):
        cfg = dict(dp.MHD_METRO_JURISDICTIONS['pueblo'], tiers='no-such-reader')
        row = _fixture_rows('search_pueblo.json')[0]
        day = dp._mhd_row_date(row)
        fake = FakeSearch({(f'{day} to {day}', '', ''): [row]})
        with mock.patch.object(dp, '_mhd_fetch_details_bulk', return_value=(1, [])):
            with self.assertRaises(KeyError):
                _run('pueblo', cfg, fake, fetch_violations=True, since_date=day, until_date=day)

    def test_jev_never_moves_a_colorado_tier(self):
        import jev_reader as jr
        labels = sorted(c['display_name'] + jr.MHD_SOURCE_SUFFIX for c in dp.MHD_METRO_JURISDICTIONS.values()
                        if c.get('tiers') == 'colorado')
        self.assertEqual(len(labels), 10)
        for source in labels:
            self.assertEqual(jr.tier_policy(source), 'fixed', source)
            self.assertEqual(jr.score_policy(source, 46), 'source_tiers', source)
        # a keyword-scored portal elsewhere is untouched by this
        self.assertEqual(jr.tier_policy('Yolo County Health Dept'), 'free')
        self.assertEqual(jr.score_policy('Yolo County Health Dept', None), 'computed')
        # Omaha's label is NOT Douglas County CO's
        self.assertIn('Douglas County Health Dept', jr.SOURCE_TIER_SOURCES)
        self.assertIn('Douglas County CO Health Dept', jr.SOURCE_TIER_SOURCES)


class ColoradoClosedTests(unittest.TestCase):
    """Owner decision 2026-11-25: a Colorado inspection with the verdict
    Closed is an F, whatever its lines add up to."""
    DAY = '2026-11-10 to 2026-11-10'

    def _fetch(self, key, rows, texts, cfg=None):
        cfg = cfg or dp.MHD_METRO_JURISDICTIONS[key]
        fake = FakeSearch({(self.DAY, '', ''): rows})

        def fake_bulk(path, records, trust_official_score=True, label=None, **kw):
            for rec in records:
                violations = [dp.classify_violation(t) for t in texts.get(rec['source_id'], [])]
                rec['violations'] = [list(v) for v in violations]
                if not trust_official_score or rec.get('original_score') is None:
                    rec['risk_score'] = dp.calc_risk_score(violations)[0]
            return len(records), []
        with mock.patch.object(dp, '_mhd_fetch_details_bulk', side_effect=fake_bulk):
            return {r['source_id']: r for r in _run(key, cfg, fake, fetch_violations=True,
                                                    since_date='2026-11-10', until_date='2026-11-10')}

    def _rows(self, cfg, *specs):
        rows = []
        for n, (iid, score, display, result) in enumerate(specs, 1):
            row = _row(iid, name=f'Cafe {iid}', addr=f'{n} Main St', city=cfg['default_city'],
                       state=cfg['state'], program=cfg['programs'][0] if cfg.get('programs') else 'Retail Food',
                       date='2026-11-10T00:00:00.000Z', score=score)
            row['scoreDisplay'] = display
            if result is not None:
                row['result'] = result
            rows.append(row)
        return rows

    def test_the_ten_colorado_portals_and_nobody_else(self):
        on = sorted(k for k, c in dp.MHD_METRO_JURISDICTIONS.items() if c.get('closed_is_f'))
        self.assertEqual(on, sorted(['acph', 'adcogoveh', 'broomfield', 'colorado', 'dchd', 'epcph',
                                     'larimer-county-health', 'mesacountyco', 'pueblo', 'weldcounty']))
        for key in on:
            self.assertEqual(dp.MHD_METRO_JURISDICTIONS[key]['state'], 'CO', key)
        self.assertFalse(any(c.get('closed_is_f') for c in dp.DFW_JURISDICTIONS.values()))
        self.assertEqual(dp.MHD_CLOSED_RISK_CAP, 65)
        self.assertLess(dp.MHD_CLOSED_RISK_CAP, 70, 'the cap must sit under the F cutoff')

    def test_a_closed_inspection_is_an_f_whatever_its_lines_say(self):
        cfg = dp.MHD_METRO_JURISDICTIONS['colorado']
        rows = self._rows(cfg, ('WATER', 110, 'Closed', None), ('PASS', 5, 'Pass', None),
                          ('REINSP', 60, 'Re-Inspection Required', None))
        one_line = ['57: Imminent Health Hazard Closure . This is a item - Imminent Health Hazard '
                    'Closure Water line break. No running water.']
        recs = self._fetch('colorado', rows, {'WATER': one_line, 'PASS': one_line, 'REINSP': one_line})
        self.assertEqual(recs['WATER']['results'], 'Closed')
        self.assertEqual(recs['WATER']['risk_score'], 65)
        self.assertEqual(recs['WATER']['original_score'], 110, 'the demerit total is kept')
        self.assertEqual(len(recs['WATER']['violations']), 1, 'the lines are kept')
        # the same page under another verdict is scored on its lines
        uncapped = dp.calc_risk_score([dp.classify_violation(one_line[0])])[0]
        self.assertGreater(uncapped, 65)
        self.assertEqual(recs['PASS']['risk_score'], uncapped)
        self.assertEqual(recs['REINSP']['risk_score'], uncapped, 'a re-inspection caps nothing')

    def test_the_cap_only_lowers(self):
        cfg = dp.MHD_METRO_JURISDICTIONS['colorado']
        rows = self._rows(cfg, ('BAD', 117, 'Closed', None))
        lines = [f'{n}: Proper cold holding temperatures . This is a Priority item 3-501.16 (A)(2) - TCS '
                 f'Food, Cold Holding (P) Item {n} was held at 50°F.' for n in range(1, 11)]
        recs = self._fetch('colorado', rows, {'BAD': lines})
        expected = dp.calc_risk_score([dp.classify_violation(t) for t in lines])[0]
        self.assertLess(expected, 65)
        self.assertEqual(recs['BAD']['risk_score'], expected)

    def test_the_result_field_counts_like_the_score_display(self):
        cfg = dp.MHD_METRO_JURISDICTIONS['acph']          # Arapahoe sends `result`, scoreDisplay ''
        rows = self._rows(cfg, ('A1', 112, '', 'Closed'), ('A2', 112, '', 'closed '), ('A3', 20, '', 'Pass'))
        recs = self._fetch('acph', rows, {})
        self.assertEqual((recs['A1']['risk_score'], recs['A2']['risk_score'], recs['A3']['risk_score']),
                         (65, 65, 100))

    def test_other_states_are_not_capped(self):
        cfg = dp.MHD_METRO_JURISDICTIONS['mo-jackson']
        rows = self._rows(cfg, ('J1', 0, '', 'Closed'))
        recs = self._fetch('mo-jackson', rows, {})
        self.assertEqual(recs['J1']['risk_score'], 100)
        without = dict(dp.MHD_METRO_JURISDICTIONS['colorado'])
        without.pop('closed_is_f')
        rows = self._rows(without, ('C1', 110, 'Closed', None))
        recs = self._fetch('colorado', rows, {}, cfg=without)
        self.assertEqual(recs['C1']['risk_score'], 100)

    def test_a_search_only_run_is_capped_too(self):
        cfg = dp.MHD_METRO_JURISDICTIONS['pueblo']
        rows = self._rows(cfg, ('P1', 10, 'Closed', None))     # interim mapping 100 - 2 x 10 = 80
        fake = FakeSearch({(self.DAY, '', ''): rows})
        recs = _run('pueblo', cfg, fake, fetch_violations=False, since_date='2026-11-10',
                    until_date='2026-11-10')
        self.assertEqual([r['risk_score'] for r in recs], [65])


class GeocoderIdentityTests(unittest.TestCase):
    def test_the_source_carries_no_contact_address(self):
        with open(dp.__file__, encoding='utf-8') as f:
            src = f.read()
        self.assertNotRegex(src, r"User-Agent'\s*:\s*'[^']*@[^']*'")
        self.assertIn("headers = {'User-Agent': NOMINATIM_USER_AGENT}", src)

    def test_the_default_names_the_site(self):
        if not os.environ.get('NOMINATIM_USER_AGENT'):
            self.assertEqual(dp.NOMINATIM_USER_AGENT, 'DineScores/1.0 (+https://dinescores.com)')


class TennesseeRestTests(unittest.TestCase):
    """The rest of Tennessee: ZIP-prefix buckets, metro cities left out."""

    def test_config(self):
        cfg = dp.MHD_METRO_JURISDICTIONS['tennessee:rest']
        self.assertEqual(dp.MHD_METRO_SLUG_GROUPS['tennesseerest'], ['tennessee:rest'])
        self.assertEqual(cfg['path'], 'tennessee')
        self.assertEqual(cfg['search_terms'], dp.TN_ZIP_PREFIXES)
        self.assertEqual(cfg['city_allow'], [])
        self.assertEqual(cfg['group'], dp.MHD_THURSDAY_GROUP)
        self.assertEqual(cfg['metro'], '')
        for metro, cities in dp.TN_METRO_CITIES.items():
            self.assertEqual(dp.MHD_METRO_JURISDICTIONS[f'tennessee:{metro.lower()}']['city_allow'], cities)
            for city in cities:
                self.assertIn(city, cfg['city_deny'])

    def test_city_deny(self):
        deny = {dp._mhd_norm_city(c) for c in dp.MHD_METRO_JURISDICTIONS['tennessee:rest']['city_deny']}
        self.assertEqual(dp._mhd_row_rejection({'city': 'Mt Juliet'}, city_deny=deny), 'city')
        self.assertEqual(dp._mhd_row_rejection({'city': 'MEMPHIS '}, city_deny=deny), 'city')
        self.assertEqual(dp._mhd_row_rejection({'city': 'Clarksville'}, city_deny=deny), '')
        exclude = dp._mhd_exclude_patterns(dp.MHD_METRO_JURISDICTIONS['tennessee:rest'])
        self.assertEqual(dp._mhd_row_rejection({'city': ' '}, exclude=exclude), 'excluded')
