"""Monroe County IN (the Health Department's food inspection dashboard layer):
the visit filters, the same-day rule, the scoring on the county's counts,
the towns, the names and the fetch.

No network: the layer is a list of features built here. Every place,
address and facility number below is made up.
"""
import os
import sys
import unittest
from datetime import datetime, timezone
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402

BLOOMINGTON = {'x': -86.5300, 'y': 39.1650}
ELLETTSVILLE = {'x': -86.6240, 'y': 39.2345}
OUTSIDE = {'x': -87.2000, 'y': 39.1650}


def _ms(day, hour=17):
    """A visit's timestamp as the layer gives it (UTC milliseconds)."""
    y, m, d = (int(x) for x in day.split('-'))
    return int(datetime(y, m, d, hour, 0, tzinfo=timezone.utc).timestamp() * 1000)


def _row(fid, name, day, counts=(0, 0, 0), ptype='REST', purpose='Routine',
         address='100 N Walnut St', geometry=BLOOMINGTON, oid=None):
    p, pf, c = counts
    return {'attributes': {
        'OBJECTID': oid if oid is not None else fid * 100 + int(day[-2:]) if day else fid,
        'facilityID': fid, 'Facility__Name': name, 'TYPE': ptype, 'Facility_Address': address,
        'inspectionpurpose': purpose, 'inspectiondate': _ms(day) if day else None,
        'pri': p, 'prif': pf, 'corei': c},
        'geometry': geometry}


def _layer():
    return [
        _row(1, 'Alder Street Diner', '2026-11-10', (1, 2, 3)),
        _row(1, 'Alder Street Diner', '2026-10-01', (0, 0, 1)),
        _row(1, 'Alder Street Diner', '2026-11-20', (0, 0, 0), purpose='Follow-up'),
        _row(2, 'Birch Elementary School', '2026-11-12', (0, 1, 0), ptype='SCHL',
             address='2000 S Birch Ave'),
        _row(3, 'ACME HOLDINGS LLC DBA CEDAR CAFE', '2026-11-15', (4, 0, 2),
             address='45 E MAIN ST', geometry=ELLETTSVILLE),
        _row(4, 'Dogwood Food Truck', '2026-11-16', ptype='MOBL'),
        _row(5, 'Elm Fair Stand', '2026-11-17', ptype='TEMP'),
        _row(6, 'Fir Street Grill', '2026-11-18', (0, 0, 2), purpose='Complaint'),
        _row(7, 'Ginkgo Gas Mart', '2026-11-19'),
        _row(8, 'Hazel Hall', None),
        _row(9, 'Maple Hospital Cafeteria', '2026-11-21', (0, 0, 1), address='600 W First St'),
        _row(10, 'Juniper Noodles', '2026-11-22', (0, 0, 1), geometry=OUTSIDE),
    ]


class Visits(unittest.TestCase):

    def test_only_routine_visits_of_shipping_types(self):
        visits, stats, unread = dp._mnr_visits(_layer())
        got = sorted((a['facilityID'], day) for a, _g, day, _c, _i in visits)
        self.assertEqual(got, [(1, '2026-10-01'), (1, '2026-11-10'), (2, '2026-11-12'), (3, '2026-11-15'),
                               (7, '2026-11-19'), (9, '2026-11-21'), (10, '2026-11-22')])
        self.assertEqual(stats['a permit with no inspection'], 1)
        self.assertEqual(stats['a MOBL permit'], 1)
        self.assertEqual(stats['a TEMP permit'], 1)
        self.assertEqual(stats['a follow-up visit'], 1)
        self.assertEqual(stats['a complaint visit'], 1)
        self.assertEqual(unread, [])

    def test_a_visit_listed_twice_is_one(self):
        rows = [_row(1, 'Alder Street Diner', '2026-11-10', (1, 0, 2), oid=1),
                _row(1, 'Alder Street Diner', '2026-11-10', (1, 0, 2), oid=2)]
        visits, stats, _u = dp._mnr_visits(rows)
        self.assertEqual(len(visits), 1)
        self.assertEqual(stats['listed twice'], 1)

    def test_two_reports_of_one_day_ship_worst_first(self):
        rows = [_row(1, 'Alder Street Diner', '2026-11-10', (0, 0, 1), oid=1),
                _row(1, 'Alder Street Diner', '2026-11-10', (2, 1, 0), oid=2)]
        visits, _s, _u = dp._mnr_visits(rows)
        self.assertEqual([(c, i) for _a, _g, _d, c, i in visits], [((2, 1, 0), 0), ((0, 0, 1), 1)])
        recs = [dp._mnr_record(a, g, d, c, i) for a, g, d, c, i in visits]
        self.assertEqual([r['source_id'] for r in recs], ['mnr_1_20261110', 'mnr_1_20261110_0-0-1'])
        self.assertEqual(len({r['source_id'] for r in recs}), 2)

    def test_counts_that_do_not_read_are_unread(self):
        rows = [_row(1, 'Alder Street Diner', '2026-11-10'), _row(2, 'Birch Bistro', '2026-11-10')]
        rows[0]['attributes']['pri'] = None
        rows[1]['attributes']['corei'] = 1.5
        visits, _s, unread = dp._mnr_visits(rows)
        self.assertEqual(visits, [])
        self.assertEqual(unread, ['counts that do not read'] * 2)

    def test_no_street_is_skipped(self):
        rows = [_row(1, 'Alder Street Diner', '2026-11-10', address='Food Court'),
                _row(2, 'Birch Bistro', '2026-11-10', address='')]
        visits, stats, unread = dp._mnr_visits(rows)
        self.assertEqual(visits, [])
        self.assertEqual(stats['no street address'], 2)
        self.assertEqual(unread, [])

    def test_no_facility_number_is_unread(self):
        rows = [_row(1, 'Alder Street Diner', '2026-11-10')]
        rows[0]['attributes']['facilityID'] = None
        _v, _s, unread = dp._mnr_visits(rows)
        self.assertEqual(unread, ['no facility number or name'])

    def test_the_day_is_the_eastern_date(self):
        row = _row(1, 'Alder Street Diner', '2026-11-11')
        row['attributes']['inspectiondate'] = _ms('2026-11-11', hour=3)   # 10 PM Eastern the day before
        visits, _s, _u = dp._mnr_visits([row])
        self.assertEqual(visits[0][2], '2026-11-10')


class Record(unittest.TestCase):

    def _one(self, row):
        (a, g, d, c, i), = dp._mnr_visits([row])[0]
        return dp._mnr_record(a, g, d, c, i)

    def test_score_is_the_countys_counts(self):
        r = self._one(_row(1, 'Alder Street Diner', '2026-11-10', (1, 2, 3)))
        self.assertEqual(r['risk_score'], 100 - 5 - 4 - 3)
        self.assertEqual((r['priority_violations'], r['priority_foundation_violations'], r['core_violations'],
                          r['total_violations']), (1, 2, 3, 6))
        self.assertEqual(r['results'], '1 priority, 2 priority foundation, 3 core violations')
        self.assertIsNone(r['original_score'])
        self.assertEqual(r['violations'], [])
        self.assertEqual((r['state'], r['zip'], r['metro'], r['inspection_type']), ('IN', '', '', 'Routine'))
        self.assertEqual(r['source'], dp.MNR_SOURCE)
        self.assertTrue(r['source_url'].startswith(dp.MNR_LAYER + '/query?'))
        self.assertIn('facilityID', r['source_url'])

    def test_results_wording(self):
        self.assertEqual(dp._mnr_results(0, 0, 0), 'No violations')
        self.assertEqual(dp._mnr_results(0, 0, 1), '1 core violation')
        self.assertEqual(dp._mnr_results(0, 2, 0), '2 priority foundation violations')

    def test_score_never_below_zero(self):
        r = self._one(_row(1, 'Alder Street Diner', '2026-11-10', (15, 10, 9)))
        self.assertEqual(r['risk_score'], 0)

    def test_towns_by_point(self):
        r = self._one(_row(3, 'Cedar Cafe', '2026-11-15', geometry=ELLETTSVILLE))
        self.assertEqual(r['city'], 'Ellettsville')
        self.assertEqual((r['latitude'], r['longitude']), (39.2345, -86.624))
        r = self._one(_row(1, 'Alder Street Diner', '2026-11-10'))
        self.assertEqual(r['city'], 'Bloomington')

    def test_a_point_outside_the_county_is_dropped(self):
        r = self._one(_row(10, 'Juniper Noodles', '2026-11-22', geometry=OUTSIDE))
        self.assertEqual((r['latitude'], r['longitude'], r['city']), (None, None, 'Bloomington'))
        r = self._one(_row(10, 'Juniper Noodles', '2026-11-22', geometry=None))
        self.assertEqual((r['latitude'], r['city']), (None, 'Bloomington'))

    def test_names_and_streets(self):
        r = self._one(_row(3, 'ACME HOLDINGS LLC DBA CEDAR CAFE', '2026-11-15', address='45 E  MAIN ST'))
        self.assertEqual(r['name'], 'Cedar Cafe')
        self.assertEqual(r['address'], '45 E Main St')


class Names(unittest.TestCase):

    def test_pizza_pantry_ships(self):
        self.assertEqual(dp._mnr_name_out('Hoosier Pizza Pantry'), '')

    def test_pantries_and_convenience_stores_go(self):
        for name in ('Southside Food Pantry', 'Village Pantry #512', 'Ginkgo Gas Mart'):
            self.assertTrue(dp._mnr_name_out(name), name)

    def test_community_centres_and_store_counters_go(self):
        for name in ('Maple Community Center', 'Oak Recreation Centre', 'Crossmark at Pine Market'):
            self.assertEqual(dp._mnr_name_out(name), 'not a restaurant by name', name)

    def test_staff_cafeteria_goes_unless_a_kind(self):
        self.assertEqual(dp._mnr_name_out('Acme Staff Cafeteria'), 'a staff cafeteria by name')
        self.assertEqual(dp._mnr_name_out('Maple Hospital Cafeteria'), '')

    def test_restaurants_ship(self):
        self.assertEqual(dp._mnr_name_out('Alder Street Diner'), '')


class _Clock(dp.datetime):
    """2026-12-14, the day these fixtures are dated around."""

    @classmethod
    def now(cls, tz=None):
        return cls(2026, 12, 14, 9, 0, 0)


class Fetch(unittest.TestCase):

    def setUp(self):
        dp._FRESHNESS_HOLDS.pop(dp.MNR_SOURCE, None)
        dp._GROUP_STATUS.pop(dp.MNR_GROUP, None)
        dp._GROUP_NOTES.pop(dp.MNR_GROUP, None)

    tearDown = setUp

    def _fetch(self, rows, since='2026-11-01', limit=None, env=None, deadline=lambda: False, **consts):
        consts = dict({'MNR_MIN_ROWS': 1}, **consts)
        clean = {k: v for k, v in os.environ.items()
                 if k not in ('BACKFILL_UNTIL_DATE', 'BACKFILL_KINDS_ONLY', 'MNR_UNTIL_DATE')}
        calls = []

        def query(layer, **kw):
            calls.append((layer, kw))
            return rows

        with mock.patch.object(dp, '_arcgis_query_all', query), \
                mock.patch.object(dp, '_past_deadline', deadline), \
                mock.patch.object(dp, 'datetime', _Clock), \
                mock.patch.multiple(dp, **consts), \
                mock.patch.dict(os.environ, dict(clean, **(env or {})), clear=True):
            out = dp.fetch_monroe_in(since_date=since, limit=limit)
        self.calls = calls
        return out

    def test_ships_the_visits_in_the_window(self):
        out = self._fetch(_layer())
        self.assertEqual([(r['name'], r['inspection_date'], r['city']) for r in out],
                         [('Alder Street Diner', '2026-11-10', 'Bloomington'),
                          ('Birch Elementary School', '2026-11-12', 'Bloomington'),
                          ('Cedar Cafe', '2026-11-15', 'Ellettsville'),
                          ('Maple Hospital Cafeteria', '2026-11-21', 'Bloomington'),
                          ('Juniper Noodles', '2026-11-22', 'Bloomington')])
        kinds = {r['name']: r.get('facility_kind') for r in out}
        self.assertEqual(kinds['Birch Elementary School'], 'school')
        self.assertEqual(kinds['Maple Hospital Cafeteria'], 'hospital')
        self.assertIsNone(kinds['Alder Street Diner'])
        self.assertNotIn(dp.MNR_GROUP, dp._GROUP_STATUS)

    def test_asks_only_for_the_fields_it_reads(self):
        self._fetch(_layer())
        (layer, kw), = self.calls
        self.assertEqual(layer, dp.MNR_LAYER)
        self.assertEqual(kw['out_fields'].split(','), list(dp.MNR_FIELDS))
        self.assertTrue(kw.get('strict'))
        for field in dp.MNR_FIELDS:
            self.assertNotRegex(field.lower(), r'owner|phone|email|inspector|pic|note|person')

    def test_window_rereads_at_least_the_last_60_days(self):
        out = self._fetch(_layer(), since='2026-12-10')
        self.assertIn(('Alder Street Diner', '2026-11-10'), [(r['name'], r['inspection_date']) for r in out])
        self.assertNotIn('2026-10-01', [r['inspection_date'] for r in out])

    def test_history_from_the_start(self):
        rows = _layer() + [_row(11, 'Kiwi Kitchen', '2025-03-01'), _row(12, 'Linden Lunch', '2025-05-01')]
        out = self._fetch(rows, since=None)
        days = [r['inspection_date'] for r in out]
        self.assertIn('2025-05-01', days)
        self.assertIn('2026-10-01', days)
        self.assertNotIn('2025-03-01', days)

    def test_until_date_ends_the_window(self):
        out = self._fetch(_layer(), since='2026-09-01', env={'BACKFILL_UNTIL_DATE': '2026-11-12'})
        self.assertEqual([r['inspection_date'] for r in out], ['2026-10-01', '2026-11-10', '2026-11-12'])

    def test_kinds_only(self):
        out = self._fetch(_layer(), env={'BACKFILL_KINDS_ONLY': '1', 'BACKFILL_UNTIL_DATE': '2026-12-31'})
        self.assertEqual(sorted(r['name'] for r in out), ['Birch Elementary School', 'Maple Hospital Cafeteria'])

    def test_too_few_rows_raises(self):
        with self.assertRaises(RuntimeError):
            self._fetch(_layer(), MNR_MIN_ROWS=100)

    def test_a_lost_field_raises(self):
        rows = _layer()
        del rows[0]['attributes']['corei']
        with self.assertRaises(RuntimeError):
            self._fetch(rows)

    def test_many_unread_rows_turn_the_group_red(self):
        rows = _layer()
        for n in range(3):
            bad = _row(100 + n, f'Unread Place {n}', '2026-11-10')
            bad['attributes']['prif'] = None
            rows.append(bad)
        out = self._fetch(rows, MNR_UNREAD_ERROR_MIN=3)
        self.assertEqual(len(out), 5)
        self.assertEqual(dp._GROUP_STATUS[dp.MNR_GROUP][0], 'error')

    def test_a_few_unread_rows_are_a_warning(self):
        rows = _layer()
        bad = _row(100, 'Unread Place', '2026-11-10')
        bad['attributes']['prif'] = None
        rows.append(bad)
        self._fetch(rows)
        self.assertNotIn(dp.MNR_GROUP, dp._GROUP_STATUS)

    def test_deadline_skips(self):
        out = self._fetch(_layer(), deadline=lambda: True)
        self.assertEqual(out, [])
        self.assertEqual(dp._GROUP_STATUS[dp.MNR_GROUP][0], 'skipped')
        self.assertEqual(self.calls, [])

    def test_limit_keeps_the_newest(self):
        out = self._fetch(_layer(), since=None, limit=2)
        self.assertEqual([r['inspection_date'] for r in out], ['2026-11-21', '2026-11-22'])


class Wiring(unittest.TestCase):

    def test_scored_on_the_countys_counts(self):
        self.assertIn(dp.MNR_SOURCE, jev_reader.SOURCE_TIER_SOURCES)
        self.assertIn(dp.MNR_SOURCE, jev_reader.SOURCE_TIER_SCORE_SOURCES)
        self.assertEqual(jev_reader.score_policy(dp.MNR_SOURCE), 'source_tiers')
        self.assertEqual(jev_reader.tier_policy(dp.MNR_SOURCE), 'fixed')

    def test_on_the_sunday_list(self):
        with open(os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows', 'refresh-data.yml'),
                  encoding='utf-8') as f:
            self.assertIn('monroecountyin', f.read())


if __name__ == '__main__':
    unittest.main()
