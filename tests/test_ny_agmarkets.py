"""Tests for the New York Agriculture and Markets fetcher (the state's
"Food Safety Inspections - Current Ratings" file on data.ny.gov: one row per
cited item of an inspection). No network: requests.get is mocked with rows
shaped like the live file's of 2026-12-28 (field names, dates as
'YYYY-MM-DDT00:00:00.000', a null field left out of the row, the file's
capitals and bullets). Every name is made up."""
import json
import logging
import os
import re
import sys
import unittest
from datetime import datetime
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402


def _row(name, street, city, zip_code, county, types, day, grade, code=None, text=None,
         xy=(-73.79, 42.25), **extra):
    r = {'county': county, 'inspection_grade': grade, 'inspection_date': f'{day}T00:00:00.000',
         'establishment_type': types, 'trade_name': name, 'street': street, 'city': city,
         'statecode': 'NY', 'zipcode': zip_code}
    if code is not None:
        r['deficiency_number'] = code
    if text is not None:
        r['deficiency_description'] = text
    if xy:
        r['georeference'] = {'type': 'Point', 'coordinates': list(xy)}
    r.update(extra)
    return r


GEN = ['09A', '09C', '10A', '10B', '12A', '13D', '15C', '15F', '16A', '16D', '11B', '14B']
GEN_TEXT = '- Shelves in the retail area are dust laden.'

ROWS = [
    # an A lists nothing (the file repeats the row now and then)
    _row('SAMPLE MARKET & DELI', '101 EXAMPLE ST', 'HUDSON', '12534', 'Columbia', 'AC', '2026-10-20', 'A'),
    _row('SAMPLE MARKET & DELI', '101 EXAMPLE ST', 'HUDSON', '12534', 'Columbia', 'AC', '2026-10-20', 'A'),
    # a B: one critical item with two observations, two general items
    _row('EXAMPLE FOOD MART', '22 MADE UP AVE', 'TROY', '12180', 'Rensselaer', 'AC', '2026-11-03', 'B', '04F',
         '- 20-50 fresh appearing mouse droppings are present on the floor under the bread slicer.\n \n'
         '- 5-10 fresh appearing mouse droppings are present on the floor next to the warewash sink'),
    _row('EXAMPLE FOOD MART', '22 MADE UP AVE', 'TROY', '12180', 'Rensselaer', 'AC', '2026-11-03', 'B', '09C',
         '- Restroom facility lacks self-closing door.'),
    _row('EXAMPLE FOOD MART', '22 MADE UP AVE', 'TROY', '12180', 'Rensselaer', 'AC', '2026-11-03', 'B', '15D',
         '-  Deli display cooler has internal temperature of 47\ufffdF. Thermometer reads 47*F.'),
    # the same store earlier: an A
    _row('EXAMPLE FOOD MART', '22 MADE UP AVE', 'TROY', '12180', 'Rensselaer', 'AC', '2026-03-10', 'A'),
    # a plain store (no kitchen), a warehouse, a wholesale bakery, a slaughterhouse: nothing ships
    _row('SAMPLE DOLLAR STORE', '5 EXAMPLE RD', 'HUDSON', '12534', 'Columbia', 'A', '2026-10-21', 'A'),
    _row('EXAMPLE WAREHOUSE', '6 EXAMPLE RD', 'HUDSON', '12534', 'Columbia', 'D', '2026-10-21', 'A'),
    _row('SAMPLE WHOLESALE BAKERS', '7 EXAMPLE RD', 'HUDSON', '12534', 'Columbia', 'BH', '2026-10-21', 'A'),
    _row('EXAMPLE MEATS', '8 EXAMPLE RD', 'HUDSON', '12534', 'Columbia', 'V', '2026-10-21', 'A'),
    # a retail bakery ships
    _row('SAMPLE BAKE SHOP', '9 EXAMPLE RD', 'HUDSON', '12534', 'Columbia', 'B', '2026-10-22', 'A',
         xy=(-73.5, 42.5)),                      # a point many streets share: a town centre
    # New York City: the county decides the city; a cut name the frozen list completes
    _row('EXAMPLE GOURMET DELI GR', '1576 MADE UP AVE', 'BROOKLYN', '11237', 'Kings', 'AC', '2026-09-15', 'C',
         '4F', '- 40-50 intermingled fresh and old appearing mouse droppings were found on the floor.'),
    _row('EXAMPLE GOURMET DELI GR', '1576 MADE UP AVE', 'BROOKLYN', '11237', 'Kings', 'AC', '2026-09-15', 'B',
         'SPE', '- A cat is noted in the retail area.'),
    # a B that lists nothing: the letter's band middle
    _row('SAMPLE CORNER GROCERY', '80-30 EXAMPLE AVE', 'WOODHAVEN', '11421', 'Queens', 'ABC', '2026-08-01', 'B',
         xy=(-10.0, 10.0)),                      # a point outside New York
    # no street number, and a blank name
    _row('EXAMPLE FARM STAND', 'ROUTE NINE', 'HUDSON', '12534', 'Columbia', 'AC', '2026-10-23', 'A'),
    _row('', '3 EXAMPLE RD', 'HUDSON', '12534', 'Columbia', 'AC', '2026-10-23', 'A'),
]
# a C with three critical and eight general items (77), and one with five and twelve (63)
for i, code in enumerate(['02A', '04F', '06B'] + GEN[:8]):
    ROWS.append(_row('SAMPLE SUPERMARKET', '400 EXAMPLE BLVD', 'UTICA', '13501', 'Oneida', 'ABC', '2026-07-07', 'C',
                     code, f'{GEN_TEXT[:-1]} near aisle {i}.'))
for i, code in enumerate(['01C', '02A', '03D', '04A', '06B'] + GEN):
    ROWS.append(_row('EXAMPLE MEAT MARKET', '12 SAMPLE ST', 'UTICA', '13501', 'Oneida', 'AC', '2026-06-06', 'C',
                     code, f'{GEN_TEXT[:-1]} near aisle {i}.'))

NAMES = {'EXAMPLE GOURMET DELI GR|11237|1576': 'EXAMPLE GOURMET DELI GROCERY'}
CENTRES = [{'georeference': {'type': 'Point', 'coordinates': [-73.5, 42.5]}, 'n': '9'}]


class _Resp:
    def __init__(self, payload, status=200):
        self._payload = payload
        self.status_code = status
        self.text = json.dumps(payload)

    def json(self):
        return self._payload

    def raise_for_status(self):
        if self.status_code >= 400:
            raise dp.requests.HTTPError(f'HTTP {self.status_code}')


def run_fetch(rows=ROWS, since=None, limit=None, whole=None, short_by=0, min_rows=5, today='2026-12-28',
              until=None, calls=None, names=NAMES):
    def in_window(r, where):
        lo, hi = re.findall(r"'(\d{4}-\d{2}-\d{2})T", where)
        return lo <= r['inspection_date'][:10] <= hi

    def fake_get(url, params=None, headers=None, timeout=None, **kw):
        params = dict(params or {})
        if calls is not None:
            calls.append((url, params, dict(headers or {})))
        assert url == dp.NYAM_URL
        select = params.get('$select', '')
        if select == 'count(*) as n':
            if '$where' not in params:
                return _Resp([{'n': str(len(rows) if whole is None else whole)}])
            return _Resp([{'n': str(sum(1 for r in rows if in_window(r, params['$where'])) + short_by)}])
        if '$group' in params:
            return _Resp(CENTRES)
        got = [r for r in rows if in_window(r, params['$where'])]
        got = [{k: v for k, v in r.items() if k in select.split(',')} for r in got]
        off = int(params.get('$offset', 0))
        return _Resp(got[off:off + int(params['$limit'])])

    class _Now(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.fromisoformat(today + 'T12:00:00')

    env = {'BACKFILL_UNTIL_DATE': until} if until else {}
    with mock.patch.object(dp.requests, 'get', side_effect=fake_get), \
            mock.patch.object(dp, 'NYAM_MIN_ROWS', min_rows), \
            mock.patch.object(dp, '_NYAM_NAMES', names), \
            mock.patch.object(dp, 'datetime', _Now), \
            mock.patch.object(dp.time, 'sleep', lambda *_: None), \
            mock.patch.object(dp, '_note_source_lag', lambda *a, **k: None), \
            mock.patch.dict(os.environ, env):
        if not until:
            os.environ.pop('BACKFILL_UNTIL_DATE', None)
        return dp.fetch_ny_agmarkets(since_date=since, limit=limit)


class HelperTest(unittest.TestCase):
    def test_ships(self):
        for t in ('AC', 'ABC', 'ABCH', 'ACD', 'ACK', 'AB', 'B', 'BC', 'BK', 'A,C', 'a c'):
            self.assertTrue(dp._nyam_ships(t), t)
        for t in ('A', 'C', 'D', 'CD', 'DK', 'V', 'W', 'BH', 'BD', 'CK', '', None, 'AK', 'AD'):
            self.assertFalse(dp._nyam_ships(t), t)

    def test_code(self):
        self.assertEqual(dp._nyam_code(' 04f '), '04F')
        self.assertEqual(dp._nyam_code('4F'), '04F')
        self.assertEqual(dp._nyam_code(None), '')
        self.assertTrue(dp.NYAM_CRITICAL_RE.fullmatch('08B'))
        self.assertFalse(dp.NYAM_CRITICAL_RE.fullmatch('09A'))
        self.assertTrue(dp.NYAM_GENERAL_RE.fullmatch('16E'))
        self.assertFalse(dp.NYAM_GENERAL_RE.fullmatch('17A'))

    def test_text(self):
        self.assertEqual(
            dp._nyam_text('- One thing is noted.\n \n-  Another thing   is noted'),
            'One thing is noted. Another thing is noted.')
        self.assertEqual(dp._nyam_text('- Cooler is at 47\ufffdF and 50*F.'), 'Cooler is at 47°F and 50°F.')
        self.assertEqual(dp._nyam_text('entr\ufffde is cold'), 'entre is cold.')
        self.assertEqual(dp._nyam_text(None), '')
        self.assertEqual(dp._nyam_text(' \n - \n'), '')

    def test_name_key(self):
        self.assertEqual(dp._nyam_name_key(' example  deli gr ', '1576  Made Up Ave', '11237'),
                         'EXAMPLE DELI GR|11237|1576')
        self.assertEqual(dp._nyam_name_key('X', '80-30 EXAMPLE AVE', '11421'), 'X|11421|8030')

    def test_names_file(self):
        with open(dp.NYAM_NAMES_FILE, encoding='utf-8') as fh:
            names = json.load(fh)
        self.assertGreater(len(names), 1000)
        for key, full in names.items():
            cut, zip_code, _number = key.split('|')
            self.assertEqual(len(cut), 23, key)                 # the state's cut
            self.assertRegex(zip_code, r'^\d{5}$')
            self.assertGreater(len(full), 23, key)
            self.assertTrue(full.startswith(cut[:20]), key)     # the full name the cut one begins


class FetchTest(unittest.TestCase):
    def setUp(self):
        logging.disable(logging.CRITICAL)

    def tearDown(self):
        logging.disable(logging.NOTSET)

    def by_name(self, recs):
        out = {}
        for r in recs:
            out.setdefault(r['name'], []).append(r)
        return out

    def test_full_read(self):
        by = self.by_name(run_fetch())
        self.assertEqual(sorted(by), sorted([
            'Sample Market & Deli', 'Example Food Mart', 'Sample Bake Shop', 'Example Gourmet Deli Grocery',
            'Sample Corner Grocery', 'Sample Supermarket', 'Example Meat Market']))
        # an A: the letter alone, once
        a = by['Sample Market & Deli']
        self.assertEqual(len(a), 1)
        self.assertEqual((a[0]['results'], a[0]['risk_score'], a[0]['original_score'], a[0]['violations']),
                         ('Grade A', 95, None, []))
        self.assertEqual((a[0]['address'], a[0]['city'], a[0]['state'], a[0]['zip']),
                         ('101 Example St', 'Hudson', 'NY', '12534'))
        self.assertAlmostEqual(a[0]['latitude'], 42.25)
        self.assertAlmostEqual(a[0]['longitude'], -73.79)
        self.assertEqual(a[0]['source'], dp.NYAM_SOURCE)
        self.assertIn('d6dy-3h7r.json?trade_name=SAMPLE+MARKET', a[0]['source_url'])
        # a B: 100 - 5 - 2 = 93, capped at the letter's 89; every word kept
        b = sorted(by['Example Food Mart'], key=lambda r: r['inspection_date'])
        self.assertEqual([r['inspection_date'] for r in b], ['2026-03-10', '2026-11-03'])
        v = b[1]
        self.assertEqual((v['results'], v['risk_score']), ('Grade B', 89))
        self.assertEqual((v['priority_violations'], v['priority_foundation_violations'], v['core_violations'],
                          v['total_violations']), (1, 0, 2, 3))
        self.assertEqual([x[1] for x in v['violations']], ['priority', 'core', 'core'])
        self.assertEqual(v['violations'][0][2],
                         '20-50 fresh appearing mouse droppings are present on the floor under the bread slicer. '
                         '5-10 fresh appearing mouse droppings are present on the floor next to the warewash sink.')
        self.assertEqual(v['violations'][2][2],
                         'Deli display cooler has internal temperature of 47°F. Thermometer reads 47°F.')
        self.assertTrue(dp.has_active_pest_or_sewage(v['violations'][0][2]))     # the sitewide rule reads it
        # a C: 100 - 15 - 8 = 77 (under the letter's 79), and 100 - 25 - 12 = 63
        self.assertEqual(by['Sample Supermarket'][0]['risk_score'], 77)
        self.assertEqual(by['Sample Supermarket'][0]['results'], 'Grade C')
        self.assertEqual(by['Example Meat Market'][0]['risk_score'], 63)
        # New York City ships under the city's name; the cut name is completed;
        # two letters on one inspection: the worse; '4F' is item 04F, an
        # item number off the form counts as general
        nyc = by['Example Gourmet Deli Grocery'][0]
        self.assertEqual((nyc['city'], nyc['address'], nyc['results']), ('New York', '1576 Made Up Ave', 'Grade C'))
        self.assertEqual(sorted(x[1] for x in nyc['violations']), ['core', 'priority'])
        self.assertEqual(nyc['risk_score'], 79)                  # 100 - 5 - 1 = 94, capped by the C
        # a B that lists nothing; a point outside the state is no point
        q = by['Sample Corner Grocery'][0]
        self.assertEqual((q['risk_score'], q['violations'], q['city']), (85, [], 'New York'))
        self.assertIsNone(q['latitude'])
        # a point many streets share is a town centre
        self.assertIsNone(by['Sample Bake Shop'][0]['latitude'])
        recs = run_fetch()
        self.assertEqual(len({r['source_id'] for r in recs}), len(recs))
        self.assertEqual([r['inspection_date'] for r in recs], sorted(r['inspection_date'] for r in recs))
        for r in recs:
            self.assertRegex(r['source_id'], r'^nyam_[0-9a-f]{12}_\d{8}$')

    def test_the_id_does_not_move_with_the_completed_name(self):
        with_names = {r['source_id'] for r in run_fetch()}
        without = {r['source_id'] for r in run_fetch(names={})}
        self.assertEqual(with_names, without)
        cut = self.by_name(run_fetch(names={}))
        self.assertIn('Example Gourmet Deli Gr', cut)

    def test_what_never_ships(self):
        names = {r['name'] for r in run_fetch()}
        for gone in ('Sample Dollar Store', 'Example Warehouse', 'Sample Wholesale Bakers', 'Example Meats',
                     'Example Farm Stand'):
            self.assertNotIn(gone, names)

    def test_the_owner_column_is_never_asked_for(self):
        calls = []
        run_fetch(calls=calls)
        self.assertTrue(calls)
        for _url, params, headers in calls:
            select = params.get('$select', '')
            self.assertTrue(select, params)                       # no call without a column list
            self.assertNotIn('owner', select)
            self.assertNotIn('*)', select.replace('count(*)', ''))
            self.assertNotEqual(select, '*')
            self.assertEqual(headers.get('User-Agent'), 'DineScores/1.0 (+https://dinescores.com)')
        self.assertNotIn('owner_name', dp.NYAM_FIELDS)

    def test_weekly_window_reaches_back(self):
        calls = []
        days = sorted(r['inspection_date'] for r in run_fetch(since='2026-12-20', calls=calls))
        self.assertEqual(days[0], '2026-09-15')                   # 120 days back from 2026-12-28 is 08-30
        self.assertNotIn('2026-08-01', days)
        wheres = {p['$where'] for _, p, _ in calls if '$where' in p}
        self.assertEqual(wheres, {"inspection_date >= '2026-08-30T00:00:00' AND "
                                  "inspection_date <= '2026-12-28T23:59:59'"})

    def test_history_chunk_reads_exactly_its_days(self):
        days = sorted(r['inspection_date'] for r in run_fetch(since='2026-06-01', until='2026-07-31'))
        self.assertEqual(days, ['2026-06-06', '2026-07-07'])

    def test_limit_keeps_the_newest(self):
        recs = run_fetch(limit=2, today='2026-11-04')
        self.assertEqual([r['inspection_date'] for r in recs], ['2026-10-22', '2026-11-03'])

    def test_unknown_letter_raises(self):
        with self.assertRaises(RuntimeError):
            run_fetch(rows=ROWS + [_row('SAMPLE DELI', '1 EXAMPLE ST', 'TROY', '12180', 'Rensselaer', 'AC',
                                        '2026-11-01', 'D')])

    def test_short_file_raises(self):
        with self.assertRaises(RuntimeError):
            run_fetch(whole=3)

    def test_partial_read_raises(self):
        with self.assertRaises(RuntimeError):
            run_fetch(short_by=4)

    def test_changed_file_raises(self):
        rows = [{'name': 'x', 'inspection_date': '2026-11-01T00:00:00.000'} for _ in range(6)]
        with self.assertRaises(RuntimeError):
            run_fetch(rows=rows)


class WiringTest(unittest.TestCase):
    def test_dispatch_schedule_tiers_and_note(self):
        import inspect
        import jev_reader
        root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        self.assertIn("(('nyagmarkets', 'nyam', 'nystores'), NYAM_GROUP, fetch_ny_agmarkets)",
                      inspect.getsource(dp.main))
        with open(os.path.join(root, '.github', 'workflows', 'refresh-data.yml')) as fh:
            self.assertRegex(fh.read(), r'SUNDAY="[^"\n]*\bnyagmarkets\b')
        # the form's critical / general split is the tier, and the reader's
        # score (capped by the state's letter) is never recomputed
        self.assertEqual(jev_reader.tier_policy(dp.NYAM_SOURCE), 'fixed')
        self.assertEqual(jev_reader.score_policy(dp.NYAM_SOURCE), 'source_tiers')
        with open(os.path.join(root, 'src', 'sourceNotes.js')) as fh:
            self.assertIn(f"'{dp.NYAM_SOURCE}'", fh.read())
        self.assertEqual(dp.NYAM_GRADE_CAP['C'], dp.VERDICT_CONDITIONAL_RISK_CAP)


if __name__ == '__main__':
    unittest.main()
