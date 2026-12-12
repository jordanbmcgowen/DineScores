"""Tests for the Longview, TX fetcher (the city's monthly and weekly
letter-grade reports). No network: requests.Session.get / post are mocked.

tests/fixtures/longview/monthly.pdf is the "Monthly Food Service Inspection
Report" and weekly.pdf the "Weekly Food Service Inspection Report by Date",
both as published in the city's Laserfiche archive on 2026-11-13; folder.json
is the archive folder's listing, cut to the fields the fetcher reads."""
import os
import sys
import unittest
from collections import Counter
from datetime import datetime, timedelta
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
LGV_DIR = os.path.join(HERE, 'fixtures', 'longview')


def _read(name, mode='rb'):
    with open(os.path.join(LGV_DIR, name), mode) as fh:
        return fh.read()


MONTHLY = _read('monthly.pdf')
WEEKLY = _read('weekly.pdf')
FOLDER = _read('folder.json', 'r')
FILE_URL = dp.LGV_BASE + 'ElectronicFile.aspx?docid={}&repo=' + dp.LGV_REPO + '&dbid=0'


class _Resp:
    def __init__(self, content, status=200):
        self.content = content if isinstance(content, bytes) else content.encode('utf-8')
        self.status_code = status

    def json(self):
        import json
        return json.loads(self.content.decode('utf-8'))


def _routes(monthly=MONTHLY, weekly=WEEKLY, folder=FOLDER):
    return {
        FILE_URL.format(1244447): monthly,
        FILE_URL.format(1163114): weekly,
        'folder': folder,
    }


def _run(routes=None, since='2020-01-01', limit=None, **patches):
    routes = _routes() if routes is None else routes
    asked = []

    def fake_get(self, url, timeout=None, **kw):
        asked.append(url)
        if 'DocView.aspx' in url:
            return _Resp(b'<html></html>')
        if url not in routes:
            raise AssertionError(f'unexpected GET {url}')
        answer = routes[url]
        return _Resp(b'', answer) if isinstance(answer, int) else _Resp(answer)

    def fake_post(self, url, timeout=None, json=None, **kw):
        asked.append(url)
        assert url.endswith('FolderListingService.aspx/GetFolderListing2'), url
        assert json['folderId'] == dp.LGV_FOLDER
        answer = routes['folder']
        return _Resp(b'', answer) if isinstance(answer, int) else _Resp(answer)

    with mock.patch.object(dp.requests.Session, 'get', fake_get), \
            mock.patch.object(dp.requests.Session, 'post', fake_post), \
            mock.patch.object(dp.time, 'sleep'), \
            mock.patch.multiple(dp, **patches) if patches else _nullcontext():
        records = dp.fetch_longview(since_date=since, limit=limit)
    return records, asked


class _nullcontext:
    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


class TestLongviewReports(unittest.TestCase):
    def test_monthly_report_places_and_addresses(self):
        places = dp._lgv_monthly(dp._oc_pdf_text_rows(MONTHLY, simple_tounicode=True))
        self.assertEqual(len(places), 221)
        self.assertEqual(sum(len(p['visits']) for p in places), 410)
        self.assertTrue(all(p['zip'] and p['city'] == 'Longview' for p in places))
        first = places[0]
        self.assertEqual(first['name'], 'AFC ZENSHI@WALMAT #398')
        self.assertEqual(first['permit'], 'CAT I - FULL SERVICE')
        self.assertEqual((first['street'], first['zip']), ('515 E LOOP 281', '75605'))
        self.assertEqual(first['visits'], [('10/21/2026', 'Initial', 'A')])
        applebees = next(p for p in places if p['name'].startswith("APPLEBEE'S"))
        self.assertEqual(applebees['visits'], [('07/16/2026', 'Quarterly', 'A'),
                                               ('06/23/2026', 'Quarterly', 'C')])
        letters = Counter(v[2] for p in places for v in p['visits'])
        self.assertEqual(letters, Counter({'A': 279, 'B': 115, 'C': 13, 'D': 3}))

    def test_weekly_report_rows(self):
        rows = dp._lgv_weekly(dp._oc_pdf_text_rows(WEEKLY, simple_tounicode=True))
        self.assertEqual(len(rows), 21)
        self.assertEqual(rows[0], ('Chicken Express/WGW Longview Gilmer LLC', '2702 GILMER RD', 'A', '11/12/2026'))
        self.assertTrue(all(r[2] in dp.LGV_LETTER_SCORE for r in rows))


class TestLongviewNames(unittest.TestCase):
    def test_names(self):
        cases = {
            'RACE TRAC, INC. DBA RACETRAC #2658': 'RaceTrac #2658',
            "O'Reilly Group McDonald's": "McDonald's",
            'Chicken Express/WGW Longview Gilmer LLC': 'Chicken Express',
            'AFC ZENSHI@WALMAT #398': 'Afc Zenshi @ Walmat #398',
            "IT'LL DO DELI": "It'll Do Deli",
            'FUN NOODLE GROUPZH, LLC': 'Fun Noodle Groupzh',
            'TACOS MONTERREY NL LLC': 'Tacos Monterrey Nl',
            'FRESH BY BROOKSHIRES #803-DELI/GOURMET C': 'Fresh By Brookshires #803',
            'FRESH BY BROOKSHIRES #803 TAQUERIA/HOT B': 'Fresh By Brookshires #803',
            'WALMART SUPERCENTER #398 DELI': 'Walmart Supercenter #398',
            'YUMMI SUSHI @ BROOKSHIRE #803': 'Yummi Sushi @ Brookshire #803',
            'IHOP 1458': 'IHOP 1458',
            "BJ'S RESTAURANT AND BREWHOUSE": "BJ's Restaurant And Brewhouse",
            'LONGVIEW ISD LEAD ACADEMY': 'Longview ISD Lead Academy',
            'MCCANN STREET BAR & GRILL': 'McCann Street Bar & Grill',
        }
        for raw, want in cases.items():
            self.assertEqual(dp._lgv_name(raw), want, raw)


class TestFetchLongview(unittest.TestCase):
    def test_full_read(self):
        records, asked = _run()
        self.assertEqual(len(records), 386)
        # 229 places read; 16 have no visit since 2020 or go by name
        self.assertEqual(len({(r['name'], r['address']) for r in records}), 213)
        self.assertEqual(Counter(r['risk_score'] for r in records), Counter({95: 262, 85: 108, 75: 13, 65: 3}))
        for r in records:
            self.assertIsNone(r['original_score'])
            self.assertEqual(r['results'], 'Grade ' + {95: 'A', 85: 'B', 75: 'C', 65: 'D'}[r['risk_score']])
            self.assertEqual((r['city'], r['state'], r['metro']), ('Longview', 'TX', ''))
            self.assertEqual(r['violations'], [])
            self.assertEqual(r['source'], dp.LGV_SOURCE)
            self.assertEqual(r['source_url'], dp.LGV_PAGE)
            self.assertGreaterEqual(r['inspection_date'], dp.LGV_HISTORY_START)
        self.assertEqual(len({r['source_id'] for r in records}), len(records))
        dates = [r['inspection_date'] for r in records]
        self.assertEqual(dates, sorted(dates))
        # the folder listing names the reports; both are read in one session
        self.assertIn(FILE_URL.format(1244447), asked)
        self.assertIn(FILE_URL.format(1163114), asked)

    def test_weekly_row_at_a_monthly_place_takes_its_name_and_address(self):
        records, _ = _run()
        ljs = [r for r in records if r['name'] == "Long John Silver's"]
        self.assertTrue(ljs)
        self.assertEqual({(r['address'], r['zip']) for r in ljs}, {('209 W Loop 281', '75605')})
        self.assertIn('2026-11-11', {r['inspection_date'] for r in ljs})
        # a weekly-only place ships in Longview with no ZIP
        canes = [r for r in records if r['name'] == 'Raising Canes']
        self.assertTrue(canes)
        self.assertEqual({r['zip'] for r in canes}, {''})
        self.assertEqual({r['inspection_type'] for r in canes}, {'Routine'})

    def test_store_departments_are_one_place_and_the_worse_letter_ships(self):
        records, _ = _run()
        store = [r for r in records if r['name'] == 'Fresh By Brookshires #803']
        days = [r['inspection_date'] for r in store]
        self.assertEqual(len(days), len(set(days)))
        self.assertIn('Yummi Sushi @ Brookshire #803', {r['name'] for r in records})

    def test_kinds(self):
        records, _ = _run()
        kinds = {r['name']: r.get('facility_kind') for r in records}
        self.assertEqual(kinds['Pine Tree Primary'], 'school')
        self.assertEqual(kinds['Longview High School'], 'school')
        self.assertEqual(kinds['Arabella Independent Living'], 'senior')
        self.assertEqual(kinds["Ocean's Behavioral"], 'hospital')
        self.assertIsNone(kinds["Applebee's Neighborhood Grill And Bar"])

    def test_window_rereads_and_never_starts_later(self):
        records, _ = _run(since='2026-11-01')
        floor = (datetime.now() - timedelta(days=dp.LGV_REREAD_DAYS)).strftime('%Y-%m-%d')
        self.assertTrue(records)
        self.assertTrue(all(r['inspection_date'] >= min('2026-11-01', floor) for r in records))
        all_records, _ = _run()
        self.assertLess(len(records), len(all_records))

    def test_limit_keeps_the_newest(self):
        records, _ = _run(since=None, limit=5)
        self.assertEqual(len(records), 5)
        self.assertEqual(records[-1]['inspection_date'], '2026-11-12')

    def test_folder_listing_unreadable_falls_back_to_known_ids(self):
        with self.assertLogs(dp.log, level='WARNING') as cm:
            records, _ = _run(routes=_routes(folder=500))
        self.assertEqual(len(records), 386)
        self.assertTrue(any('did not name both reports' in m for m in cm.output))

    def test_missing_monthly_raises(self):
        with self.assertRaises(RuntimeError):
            _run(routes=_routes(monthly=404))
        with self.assertRaises(RuntimeError):
            _run(routes=_routes(monthly=b'<html>error</html>'))

    def test_missing_weekly_ships_the_monthly_alone(self):
        with self.assertLogs(dp.log, level='WARNING'):
            records, _ = _run(routes=_routes(weekly=404))
        self.assertTrue(records)
        self.assertNotIn('Raising Canes', {r['name'] for r in records})
        self.assertEqual(len(records), 386 - 12)          # the weekly visits the monthly lacks

    def test_too_few_places_raises(self):
        with self.assertRaises(RuntimeError):
            _run(LGV_MIN_PLACES=500)

    def test_unknown_letter_raises(self):
        real = dp._lgv_weekly

        def weekly_with_e(pages):
            return real(pages) + [('New Place', '1 Main St', 'E', '11/12/2026')]

        with mock.patch.object(dp, '_lgv_weekly', weekly_with_e):
            with self.assertRaises(RuntimeError):
                _run()

    def test_rows_that_do_not_read_raise_past_the_limit(self):
        real = dp._lgv_weekly

        def weekly_garbled(pages):
            return real(pages) + [('Place %d' % i, '%d Main St' % i, 'A', '13/45/2026') for i in range(20)]

        with mock.patch.object(dp, '_lgv_weekly', weekly_garbled):
            with self.assertRaises(RuntimeError):
                _run()

    def test_two_letters_for_one_visit_ship_the_worse(self):
        real = dp._lgv_weekly

        def weekly_dup(pages):
            # Applebee's 07/16/2026 is an A in the monthly report
            return real(pages) + [("APPLEBEE'S NEIGHBORHOOD GRILL AND BAR", '101 W LOOP 281', 'C', '07/16/2026')]

        with mock.patch.object(dp, '_lgv_weekly', weekly_dup):
            records, _ = _run()
        visit = [r for r in records if r['name'] == "Applebee's Neighborhood Grill And Bar"
                 and r['inspection_date'] == '2026-07-16']
        self.assertEqual(len(visit), 1)
        self.assertEqual(visit[0]['results'], 'Grade C')
        self.assertEqual(visit[0]['inspection_type'], 'Quarterly')


if __name__ == '__main__':
    unittest.main()
