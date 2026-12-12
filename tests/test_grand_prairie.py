"""Tests for the Grand Prairie, TX fetcher (the city's letter-grade list on
grandprairie-tx.healthinspections.us: each place's latest inspection date
and letter, ten a page by first letter). No network: _citytbl_get is
mocked with pages built in the site's own markup (copied from a live page of
2026-12-12) around made-up places."""
import os
import sys
import unittest
from datetime import datetime, timedelta
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402

HEADER = """<html><body><table><tr><td> 41+ </td><td><strong> &nbsp;&nbsp;demerits</strong></td>
<td style="width:42px;"><strong>=</strong>&nbsp;&nbsp;F</td><td>Failing</td></tr></table>
<hr noshade="noshade" size="1" />
"""

ROW = """
							<b>{name}</b>
							<div style="color:#787851;font-size:11px;">
								<b>Cuisine Type:</b> {cuisine}
							</div>
							<div style="padding:2px;border-top:1px solid #EFEFEF;">
								<div style="margin-bottom:10px;padding-left:10px;">
									{street}   <br />
									{city}
									<div style="color:green;">
										Last Inspection Date: {date}<br />
										Last Inspection Score:
											{letter} <br />
									</div>
								</div>
							</div>
"""


def days_ago(n):
    return (datetime.now() - timedelta(days=n)).strftime('%m/%d/%Y')


def row(name, letter='A+', date=None, street='100 W MAIN ST', cuisine='American',
        city='GRAND PRAIRIE, TX 75050'):
    return {'name': name, 'letter': letter, 'date': date or days_ago(30), 'street': street,
            'cuisine': cuisine, 'city': city}


def page(letter, rows, total=None):
    if total == 0 or (total is None and not rows):
        return HEADER + 'No inspections were found.</body></html>'
    total = len(rows) if total is None else total
    body = ''.join(ROW.format(**r) for r in rows)
    return (HEADER + f'\n\t\t{total} facilities found\n\t\t\t\tstarting with "{letter}"\n'
            + '<div id="mainsearchcontainer"><div id="innersearchbox">' + body + '</div></div></body></html>')


def site(by_letter, totals=None):
    """A fake _citytbl_get answering ten rows a page for each letter."""
    totals = totals or {}
    calls = []

    def fake_get(url, label):
        calls.append(url)
        letter = url.split('letter=')[1].split('&')[0]
        start = int(url.split('start=')[1].split('&')[0])
        rows = by_letter.get(letter, [])
        return page(letter, rows[start - 1:start - 1 + dp.GPR_PAGE_ROWS], totals.get(letter, len(rows)))
    return fake_get, calls


class GrandPrairieTest(unittest.TestCase):
    def setUp(self):
        self.patches = [mock.patch.object(dp, 'GPR_DELAY', 0), mock.patch.object(dp, 'GPR_MIN_ROWS', 3),
                        mock.patch.object(dp, '_hold_window_start'), mock.patch.object(dp, '_note_source_lag'),
                        mock.patch.object(dp, '_set_group_status')]
        for p in self.patches:
            p.start()
        self.hold = dp._hold_window_start
        self.status = dp._set_group_status

    def tearDown(self):
        for p in self.patches:
            p.stop()

    def fetch(self, by_letter, totals=None, since=None, limit=None):
        fake, calls = site(by_letter, totals)
        with mock.patch.object(dp, '_citytbl_get', side_effect=fake):
            recs = dp.fetch_grand_prairie(since_date=since or '2020-01-01', limit=limit)
        return recs, calls

    def test_rows_scores_and_paging(self):
        s_rows = [row(f'SUSHI PLACE #{n}', street=f'{100 + n} S CARRIER PKWY STE {n}') for n in range(12)]
        by_letter = {'S': s_rows,
                     'B': [row('BLUE BONNET CAFE', 'B+', cuisine='Coffee Shop/Diner'),
                           row('BRISKET BARN', 'F', city='GRAND PRAIRIE, TX 75052')]}
        recs, calls = self.fetch(by_letter)
        self.assertEqual(len(recs), 14)
        self.assertEqual(sum('letter=S' in u for u in calls), 2)          # 12 rows, two pages
        by_name = {r['name']: r for r in recs}
        self.assertEqual(by_name['Blue Bonnet Cafe']['risk_score'], 88)
        self.assertEqual(by_name['Brisket Barn']['risk_score'], 59)
        self.assertEqual(by_name['Brisket Barn']['zip'], '75052')
        r = by_name['Sushi Place #3']
        self.assertEqual(r['risk_score'], 98)
        self.assertIsNone(r['original_score'])
        self.assertEqual(r['results'], 'Grade A+')
        self.assertEqual(r['city'], 'Grand Prairie')
        self.assertEqual(r['address'], '103 S Carrier Pkwy Ste 3')
        self.assertEqual(r['metro'], 'DFW')
        self.assertEqual(r['source'], dp.GPR_SOURCE)
        self.assertTrue(r['source_url'].startswith(dp.GPR_BASE + 'search.cfm?searchType=name&facility=SUSHI%20PLACE'))
        self.assertTrue(r['source_id'].startswith('gpr_'))

    def test_every_letter_is_asked(self):
        recs, calls = self.fetch({'A': [row('ALPHA TACOS'), row('ANOTHER TACO'), row('AVENUE CAFE')]})
        self.assertEqual(len(recs), 3)
        self.assertEqual(len(calls), len(dp.GPR_LETTERS))

    def test_listed_twice_ships_once_and_two_letters_are_two_reports(self):
        day = days_ago(20)
        by_letter = {'P': [row('PANADERIA LA ESTRELLA', 'A+', day, cuisine='Mexican'),
                           row('PANADERIA LA ESTRELLA', 'A', day, cuisine='Bakeries'),
                           row('PHO PALACE', 'A+', day, cuisine='Vietnamese'),
                           row('PHO PALACE', 'A+', day, cuisine='Asian')]}
        recs, _ = self.fetch(by_letter)
        self.assertEqual(len(recs), 3)
        estrella = sorted((r['source_id'], r['risk_score']) for r in recs if r['name'] == 'Panaderia La Estrella')
        self.assertEqual(len(estrella), 2)
        self.assertEqual({s for s, _ in estrella}, {estrella[0][0], estrella[0][0] + '_2'})

    def test_window_and_future_dates(self):
        by_letter = {'O': [row('OLD DINER', date='03/01/2023'), row('ON TIME CAFE'),
                           row('ODD DATE GRILL', date=(datetime.now() + timedelta(days=9)).strftime('%m/%d/%Y'))]}
        recs, _ = self.fetch(by_letter, since='2024-01-01')
        self.assertEqual([r['name'] for r in recs], ['On Time Cafe'])

    def test_names_left_out(self):
        by_letter = {'R': [row('RODEO SPORTS SERVICES', street='1600 LONE STAR PKWY'),
                           row('RIVERSIDE TACOS'), row('RIVERSIDE ELEMENTARY SCHOOL')]}
        recs, _ = self.fetch(by_letter)
        names = {r['name']: r for r in recs}
        self.assertNotIn('Rodeo Sports Services', names)
        self.assertEqual(names['Riverside Elementary School'].get('facility_kind'), 'school')

    def test_unknown_letter_raises(self):
        with self.assertRaises(RuntimeError):
            self.fetch({'Z': [row('ZESTY GRILL', 'E')]})

    def test_short_letter_is_held_and_red(self):
        recs, _ = self.fetch({'M': [row('MAIN STREET BBQ'), row('MESA GRILL')]}, totals={'M': 3})
        self.assertEqual(recs, [])
        self.hold.assert_called_once()
        self.assertEqual(self.hold.call_args.kwargs.get('key'), 'letter:M')
        self.status.assert_called_once()
        self.assertEqual(self.status.call_args.args[:2], (dp.GPR_GROUP, 'error'))

    def test_too_few_rows_raises(self):
        with self.assertRaises(RuntimeError):
            self.fetch({'Q': [row('QUICK BITE')]})

    def test_name_cleanup(self):
        self.assertEqual(dp._gpr_name("McDONALD'S #5120"), "McDonald's #5120")
        self.assertEqual(dp._gpr_name('SUBWAY/RAYA HOLDINGS, LP'), 'Subway')
        self.assertEqual(dp._gpr_name('TACO BELL/PIZZA HUT EXPRESS #1670'), 'Taco Bell/Pizza Hut Express #1670')
        self.assertEqual(dp._gpr_name("SMITH'S INC. dba Corner Donut"), 'Corner Donut')
        self.assertEqual(dp._gpr_name('The Sample Group, LLC dba: Bright Cafe'), 'Bright Cafe')
        self.assertEqual(dp._gpr_name('GOT NOODLES?, INC.'), 'Got Noodles?')
        self.assertEqual(dp._gpr_name('IHOP #1411'), 'IHOP #1411')

    def test_street_cleanup(self):
        self.assertEqual(dp._gpr_street('554 IH 20 WB In Target'), '554 IH 20 WB')
        self.assertEqual(dp._gpr_street('2602 W IH 20 WB Inside Corner Mart'), '2602 W IH 20 WB')
        self.assertEqual(dp._gpr_street('105 N CENTER ST 107 too'), '105 N Center St')
        self.assertEqual(dp._gpr_street('507 E MAIN ST STE 200 Suite 100'), '507 E Main St Ste 200')
        self.assertEqual(dp._gpr_street('1130  ARKANSAS  LN'), '1130 Arkansas Ln')


if __name__ == '__main__':
    unittest.main()
