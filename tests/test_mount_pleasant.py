"""Tests for the City of Mount Pleasant, TX score lists. No network and no
saved file: each list is built here as a small PDF drawn the way the city's
Excel prints are (one Tj run per cell, a row's four cells on one baseline),
with made-up places at made-up addresses."""
import os
import sys
import unittest
from datetime import datetime, timedelta
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402


def _esc(text):
    return text.replace('\\', '\\\\').replace('(', '\\(').replace(')', '\\)').encode('latin-1')


def _list_pdf(rows, header=True):
    """A score list: rows [(name, address, score, date)] or [cells] drawn
    top-down, 14 points apart, cells at x 30 / 220 / 430 / 480."""
    xs = (30, 220, 430, 480)
    lines = ([('Buisness Name', 'Address', 'Score', 'Last Inspection Date')] if header else []) + list(rows)
    content = b''
    for i, cells in enumerate(lines):
        y = 740 - 14 * i
        for x, text in zip(xs, cells):
            content += b'BT\n/F1 9 Tf\n1 0 0 1 %d %d Tm\n(%s) Tj\nET\n' % (x, y, _esc(text))
    objs = [
        (1, b'<< /Type /Catalog /Pages 2 0 R >>'),
        (2, b'<< /Type /Pages /Kids [10 0 R] /Count 1 >>'),
        (5, b'<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica /Encoding /WinAnsiEncoding >>'),
        (10, b'<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents 11 0 R '
             b'/Resources << /Font << /F1 5 0 R >> >> >>'),
        (11, b'<< /Length %d >>\nstream\n%s\nendstream' % (len(content), content)),
    ]
    out = b'%PDF-1.7\n'
    for num, obj in objs:
        out += b'%d 0 obj\n%s\nendobj\n' % (num, obj)
    return out + b'trailer\n<< /Root 1 0 R >>\n%%EOF\n'


def _day(days_ago):
    return (datetime.now() - timedelta(days=days_ago)).strftime('%m/%d/%Y')


def _iso(days_ago):
    return (datetime.now() - timedelta(days=days_ago)).strftime('%Y-%m-%d')


class RowsTest(unittest.TestCase):
    def test_reads_rows_and_skips_the_header(self):
        pdf = _list_pdf([("Joe's Diner", '101 N Main St  Mount Pleasant, TX 75455-1234', '96', '02/12/2026'),
                         ('Taco Hut', '202 W 1st St   TX', '100', '3/5/2026')])
        rows, unread = dp._mtp_rows(pdf)
        self.assertEqual(unread, [])
        self.assertEqual(rows[0], ["Joe's Diner", '101 N Main St  Mount Pleasant, TX 75455-1234', '96', '02/12/2026'])
        self.assertEqual(rows[1][0], 'Taco Hut')

    def test_a_row_that_is_not_four_cells_is_unread(self):
        pdf = _list_pdf([('Taco Hut', '202 W 1st St   TX', '100')])
        rows, unread = dp._mtp_rows(pdf)
        self.assertEqual(rows, [])
        self.assertEqual(len(unread), 1)


class AddressTest(unittest.TestCase):
    def test_town_zip_and_outside(self):
        self.assertEqual(dp._mtp_address('2506 W Ferguson Rd  Mount Pleasant, TX 75455-2942'),
                         ('2506 W Ferguson Rd', '75455', True))
        self.assertEqual(dp._mtp_address('666 S Jefferson   TX'), ('666 S Jefferson', '', True))
        self.assertEqual(dp._mtp_address('601 S. Jefferson Suite 100 Mount Pleasant, TX 75455'),
                         ('601 S. Jefferson Suite 100', '75455', True))
        self.assertEqual(dp._mtp_address('1000 Pilgrim St Mt Pleasant TX 75455'), ('1000 Pilgrim St', '75455', True))
        self.assertFalse(dp._mtp_address('123 Main St  Pittsburg, TX 75686')[2])
        self.assertEqual(dp._mtp_address('no state here'), ('', '', False))


class NameTest(unittest.TestCase):
    def test_store_counters(self):
        self.assertEqual(dp._mtp_name('Wal-Mart Deli'), ('Walmart', 'Deli', None))
        self.assertEqual(dp._mtp_name('Wal-Mart Store'), ('Walmart', '', None))
        self.assertEqual(dp._mtp_name('Brookshire Grocery/Meat Store'), ("Brookshire's", 'Grocery', None))
        self.assertEqual(dp._mtp_name('Super 1 Food- Bakery'), ('Super 1 Foods', 'Bakery', None))
        self.assertEqual(dp._mtp_name('Super Bueno-Taqueria'), ('Super Bueno', 'Taqueria', None))
        # A bakery or deli that is not a known store keeps its name
        self.assertEqual(dp._mtp_name('La Fe Bakery')[0], 'La Fe Bakery')
        self.assertEqual(dp._mtp_name("Jason's Deli")[0], "Jason's Deli")

    def test_brands_prefixes_and_abbreviations(self):
        self.assertEqual(dp._mtp_name('Subway @ Walmart - 37681')[0], 'Subway')
        self.assertEqual(dp._mtp_name('Subway-Total Stop')[0], 'Subway')
        self.assertEqual(dp._mtp_name('Tex Pac Group- Express Food Mart # 2')[0], 'Express Food Mart #2')
        self.assertEqual(dp._mtp_name("Arby's Rest")[0], "Arby's")
        self.assertEqual(dp._mtp_name('I Hop Rest')[0], 'IHOP')
        self.assertEqual(dp._mtp_name('McDonalds # 5927')[0], "McDonald's #5927")
        self.assertEqual(dp._mtp_name('Fruteria Dona Maty ( 605 N Jefferson)')[0], 'Fruteria Dona Maty')

    def test_location_tail_only_when_the_street_repeats_it(self):
        self.assertEqual(dp._mtp_name('Donuts Etc N Jefferson', '1024 N Jefferson Ave')[0], 'Donuts Etc')
        self.assertEqual(dp._mtp_name('Donuts Etc N Jefferson', '316 W Ferguson Rd')[0], 'Donuts Etc N Jefferson')

    def test_kinds(self):
        self.assertEqual(dp._mtp_name('Morrison Management Specialist'),
                         ('Titus Regional Medical Center', '', 'hospital'))
        self.assertEqual(dp._mtp_name('The Lodge of Mt Pleasant')[2], 'care')
        self.assertEqual(dp._mtp_name('Hospitality House')[2], 'care')
        self.assertEqual(dp._mtp_name('Mt Pleasant Meal Center')[2], 'senior')


class ShipsTest(unittest.TestCase):
    def _ships(self, raw):
        name, _dept, kind = dp._mtp_name(raw)
        return dp._mtp_ships(name, raw, kind)

    def test_left_out(self):
        for raw in ('Holiday Inn Express', 'Dollar General #3730', "Walgreen's Pharmacy",
                    'Titus County Jail', 'Chillz On Wheelz', 'La Parrilla Taco -Trailer',
                    'Creative Catering', "VVS-Pilgrim's Pride"):
            self.assertFalse(self._ships(raw)[0], raw)

    def test_shipped(self):
        self.assertEqual(self._ships('Mardi Gras Seafood & Catering')[:2], (True, ''))
        self.assertEqual(self._ships('The Lodge of Mt Pleasant'), (True, '', 'care'))
        self.assertEqual(self._ships('MPISD Annie Sims Elementary')[2], 'school')
        self.assertEqual(self._ships('Thai Lanna'), (True, '', None))

    def test_a_person_name_never_ships(self):
        with mock.patch.object(dp, 'MTP_PERSON_NAME_KEYS', frozenset(
                {dp.hashlib.sha256(b'janedoe').hexdigest()[:16]})):
            self.assertEqual(self._ships('Jane Doe')[:2], (False, "filed under a person's name"))


class FetchTest(unittest.TestCase):
    def _fetch(self, files, since=None, min_rows=1):
        def get(_session, url, binary=False):
            if not binary:
                return ''                                   # search page: fall back to MTP_FILES
            return files.get(int(url.rstrip('/').split('/')[-2]))
        with mock.patch.object(dp, '_mtp_get', side_effect=get), \
                mock.patch.object(dp, 'MTP_MIN_ROWS', min_rows), \
                mock.patch.object(dp, '_hold_window_start') as hold, \
                mock.patch.object(dp, '_set_group_status') as status, \
                mock.patch.object(dp, '_note_source_lag'):
            recs = dp.fetch_mount_pleasant(since_date=since)
        return recs, hold, status

    def test_both_lists(self):
        newest = _list_pdf([
            ('Cicis Pizza', '666 S Jefferson Ave Mount Pleasant TX 75455', '100', _day(30)),
            ('Wal-Mart Deli', '2311 S Jefferson Ave Mount Pleasant TX 75455', '95', _day(40)),
            ('Wal-Mart Bakery', '2311 S Jefferson Ave Mount Pleasant TX 75455', '100', _day(40)),
            ('Subway @ Walmart - 37681', '2311 S Jefferson Ave Mount Pleasant TX 75455', '94', _day(50)),
            ('Taco Hut', '202 W 1st St   TX', '88', _day(60)),
            ('Holiday Inn Express', '2306 Greenhill Rd Mount Pleasant TX 75455', '100', _day(60)),
            ('Future Typo Cafe', '9 E 2nd St   TX', '100', '12/31/2099'),
        ])
        older = _list_pdf([
            ("Ci Ci's Pizza", '666 S Jefferson   TX', '98', _day(300)),
            ('Taco Hut', '202 W 1st St   TX', '88', _day(60)),          # the same visit in both lists
            ('Taco Hut', '202 W 1st St   TX', '91', _day(200)),
        ])
        recs, hold, status = self._fetch({9880: newest, 1889: older})
        hold.assert_not_called()
        status.assert_not_called()
        got = sorted((r['name'], r['inspection_date'], r['risk_score'], r['inspection_type']) for r in recs)
        self.assertEqual(got, sorted([
            ('Cicis Pizza', _iso(30), 100, 'Inspection'),
            ('Cicis Pizza', _iso(300), 98, 'Inspection'),           # the older spelling takes the newest
            ('Walmart', _iso(40), 95, 'Inspection (Deli)'),
            ('Walmart', _iso(40), 100, 'Inspection (Bakery)'),
            ('Subway', _iso(50), 94, 'Inspection'),
            ('Taco Hut', _iso(60), 88, 'Inspection'),
            ('Taco Hut', _iso(200), 91, 'Inspection'),
        ]))
        cicis = [r for r in recs if r['name'] == 'Cicis Pizza']
        self.assertEqual({(r['address'], r['zip']) for r in cicis}, {('666 S Jefferson Ave', '75455')})
        walmart = [r for r in recs if r['name'] == 'Walmart']
        self.assertEqual(len({r['source_id'] for r in walmart}), 2)
        self.assertEqual(len({dp.make_restaurant_id(r['name'], r['address'], r['city']) for r in walmart}), 1)
        for r in recs:
            self.assertEqual((r['city'], r['state'], r['metro'], r['source']),
                             ('Mount Pleasant', 'TX', '', dp.MTP_SOURCE))
            self.assertEqual(r['original_score'], r['risk_score'])
            self.assertNotIn('_dept', r)

    def test_weekly_window(self):
        newest = _list_pdf([('Taco Hut', '202 W 1st St   TX', '88', _day(60)),
                            ('Taco Hut', '202 W 1st St   TX', '91', _day(500))])
        recs, _hold, _status = self._fetch({9880: newest, 1889: _list_pdf([])}, since=_iso(7))
        self.assertEqual([r['inspection_date'] for r in recs], [_iso(60)])   # MTP_REREAD_DAYS back

    def test_a_list_that_does_not_download_holds(self):
        newest = _list_pdf([('Taco Hut', '202 W 1st St   TX', '88', _day(60))])
        recs, hold, status = self._fetch({9880: newest})
        self.assertEqual(len(recs), 1)
        hold.assert_called_once()
        self.assertEqual(status.call_args[0][1], 'error')

    def test_no_list_at_all(self):
        recs, hold, status = self._fetch({})
        self.assertEqual(recs, [])
        hold.assert_called_once()
        self.assertEqual(status.call_args[0][1], 'error')

    def test_a_short_newest_list_raises(self):
        newest = _list_pdf([('Taco Hut', '202 W 1st St   TX', '88', _day(60))])
        with self.assertRaises(RuntimeError):
            self._fetch({9880: newest, 1889: _list_pdf([])}, min_rows=100)


if __name__ == '__main__':
    unittest.main()
