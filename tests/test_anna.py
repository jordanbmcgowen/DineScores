"""Anna TX: the City of Anna's Inspect2Go public portal, Burleson's software
(tests/test_burleson.py) with its own report layout: the date printed
M/D/YYYY under its label, a temperature table after the Final Comment, and
dompdf drawing the last word of a wrapped cell line as a run of its own.
Report fixtures (tests/fixtures/anna/report_<id>.json) are the PDF reader's
rows of real reports captured 2026-12-12, cut down to what the reader uses
(page 1's date and score, then everything from the Final Comment on: the
signature block with the person in charge's and the inspector's names is
left out). The listing is sixteen real rows of the portal's list, the
establishment pages two real ones without their scripts and styles."""
import json
import os
import re
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402

ROOT = os.path.join(os.path.dirname(__file__), '..')
FIX = os.path.join(os.path.dirname(__file__), 'fixtures', 'anna')


def _pages(rid):
    with open(os.path.join(FIX, f'report_{rid}.json'), encoding='utf-8') as f:
        return json.load(f)


def _text(name):
    with open(os.path.join(FIX, name), encoding='utf-8') as f:
        return f.read()


FAC = {'id': '30', 'name': 'Little Caesars Pizza', 'street': '813 W White St', 'city': 'Anna',
       'zip': '75409', 'kind': ''}


def _record(rid, fac=FAC):
    rep, why = dp._bur_read_pages(_pages(rid))
    if rep is None:
        return None, why, None
    rec, why = dp._bur_record(fac, (rep['date'], 'Routine', rid), rep, f'https://example.test/{rid}',
                              dp._ann_cfg())
    return rec, why, rep


def _lines(rec, tier=None):
    return [v[2] for v in rec['violations'] if tier is None or v[1] == tier]


class ReportTest(unittest.TestCase):

    def test_date_printed_under_its_label(self):
        _rec, why, rep = _record('940')
        self.assertEqual(why, '')
        self.assertEqual((rep['date'], rep['score']), ('2026-11-12', 94))
        _rec, _why, rep = _record('40')       # a 2021 report, the same layout
        self.assertEqual((rep['date'], rep['score']), ('2021-03-25', 98))

    def test_a_wrapped_line_s_last_word_stays_in_its_cell(self):
        # dompdf drew 'cans' and 'for credit' (the left cell's) where the
        # right cell's words start: they join the run they continue.
        rec, _why, rep = _record('940')
        self.assertEqual(rep['items'], {
            7: 'Moldy tomatoes in the walk-in cooler, shall discard.',
            11: 'Dented can if sliced green olives, shall return all damaged/dented cans for credit'})
        self.assertEqual([v[1] for v in rec['violations']], ['priority', 'priority'])
        rec, _why, rep = _record('935')
        self.assertEqual(rep['items'][3], 'Gravy in hot box at 126°F, shall rapidly reheat to 135F or '
                                          'discard within 4 hours of being 135F')
        self.assertEqual(rep['items'][10], 'Sanitizer in 3-bay sink at 10 ppm, shall follow manufacturing specs')

    def test_four_items_two_rows(self):
        _rec, _why, rep = _record('941')
        self.assertEqual(sorted(rep['items']), [9, 18, 21, 22])
        self.assertTrue(rep['items'][9].startswith('Food products were observed stored uncovered'))
        self.assertTrue(rep['items'][18].startswith('Chemicals were observed stored outside'))

    def test_the_city_s_score_ships(self):
        rec, _why, _rep = _record('642')
        self.assertEqual((rec['risk_score'], rec['original_score']), (79, 79))
        self.assertEqual(len(rec['violations']) - len(_lines(rec, 'note')), 12)
        self.assertEqual((rec['source'], rec['source_id'], rec['metro'], rec['city']),
                         (dp.ANN_SOURCE, 'anna_642', 'DFW', 'Anna'))

    def test_praise_under_an_item_is_no_citation(self):
        # '28: VERY GOOD.' on a 97: item 10 (3 points) is the deduction.
        rec, _why, rep = _record('934')
        self.assertEqual(rep['items'][28], 'VERY GOOD.')
        self.assertEqual([v[2][:3] for v in rec['violations'] if v[0] != 'note'], ['10:'])
        self.assertFalse(any('VERY GOOD' in t for t in _lines(rec)))

    def test_a_100_s_words_are_notes(self):
        # Nothing was marked out on a 100: the words under item 28 are advice.
        rec, _why, _rep = _record('476')
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'],
                          rec['core_violations'], rec['total_violations']), (0, 0, 0, 0))
        # ('Great Job!' is too short to keep as a note)
        self.assertEqual(_lines(rec, 'note'), [
            '28: Just remember to have the expiration date when repackaging food that is stored in the '
            'freezer or cooler.'])

    def test_cos_alone_ships_the_item_title(self):
        rec, _why, rep = _record('610')
        self.assertEqual(rep['items'][42], 'COS')
        self.assertIn('42: Non-food contact surfaces clean. Corrected on site.', _lines(rec))
        # WinAnsi quotes come out as quotes
        self.assertIn('28: Items observed in the “grab and go” cooler available to the public both '
                      'expired and not properly date marked / missing date markings.', _lines(rec))

    def test_standard_closing_sentences_are_not_notes(self):
        for rid in ('40', '610', '642', '476'):
            rec, _why, _rep = _record(rid)
            notes = ' '.join(_lines(rec, 'note'))
            self.assertNotRegex(notes, r'(?i)available to (?:the )?public|see comment', rid)
        rec, _why, _rep = _record('642')
        self.assertEqual(_lines(rec, 'note'), ['RE-INSPECTION will be conducted at a later date.'])

    def test_the_kind_of_kitchen_ships(self):
        rec, _why, _rep = _record('476', dict(FAC, name='Judith L Harlow', kind='school'))
        self.assertEqual(rec['facility_kind'], 'school')
        self.assertEqual(dp.record_facility_kind(rec), 'school')


class ListingTest(unittest.TestCase):

    def setUp(self):
        self.facs, self.skipped = dp._bur_facilities(dp._bur_listing(_text('listing.html')), dp._ann_cfg())
        self.by_id = {f['id']: f for f in self.facs}

    def test_the_town_comes_off_the_end_of_a_name(self):
        self.assertEqual(self.by_id['43']['name'], 'Starbucks')               # 'Starbucks Anna'
        self.assertEqual(self.by_id['51']['name'], 'Whataburger')
        self.assertEqual(self.by_id['4']['name'], 'Anna Kids Academy')         # it starts the name

    def test_one_business_at_one_address_is_one_name(self):
        # "Children's Lighthouse" (the newest row) and "... of Anna" twice
        self.assertEqual({self.by_id[i]['name'] for i in ('277', '124', '104')}, {"Children's Lighthouse"})

    def test_kinds(self):
        self.assertEqual({self.by_id[i]['kind'] for i in ('277', '124', '104', '4', '74')}, {'childcare'})
        self.assertEqual(self.by_id['71']['kind'], 'school')                    # Judith L Harlow
        self.assertEqual(self.by_id['43']['kind'], '')

    def test_left_out(self):
        for fid in ('58',     # an HOA pool
                    '129',    # the City's splash pad
                    '50',     # Walmart's fuel station
                    '5',      # Grace Place, the food pantry
                    '385'):   # a vendor from another town
            self.assertNotIn(fid, self.by_id, fid)
        # a food truck typed with a Dallas ZIP stays on the list (no ZIP); its
        # M- permit keeps it out when its page is read
        self.assertEqual(self.by_id['134']['zip'], '')
        self.assertIn('6', self.by_id)                                         # Brookshire's ships
        self.assertIn('52', self.by_id)                                        # its sushi counter too

    def test_permit_type_on_the_establishment_page(self):
        self.assertEqual(dp._bur_permit_type(_text('facility_5.html')), 'F')
        self.assertEqual(dp._bur_permit_type(_text('facility_230.html')), 'M')
        self.assertEqual(dp._bur_permit_type('<html></html>'), '')
        self.assertEqual(dp._bur_visits(_text('facility_230.html')), [('2024-06-29', 'Routine', '451')])
        self.assertEqual(len(dp._bur_visits(_text('facility_5.html'))), 11)


class FetchTest(unittest.TestCase):

    def tearDown(self):
        dp._GROUP_STATUS.pop(dp.ANN_GROUP, None)
        dp._GROUP_NOTES.pop(dp.ANN_GROUP, None)
        dp._FRESHNESS_HOLDS.pop(dp.ANN_SOURCE, None)

    def _page(self, fid, permit, visits):
        rows = ''.join(
            f'<tr>\n<td align="left">{k + 1}</td>\n<td style="text-align: left;">{d}</td>\n'
            f'<td style="text-align: left;">\n{p}\n</td>\n<td>\n'
            f'<a href="https://1906.i2g20.com/food-inspection-pdf/{r}"\nclass="btn">View Pdf</a>\n</td>\n</tr>\n'
            for k, (d, p, r) in enumerate(visits))
        return (f'<span class="text-muted text-md">{permit}-{int(fid):05d}-21</span>'
                f'<table><tr><th>Inspection Date</th></tr>{rows}</table>')

    def _get(self, session, url, pdf=False, tries=3):
        self.asked.append(url)
        if url == dp.ANN_LIST_URL:
            return _text('listing.html')
        m = re.search(r'/food-inspection/(\d+)$', url)
        if m:
            fid = m.group(1)
            if fid == '43':
                return self._page(fid, 'F', [('11/12/2026', 'Routine', '940'), ('11/13/2026', 'Compliance', '9')])
            if fid == '30':
                return self._page(fid, 'M', [('11/05/2026', 'Routine', '935')])
            return self._page(fid, 'F', [])
        rid = re.search(r'/food-inspection-pdf/(\d+)$', url).group(1)
        return f'%PDF-{rid}'.encode()

    def test_fetch(self):
        self.asked = []
        rows = lambda pdf: _pages(pdf.decode()[5:])  # noqa: E731
        listing = _text('listing.html') + (
            '<tr><td>1</td><td style="text-align: left">Little Caesars Pizza</td><td style="text-align: left">'
            '813 W White St, Anna, TX, 75409</td><td>'
            '<a href="https://1906.i2g20.com/view-inspection/food/30" class="btn">View</a></td></tr>')
        get = lambda s, url, pdf=False, tries=3: listing if url == dp.ANN_LIST_URL else self._get(s, url, pdf)  # noqa
        with mock.patch.object(dp, '_bur_get', get), \
                mock.patch.object(dp, '_oc_pdf_text_rows', rows), \
                mock.patch.object(dp, 'ANN_MIN_FACILITIES', 5), \
                mock.patch.object(dp, 'ANN_REREAD_DAYS', 0), \
                mock.patch.object(dp, '_past_deadline', lambda: False), \
                mock.patch.dict(os.environ, {'BACKFILL_UNTIL_DATE': ''}):
            recs = dp.fetch_anna(since_date='2026-01-01')
        self.assertEqual([(r['name'], r['inspection_date'], r['risk_score'], r['source_id']) for r in recs],
                         [('Starbucks', '2026-11-12', 94, 'anna_940')])
        pdfs = [u for u in self.asked if 'pdf' in u]
        self.assertEqual(pdfs, ['https://1906.i2g20.com/food-inspection-pdf/940'])   # not the M- permit's
        self.assertNotIn(dp.ANN_GROUP, dp._GROUP_STATUS)


class WiringTest(unittest.TestCase):

    def test_sunday_refresh_reads_it(self):
        with open(os.path.join(ROOT, '.github', 'workflows', 'refresh-data.yml')) as f:
            text = f.read()
        self.assertIn('anna', re.search(r'SUNDAY="([^"]*)"', text).group(1).split())

    def test_city_score_is_never_rescored(self):
        self.assertIn(dp.ANN_SOURCE, jev_reader.SOURCE_TIER_SOURCES)

    def test_slug(self):
        with open(os.path.join(ROOT, 'dinescores_pipeline.py')) as f:
            self.assertIn("(('anna',), ANN_GROUP, fetch_anna)", f.read())

    def test_burleson_keeps_its_own_portal(self):
        self.assertEqual((dp._bur_cfg()['group'], dp._bur_cfg()['id_prefix']), (dp.BUR_GROUP, 'burleson'))
        self.assertEqual(dp._ann_cfg()['source'], 'City of Anna Health Services')


class JoinRunsTest(unittest.TestCase):

    def test_a_run_that_starts_where_the_last_ends_joins_it(self):
        w = dp._i2g_width('Dented can if sliced green olives, shall return all damaged/dented ')
        page = [[(368.0, 53.8, False, 'Dented can if sliced green olives, shall return all damaged/dented '),
                 (368.0, 53.8 + w, False, 'cans')]]
        self.assertEqual([[t[3] for t in row] for row in dp._i2g_join_runs([page])[0]],
                         [['Dented can if sliced green olives, shall return all damaged/dented cans']])

    def test_a_cell_gap_does_not_join(self):
        w = dp._i2g_width('Moldy tomatoes in the walk-in cooler, shall discard. ')
        page = [[(359.0, 53.8, False, 'Moldy tomatoes in the walk-in cooler, shall discard. '),
                 (359.0, 53.8 + w + 9.0, False, 'for credit')]]
        self.assertEqual(len(dp._i2g_join_runs([page])[0][0]), 2)


if __name__ == '__main__':
    unittest.main()
