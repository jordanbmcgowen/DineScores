"""North Carolina's cited items (2026-12-07): the inspection table's rows,
the report page each row's Violation Details postback leads to, and the
comment cleaner that keeps what the inspector saw. Captured fixtures only,
no network."""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import dinescores_pipeline as dp  # noqa: E402

FIX = os.path.join(os.path.dirname(__file__), 'fixtures', 'north_carolina')


def _read(name):
    with open(os.path.join(FIX, name), encoding='utf-8') as f:
        return f.read()


class TableTest(unittest.TestCase):
    def test_rows(self):
        table = dp._NcTable(60, '2026-09-18', '2026-09-18')
        table.page = _read('table_mecklenburg_2026-09-18.html')
        self.assertEqual(table._counts(), (1, 58, 1))
        rows = table.rows()
        self.assertEqual(len(rows), 58)
        self.assertEqual(rows[0], ('ctl00', ('2060024312', '2026-09-18', 100.0)))
        self.assertIn(('2060024392', '2026-09-18', 94.0), [key for _, key in rows])


class ReportTest(unittest.TestCase):
    def setUp(self):
        self.page = dp._nc_violation_page(_read('report_pizza_hut_788343.html'))

    def test_header_and_rows(self):
        self.assertEqual((self.page['name'], self.page['date'], self.page['score']),
                         ('PIZZA HUT # 788343', '2026-09-18', 94.0))
        self.assertEqual([r[0] for r in self.page['rows']], [3, 16, 38, 40, 41, 49, 51, 55])
        self.assertAlmostEqual(100 - sum(r[1] for r in self.page['rows']), 94.0)

    def test_lines_say_what_was_seen(self):
        lines = [dp._nc_line(item, title, comment) for item, _, title, comment in self.page['rows']]
        texts = [v[2] for v in lines]
        # the eight findings of the county's PDF report, in the inspector's words
        for words in ('employee health policy', 'sanitizer at 0ppm', 'flies around the kitchen',
                      'without hair covers', 'wiping cloths', 'soiled handles', 'water leak',
                      'heavy dust buildup on floors'):
            self.assertTrue(any(words in t for t in texts), words)
        for t in texts:
            self.assertNotRegex(t, r'\b\d-\d{3}\.\d+')          # no code citation
            self.assertNotRegex(t, r'\bshall\b')                # no rule text
            self.assertNotIn('For more information', t)
        self.assertEqual(lines[1][1], 'priority')               # sanitizer, printed (P)
        self.assertIn('Corrected during inspection: PIC replaced the solution', texts[4])

    def test_fill(self):
        rec = {'violations': []}
        dp._nc_fill(rec, 'https://public.cdpehs.com/x', self.page)
        self.assertEqual(rec['total_violations'], 8)
        self.assertEqual(rec['priority_violations'] + rec['priority_foundation_violations']
                         + rec['core_violations'], 8)
        self.assertEqual(rec['source_url'], 'https://public.cdpehs.com/x')


class _FakeTable:
    def report_url(self, ctl):
        return 'https://public.cdpehs.com/report'


class _FakeViewer:
    def __init__(self, text):
        self.text = text

    def get(self, url, timeout=None):
        class R:
            status_code = 200
        r = R()
        r.text = self.text
        return r


class ReadReportTest(unittest.TestCase):
    def rec(self, **kw):
        rec = {'inspection_date': '2026-09-18', 'original_score': 94.0, '_nc_name': 'PIZZA HUT # 788343'}
        rec.update(kw)
        return rec

    def test_match(self):
        got, why = dp._nc_read_report(_FakeTable(), 'ctl00', self.rec(), _FakeViewer(_read('report_pizza_hut_788343.html')))
        self.assertIsNone(why)
        self.assertEqual(len(got[1]['rows']), 8)

    def test_another_inspection_is_not_read(self):
        orig = dp.time.sleep
        dp.time.sleep = lambda s: None
        try:
            got, why = dp._nc_read_report(_FakeTable(), 'ctl00', self.rec(original_score=96.0),
                                          _FakeViewer(_read('report_pizza_hut_788343.html')))
        finally:
            dp.time.sleep = orig
        self.assertIsNone(got)
        self.assertEqual(why, 'the report is another inspection')

    def test_demerits_must_add_up(self):
        page = _read('report_pizza_hut_788343.html').replace('Final Score @ Grade</span></td><td><table', 'X', 1)
        self.assertIsNone(dp._nc_violation_page(page))
        text = _read('report_pizza_hut_788343.html')
        # drop one cited row: the rest no longer add up to 94
        i = text.index('INSPECTION_VIOLATIONTableControlRepeater_ctl07_')
        j = text.index('</tr>', i)
        cut = text[:text.rindex('<tr', 0, i)] + text[j + 5:]
        got, why = dp._nc_read_report(_FakeTable(), 'ctl00', self.rec(), _FakeViewer(cut))
        self.assertIsNone(got)
        self.assertEqual(why, 'demerits do not add up to the score')


def _full_weights(text, keep=None):
    """The fixture with each cited row's demerits replaced by its item's whole
    weight on the state form (Nash County's 2024-2025 reports), keeping only
    the rows whose item is in keep when given."""
    import re
    span = re.compile(r'(<span style="white-space:nowrap;">\s*)([^<]*)(</span>)')
    out, pos = [], 0
    for m in dp.NC_VIOL_ROW_RE.finditer(text):
        row = m.group(0)
        spans = list(span.finditer(row))
        item = int(spans[0].group(2))
        out.append(text[pos:m.start()])
        if keep is None or item in keep:
            d = spans[1]
            out.append(row[:d.start(2)] + str(dp.BNC_POINTS[item]) + row[d.end(2):])
        pos = m.end()
    out.append(text[pos:])
    return ''.join(out)


class FullWeightsTest(unittest.TestCase):
    rec = ReadReportTest.rec

    def test_item_weights_instead_of_points_are_read(self):
        text = _full_weights(_read('report_pizza_hut_788343.html'))
        page = dp._nc_violation_page(text)
        self.assertEqual([d for _, d, _, _ in page['rows']], [2, 3, 2, 1, 1, 1, 2, 1])
        got, why = dp._nc_read_report(_FakeTable(), 'ctl00', self.rec(), _FakeViewer(text))
        self.assertIsNone(why)
        self.assertEqual(len(got[1]['rows']), 8)

    def test_weights_short_of_the_points_lost_are_not_read(self):
        # items 3 and 16 weigh 5 together, less than the 6 points a 94 lost
        text = _full_weights(_read('report_pizza_hut_788343.html'), keep={3, 16})
        page = dp._nc_violation_page(text)
        self.assertEqual([r[0] for r in page['rows']], [3, 16])
        got, why = dp._nc_read_report(_FakeTable(), 'ctl00', self.rec(), _FakeViewer(text))
        self.assertIsNone(got)
        self.assertEqual(why, 'demerits do not add up to the score')


class CommentTest(unittest.TestCase):
    def text(self, item, comment, title='Some item'):
        return dp._nc_line(item, title, comment)[2]

    def test_title_and_tier_mark(self):
        line = dp._nc_line(22, 'Proper cold holding temperatures',
                           '3-501.16 (A) (2) Time / Temperature Control for Safety Food, Hot and Cold Holding (P) '
                           'The buttermilk used for breading chicken was cold holding at 47F. Time/temperature '
                           'control for safety food, cold holding shall be maintained at 41F or less. CDI: PIC '
                           'brought down the buttermilk to 38F.')
        self.assertEqual(line[1:], ['priority', 'The buttermilk used for breading chicken was cold holding at 47F. '
                                    'Corrected during inspection: PIC brought down the buttermilk to 38F.'])

    def test_colon_title(self):
        self.assertEqual(self.text(37, '3-302.12 - Food Storage Containers, Identified with Common Name of Food: '
                                       'Observed 1 container of flour that was not labeled with the name. Label all '
                                       'working containers of food (oils, spices, salts) except food that is easy to '
                                       'identify such as dry pasta.'),
                         'Observed 1 container of flour that was not labeled with the name.')

    def test_semicolon_tier_and_dashes(self):
        line = dp._nc_line(55, 'Physical facilities installed, maintained & clean',
                           '6-501.12; Core; The floors in walk in freezer and underneath cooking equipment are in '
                           'need of cleaning.- Physical facilities shall be kept clean.- Please clean facility')
        self.assertEqual(line[1:], ['core', 'The floors in walk in freezer and underneath cooking equipment are in '
                                            'need of cleaning.'])

    def test_dot_runs_and_repeat(self):
        self.assertEqual(self.text(55, '6-501.12 Cleaning, Frequency and Restrictions (C). . . .REPEAT. . . . .'
                                       'Physical facilities shall be cleaned as often as necessary to keep them '
                                       'clean. . . . . . .The establishment has food residue and debris building up '
                                       'on the floor. . . . . . .Monitor and clean as needed.'),
                         'The establishment has food residue and debris building up on the floor.')

    def test_links_and_contacts_never_ship(self):
        t = self.text(23, '3-501.17 Date mark/label all TCS foods that are ready-to-eat once opened. -Pf Multiple TCS '
                          'foods in prep cooler were not date marked. Please contact REHS Pat at (704) 555-0100 or '
                          'pat@example.gov with questions. For more information, please visit: www.mecknc.gov/x')
        self.assertEqual(t, 'Multiple TCS foods in prep cooler were not date marked.')

    def test_nothing_seen_falls_back(self):
        # instructions when nothing was seen
        self.assertEqual(self.text(55, '6-201.11 Floors, Walls and Ceilings - Cleanability (C) Clean repair floors '
                                       'walls ceilings as needed'),
                         'Clean repair floors walls ceilings as needed.')
        # rule text only: the item's title
        self.assertEqual(self.text(2, '2-102.12 - Certified Food Protection Manager: The PERSON IN CHARGE shall be a '
                                      'certified FOOD protection manager who has shown proficiency of required '
                                      'information through passing a test that is part of an ACCREDITED PROGRAM.',
                                   title='Certified Food Protection Manager'),
                         'Certified Food Protection Manager.')
        # the pest and sewage items never ship a rule sentence naming every pest
        self.assertEqual(self.text(38, '6-501.111 Keep the premises free of insects, rodents, and other pests.'),
                         'Insects, rodents, and animals not present')
        self.assertEqual(self.text(52, '5-402.11 Sewage shall be disposed through an approved facility.'),
                         'Wastewater properly disposed')

    def test_pest_item_keeps_what_was_seen(self):
        self.assertEqual(self.text(38, '6-501.111 Controlling Pests (Pf) Observed a dead roach near the 3-compartment '
                                       'sink. The PREMISES shall be maintained free of insects, rodents, and other '
                                       'pests.'),
                         'Observed a dead roach near the 3-compartment sink.')

    def test_plumbing_is_core_unless_backflow(self):
        self.assertEqual(dp._nc_line(51, 'Plumbing', 'Observed a leak at the hand sink.')[1], 'core')


if __name__ == '__main__':
    unittest.main()
