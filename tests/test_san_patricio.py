"""San Patricio County TX: the monthly "Restaurant Scores" PDF its
Environmental Health page links, the Access report Bell and Victoria
counties print (Texas form, demerits). Every fixture here is synthetic: the
report is built below with the county's layout (positions, bold headings)
and made-up places."""
import collections
import os
import re
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402

ROOT = os.path.join(os.path.dirname(__file__), '..')


def _esc(text):
    return text.replace('\\', '\\\\').replace('(', '\\(').replace(')', '\\)').encode('latin-1')


def _pdf(pages):
    """[[(y, x, bold, text)] per page] -> a PDF the pipeline's reader reads."""
    out = [b'%PDF-1.4\n']
    page_nums = [5 + 2 * i for i in range(len(pages))]

    def obj(num, body):
        out.append(b'%d 0 obj\n' % num + body + b'\nendobj\n')
    obj(1, b'<< /Type /Catalog /Pages 2 0 R >>')
    obj(2, b'<< /Type /Pages /Kids [' + b' '.join(b'%d 0 R' % n for n in page_nums)
        + b'] /Count %d >>' % len(pages))
    obj(3, b'<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>')
    obj(4, b'<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica-Bold >>')
    for num, runs in zip(page_nums, pages):
        content = b''.join(b'BT /%s 9 Tf 1 0 0 1 %.2f %.2f Tm (%s) Tj ET\n'
                           % (b'F2' if bold else b'F1', x, y, _esc(text)) for y, x, bold, text in runs)
        obj(num, b'<< /Type /Page /Parent 2 0 R /Resources << /Font << /F1 3 0 R /F2 4 0 R >> >> '
                 b'/Contents %d 0 R >>' % (num + 1))
        obj(num + 1, b'<< /Length %d >>\nstream\n' % len(content) + content + b'\nendstream')
    out.append(b'trailer << /Root 1 0 R >>\n%%EOF\n')
    return b''.join(out)


HEADER = [
    (761.92, 36.93, False, 'San Patricio County Public Health Department'), (762.62, 515.97, False, '11/5/2026'),
    (747.02, 39.58, False, 'Inspections Between (inclusive):'), (746.92, 214.06, False, '10/1/2026 and 10/31/2026'),
    (745.86, 423.45, False, 'Follow up '),
    (733.86, 36.84, False, 'Establishment'), (733.86, 132.92, False, 'Type'), (733.86, 316.05, False, 'Score'),
    (733.86, 367.85, False, 'In / Out'), (734.46, 432.91, False, 'Reqd.'),
]


def _visit(y, name, street, date, kind, score, items=(), notes=()):
    """One establishment block: bold name and street, the visit row, the
    inspector's notes, then each cited item ('title  -   points')."""
    rows = [(y, 36.89, True, name), (y, 343.19, False, street),
            (y - 15.3, 45.53, True, date), (y - 15.3, 133.02, True, kind), (y - 14.3, 340.33, False, str(score))]
    at = y - 15.3
    for i, note in enumerate(notes):
        at = y - 27.1 - 9 * i
        rows.append((at, 39.98, False, note))
    at -= 25.2
    for title, points in (items or [('', '')]):
        rows.append((at, 63.95, False, f'{title}  -   {points}'))
        at -= 18.0
    return rows, at - 8.2


def _report():
    page, y = list(HEADER), 715.69
    page.append((y, 36.93, True, 'Aransas Pass'))
    y -= 24.7
    blocks = [
        ('Sample Seafood Shack', '100 Example Street 78336', '10/2/2026', 'Routine', 4,
         [('Proper Cold Holding temperature (41F/45F)', 3), ('Non-Food Contact surfaces clean', 1)], ()),
        ('Dollar General Store #0001', '200 Example Rd. 78336', '10/2/2026', 'Routine', 4,
         [('Proper disposition of returned, previously served, reconditioned', 3),
          ('Physical facilities installed, maintained, clean', 1)], ()),
    ]
    for name, street, date, kind, score, items, notes in blocks:
        rows, y = _visit(y, name, street, date, kind, score, items, notes)
        page += rows
    page.append((y, 36.93, True, 'Mathis'))
    y -= 24.7
    blocks = [
        ('Example Corner Store', '300 Sample Ave 78368', '10/15/2026', 'Permit', 0, (),
         ('Initial inspection. Restroom doors must be self closing.', 'Firm good to open')),
        ('Example MSHS Center', '400 Sample Blvd 78368', '10/28/2026', 'Routine', 0, (), ()),
        ('Sample Kindergarten Academy', '500 Example St. 78368', '10/28/2026', 'Complaint Followup', 0, (),
         ('Follow up on complaint of roaches:', 'No evidence of roaches seen.')),
        ('Mismatch Grill', '600 Sample Rd 78368', '10/12/2026', 'Routine', 9,
         [('Proper Hot Holding temperature (135F)', 3)], ()),
    ]
    for name, street, date, kind, score, items, notes in blocks:
        rows, y = _visit(y, name, street, date, kind, score, items, notes)
        page += rows
    page.append((39.37, 529.18, False, 'Page 1'))
    page2, y = list(HEADER), 715.69
    page2.append((y, 36.93, True, 'Taft'))
    y -= 24.7
    blocks = [
        ('Example Taqueria', '700 Example Hwy 78390', '10/6/2026', 'Routine', 26,
         [('No Evidence of Insect contamination, rodent / other animals', 1),
          ('Proper Cold Holding temperature (41F/45F)', 3),
          ('Hands cleaned and properly washed; Gloves used properly', 3),
          ('Food separated and & protected, prevented during food preparation', 3),
          ('Food contact surfaces and returnables; cleaned and sanitized', 3),
          ('Proper Date Marking and disposition', 2),
          ('Proper cooling method used; Equipment adequate to maintain proper temp', 2),
          ('Food and Non-food Contact surfaces cleanable, properly designed, and used', 2),
          ('Food handler / no unathorized persons / personnel', 2),
          ('Personal Cleanliness / eating, drinking, or tobacco use', 1),
          ('Approved thawing method', 1), ('Original container labeling (Bulk Food)', 1),
          ('Non-Food Contact surfaces clean', 1), ('Utensils, equipment, and linens; properly used, stored, dried '
                                                   'and handled', 1)], ()),
        ('Seaside Rehabilitation', '800 Example St. 78390', '10/16/2026', 'Routine', 0, (), ()),
        ('Example Fuel Stop #12', '900 Sample Hwy 78390', '10/13/2026', 'Routine', 3,
         [('Time as a Public Health Control; procedures & records', 3)], ()),
    ]
    for name, street, date, kind, score, items, notes in blocks:
        rows, y = _visit(y, name, street, date, kind, score, items, notes)
        page2 += rows
    # the county printed the last visit twice, the second time as another
    # visit row under the same establishment
    page2 += [(y + 2.6, 45.53, True, '10/13/2026'), (y + 2.6, 133.02, True, 'Routine'),
              (y + 3.6, 340.33, False, '3'),
              (y - 22.6, 63.95, False, 'Time as a Public Health Control; procedures & records  -   3')]
    page2.append((39.37, 529.18, False, 'Page 2'))
    return _pdf([page, page2])


PAGE = """<ul>
<li><a class="rtIn" href="/page/open/1297/0/Environmental-FoodEstReq.pdf" target="_blank">Plan Review for
Food Establishments</a></li>
<li><a class="rtIn" href="/page/open/1297/0/Temporary%20food%20establishment%20pamphlet.pdf"
target="_blank">Temporary Food Establishment Guide</a></li>
<li><span class="rtSp"></span><img src="/runtime/images/ico_pdf.png" alt="" class="rtImg" /><a class="rtIn"
href="/page/open/1297/0/2026%20October%20Newspaper%20Report.pdf" target="_blank">Restaurant Scores</a></li>
</ul>"""


class _Clean(unittest.TestCase):

    def tearDown(self):
        dp._GROUP_STATUS.pop(dp.SPC_GROUP, None)
        dp._GROUP_NOTES.pop(dp.SPC_GROUP, None)


class ReportTest(_Clean):

    def _read(self):
        skipped, unread = collections.Counter(), []
        recs, visits, period = dp._acr_records(dp.SPC_SITE, _report(), dp.SPC_PAGE, set(), skipped, unread)
        return recs, visits, period, skipped, unread

    def test_monthly_report(self):
        recs, visits, period, skipped, unread = self._read()
        self.assertEqual(period, ('2026-10-01', '2026-10-31'))
        self.assertEqual(len(visits), 9)      # the visit printed twice is read once
        names = sorted(r['name'] for r in recs)
        self.assertEqual(names, ['Example Fuel Stop #12', 'Example MSHS Center', 'Example Taqueria',
                                 'Sample Seafood Shack', 'Seaside Rehabilitation'])
        # a pre-opening 'Permit' visit and a complaint follow-up do not ship
        self.assertEqual(skipped['not a scored visit'], 2)
        self.assertEqual(skipped['not a restaurant by name'], 1)       # the dollar store
        fuel = next(r for r in recs if r['name'] == 'Example Fuel Stop #12')
        self.assertEqual((fuel['risk_score'], fuel['total_violations']), (97, 1))
        shack = next(r for r in recs if r['name'] == 'Sample Seafood Shack')
        self.assertEqual((shack['risk_score'], shack['original_score']), (96, 96))
        self.assertEqual((shack['city'], shack['zip'], shack['address']), ('Aransas Pass', '78336', '100 Example Street'))
        self.assertEqual(shack['source_url'], dp.SPC_PAGE)
        self.assertTrue(shack['source_id'].startswith('sanpatricio_'))
        self.assertEqual([v[1] for v in shack['violations']], ['priority', 'core'])

    def test_items_must_add_up_to_the_demerits(self):
        _recs, _visits, _period, _skipped, unread = self._read()
        self.assertEqual([(d, n) for d, n, _w, _u in unread], [('2026-10-12', 'Mismatch Grill')])

    def test_the_pest_item_title_is_no_f(self):
        recs, *_ = self._read()
        taco = next(r for r in recs if r['name'] == 'Example Taqueria')
        self.assertEqual(taco['risk_score'], 74)
        pest = [v for v in taco['violations'] if v[2].startswith('34:')]
        self.assertEqual(len(pest), 1)
        self.assertFalse(dp._text_forces_f(dp.build_violation_text([tuple(v) for v in taco['violations']])))


class FetchTest(_Clean):

    def test_links(self):
        self.assertEqual(dp._spc_links(PAGE),
                         ['https://www.sanpatriciocountytx.gov/page/open/1297/0/2026%20October%20Newspaper%20Report.pdf'])
        self.assertEqual(dp._spc_links('<a href="/page/open/1297/0/Fees.pdf">2026 Fees</a>'), [])

    def test_fetch_reads_the_linked_report_and_tags_kinds(self):
        pdf = _report()

        def get(_s, url, _delay, tries=3, pdf=False):
            return (_report_bytes if pdf else PAGE) if url else None
        _report_bytes = pdf
        with mock.patch.object(dp, '_acr_get', side_effect=get):
            recs = dp.fetch_san_patricio('2026-12-01')
        self.assertEqual(len(recs), 5)
        kinds = {r['name']: dp.record_facility_kind(r) for r in recs}
        self.assertEqual(kinds['Example MSHS Center'], 'childcare')
        self.assertEqual(kinds['Seaside Rehabilitation'], 'care')
        self.assertEqual(kinds['Sample Seafood Shack'], '')
        self.assertNotIn(dp.SPC_GROUP, dp._GROUP_STATUS)

    def test_a_report_that_does_not_download_turns_the_group_red(self):
        def get(_s, url, _delay, tries=3, pdf=False):
            return None if pdf else PAGE
        with mock.patch.object(dp, '_acr_get', side_effect=get):
            recs = dp.fetch_san_patricio('2026-12-01')
        self.assertEqual(recs, [])
        self.assertEqual(dp._GROUP_STATUS[dp.SPC_GROUP][0], 'error')

    def test_a_page_with_no_report_link_raises(self):
        with mock.patch.object(dp, '_acr_get', return_value='<p>No scores this month</p>'):
            with self.assertRaises(RuntimeError):
                dp.fetch_san_patricio('2026-12-01')


class WiringTest(unittest.TestCase):

    def test_sunday_refresh_reads_it(self):
        with open(os.path.join(ROOT, '.github', 'workflows', 'refresh-data.yml')) as f:
            text = f.read()
        self.assertIn('sanpatricio', re.search(r'SUNDAY="([^"]*)"', text).group(1).split())

    def test_county_score_is_never_rescored(self):
        self.assertIn(dp.SPC_SOURCE, jev_reader.SOURCE_TIER_SOURCES)

    def test_records_link_the_health_page_as_a_search_page(self):
        with open(os.path.join(ROOT, 'src', 'officialLink.js')) as f:
            self.assertTrue(f"'{dp.SPC_PAGE}'" in f.read())


if __name__ == '__main__':
    unittest.main()
