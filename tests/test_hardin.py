"""Tests for Hardin County Health Services' monthly inspection reports. No
network and no saved file: each report is built here as a small PDF drawn the
way the county's are (one run per line, paragraphs of free text, en dashes
between name, street and town, bullets in some months), with made-up places
and a made-up staff block. The county's own reports end with its staff's
names, titles and e-mail addresses, so none is kept."""
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402


def _esc(text):
    return text.replace('\\', '\\\\').replace('(', '\\(').replace(')', '\\)').encode('cp1252')


def _report_pdf(pages):
    """A report. pages: [[(x, y, text)]], y counted down from the top."""
    objs = [
        (1, b'<< /Type /Catalog /Pages 2 0 R >>'),
        (2, b'<< /Type /Pages /Kids [%s] /Count %d >>'
            % (b' '.join(b'%d 0 R' % (10 + 2 * i) for i in range(len(pages))), len(pages))),
        (5, b'<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica /Encoding /WinAnsiEncoding >>'),
    ]
    for i, rows in enumerate(pages):
        content = b''
        for x, y, text in rows:
            content += b'BT\n/F1 12 Tf\n1 0 0 1 %.2f %.2f Tm\n(%s) Tj\nET\n' % (x, 760 - y, _esc(text))
        objs.append((10 + 2 * i, b'<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents %d 0 R '
                                 b'/Resources << /Font << /F1 5 0 R >> >> >>' % (11 + 2 * i)))
        objs.append((11 + 2 * i, b'<< /Length %d >>\nstream\n%s\nendstream' % (len(content), content)))
    out = b'%PDF-1.7\n'
    for num, obj in objs:
        out += b'%d 0 obj\n%s\nendobj\n' % (num, obj)
    return out + b'trailer\n<< /Root 1 0 R >>\n%%EOF\n'


def _paragraphs(y, paragraphs, x=36):
    """Rows for paragraphs of wrapped lines, 14 points apart, a blank line
    between paragraphs. A paragraph is [line, ...] or [(x, line), ...]."""
    rows = []
    for para in paragraphs:
        for line in para:
            lx, text = line if isinstance(line, tuple) else (x, line)
            rows.append((lx, y, text))
            y += 14
        y += 16
    return rows, y


AUGUST, _ = _paragraphs(40, [
    ['Hardin County Health Inspections'],
    ['August 2026'],
    ['Fable Grill – 100 Oak St., Lumberton – Earned a score of 94. Cooler door gasket',
     'is torn. No date labels on foods in the walk in cooler.'],
    ['Pine Tree Diner (Re-Inspection) – 200 Main St., Silsbee, TX – Earned a score of 97.'],
    ['Gals Grill - 12895 Batson Prairie Rd., Batson, TX – Scored a 98 - No labels were used.'],
    ['Brook Foods – produce dept - 100 – meat dept 100 - 285 Hwy 105, Sour Lake - all',
     'specifications were met – earned a perfect score of 100'],
    ['Dollar General #1 – 300 Hwy 96, Silsbee – Earned a score of 100.'],
    ['Church’s Chicken – 795 S. Main, Lumberton – Earned a score of 96. Floors under the',
     'fryers need to be cleaned.'],
    ['Sunny Donuts – 300 Pine St., Kountze – Earned a score of 91.',
     (54, '• Observed no soap at the hand sink.'),
     (54, '• Observed live roaches under the prep table.'),
     (54, '• A reinspection was conducted at a later date and earned a score of 99.')],
    ['Corner Mart – 400 Elm St., Kountze – Imminent Health Hazard Closure',
     (54, '• Rodent droppings observed on shelves in the kitchen.')],
    ['Taco Truck Tres – 500 Hwy 69, Kountze – Earned a score of 100.'],
    ['Pat Example, Sanitarian', 'Health Services', 'pat.example@example.org', '(409) 555-0100'],
])
# September: the paragraphs are bullets; one paragraph runs onto page 2, whose
# bullets sit further left than page 1's (two layouts in one report).
SEPT_1, _ = _paragraphs(40, [
    ['Hardin County Health Inspections'],
    ['September 2026'],
    [(36, '• Fable Grill - all specifications met – earned a perfect score of 100')],
    [(36, '• Pine Tree Diner – 200 Main St, Silsbee – cooling down foods incorrectly, no'),
     (54, 'thermometers in the coolers, ice machine with black substance inside,')],
])
SEPT_2, _ = _paragraphs(40, [
    [(54, 'wiping cloths not held in sanitizer – earned a score of 88'),
     (36, '• Oak Cafe – 800 Elm St., Silsbee – thermometers were missing in the cooler'),
     (54, '– earned a score of 95'),
     (22, '• Lake Burgers – 900 Hwy 105, Sour Lake – no sanitizer test kit – earned a'),
     (40, 'score of 93')],
])
REPORTS = {
    '/upload/page/0130/Food Inspections August 2026 Example.pdf': _report_pdf([AUGUST]),
    '/upload/page/0130/Food Inspections September2026 Example.pdf': _report_pdf([SEPT_1, SEPT_2]),
}
PAGE = ('<p><a href="/upload/page/0130/HCHS Food Establishment Permit Application.pdf">Permit</a></p>'
        + ''.join(f'<p><a href="{p}">Report</a></p>' for p in REPORTS)
        # the same month linked twice
        + '<p><a href="https://www.hardincountytx.gov/upload/page/0130/Food%20Inspections%20August%202026'
          '%20Example.pdf">August again</a></p>'
        + ''.join(f'<p><a href="/upload/page/0130/Food Inspections {m} 2025 Old.pdf">x</a></p>'
                  for m in ('January', 'February', 'March', 'April', 'May')))


def _fetch(since='2026-08-01', **kw):
    def get(session, url, binary=False):
        if url == dp.HDN_PAGE:
            return PAGE
        path = dp.urllib_unquote(url[len(dp.HDN_BASE):])
        return REPORTS.get(path)
    with mock.patch.object(dp, '_hdn_get', get), mock.patch.object(dp, '_set_group_status') as status, \
            mock.patch.object(dp, '_hold_freshness') as hold:
        recs = dp.fetch_hardin(since_date=since, **kw)
    return recs, status, hold


class HardinReportsTest(unittest.TestCase):
    def test_links(self):
        reports = dp._hdn_reports(PAGE)
        months = [m for _u, m in reports]
        self.assertEqual(months.count('2026-08'), 1)
        self.assertIn('2026-09', months)
        self.assertNotIn('', months)
        self.assertEqual(len(reports), 7)                      # the application is not a report
        self.assertTrue(all(u.startswith(dp.HDN_BASE + '/upload/page/0130/') and ' ' not in u
                            for u, _m in reports))

    def test_records(self):
        recs, status, _hold = _fetch()
        by = {}
        for r in recs:
            by.setdefault(r['name'], []).append(r)
        status.assert_not_called()
        # the dollar store, the food truck and the staff block ship nothing
        self.assertNotIn('Dollar General #1', by)
        self.assertFalse(any('Truck' in n for n in by))
        self.assertFalse(any('example' in str(r).lower() or '555' in str(r) for r in recs))
        # month-only dates, the county's score, the page as the record
        fable = sorted(by['Fable Grill'], key=lambda r: r['inspection_date'])
        self.assertEqual([r['inspection_date'] for r in fable], ['2026-08-31', '2026-09-30'])
        self.assertEqual([r['risk_score'] for r in fable], [94, 100])
        self.assertEqual(fable[0]['violations'][0][2], 'Cooler door gasket is torn.')
        self.assertEqual(len(fable[0]['violations']), 2)
        # a paragraph with no street takes the street of the one place of its name
        self.assertEqual({(r['address'], r['city'], r['zip']) for r in fable}, {('100 Oak St', 'Lumberton', '77657')})
        self.assertTrue(all(r['source_url'] == dp.HDN_PAGE and r['state'] == 'TX' for r in recs))

    def test_reinspection_and_one_place(self):
        recs, _s, _h = _fetch()
        pine = sorted((r for r in recs if r['name'].startswith('Pine Tree')), key=lambda r: r['inspection_date'])
        self.assertEqual({r['name'] for r in pine}, {'Pine Tree Diner'})
        self.assertEqual(len({dp.make_restaurant_id(r['name'], r['address'], r['city']) for r in pine}), 1)
        self.assertEqual([r['inspection_type'] for r in pine], ['Re-Inspection', 'Routine'])
        self.assertEqual(pine[1]['risk_score'], 88)
        self.assertGreaterEqual(len(pine[1]['violations']), 3)

    def test_street_with_a_town_name(self):
        recs, _s, _h = _fetch()
        gals = [r for r in recs if r['name'] == 'Gals Grill']
        self.assertEqual([(r['address'], r['city'], r['risk_score']) for r in gals],
                         [('12895 Batson Prairie Rd', 'Batson', 98)])

    def test_departments_are_not_places(self):
        recs, _s, _h = _fetch()
        brook = [r for r in recs if r['name'].startswith('Brook')]
        self.assertEqual([(r['name'], r['address'], r['city'], r['risk_score']) for r in brook],
                         [('Brook Foods', '285 Hwy 105', 'Sour Lake', 100)])

    def test_church_s_chicken_ships(self):
        recs, _s, _h = _fetch()
        self.assertTrue(any(r['name'] == 'Church’s Chicken' for r in recs))

    def test_bullets_and_a_later_reinspection(self):
        recs, _s, _h = _fetch()
        sunny = sorted((r for r in recs if r['name'] == 'Sunny Donuts'), key=lambda r: r['risk_score'])
        self.assertEqual([(r['inspection_type'], r['risk_score']) for r in sunny],
                         [('Routine', 91), ('Re-Inspection', 99)])
        lines = [v[2] for v in sunny[0]['violations']]
        self.assertEqual(lines, ['Observed no soap at the hand sink.', 'Observed live roaches under the prep table.'])
        self.assertEqual(sunny[1]['violations'], [])
        self.assertNotEqual(sunny[0]['source_id'], sunny[1]['source_id'])

    def test_closure_is_an_f(self):
        recs, _s, _h = _fetch()
        mart = [r for r in recs if r['name'] == 'Corner Mart']
        self.assertEqual(len(mart), 1)
        self.assertEqual(mart[0]['risk_score'], dp.VERDICT_FAIL_RISK_CAP)
        self.assertIsNone(mart[0]['original_score'])
        self.assertEqual(mart[0]['results'], 'Closed')
        self.assertEqual([v[2] for v in mart[0]['violations']], ['Rodent droppings observed on shelves in the kitchen.'])

    def test_a_door_closure_is_not_a_closure(self):
        p, _why = dp._hdn_parse({'head': ['Oak Cafe – 800 Elm St., Silsbee – gasket worn, not allowing '
                                           'proper closure – earned a score of 93'], 'finds': [], 'subs': []})
        self.assertFalse(p['closed'])

    def test_two_layouts_on_one_page(self):
        recs, _s, _h = _fetch()
        names = {r['name']: r for r in recs if r['inspection_date'] == '2026-09-30'}
        self.assertEqual(names['Oak Cafe']['risk_score'], 95)
        self.assertEqual(names['Lake Burgers']['risk_score'], 93)
        self.assertEqual(names['Lake Burgers']['city'], 'Sour Lake')
        self.assertFalse(any('Oak Cafe' in v[2] for r in recs for v in r['violations']))

    def test_window(self):
        recs, _s, _h = _fetch(since='2026-09-01')
        self.assertEqual({r['inspection_date'] for r in recs}, {'2026-09-30'})
        # a paragraph that prints no street takes it from the months read:
        # September's Fable Grill alone has none to take, so it ships nothing
        self.assertFalse(any(r['name'] == 'Fable Grill' for r in recs))

    def test_unread_report_holds(self):
        def get(session, url, binary=False):
            return PAGE if url == dp.HDN_PAGE else None
        with mock.patch.object(dp, '_hdn_get', get), mock.patch.object(dp, '_set_group_status') as status, \
                mock.patch.object(dp, '_hold_freshness') as hold:
            recs = dp.fetch_hardin(since_date='2026-08-01')
        self.assertEqual(recs, [])
        self.assertTrue(hold.called)
        self.assertEqual(status.call_args[0][1], 'error')

    def test_too_few_links_raises(self):
        with mock.patch.object(dp, '_hdn_get', lambda s, u, binary=False: '<p>nothing</p>'):
            with self.assertRaises(RuntimeError):
                dp.fetch_hardin(since_date='2026-08-01')

    def test_street_key(self):
        self.assertEqual(dp._hdn_street_key('133A N. LHS Dr'), dp._hdn_street_key('133 A N LHS Dr'))
        self.assertEqual(dp._hdn_street_key('285 Highway 105'), dp._hdn_street_key('285 Hwy 105'))
        self.assertIsNone(dp._hdn_street_key(''))


if __name__ == '__main__':
    unittest.main()
