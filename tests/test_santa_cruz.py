"""Santa Cruz County CA (the county's Laserfiche document archive and its
EHS 224 report PDFs). Every fixture here is synthetic: the reports are built
below with the form's layout (positions, bold headings, marks) and made-up
places, and the pages are cut down to the elements the reader looks for."""
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402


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
        content = b''.join(b'BT /%s 9 Tf 1 0 0 1 %d %d Tm (%s) Tj ET\n'
                           % (b'F2' if bold else b'F1', x, y, _esc(text)) for y, x, bold, text in runs)
        obj(num, b'<< /Type /Page /Parent 2 0 R /Resources << /Font << /F1 3 0 R /F2 4 0 R >> >> '
                 b'/Contents %d 0 R >>' % (num + 1))
        obj(num + 1, b'<< /Length %d >>\nstream\n' % len(content) + content + b'\nendstream')
    out.append(b'trailer << /Root 1 0 R >>\n%%EOF\n')
    return b''.join(out)


CRIT_X = {'in': 25, 'no': 45, 'na': 60, 'maj': 270, 'min': 300, 'cos': 325}


def _header(name='TEST TAQUERIA', date='11/10/2026', address='100 SAMPLE ST, SANTA CRUZ CA 95060',
            element='1104'):
    return [
        (-40, 200, True, 'FOOD FACILITY OFFICIAL INSPECTION REPORT'),
        (-88, 25, True, 'DBA/FACILITY NAME'), (-88, 415, True, 'RECORD ID'), (-88, 504, True, 'DATE'),
        (-98, 35, False, name), (-98, 425, False, 'PR0000001'), (-98, 508, False, date),
        (-108, 25, True, 'ADDRESS/LOCATION'), (-108, 415, True, 'PRO. ELEMENT'),
        (-108, 504, True, 'RE-INSPECTION DATE'),
        (-118, 35, False, address), (-118, 425, False, element),
    ]


def _grid(critical=None, out=()):
    """The grid page: {critical item: [columns]} and the good retail
    practices marked OUT."""
    critical = critical or {}
    rows = [(-150, 100, True, 'CRITICAL VIOLATIONS')]
    for n in range(1, 25):
        y = -170 - 12 * (n - 1)
        rows.append((y, 80, False, f'{n}.'))
        for col in critical.get(n, ['in']):
            rows.append((y, CRIT_X[col], False, 'X'))
    for n in range(25, 61):
        y = -170 - 12 * (n - 25)
        rows.append((y, 355, False, f'{n}.'))
        if n in out:
            rows.append((y, 580, False, 'X'))
    rows.append((-760, 18, False, 'Food Facility Official Inspection Report - EHS 224 [Revised 01/2019]'))
    return rows


def _body(items=(), comments=(), heading='VIOLATION CODE/DESCRIPTION'):
    """The violations list: [(code, title, [lines])] and comment rows."""
    rows = [(-150, 25, True, heading)]
    y = -170
    for code, title, lines in items:
        rows += [(y, 26, True, code), (y, 62, True, title)]
        y -= 12
        for line in lines:
            rows.append((y, 29, False, line))
            y -= 11
        y -= 5
    if comments:
        rows.append((y, 27, True, 'INSPECTION COMMENTS:'))
        y -= 12
        for line in comments:
            rows.append((y, 140, False, line))
            y -= 11
    rows.append((y - 20, 22, True, 'MEASURED OBSERVATIONS'))
    return rows


def _report(critical=None, out=(), items=(), comments=(), **header):
    pages = [_header(**header) + _grid(critical, out),
             _header(**header) + _body(items, comments),
             [(-60, 30, True, 'SUMMARY OF THE CORRESPONDING CALIFORNIA RETAIL FOOD CODE SECTIONS')]]
    return _pdf(pages)


ENTRY = {'entryId': 1234567, 'isEdoc': True}
META = {'Program Element': '1104 - RESTAURANT 61-150 SEATS', 'Document Type': 'Inspection Report',
        'Type of Inspection': 'Routine Inspection', 'Facility Name': 'TEST TAQUERIA',
        'Document Date': '11/10/2026'}


def _record(data):
    return dp._scz_record(ENTRY, META, dp._scz_report(data), '')


class TestSantaCruzReport(unittest.TestCase):

    def test_header(self):
        r = dp._scz_report(_report(critical={7: ['maj']},
                                   address='2601 MAIN ST, WATSONVILLE CA 950762938'))
        h = r['header']
        self.assertEqual(h['name'], 'TEST TAQUERIA')
        self.assertEqual(h['date'], '2026-11-10')
        self.assertEqual((h['street'], h['city'], h['zip']), ('2601 MAIN ST', 'WATSONVILLE', '95076'))
        self.assertEqual(h['element'], '1104')

    def test_marks_and_score(self):
        data = _report(
            critical={7: ['maj'], 10: ['min', 'cos'], 24: ['min']}, out={39, 47},
            items=[('07', 'Holding temperature of potentially hazardous foods',
                    ['OBSERVATION:', 'Cooked rice measured 68F on the counter.',
                     'CORRECTIVE ACTION:', 'Hold cold foods at 41F or below.']),
                   ('39', 'Approved equipment/utensils: clean, good repair',
                    ['OBSERVATION:', 'Cracked cutting board at the prep line.'])])
        rec = _record(data)
        self.assertEqual(rec['risk_score'], 100 - 5 - 2 * 2 - 2)
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'],
                          rec['core_violations']), (1, 2, 2))
        by_tier = {v[1]: [] for v in rec['violations']}
        for v in rec['violations']:
            by_tier[v[1]].append(v[2])
        self.assertEqual(by_tier['priority'],
                         ['07: Observed: Cooked rice measured 68F on the counter. '
                          'Corrective action: Hold cold foods at 41F or below.'])
        # cited with no words: the form's title, the pest item in the
        # registered wording; a corrected-on-site mark is said
        self.assertIn('10. Cooking temperature and duration Corrected on site.', by_tier['priority_foundation'])
        self.assertIn(dp.SCZ_PEST_TITLE, by_tier['priority_foundation'])
        self.assertIn('47. Toilet facilities: clean, supplied, maintained', by_tier['core'])
        self.assertEqual(rec['source_url'], dp.SCZ_REPORT_URL.format(1234567))
        self.assertEqual(rec['source_id'], 'santacruz_pr0000001_20261110')
        self.assertEqual((rec['city'], rec['state'], rec['zip']), ('Santa Cruz', 'CA', '95060'))
        self.assertEqual(rec['results'], 'Inspected')

    def test_pest_title_is_not_an_f(self):
        rec = _record(_report(critical={24: ['min']}))
        text = dp.build_violation_text(rec['violations'])
        self.assertIn(jev_reader._item_key(dp.SCZ_PEST_TITLE), jev_reader._CITED_TITLE_KEYS)
        self.assertNotEqual(dp.calculate_vetted_grade(rec['risk_score'], text), 'F')

    def test_warnings_are_not_findings(self):
        lines = ['OBSERVATION:', 'Mouse droppings observed under the dry storage shelf.',
                 'CORRECTIVE ACTION:', 'Clean and sanitize the area. If active rodent activity is evident in',
                 'food areas the facility may be subject to closure. Check deliveries for vermin before',
                 'bringing them into the facility.']
        rec = _record(_report(critical={24: ['min']},
                              items=[('24', 'Vermin/animal exclusion: rodents, insects', lines)]))
        line = next(v[2] for v in rec['violations'] if v[2].startswith('24:'))
        self.assertIn('Mouse droppings observed', line)
        self.assertNotIn('subject to closure', line)
        self.assertNotIn('deliveries', line)
        text = dp.build_violation_text(rec['violations'])
        self.assertEqual(dp.calculate_vetted_grade(rec['risk_score'], text), 'F')

        advice = _record(_report(critical={7: ['min']}, items=[
            ('07', 'Holding temperature', ['OBSERVATION:', 'Sliced tomatoes at 47F.']),
            ('48', 'Premises clean', ['NOTE:', 'Check deliveries for vermin before bringing them inside.',
                                      'If you ever discover active vermin infestation call pest control.'])]))
        text = dp.build_violation_text(advice['violations'])
        self.assertNotEqual(dp.calculate_vetted_grade(advice['risk_score'], text), 'F')

    def test_uncited_entries_are_notes(self):
        rec = _record(_report(
            critical={7: ['maj']},
            items=[('07', 'Holding temperature', ['OBSERVATION:', 'Cooked beans at 120F on the steam table.']),
                   ('06', 'Handwash facilities supplied and accessible',
                    ['NOTE:', 'Provide paper towels at the bar hand sink during busy hours.']),
                   ('38', 'Sanitizer test strips', ['Thank you for your compliance.'])],
            comments=['Routine inspection conducted with the manager. Walk-in cooler measured 38F and the',
                      'dish machine reached 160F.']))
        notes = [v for v in rec['violations'] if v[0] == dp.NOTE_CATEGORY]
        texts = [v[2] for v in notes]
        self.assertTrue(any(t.startswith('06: Note: Provide paper towels') for t in texts), texts)
        self.assertFalse(any('Thank you' in t for t in texts))
        self.assertTrue(any('Walk-in cooler measured 38F and the dish machine reached 160F' in t for t in texts))
        self.assertEqual(rec['total_violations'], 1)
        self.assertEqual(rec['risk_score'], 95)

    def test_major_code_starts_its_own_item(self):
        rec = _record(_report(
            critical={7: ['min'], 10: ['maj', 'cos']},
            items=[('007', 'Holding temperature', ['OBSERVATION:', 'Salsa at 48F in the reach-in.']),
                   ('10M', 'Cooking temperature and duration',
                    ['OBSERVATION:', 'Chicken partially cooked and cooled for later service.',
                     'COS:', 'Chicken was cooked to 165F.'])]))
        lines = {v[2][:3]: v[2] for v in rec['violations']}
        self.assertNotIn('Chicken', lines['07:'])
        self.assertIn('Chicken partially cooked', lines['10:'])
        self.assertIn('Corrected on site: Chicken was cooked to 165F.', lines['10:'])

    def test_comment_heading_without_code_column(self):
        rec = _record(_report(
            critical={7: ['maj']},
            items=[('07', 'Holding temperature', ['OBSERVATION:', 'Milk at 50F in the front cooler.'])]))
        data = _pdf([_header() + _grid({7: ['maj']}),
                     _header() + _body([('07', 'Holding temperature',
                                         ['OBSERVATION:', 'Milk at 50F in the front cooler.'])],
                                       heading='VIOLATION/OBSERVATION/CORRECTIVE ACTION/INSPECTION COMMENTS'),
                     [(-60, 30, True, 'SUMMARY OF THE CORRESPONDING CALIFORNIA RETAIL FOOD CODE SECTIONS')]])
        other = _record(data)
        self.assertEqual([v[2] for v in rec['violations']], [v[2] for v in other['violations']])
        self.assertIn('Milk at 50F', other['violations'][0][2])

    def test_closures(self):
        rec = _record(_report(critical={24: ['maj']}, out={60},
                              items=[('24', 'Vermin', ['OBSERVATION:', 'Live cockroaches on the prep table.']),
                                     ('60', 'Permit suspension', ['The permit to operate is suspended.'])]))
        self.assertEqual(rec['risk_score'], dp.SCZ_CLOSED_CAP)
        self.assertEqual(rec['results'], 'Closure')
        self.assertFalse(any(v[2].startswith('60') for v in rec['violations'] if v[0] != dp.NOTE_CATEGORY))

        written = _record(_report(critical={7: ['maj']},
                                  comments=['Facility is closed due to rodent activity until further notice.']))
        self.assertEqual(written['risk_score'], dp.SCZ_CLOSED_CAP)

        fire = dp._scz_report(_report(critical={7: ['min']}, out={45},
                                      comments=['Facility is closed due to a kitchen fire. The hood and',
                                                'ceiling need repairs before reopening.']))
        self.assertFalse(fire['closed'])
        self.assertTrue(fire['closed_not_health'])
        self.assertEqual(dp._scz_record(ENTRY, META, fire, '')['risk_score'], 97)

    def test_unreadable_reports(self):
        with self.assertRaises(ValueError):
            dp._scz_report(_report(critical={n: [] for n in range(1, 25)}))   # the grid is not filled in
        with self.assertRaises(ValueError):
            dp._scz_report(_report(critical={7: ['maj']}, address='UNKNOWN'))
        no_form = _pdf([[(-40, 200, True, 'LETTER TO OPERATOR')]])
        with self.assertRaises(ValueError):
            dp._scz_report(no_form)


class TestSantaCruzSelection(unittest.TestCase):

    def test_program_elements(self):
        self.assertEqual(dp._scz_ships({'Program Element': '1104 - RESTAURANT'}, 'Test Taqueria'), (True, ''))
        self.assertEqual(dp._scz_ships({'Program Element': '1176 - SCHOOL'}, 'Test Unified Kitchen'),
                         (True, 'school'))
        self.assertEqual(dp._scz_ships({'Program Element': '1185'}, 'Test Elementary School'), (True, 'school'))
        self.assertEqual(dp._scz_ships({'Program Element': '1185'}, 'Test Lodge Hall'), (False, ''))
        self.assertEqual(dp._scz_ships({'Program Element': '1170 - FARMERS MARKET'}, 'Test Taqueria'),
                         (False, ''))

    def test_query(self):
        q = dp._scz_query('2026-01-05')
        self.assertIn('[Document Type]="Inspection Report"', q)
        self.assertIn('[Document Date]>=1/5/2026', q)
        self.assertIn('[Program Element]>="1100"', q)

    def test_source_is_fixed_tier(self):
        self.assertIn(dp.SCZ_SOURCE, jev_reader.SOURCE_TIER_SOURCES)

    def test_fetch(self):
        report = _report(critical={7: ['maj']},
                         items=[('07', 'Holding temperature', ['OBSERVATION:', 'Beans at 120F.'])])
        late = _report(critical={7: ['maj'], 10: ['min']}, date='11/10/2026')
        old = _report(critical={7: ['maj']}, date='01/02/2020')

        def entry(eid, edoc=True, kind='Routine Inspection', element='1104 - RESTAURANT', name='TEST TAQUERIA'):
            meta = dict(META, **{'Type of Inspection': kind, 'Program Element': element, 'Facility Name': name})
            return {'entryId': eid, 'isEdoc': edoc,
                    'metadata': [{'name': k, 'values': [v]} for k, v in meta.items()]}
        entries = [entry(10), entry(11), entry(12, edoc=False), entry(13, kind='Re-Inspection'),
                   entry(14, element='1170 - FARMERS MARKET'), entry(15), entry(16)]
        pdfs = {10: report, 11: late, 15: old, 16: None}
        held = []
        with mock.patch.object(dp, '_scz_session', return_value=object()), \
                mock.patch.object(dp, '_scz_search', return_value=entries), \
                mock.patch.object(dp, '_scz_download', side_effect=lambda s, eid: pdfs[eid]), \
                mock.patch.object(dp, '_hold_freshness', side_effect=lambda *a, **k: held.append((a, k))), \
                mock.patch.object(dp, '_set_group_status'), \
                mock.patch.object(dp, '_past_deadline', return_value=False):
            out = dp.fetch_santa_cruz(since_date='2026-11-01')
        # 10 and 11 are the same visit filed twice: the later filing wins
        self.assertEqual(len(out), 1)
        self.assertEqual(out[0]['source_url'], dp.SCZ_REPORT_URL.format(11))
        self.assertEqual(out[0]['risk_score'], 93)
        # the download that failed holds its day; the old report is outside the window
        self.assertEqual(len(held), 1)
        self.assertEqual(held[0][1]['key'], '16')


if __name__ == '__main__':
    unittest.main()
