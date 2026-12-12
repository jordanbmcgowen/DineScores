"""Tests for the City of Sealy's health inspection press releases. No network
and no saved file: each release is built here as a small PDF drawn the way
the city's are (a paragraph per visit in 2024 to 2026, the street in brackets
from February 2026, a table from October 2026), with made-up places and a
made-up press contact. The city's own releases name the newspaper's contact
(a person, a phone, an e-mail) at the top, so none is kept."""
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402


def _esc(text):
    return text.replace('\\', '\\\\').replace('(', '\\(').replace(')', '\\)').encode('cp1252')


def _pdf(pages):
    """A release. pages: [[(x, y, text)]], y counted down from the top."""
    objs = [
        (1, b'<< /Type /Catalog /Pages 2 0 R >>'),
        (2, b'<< /Type /Pages /Kids [%s] /Count %d >>'
            % (b' '.join(b'%d 0 R' % (10 + 2 * i) for i in range(len(pages))), len(pages))),
        (5, b'<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica /Encoding /WinAnsiEncoding >>'),
    ]
    for i, rows in enumerate(pages):
        content = b''
        for x, y, text in rows:
            content += b'BT\n/F1 10 Tf\n1 0 0 1 %.2f %.2f Tm\n(%s) Tj\nET\n' % (x, 760 - y, _esc(text))
        objs.append((10 + 2 * i, b'<< /Type /Page /Parent 2 0 R /MediaBox [0 0 792 612] /Contents %d 0 R '
                                 b'/Resources << /Font << /F1 5 0 R >> >> >>' % (11 + 2 * i)))
        objs.append((11 + 2 * i, b'<< /Length %d >>\nstream\n%s\nendstream' % (len(content), content)))
    out = b'%PDF-1.7\n'
    for num, obj in objs:
        out += b'%d 0 obj\n%s\nendobj\n' % (num, obj)
    return out + b'trailer\n<< /Root 1 0 R >>\n%%EOF\n'


HEAD = [(200, 20, 'City of Sealy'), (180, 34, 'Planning & Community Development'),
        (45, 60, 'Sealy News'), (45, 74, 'Phone: 555-555-0100'), (45, 88, 'Fax: 555-555-0101'),
        (45, 102, 'Email: pat.example@example.org'), (300, 120, 'HEALTH INSPECTION REPORT')]


def _paragraphs(paragraphs, y=150):
    rows = []
    for para in paragraphs:
        for i, line in enumerate(para):
            rows.append((108 if i == 0 else 126, y, line))
            y += 13
        y += 13
    return HEAD + rows


R2024 = _pdf([_paragraphs([
    ['1. Fable Grill – 4/16/24 – 1. All food in cooler must be covered (COS). Grade – 97'],
    ['2. Lone Diner – 4/17/24 – 1. Very clean and organized. Grade – 100'],
    ['3. Dollar Example #1 – 4/17/24 – 1. Shelves must be dusted. Grade – 98'],
    ['4. Sealy ISD(Jr High) – 4/18/24 – 1. Very clean & organized. Grade – 100'],
    ['5. Hilltop Cafe – 4/18/24 – 1. Microwave must be cleaned. Shelves must be dusted.'],
])])
R2025 = _pdf([_paragraphs([
    ['1. Corner Mart – 9/17/25 – 1. Closed due to no covered food in cooler, raw meat on the',
     'floor, floors are dirty.'],
    ['2. Pine Cafe – 9/18/25 – 1. Must keep temp table lids closed.'],
    ['3. Hilltop Cafe – 9/18/25 – 1. The buffet steam table is fixed and back Open. Grade – 100'],
])])
SCANNED = _pdf([[]])
R2026A = _pdf([_paragraphs([
    ['1. Fable Grill (2302 Hwy 36 S) – 2/2/26 – 1. Floors must be cleaned. 2. Must have wash hand',
     'sign. Grade – 96'],
    ['** Fable Grill dining area is open – 2/4/26 – 1. Clean and organized. Grade – 99'],
    ['2. Oak Mart – (105 Oak St) 2/3/26 – 1. Shelves must be dusted. Store closed – 0'],
    ['3. Sealy Elementary (723 FM 2187) – 2/3/26 – 1. Very clean and organized. Grade – 100'],
    ['4. Hilltop Cafe – (111 #B N Meyer St) – 2/4/26 – 1. Clean and organized. Grade – 100'],
    ['5. Corner Mart – (1701 Hwy 90 W) – 2/4/26 – 1. Clean and organized. Grade – 100'],
])])
R2026B = _pdf([_paragraphs([
    ['1. Oak Mart – 2/10/26 – Back open. Grade – 100'],
    ['2. New Taqueria – (400 Elm St) – 2/11/26 – 1. Ready to open. Grade – 100'],
    ['3. Fable Grill – (2382 Hwy 36 S) – 2/11/26 – 1. Clean and organized. Grade – 100'],
    ['4. Sealy Junior High – (939 Tiger Ln) – 2/12/26 – 1. Clean and organized. Grade – 100'],
    ['5. Sealy Isd(jr High) – 2/12/26 – 1. Clean and organized. Grade – 100'],
])])
COLS = [(51, 'Date'), (97, 'Business'), (186, 'Address'), (280, 'Score'), (314, 'Report'),
        (609, 'Reinspection'), (675, 'Inspection')]
R2026T = _pdf([HEAD + [(x, 150, t) for x, t in COLS] + [(609, 162, 'if Required?'), (675, 162, 'Closed?')] + [
    (51, 176, '10.'), (64, 176, '21'), (74, 176, '.26'), (97, 176, 'Fable Grill'), (186, 176, '2302 Hwy 36 S'),
    (287, 176, '89'), (314, 176, 'Coolers at the bottom must be cleaned. Soda nozzles must'),
    (619, 176, '10.28.26'), (690, 176, 'Yes'),
    (314, 188, 'be soaked every night.'),
    (51, 200, '10.22.26'), (97, 200, 'Pine Cafe'), (186, 200, '500 Pine St'), (287, 200, '0'),
    (314, 200, 'Store closed due to fire damage.'),
    (51, 212, '10.22.26'), (97, 212, 'Oak Mart'), (186, 212, '105 Oak St'), (287, 212, '100'),
    (314, 212, 'Clean and organized.'), (690, 212, 'No'),
]])

BASE = 'https://www.ci.sealy.tx.us'
OLD = BASE + '/departments/planning_and_community_development/../planning_development/Health Inspections'
LINKS = {
    OLD + '/2024/PRESS RELEASE - Health Inspections 04.11.24.pdf?t=202501111400030': R2024,
    OLD + '/2025/PRESS RELEASE - Health Inspections 09.18.25.pdf?t=202509181400030': R2025,
    OLD + '/2025/PRESS RELEASE - Health Inspections 10.30.25.pdf?t=202510311400030': SCANNED,
    BASE + '/PRESS RELEASE - Health Inspections 02.05.26.pdf?t=202602061338170': R2026A,
    BASE + '/PRESS RELEASE - Health Inspections 02.12.26b.pdf?t=202602131338170': R2026B,
    BASE + '/PRESS RELEASE - Health Inspections 10.29.26.pdf?t=202610301338170': R2026T,
}
PAGE = ('<h2>2026 Health Inspection Reports</h2>'
        + ''.join(f'<p><a href="{u}" target="_blank">{u.split("/")[-1][:-24]}</a></p>' for u in LINKS)
        # the same release linked twice
        + f'<p><a href="{BASE}/PRESS RELEASE - Health Inspections 02.05.26.pdf?t=202602061338170">again</a></p>'
        + '<p><a href="/Food Permit Application.pdf">Permit application</a></p>')
FILES = {dp._sly_url(u): pdf for u, pdf in LINKS.items()}


def _fetch(since='2024-01-01', missing=(), **kw):
    def get(session, url, binary=False):
        if url == dp.SLY_PAGE:
            return PAGE
        if any(m in url for m in missing):
            return None
        return FILES.get(url)
    with mock.patch.object(dp, '_hdn_get', get), mock.patch.object(dp, 'SLY_MIN_LINKS', 3), \
            mock.patch.object(dp, '_set_group_status') as status, \
            mock.patch.object(dp, '_hold_window_start') as hold:
        recs = dp.fetch_sealy(since_date=since, **kw)
    return recs, status, hold


def _by(recs, name, day=None):
    return [r for r in recs if r['name'] == name and (day is None or r['inspection_date'] == day)]


class SealyReleasesTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.recs, cls.status, cls.hold = _fetch()

    def test_links(self):
        releases = dp._sly_releases(PAGE)
        self.assertEqual(len(releases), 6)                          # each address once, no application
        self.assertEqual([d for d, _u in releases][:2], ['2024-04-11', '2025-09-18'])
        for _d, url in releases:
            self.assertNotIn('/../', url)                           # 403 unless resolved
            self.assertNotIn(' ', url)
        self.assertIn('/departments/planning_development/Health%20Inspections/2024/', releases[0][1])

    def test_press_contact_never_ships(self):
        for r in self.recs:
            text = repr(r)
            self.assertNotIn('@', text)
            self.assertNotIn('555-0100', text)
            self.assertNotIn('Pat Example', text)

    def test_score_and_findings(self):
        r, = _by(self.recs, 'Fable Grill', '2026-02-02')
        self.assertEqual((r['risk_score'], r['original_score'], r['inspection_type']), (96, 96, 'Routine'))
        self.assertEqual([v[2] for v in r['violations']],
                         ['Floors must be cleaned.', 'Must have wash hand sign.'])
        self.assertEqual((r['city'], r['state'], r['zip'], r['metro']), ('Sealy', 'TX', '77474', ''))
        self.assertTrue(r['source_url'].startswith(BASE + '/PRESS%20RELEASE'))
        clean, = _by(self.recs, 'Sealy Elementary')
        self.assertEqual((clean['violations'], clean['facility_kind']), ([], 'school'))

    def test_cos_note_joins_its_finding(self):
        r, = _by(self.recs, 'Fable Grill', '2024-04-16')
        self.assertEqual([v[2] for v in r['violations']],
                         ['All food in cooler must be covered (corrected on site).'])

    def test_sub_entry_is_a_reinspection(self):
        r, = _by(self.recs, 'Fable Grill', '2026-02-04')
        self.assertEqual((r['risk_score'], r['inspection_type'], r['violations']), (99, 'Re-Inspection', []))

    def test_one_place_over_years_and_house_numbers(self):
        grill = _by(self.recs, 'Fable Grill')
        self.assertEqual(len(grill), 5)                             # 2024, 2/2, 2/4, 2/11, 10/21
        self.assertEqual({r['address'] for r in grill}, {'2302 Hwy 36 S'})
        self.assertEqual(len({dp.make_restaurant_id(r['name'], r['address'], r['city']) for r in grill}), 1)

    def test_closure_is_an_f_and_the_reopening_ships(self):
        closed, = _by(self.recs, 'Oak Mart', '2026-02-03')
        self.assertEqual((closed['risk_score'], closed['original_score'], closed['results']),
                         (dp.VERDICT_FAIL_RISK_CAP, None, 'Closed'))
        self.assertEqual([v[2] for v in closed['violations']], ['Shelves must be dusted.'])
        back, = _by(self.recs, 'Oak Mart', '2026-02-10')
        self.assertEqual((back['risk_score'], back['inspection_type'], back['address']),
                         (100, 'Re-Inspection', '105 Oak St'))

    def test_closure_with_no_score(self):
        r, = _by(self.recs, 'Corner Mart', '2025-09-17')
        self.assertEqual((r['risk_score'], r['results']), (dp.VERDICT_FAIL_RISK_CAP, 'Closed'))
        self.assertEqual(r['address'], '1701 Hwy 90 W')             # the 2026 visit's street

    def test_a_lid_kept_closed_is_not_a_closure(self):
        self.assertEqual(_by(self.recs, 'Pine Cafe', '2025-09-18'), [])   # no score: skipped

    def test_fire_closure_ships_nothing(self):
        self.assertEqual(_by(self.recs, 'Pine Cafe'), [])

    def test_pre_opening_visit_ships_nothing(self):
        self.assertEqual(_by(self.recs, 'New Taqueria'), [])

    def test_a_repair_reported_is_not_a_finding(self):
        r, = _by(self.recs, 'Hilltop Cafe', '2025-09-18')
        self.assertEqual(r['violations'], [])
        self.assertEqual(r['address'], '111 N Meyer St #B')
        self.assertEqual(_by(self.recs, 'Hilltop Cafe', '2024-04-18'), [])   # no score printed

    def test_no_street_on_file_is_skipped(self):
        self.assertEqual(_by(self.recs, 'Lone Diner'), [])

    def test_dollar_store_skipped(self):
        self.assertFalse([r for r in self.recs if 'Dollar' in r['name']])

    def test_school_spellings_are_one_place(self):
        jh = [r for r in self.recs if r['address'] == '939 Tiger Ln']
        # 2024 under the district's name, 2/12 printed twice (with and without the street)
        self.assertEqual(sorted(r['inspection_date'] for r in jh), ['2024-04-18', '2026-02-12'])
        self.assertEqual({r['name'] for r in jh}, {'Sealy Junior High'})
        self.assertEqual({r.get('facility_kind') for r in jh}, {'school'})

    def test_table_release(self):
        r, = _by(self.recs, 'Fable Grill', '2026-10-21')
        self.assertEqual(r['risk_score'], 89)
        self.assertEqual([v[2] for v in r['violations']],
                         ['Coolers at the bottom must be cleaned.', 'Soda nozzles must be soaked every night.'])
        ok, = _by(self.recs, 'Oak Mart', '2026-10-22')
        self.assertEqual((ok['risk_score'], ok['violations']), (100, []))

    def test_nothing_held_on_a_full_read(self):
        self.hold.assert_not_called()
        self.status.assert_not_called()

    def test_window(self):
        recs, _s, _h = _fetch(since='2026-02-04')
        self.assertTrue(recs)
        self.assertTrue(all(r['inspection_date'] >= '2026-02-04' for r in recs))
        r, = _by(recs, 'Corner Mart')                               # its street still comes from 2026
        self.assertEqual(r['inspection_date'], '2026-02-04')

    def test_missing_release_holds(self):
        recs, status, hold = _fetch(since='2026-02-01', missing=('02.12.26b',))
        hold.assert_called_once()
        self.assertEqual(status.call_args[0][1], 'error')
        self.assertTrue(_by(recs, 'Fable Grill', '2026-02-02'))

    def test_too_few_links_raises(self):
        with mock.patch.object(dp, '_hdn_get', lambda s, u, binary=False: '<p>nothing</p>'):
            with self.assertRaises(RuntimeError):
                dp.fetch_sealy(since_date='2026-02-01')

    def test_address(self):
        self.assertEqual(dp._sly_address('111 #B N Meyer St'), '111 N Meyer St #B')
        self.assertEqual(dp._sly_address('111 B N Meyer'), '111 N Meyer #B')
        self.assertEqual(dp._sly_address('2302 N Hwy 36'), '2302 N Hwy 36')
        self.assertEqual(dp._sly_address("5058 NW I'10 Frontage"), '5058 NW I-10 Frontage')
        self.assertEqual(dp._sly_address('2320 Hwy 36S'), '2320 Hwy 36 S')
        self.assertEqual(dp._sly_address('211 W. Front St'), '211 W Front St')

    def test_name(self):
        self.assertEqual(dp._sly_name('Sonic Drive – In'), 'Sonic Drive-In')
        self.assertEqual(dp._sly_name('Earnesto’s'), "Ernesto's")


if __name__ == '__main__':
    unittest.main()
