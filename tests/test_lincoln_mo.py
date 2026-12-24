"""Lincoln County MO: the InspectHub listing and the county's flattened
report form into records (form entries in the shape the reader gives,
made-up places and people)."""
import logging
import re
import unittest
from unittest import mock

import dinescores_pipeline as P

EST = {'restaurant': (91, 787), 'mobile': (92, 773), 'daycare': (94, 760), 'lodging': (93, 747),
       'school': (93, 734), 'seasonal': (92, 721), 'other': (92, 707)}
PURPOSE = {'routine': (361, 787), 'reinspection': (360, 772), 'reinspection fee': (360, 757),
           'complaint': (360, 744), 'emergency': (360, 731), 'other': (360, 717)}
PERMIT = {'suspended': (303, 70), 'reinstated': (303, 53)}
ROW_Y = (510, 496, 482, 468, 453, 439, 425, 411, 397, 383, 368)


def cell(x, y, *lines):
    """One form entry: its lines top to bottom."""
    return (x, y, 100.0, 13.0, [(20 - 12 * n, 2.0, line) for n, line in enumerate(lines)])


def form(name='Example Diner', date='03/06/2026', address=('300 Main St., Moscow Mills , MO, 63362',),
         rows=(), comments=(), est='restaurant', purpose='routine', permit=None, other='', temps=(),
         est_other=''):
    """(the form's entries, its ticked buttons)."""
    entries = [cell(142, 916, name), cell(448, 916, date), cell(144, 898, '636-555-0100'),
               cell(85, 842, *address), cell(348, 815, 'owner@example.org'), cell(40, 814, 'Pat Example'),
               cell(304, 146, date), cell(38, 111, 'Sam Inspector')]
    if other:
        entries.append(cell(413, 721, other))
    if est_other:
        entries.append(cell(140, 705, est_other))
    for n, (food, temp, where) in enumerate(temps):
        y = 630 - 14 * n
        entries += [cell(37, y, food), cell(149, y, temp), cell(203, y, where)]
    for n, (code, words, by) in enumerate(rows):
        y = ROW_Y[n]
        if code:
            entries.append(cell(37, y, code))
        if words:
            entries.append(cell(91, y, words))
        if by:
            entries.append(cell(527, y, by))
    if comments:
        entries.append(cell(38, 205, *comments))
    ticks = [(499, 868), (406, 866), (318, 105)]            # water, sewage, follow-up: never read
    if est:
        ticks.append(EST[est])
    if purpose:
        ticks.append(PURPOSE[purpose])
    if permit:
        ticks.append(PERMIT[permit])
    return entries, ticks


REAL_REPORT = P._lcmo_report


def read(**kw):
    entries, ticks = form(**kw)
    rep, why = REAL_REPORT(entries=entries, ticks=ticks)
    assert rep is not None, why
    return rep


STEAK = [('3-301.11', 'Employee observed handling burger bun with bare hands - bun discarded', 'COS'),
         ('5=205.11', 'Hand sink in kitchen area blocked by bucket/trash can', 'COS'),
         ('6-202.15', 'Window screen torn in large area - window open at time of inspection', 'NRI')]


class ReportTest(unittest.TestCase):
    def test_reads_the_form_where_its_entries_sit(self):
        rep = read(rows=STEAK, comments=['A hand sink must be installed in the ware washing area.'],
                   temps=[('meat chunks', '45', 'walk in cooler')])
        self.assertEqual((rep['name'], rep['date'], rep['address']),
                         ('Example Diner', '2026-03-06', '300 Main St., Moscow Mills , MO, 63362'))
        self.assertEqual((rep['est'], rep['purpose'], rep['permit']), ({'restaurant'}, {'routine'}, ''))
        self.assertEqual(rep['rows'], STEAK)
        self.assertEqual(rep['temps'], ['meat chunks 45F (walk in cooler)'])
        self.assertEqual(rep['comments'], ['A hand sink must be installed in the ware washing area.'])

    def test_people_and_contacts_are_never_read(self):
        rep = read(rows=STEAK)
        flat = repr(rep)
        for word in ('Pat Example', 'Sam Inspector', '555-0100', 'example.org'):
            self.assertNotIn(word, flat)

    def test_a_finding_wrapped_onto_the_next_row_and_no_violations_typed_into_the_table(self):
        rep = read(rows=[('5-202.12', 'Hand sink only provides hot water at 140F, too hot to allow', 'see notes'),
                         ('', 'employees to use to wash hands', ''),
                         ('6-301.11', 'No soap at hand sink', 'COS')])
        self.assertEqual([r[0] for r in rep['rows']], ['5-202.12', '6-301.11'])
        self.assertTrue(rep['rows'][0][1].endswith('too hot to allow employees to use to wash hands'))
        rep = read(rows=[('', 'NO VIOLATIONS NOTED', '')])
        self.assertEqual((rep['rows'], rep['clean']), ([], True))

    def test_buttons(self):
        rep = read(est='school', purpose='reinspection fee', permit='reinstated')
        self.assertEqual((rep['est'], rep['purpose'], rep['permit']), ({'school'}, {'reinspection'}, 'reinstated'))
        self.assertEqual(read(permit='suspended')['permit'], 'suspended')
        self.assertEqual(read(est=None, purpose=None)['purpose'], set())

    def test_unread(self):
        entries, ticks = form(name='')
        self.assertEqual(P._lcmo_report(entries=[e for e in entries if e[0] != 142], ticks=ticks)[1],
                         'no name or date on the form')
        entries, ticks = form(date='sometime')
        self.assertIsNone(P._lcmo_report(entries=entries, ticks=ticks)[0])
        self.assertIsNone(P._lcmo_report(pdf=b'not a pdf')[0])


class AddressTest(unittest.TestCase):
    def test_town_and_zip(self):
        for raw, want in (
                ('451 N Main St, Elsberry, MO, 63343', ('451 N Main St', 'Elsberry', '63343')),
                ('171 Moscow Springs Plaza , Moscow Mills , MO, 63362', ('171 Moscow Springs Plaza', 'Moscow Mills', '63362')),
                ('302 Broadway , Elsberry , Missouri, 63343', ('302 Broadway', 'Elsberry', '63343')),
                ('11 Winfield Plaza, Winfield,, 63389, Winfeld, MO, 63379', ('11 Winfield Plaza', 'Winfield', '63389')),
                ('100 Jason Dr, Troy rcvd fee, MO, 63379', ('100 Jason Dr', 'Troy', '63379')),
                ('9 Lincoln Center, Ste B, Troy, MO', ('9 Lincoln Center, Ste B', 'Troy', '63379')),
                ('Elsberry R-II School (K-12), Elsberry , MO, 63343', ('Elsberry R-II School (K-12)', 'Elsberry', '63343')),
                ('5 Depot St, Wright City, MO, 63390', ('5 Depot St', '', '63390'))):
            self.assertEqual(P._lcmo_address(raw), want, raw)
        self.assertIsNone(P._lcmo_address('1 Fairgrounds'))

    def test_tiers(self):
        self.assertEqual(P._lcmo_tier('3-301.11', 'bare hands'), ('3-301.11', 'priority'))
        self.assertEqual(P._lcmo_tier('5=205.11', 'hand sink blocked'), ('5-205.11', 'priority_foundation'))
        self.assertEqual(P._lcmo_tier('4-601.11', 'ice machine soiled'), ('4-601.11', 'priority_foundation'))
        self.assertEqual(P._lcmo_tier('6-202.15', 'window screen torn')[1], 'core')
        sec, tier = P._lcmo_tier('6-30112', 'No towels at hand sink')
        self.assertEqual(sec, '')
        self.assertIn(tier, ('priority', 'priority_foundation', 'core'))


class PlanTest(unittest.TestCase):
    def plan(self, **kw):
        return P._lcmo_plan(read(**kw))

    def test_what_ships(self):
        self.assertEqual(self.plan(rows=STEAK), ('graded', False))
        self.assertEqual(self.plan(comments=['No violations at time of inspection']), ('graded', False))
        self.assertEqual(self.plan(comments=['No violatons']), ('graded', False))
        self.assertEqual(self.plan(rows=[('', 'NO VIOLATIONS NOTED', '')]), ('graded', False))
        # a visit with no purpose ticked that lists violations is a visit all the same
        self.assertEqual(self.plan(purpose=None, rows=STEAK), ('graded', False))
        # words in the comment box and no row: graded, the comment a note
        self.assertEqual(self.plan(comments=['Fix water leak under 3 comp sink.']), ('graded', False))

    def test_what_does_not(self):
        for kw in (dict(purpose='complaint', rows=STEAK), dict(purpose='emergency'),
                   dict(purpose='other', other='opening', comments=['No violations']),
                   dict(comments=['Attempted inspection. Closed']), dict(),
                   dict(purpose=None, comments=['Operating permit is reinstated'], permit='reinstated'),
                   dict(purpose='reinspection', rows=STEAK),
                   dict(purpose='reinspection', permit='suspended', rows=STEAK[:1])):
            self.assertEqual(self.plan(**kw)[0], 'skip', kw)

    def test_closures_and_reopenings(self):
        self.assertEqual(self.plan(rows=STEAK, permit='suspended',
                                   comments=['All TCS food from cold holding units discarded on site.']),
                         ('graded', True))
        # a permit suspended for the fee is not a food-safety closure
        self.assertEqual(self.plan(rows=STEAK[:1], permit='suspended',
                                   comments=['Permit has been suspended as establishment has failed to pay.']),
                         ('graded', False))
        self.assertEqual(self.plan(purpose='reinspection', permit='reinstated',
                                   comments=['All violations corrected. Establishment may reopen.']),
                         ('followup', 'cleared_to_reopen'))
        self.assertEqual(self.plan(purpose='other', other='reopening', permit='reinstated',
                                   comments=['Kitchen has been fully cleaned and repaired.']),
                         ('followup', 'cleared_to_reopen'))
        self.assertEqual(self.plan(purpose='other', other='Permit reinstate', permit='reinstated',
                                   comments=['Permit reinstated as payment has been received.'])[0], 'skip')
        self.assertEqual(self.plan(purpose='reinspection', comments=['Violations corrected']),
                         ('followup', 'violations_corrected'))
        self.assertEqual(self.plan(comments=['Violations corrected. Sink re-inspection on 1/11.']),
                         ('followup', 'violations_corrected'))


class RecordTest(unittest.TestCase):
    def record(self, **kw):
        return P._lcmo_record(read(**kw), '1075', 'https://app.inspecthub.com/public/remote.cfm?token=t&i=1075')

    def test_a_routine_visit(self):
        rec, why = self.record(rows=STEAK, comments=['A hand sink must be installed in the ware washing area.',
                                                     'Please reach out with any questions'],
                               temps=[('meat chunks', '45', 'walk in cooler')])
        self.assertIsNone(why)
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['state'], rec['zip']),
                         ('Example Diner', '300 Main St.', 'Moscow Mills', 'MO', '63362'))
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'], rec['core_violations']),
                         (1, 1, 1))
        self.assertEqual((rec['risk_score'], rec['original_score'], rec['inspection_type'], rec['results']),
                         (92, None, 'Routine', ''))
        lines = [v[2] for v in rec['violations'] if not P.is_note_line(v)]
        self.assertEqual(lines[0], '3-301.11 Employee observed handling burger bun with bare hands - bun discarded '
                                   'Corrected on site.')
        self.assertEqual(lines[1], '5-205.11 Hand sink in kitchen area blocked by bucket/trash can Corrected on site.')
        self.assertFalse(lines[2].endswith('Corrected on site.'))
        notes = [v for v in rec['violations'] if P.is_note_line(v)]
        self.assertEqual(notes[0][1:], [P.NOTE_TIER_ON_CITED, 'Temperatures recorded: meat chunks 45F (walk in cooler)'])
        self.assertEqual([n[2] for n in notes[1:]], ['A hand sink must be installed in the ware washing area.'])
        self.assertEqual((rec['source_id'], rec['source'], rec['metro']), ('lcmo_1075', P.LCMO_SOURCE, ''))
        self.assertTrue(rec['source_url'].endswith('&i=1075'))

    def test_a_section_counts_once_and_a_clean_visit_is_100(self):
        twice = [('3-501.16', 'Reach in cooler at 45F', 'COS'), ('3-501.16', 'Prep cooler at 46F', 'COS')]
        rec, _ = self.record(rows=twice)
        self.assertEqual((rec['priority_violations'], rec['risk_score'], len(rec['violations'])), (1, 95, 2))
        rec, _ = self.record(comments=['No violations at time of inspection'])
        self.assertEqual((rec['risk_score'], rec['violations']), (100, []))

    def test_a_closure_caps_and_follow_ups_link_the_countys_page(self):
        rec, _ = self.record(rows=STEAK[:1], permit='suspended', comments=['Cold holding units have failed.'])
        self.assertEqual((rec['risk_score'], rec['results']), (65, 'Closed'))
        rec, why = self.record(purpose='reinspection', permit='reinstated', comments=['Establishment may reopen.'])
        self.assertIsNone(why)
        self.assertEqual((rec['followup_status'], rec['source_url']), ('cleared_to_reopen', P.LCMO_PAGE))
        self.assertIn(rec['source_url'], P.FOLLOWUP_DATASET_URLS)
        self.assertEqual((rec['risk_score'], rec['violations']), (None, []))

    def test_scope(self):
        rec, _ = self.record(name='Example R-II', est='school', comments=['No violations'],
                             address=('Example R-II School (K-12), Elsberry ,', 'MO, 63343'))
        self.assertEqual((rec['facility_kind'], rec['address'], rec['city']), ('school', '', 'Elsberry'))
        for kw, why in ((dict(est='mobile'), 'a mobile, seasonal or lodging permit'),
                        (dict(name='Camp Example', est='other', est_other='camp'),
                         'a camp, commissary or stand (type Other)'),
                        (dict(name='Dollar General Store #11372'), None),
                        (dict(name='Fuel Junction 1'), None),
                        (dict(name='Example Quick Stop'), 'a fuel, convenience or liquor store by name'),
                        (dict(name='Lincoln County Jail'), 'a jail, pantry or stand by name'),
                        (dict(address=('5 Depot St, Wright City, MO, 63390',)), 'an address outside the county'),
                        (dict(address=('1 Fairgrounds',)), 'no town on the form')):
            rec, got = self.record(rows=STEAK, **kw)
            self.assertIsNone(rec, kw)
            if why:
                self.assertEqual(got, why)

    def test_a_legal_suffix_goes(self):
        rec, _ = self.record(name="Castle's Grocery & Café LLC", rows=STEAK)
        self.assertEqual(rec['name'], "Castle's Grocery & Café")


LISTING = '''<table><tr onClick="window.location='remote.cfm?token=TOK&i=1015'" class="link">
<td>Example Diner - 300 Main St.</td><td>January 2026</td></tr>
<tr onClick="window.location='remote.cfm?token=TOK&amp;i=1446'" class="link"><td>Example Diner - 300 Main St.</td>
<td>December 2026</td></tr><tr onClick="window.location='remote.cfm?token=TOK&i=1440'" class="link">
<td>Example Tavern &amp; Grill - 5 Oak St</td><td>December 2026</td></tr></table>'''


class ListingTest(unittest.TestCase):
    def test_rows(self):
        self.assertEqual(P._lcmo_listing(LISTING),
                         [('1015', 'Example Diner - 300 Main St.', '2026-01-01'),
                          ('1446', 'Example Diner - 300 Main St.', '2026-12-01'),
                          ('1440', 'Example Tavern & Grill - 5 Oak St', '2026-12-01')])

    def test_the_token_is_read_from_the_countys_page(self):
        page = '<a href="https://app.inspecthub.com/public/remote.cfm?token=' + 'A1b2' * 12 + '">Inspections</a>'
        self.assertEqual(P.LCMO_TOKEN_RE.search(page).group(1), 'A1b2' * 12)
        self.assertTrue(P.LCMO_TOKEN_RE.search('app.inspecthub.com/public/remote.cfm?token=' + P.LCMO_TOKEN))


class FetchTest(unittest.TestCase):
    def setUp(self):
        logging.disable(logging.CRITICAL)
        self.addCleanup(logging.disable, logging.NOTSET)
        rows = ''.join(
            f"<tr onClick=\"window.location='remote.cfm?token=TOK&i={2000 + n}'\" class=\"link\">"
            f'<td>Old Place {n} - {n} Elm St</td><td>January 2026</td></tr>' for n in range(P.LCMO_MIN_ROWS))
        self.listing = '<table>' + rows + LISTING[len('<table>'):]
        self.reports = {
            b'1446': read(rows=STEAK, date='12/11/2026'),
            b'1440': read(name='Example Tavern & Grill', date='12/09/2026', address=('5 Oak St, Troy, MO, 63379',),
                          comments=['No violations']),
        }
        self.asked, self.fail = [], set()
        self.holds, self.window_holds, self.status = [], [], []

        def get(url, binary=False):
            self.asked.append(url)
            if url in self.fail:
                raise RuntimeError('HTTP 500')
            if url == P.LCMO_PAGE:
                return '<a href="https://app.inspecthub.com/public/remote.cfm?token=' + 'T' * 48 + '">x</a>'
            if '&i=' in url:
                return "var DEFAULT_URL = '/uploads/91/generated_inspections/public%5F" + url.split('&i=')[1] + "%2Epdf';"
            if url.endswith('%2Epdf'):
                return re.search(r'public%5F(\d+)%2Epdf', url).group(1).encode()
            return self.listing

        for name, fake in (('_lcmo_get', get),
                           ('_lcmo_report', lambda pdf: (self.reports[pdf], '') if pdf in self.reports
                            else (None, 'not the one-page form (a temporary event)')),
                           ('_hold_freshness', lambda src, day, counted=True, key='', advance=False:
                            self.holds.append((day, key))),
                           ('_hold_window_start', lambda src, start, counted=True, key='', advance=False:
                            self.window_holds.append((counted, key))),
                           ('_set_group_status', lambda group, status, detail='': self.status.append(status)),
                           ('_note_source_lag', lambda group, newest: None),
                           ('_past_deadline', lambda: False),
                           ('_backfill_until', lambda prefix='': None)):
            patcher = mock.patch.object(P, name, fake)
            patcher.start()
            self.addCleanup(patcher.stop)

    def test_the_months_the_window_reaches(self):
        recs = P.fetch_lincoln_mo(since_date='2026-12-05')
        base = P.LCMO_LISTING.format('T' * 48)
        self.assertEqual(self.asked[:2], [P.LCMO_PAGE, base])
        opened = [u for u in self.asked if '&i=' in u]
        # the window is widened to 45 days: November and December rows, never January's
        self.assertEqual(opened, [base + '&i=1440', base + '&i=1446'])
        self.assertEqual([(r['name'], r['inspection_date'], r['risk_score']) for r in recs],
                         [('Example Tavern & Grill', '2026-12-09', 100), ('Example Diner', '2026-12-11', 92)])
        self.assertEqual(recs[1]['source_url'], base + '&i=1446')
        self.assertEqual((self.holds, self.window_holds, self.status), ([], [], []))

    def test_a_report_that_does_not_download_holds_its_month(self):
        self.fail.add(P.LCMO_LISTING.format('T' * 48) + '&i=1446')
        recs = P.fetch_lincoln_mo(since_date='2026-12-05')
        self.assertEqual([r['name'] for r in recs], ['Example Tavern & Grill'])
        self.assertEqual(self.holds, [('2026-12-01', 'report:1446')])
        self.assertEqual(self.status, ['error'])

    def test_a_form_dated_outside_its_month_is_unread_and_a_short_listing_raises(self):
        self.reports[b'1446'] = read(rows=STEAK, date='03/11/2025')
        recs = P.fetch_lincoln_mo(since_date='2026-12-05')
        self.assertEqual([r['name'] for r in recs], ['Example Tavern & Grill'])
        self.listing = LISTING
        with self.assertRaises(RuntimeError):
            P.fetch_lincoln_mo(since_date='2026-12-05')

    def test_a_refusal_ships_nothing(self):
        def refused(url, binary=False):
            if url == P.LCMO_PAGE:
                return ''
            raise P._LcmoBlocked('HTTP 403')
        with mock.patch.object(P, '_lcmo_get', refused):
            self.assertEqual(P.fetch_lincoln_mo(since_date='2026-12-05'), [])
        self.assertEqual(self.status, ['blocked'])
        self.assertEqual(self.window_holds, [(False, 'blocked')])


def text_of(path):
    with open(path, encoding='utf-8') as f:
        return f.read()


class RegistrationTest(unittest.TestCase):
    def test_dispatched_and_scored_on_its_tiers(self):
        self.assertIn("(('lincolnmo', 'troymo', 'lincolncountymo'), LCMO_GROUP, fetch_lincoln_mo)",
                      text_of('dinescores_pipeline.py'))
        import jev_reader
        self.assertIn(P.LCMO_SOURCE, jev_reader.SOURCE_TIER_SCORE_SOURCES)
        self.assertIn(P.LCMO_SOURCE, jev_reader.SOURCE_TIER_SOURCES)

    def test_follow_ups_link_a_page_the_site_knows(self):
        self.assertIn(P.LCMO_PAGE, text_of('functions/_lib/followups.js'))
        self.assertIn(P.LCMO_PAGE, text_of('src/officialLink.js'))

    def test_never_the_bare_lincoln_slug(self):
        self.assertNotIn("('lincoln',", text_of('dinescores_pipeline.py').split('fetch_lincoln_mo)')[0][-200:])


if __name__ == '__main__':
    unittest.main()
