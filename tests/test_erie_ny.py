"""Erie County NY: the Department of Health's HealthSpace pages into
records (markup in the site's shape, made-up places and people)."""
import unittest
from unittest import mock

import dinescores_pipeline as P

ID = {k: h * 32 for k, h in zip('ABCDEFGH', 'ABCDEF09')}


def page(body):
    return ('<!DOCTYPE html><html><head><title>Erie County Department of Health</title></head><body>'
            + body + '</body></html>')


def list_row(fid, name, street, town, day):
    return (f'<tr><td class="col-xs-4"><a href="/Clients/NewYork/Erie/Erie_Live_Web.nsf/Food-FacilityHistory?'
            f'OpenView&amp;RestrictToCategory={fid}">{name}</A></td><td>{street}</td><td>{town}</td>'
            f'<td>{day}</td></tr>')


LIST = page('<table><thead><tr class="info"><th>Name</th><th>Facility Location</th><th>City</th>'
            '<th>Last Inspection</th></tr></thead><tbody><!-- content -->'
            + list_row(ID['A'], 'Example Wing Shack', '123 Main Street', 'Buffalo', '10-Dec-2026')
            + list_row(ID['B'], 'Example Middle School', '50 School Road', 'Cheektowaga', '9-Dec-2026')
            + list_row(ID['C'], 'Example Taco Truck', 'Mobile', 'Buffalo', '8-Dec-2026')
            + list_row(ID['D'], 'Old Example Diner', '9 Elm Street', 'Hamburg', '2-Jan-2025')
            + '</tbody></table>')


def facility(name, location, ftype, zip_, visits):
    rows = ''.join(
        f'<tr><td class="col-xs-4"><a href="Food-InspectionDetails?OpenView&amp;RestrictToCategory={iid}">'
        f'{kind} Inspection</a></td><td valign="top" NOWRAP>&nbsp;&nbsp;{day}</td><td valign="top" NOWRAP>'
        f'&nbsp;&nbsp;{c} critical & {n} non-critical</td>' for iid, kind, day, c, n in visits)
    return page(
        '<TABLE><thead><tr><th colspan="2">Facility Details</th></tr></thead>'
        f'<tr><td class="col-xs-4">Facility Name:</td><td class="col-xs-8">{name}</td></tr>'
        f'<tr><td class="col-xs-4">Facility Location:</td><td class="col-xs-8">{location}<br></td></tr></TABLE>'
        '<TABLE><tr><td><a href="HelpTextFacilityType?ReadForm">[?]</a> Facility Type:&nbsp;&nbsp;</td>'
        f'<td>{ftype}</td></tr><tr><td>Phone Number:&nbsp;&nbsp;</td><td>(716) 555-0100</td></tr></TABLE>'
        f'<a href="http://maps.google.com/maps?q=1+Main+Buffalo+USA+{zip_}">See this address on Google Maps.</a>'
        '<TABLE><tr class="info"><td><B>Facility Inspection History: <I>Click on an inspection link</I></B>'
        '</td></tr></TABLE><TABLE><thead><th>Inspection Type</th><th>Inspection Date</th><th>Summary</th>'
        '</thead><!-- content -->' + rows + '</TABLE>')


def item(head, red, corrected, words, action=''):
    cor = "<B><FONT COLOR='#6883CC'>Corrected During Inspection</FONT></B>" if corrected else ''
    act = f'<BR><FONT COLOR=Green><I>{action}</FONT></B></I></FONT>' if action else ''
    return (f'<TR><TD>{head}<br><B><FONT COLOR = "RED">{red}  </FONT></B></FONT></B>{cor} {words}{act}'
            '<BR><IMG SRC="blank.gif" height="5" width="5" alt=""></TD></TR>')


def report(kind, day, items=None):
    body = ('<TABLE><TR><TD>Facility Name:</td><TD>X</td></TR>'
            f'<TR><TD><a href="HelpTextInspectionType?ReadForm">[?]</a> Inspection type:</TD><TD>{kind}</TD></TR>'
            f'<TR><TD>Inspection date:</TD><TD>{day}</TD></TR></TABLE>')
    if items is not None:
        body += ('<TABLE><TR><TD>Violations:<I> A summary of the violations found during the inspection are '
                 'listed below.</I></TD></TR></TABLE><TABLE>' + ' '.join(items) + '</TABLE>')
    return page(body)


WINGS = report('Routine', '10-December-2026', [
    item('14-1.40 (a ) / Potentially hazardous food not stored under proper refrigerated temperature',
         'Critical', True, 'CHICKEN WINGS IN THE PREP COOLER AT 52 DEG F.',
         'Manager Pat Example discarded the wings. Call 716-555-0100 with questions.'),
    item('14-1.40(a) / Food not protected from contamination', '', False, 'Uncovered sauce in the walk-in.'),
    item('14-1.160 / Premises not maintained free of insects/rodents', 'Repeat', False,
         'Mouse droppings observed under the dry storage shelving.'),
    item('14-1.150(a) / Garbage/Refuse not kept in durable/easily cleanable/ insect-proof and rodent-proof '
         'containers', '', False, 'Dumpster lid broken.'),
    item('14-1.190(a). / Food service establishment operating without a valid permit-Permit expired', '', False,
         'Permit expired 11/30/2026.'),
])
SCHOOL_OK = report('Routine', '9-December-2026')
SCHOOL_FOLLOW = report('Re-inspection', '15-December-2026')

PAGES = {
    'Food-ByInspectionDate': LIST,
    ID['A']: facility('Example Wing Shack', '123 Main Street, Buffalo', 'Food Service Establishment', '14201',
                      [(ID['E'], 'Routine', '10-Dec-2026', 1, 4), (ID['F'], 'Complaint', '1-Dec-2026', 0, 0),
                       ('1' * 32, 'Routine', '3-Mar-2025', 0, 1)]),
    ID['B']: facility('Example Middle School', '50 School Road, Cheektowaga', 'School K-12 Food Service', '14225',
                      [(ID['G'], 'Routine', '9-Dec-2026', 0, 0), (ID['H'], 'Re-inspection', '15-Dec-2026', 0, 0)]),
    ID['C']: facility('Example Taco Truck', 'Mobile, Buffalo', 'Mobile Food Service Establishment', '14201', []),
    ID['E']: WINGS, ID['G']: SCHOOL_OK, ID['H']: SCHOOL_FOLLOW,
}


def fake_get(session, path):
    if path.startswith('Food-ByInspectionDate'):
        return LIST if 'Start=1' in path and 'Start=1' == path.split('&')[-1] else page('<h2>No documents found</h2>')
    return PAGES[path.rsplit('=', 1)[-1]]


class ErieTest(unittest.TestCase):
    def test_list(self):
        rows = P._erny_list(LIST)
        self.assertEqual(rows[0], (ID['A'], 'Example Wing Shack', '123 Main Street', 'Buffalo', '2026-12-10'))
        self.assertEqual(len(rows), 4)

    def test_report(self):
        rep, why = P._erny_report(WINGS)
        self.assertEqual(why, '')
        self.assertEqual(rep['day'], '2026-12-10')
        self.assertEqual([(i['section'], i['key'], i['critical'], i['repeat'], i['corrected']) for i in rep['items']],
                         [('14-1.40(a)', '14-1.40(a)', True, False, True), ('14-1.40(a)', '14-1.40(a)', False, False, False),
                          ('14-1.160', '14-1.160', False, True, False), ('14-1.150(a)', '14-1.150(a)', False, False, False),
                          ('14-1.190(a)', '14-1.190(a)', False, False, False)])
        rep, why = P._erny_report(SCHOOL_OK)
        self.assertEqual((rep['items'], why), ([], ''))
        self.assertEqual(P._erny_section('14-1.175(b) -1'), ('14-1.175(b)-1', '14-1.175(b)'))
        self.assertEqual(P._erny_section('14-1.110(b .)'), ('14-1.110(b)', '14-1.110(b)'))
        self.assertEqual(P._erny_section('14-1.44 (critical)'), ('14-1.44', '14-1.44'))

    def test_fetch(self):
        with mock.patch.object(P, '_erny_get', side_effect=fake_get), mock.patch.object(P, 'ERNY_MIN_LIST', 1):
            recs = P.fetch_erie_ny(since_date='2026-11-20')
        by = {(r['name'], r['inspection_date']): r for r in recs}
        self.assertEqual(sorted(by), [('Example Middle School', '2026-12-09'), ('Example Middle School', '2026-12-15'),
                                      ('Example Wing Shack', '2026-12-10')])
        wings = by[('Example Wing Shack', '2026-12-10')]
        # the cold-holding section once at its critical line, pests and garbage core; the permit is a note
        self.assertEqual(wings['risk_score'], 100 - 5 - 2)
        self.assertEqual((wings['priority_violations'], wings['core_violations']), (1, 2))
        lines = [v[2] for v in wings['violations'] if v[0] != P.NOTE_CATEGORY]
        notes = [v for v in wings['violations'] if v[0] == P.NOTE_CATEGORY]
        self.assertTrue(lines[0].startswith('14-1.40(a) Potentially hazardous food not stored under proper '
                                            'refrigerated temperature: CHICKEN WINGS IN THE PREP COOLER AT 52 DEG F. '
                                            'Corrected on site. Corrective action:'))
        self.assertFalse(any('Pat Example' in t or '555' in t for t in lines))
        self.assertEqual(lines[2], '14-1.160 Pests and animals: Mouse droppings observed under the dry storage '
                                   'shelving. Repeat violation.')
        self.assertEqual(lines[3], '14-1.150(a) Dumpster lid broken.')
        self.assertEqual(len(notes), 1)
        self.assertEqual(notes[0][1], P.NOTE_TIER_ON_CITED)
        self.assertIn('Permit expired', notes[0][2])
        self.assertEqual((wings['address'], wings['city'], wings['state'], wings['zip'], wings['metro']),
                         ('123 Main Street', 'Buffalo', 'NY', '14201', 'Buffalo'))
        self.assertEqual(wings['source'], P.ERNY_SOURCE)
        self.assertEqual(wings['source_url'], P.ERNY_BASE + 'Food-InspectionDetails?OpenView&RestrictToCategory=' + ID['E'])
        self.assertEqual(wings['source_id'], 'erny_' + ID['E'].lower())
        school = by[('Example Middle School', '2026-12-09')]
        self.assertEqual((school['risk_score'], school['facility_kind']), (100, 'school'))
        follow = by[('Example Middle School', '2026-12-15')]
        self.assertEqual((follow['followup_status'], follow['risk_score'], follow['source_url']),
                         ('violations_corrected', None, P.ERNY_PAGE))
        self.assertIn(P.ERNY_PAGE, P.FOLLOWUP_DATASET_URLS)
        self.assertIsNotNone(P._d1_followup_row('rid', follow))

    def test_counts_must_be_met(self):
        short = facility('Example Wing Shack', '123 Main Street, Buffalo', 'Food Service Establishment', '14201',
                         [(ID['E'], 'Routine', '10-Dec-2026', 2, 4)])
        pages = dict(PAGES, **{ID['A']: short})
        with mock.patch.object(P, '_erny_get', side_effect=lambda s, path: (
                fake_get(s, path) if path.startswith('Food-ByInspectionDate') else pages[path.rsplit('=', 1)[-1]])), \
                mock.patch.object(P, 'ERNY_MIN_LIST', 1), mock.patch.object(P, '_hold_freshness') as hold:
            recs = P.fetch_erie_ny(since_date='2026-11-20')
        self.assertNotIn('Example Wing Shack', {r['name'] for r in recs})
        hold.assert_called_once()


if __name__ == '__main__':
    unittest.main()


class _Answer:
    def __init__(self, code):
        self.status_code, self.text = code, 'page'

    def raise_for_status(self):
        if self.status_code >= 400:
            err = P.requests.HTTPError(str(self.status_code))
            err.response = self
            raise err


class _Site:
    def __init__(self, codes):
        self.codes = list(codes)

    def get(self, url, timeout=None):
        return _Answer(self.codes.pop(0) if self.codes else 200)


class SlowDownTest(unittest.TestCase):
    """A 405 or 429 is a request to slow down: wait and ask again, within a
    budget; a 401 or 403 stops the run."""

    def setUp(self):
        P._ERNY_RATE.update(pauses=0, until=0.0)
        self.patches = [mock.patch.object(P, 'ERNY_DELAY', 0), mock.patch.object(P, 'ERNY_RATE_PAUSE', 0.001)]
        for p in self.patches:
            p.start()

    def tearDown(self):
        for p in self.patches:
            p.stop()

    def test_pause_then_read(self):
        self.assertEqual(P._erny_get(_Site([405, 200]), 'x'), 'page')
        self.assertEqual(P._ERNY_RATE['pauses'], 1)

    def test_budget_runs_out(self):
        with mock.patch.object(P, 'ERNY_RATE_PAUSES', 2):
            with self.assertRaises(P.requests.HTTPError):
                P._erny_get(_Site([429] * 10), 'x')
        self.assertEqual(P._ERNY_RATE['pauses'], 2)

    def test_refusal_stops(self):
        with self.assertRaises(P._AchdBlocked):
            P._erny_get(_Site([403]), 'x')
        self.assertEqual(P._ERNY_RATE['pauses'], 0)


class SliceTest(unittest.TestCase):
    def test_slice_pattern(self):
        self.assertTrue(P._ERNY_SLICE_RE.match('1/3'))
        self.assertFalse(P._ERNY_SLICE_RE.match('a/3'))
        self.assertLessEqual(60 / (P.ERNY_DELAY * P.ERNY_WORKERS) * 5, 100,
                             'stay under about 100 pages in five minutes')

    def test_a_slice_is_every_nth_facility_from_the_kth(self):
        todo = list(range(10))
        with mock.patch.dict(P.os.environ, {'FACILITY_SLICE': '1/3'}):
            self.assertEqual(P._facility_slice(todo, 'x'), [1, 4, 7])
        with mock.patch.dict(P.os.environ, {'ERNY_SLICE': '0/5'}):                  # its first name still reads
            self.assertEqual(P._facility_slice(todo, 'x'), [0, 5])
        for bad in ('', '3/3', 'a/3', '1'):
            with mock.patch.dict(P.os.environ, {'FACILITY_SLICE': bad}):
                self.assertEqual(P._facility_slice(todo, 'x'), todo)
        # the n slices cover the list between them, each facility once
        got = []
        for k in range(4):
            with mock.patch.dict(P.os.environ, {'FACILITY_SLICE': f'{k}/4'}):
                got += P._facility_slice(todo, 'x')
        self.assertEqual(sorted(got), todo)

    def test_a_round_goes_on_where_the_last_run_stopped(self):
        todo = [{'k': c} for c in 'abcdef']
        now = P.datetime(2026, 12, 24)
        fresh = {'sources': {'S': {'group': 'G', 'round_at': 'd'}}}
        with mock.patch.object(P, '_FRESHNESS', fresh), mock.patch.object(P, '_backfill_until', lambda prefix='': ''):
            self.assertEqual([p['k'] for p in P._round_order(todo, 'S', 'k', now)], list('defabc'))
            # a facility gone from the list: the next one in order
            fresh['sources']['S']['round_at'] = 'cc'
            self.assertEqual([p['k'] for p in P._round_order(todo, 'S', 'k', now)], list('defabc'))
            P._round_mark('S', 'G', 'b')
            self.assertEqual(fresh['sources']['S']['round_at'], 'b')
            P._round_mark('S', 'G', '')
            self.assertNotIn('round_at', fresh['sources']['S'])
            self.assertEqual([p['k'] for p in P._round_order(todo, 'S', 'k', now)], list('abcdef'))
        # a history chunk starts by the calendar and leaves no mark
        with mock.patch.object(P, '_FRESHNESS', fresh), \
                mock.patch.object(P, '_backfill_until', lambda prefix='': '2026-12-24'):
            k = (now.toordinal() * 997) % 6
            self.assertEqual(P._round_order(todo, 'S', 'k', now), todo[k:] + todo[:k])
            P._round_mark('S', 'G', 'e')
            self.assertNotIn('round_at', fresh['sources']['S'])
