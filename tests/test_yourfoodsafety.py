"""YourFoodSafety Ohio counties: the service's answers into records (markup
in the site's shape, made-up places and people)."""
import collections
import unittest
from unittest import mock

import dinescores_pipeline as P

SEP = '<tr><td>- - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - -</td></tr>'


def wrap(html):
    return ('UPDATE<!--FIELD-->AsideContent<!--FIELD-->HTML<!--FIELD-->210:: This is a test.<!--FIELD--><!--LINE-->'
            'UPDATE<!--FIELD-->AsideContent<!--FIELD-->HTML<!--FIELD-->' + html + '<!--FIELD--><!--LINE-->')


def place(guid, number, name, street, town):
    q = name.replace(' ', '+').replace("'", '%27')
    return (f"<tr><td colspan=2><a href=\"#\" onclick=\"var cEntityGUID;cEntityGUID='{guid}';var cEntityCNO;"
            f"cEntityCNO='{number}';var pcEntityName;pcEntityName='{q}';ServerRequest('SearchForInspections',"
            f"'&cEntityType=FRF&cEntityGUID='+cEntityGUID);return false;\">{name}</a></td></tr>"
            f"<tr><td width=20>&nbsp;</td><td>{street}</td></tr>"
            f"<tr><td width=20>&nbsp;</td><td>{town}<br></td></tr><tr><td>&nbsp;</td></tr>")


PLACES = wrap('<table>' + place('AAAA-1', '101', 'EXAMPLE NOODLE HOUSE', '123 MARKET STREET', 'BOARDMAN, OH 44512')
              + place('BBBB-2', '102', 'SHEETZ CONVENIENCE STORE #000', '9 EXAMPLE ROAD', 'CANFIELD, OH 44406')
              + place('CCCC-3', '103', 'EXAMPLE ELEMENTARY SCHOOL', '50 SCHOOL LANE', 'POLAND, OH 44514') + '</table>')


def listing(*visits):
    rows = ''.join(f"<tr><td><a href=\"#\" onclick=\"var pcInspectionGUID;pcInspectionGUID='{g}';var "
                   f"pcInspectionTable;pcInspectionTable='FRFFIN';ServerRequest('InspectionDetails',x);\">{d}</a>"
                   f"</td><td>&nbsp;</td><td>{t}</td></tr>" for d, t, g in visits)
    return wrap('<table><tr><th>Inspection Date</th><th>&nbsp;</th><th>Inspection Type</th></tr>' + rows + '</table>')


def details(date, vlist, count, critical, comments, blocks, separator_after_comments=True):
    body = (f'<table><tr><td>Close [X]</td></tr><tr><td>NAME</td></tr><tr><td>Date: {date}</td></tr>'
            f'<tr><td>Violation List: {vlist}</td></tr><tr><td>Number of Violations: {count}</td></tr>'
            f'<tr><td>Number of Critical Violations: {critical}</td></tr><tr><td>Comments:</td></tr>')
    body += ''.join(f'<tr><td>{c}</td></tr>' for c in comments)
    for i, b in enumerate(blocks):
        if i or separator_after_comments:
            body += SEP
        body += ''.join(f'<tr><td>{t}</td></tr>' for t in b)
    return wrap(body + SEP + '</table>')


NOODLE = details('12/03/2026', '*03.4.F,03.4.F,06.4.B,01..', 4, 1, [], [
    ['*CRITICAL VIOLATION*', '3717-1-03.4(F)', 'Time/temperature controlled for safety food - cold holding.',
     '3717-1-03.4.F.1: Except during preparation, food shall be maintained at 41 F or less;',
     'OBSERVED SLICED TOMATOES AT 48°F IN THE PREP COOLER. CALL PAT EXAMPLE AT 330-555-0100.'],
    ['3717-1-03.4(F)', 'Time/temperature controlled for safety food - cold holding.', 'Cut melon at 44°F.'],
    ['3717-1-06.4(B)', 'Cleaning - frequency and restrictions.', 'OBSERVED DEBRIS UNDER THE FRYER.'],
    ['VR01.()', 'HACCP plan on premises'],
    ['Employee Health: The operation had an employee health policy on file.'],
], separator_after_comments=False)
SCHOOL = details('12/04/2026', '', 0, 0, ['No violations noted during the standard inspection.Great work!'], [
    ['TCS Food: Observed hot foods being held at 135 F or above.']])
FOLLOWUP = details('12/10/2026', '', 0, 0, ['All items corrected.'], [])


def unwrap(text):
    parts = [p.split('<!--FIELD-->')[-2] for p in text.split('<!--LINE-->') if p.count('<!--FIELD-->') >= 4]
    return max(parts, key=len) if parts else ''


def answers(slug, function, data):
    if function == 'SearchForPlaces':
        return unwrap(PLACES)
    if function == 'SearchForInspections':
        return unwrap({
            'AAAA-1': listing(('12/03/2026', 'Standard', 'N1'), ('12/10/2026', 'Follow up', 'N2'),
                              ('11/20/2026', 'Complaint', 'N3')),
            'CCCC-3': listing(('12/04/2026', 'Standard, 30 Day Inspection', 'S1')),
        }.get(data['cEntityGUID'], listing()))
    return unwrap({'N1': NOODLE, 'N2': FOLLOWUP, 'S1': SCHOOL}[data['pcInspectionGUID']])


class YourFoodSafetyTest(unittest.TestCase):
    def test_details(self):
        rep, why = P._yfs_details(unwrap(NOODLE))
        self.assertEqual(why, '')
        self.assertEqual(rep['date'], '2026-12-03')
        self.assertEqual([(it['section'], it['critical']) for it in rep['items']],
                         [('3717-1-03.4(F)', True), ('3717-1-03.4(F)', False), ('3717-1-06.4(B)', False)])
        self.assertEqual(rep['notes'], ['Employee Health: The operation had an employee health policy on file.'])
        rep, why = P._yfs_details(unwrap(NOODLE).replace('Number of Critical Violations: 1',
                                                          'Number of Critical Violations: 2'))
        self.assertIn('critical', why)
        rep, why = P._yfs_details(unwrap(NOODLE).replace('Number of Violations: 4', 'Number of Violations: 5'))
        self.assertIn('number the violation count', why)

    def test_fetch(self):
        with mock.patch.object(P, '_yfs_call', side_effect=lambda s, slug, f, d: answers(slug, f, d)), \
                mock.patch.object(P, 'YFS_DELAY', 0):
            recs = P.fetch_yourfoodsafety(since_date='2026-11-01', counties=['mahoning'])
        by = {(r['name'], r['inspection_date']): r for r in recs}
        self.assertEqual(sorted(by), [('Example Elementary School', '2026-12-04'),
                                      ('Example Noodle House', '2026-12-03'),
                                      ('Example Noodle House', '2026-12-10')])
        noodle = by[('Example Noodle House', '2026-12-03')]
        # cold holding once at its most severe (critical), debris core: 100 - 5 - 1
        self.assertEqual(noodle['risk_score'], 94)
        self.assertEqual((noodle['priority_violations'], noodle['core_violations']), (1, 1))
        lines = [v for v in noodle['violations'] if v[0] != P.NOTE_CATEGORY]
        self.assertEqual(lines[0][2], '3717-1-03.4(F) OBSERVED SLICED TOMATOES AT 48°F IN THE PREP COOLER.')
        self.assertFalse(any('PAT EXAMPLE' in v[2] or '555' in v[2] or 'HACCP' in v[2] for v in noodle['violations']))
        self.assertEqual((noodle['address'], noodle['city'], noodle['state'], noodle['zip']),
                         ('123 Market Street', 'Boardman', 'OH', '44512'))
        self.assertEqual(noodle['source'], 'Mahoning County Public Health (OH)')
        self.assertEqual(noodle['source_url'], 'https://www.yourfoodsafety.com/mahoning/')
        self.assertEqual(noodle['source_id'], 'yfs_n1')
        self.assertEqual(by[('Example Noodle House', '2026-12-10')]['followup_status'], 'violations_corrected')
        school = by[('Example Elementary School', '2026-12-04')]
        self.assertEqual((school['risk_score'], school['facility_kind']), (100, 'school'))
        self.assertFalse(any('Great work' in v[2] for v in school['violations']))

    def test_places(self):
        places = P._yfs_places(unwrap(PLACES))
        self.assertEqual([(p['guid'], p['name'], p['city'], p['zip']) for p in places],
                         [('AAAA-1', 'EXAMPLE NOODLE HOUSE', 'BOARDMAN', '44512'),
                          ('BBBB-2', 'SHEETZ CONVENIENCE STORE #000', 'CANFIELD', '44406'),
                          ('CCCC-3', 'EXAMPLE ELEMENTARY SCHOOL', 'POLAND', '44514')])
        got, why = P._yfs_place(places[1])
        self.assertIsNone(got)

    def test_counties_added_2026_12_27(self):
        # Mercer, Ashland and Hocking (slug 'hchd') joined on 2026-12-27:
        # each has its own source label and its county page is the page a
        # record and an ungraded follow-up link.
        for slug, label in (('merceroh', 'Mercer County Health District (OH)'),
                            ('ashland', 'Ashland County Health Department (OH)'),
                            ('hchd', 'Hocking County Health Department (OH)')):
            self.assertEqual(P.YFS_COUNTIES[slug], label)
            self.assertIn(label, P.YFS_SOURCES)
            self.assertIn(f'https://www.yourfoodsafety.com/{slug}/', P.YFS_PAGES)
            self.assertIn(f'https://www.yourfoodsafety.com/{slug}/', P.FOLLOWUP_DATASET_URLS)
        self.assertEqual(len(set(P.YFS_COUNTIES.values())), len(P.YFS_COUNTIES))


class HealthSpaceClientsTests(unittest.TestCase):
    def test_jefferson_watertown(self):
        # The Jefferson County / Watertown consortium's HealthSpace client
        # (added 2026-12-27) is its own source.
        self.assertIn('wi/JeffersonWatertown/web.nsf', P.HSP_CLIENTS)
        self.assertIn('Jefferson County Environmental Public Health Consortium (WI)', P.HSP_SOURCES)


if __name__ == '__main__':
    unittest.main()
