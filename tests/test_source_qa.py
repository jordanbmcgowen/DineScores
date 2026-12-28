"""Offline tests for scripts/source_qa.py (the rotating source audit) and
scripts/source_qa_capture.py. No network: documents are built in memory and
the site and GitHub are fakes."""
import gzip
import json
import re
import os
import sys
import tempfile
import unittest
import unittest.mock
from datetime import date

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, os.path.join(ROOT, 'scripts'))
sys.path.insert(0, ROOT)

import source_qa as q              # noqa: E402
import source_qa_capture as cap    # noqa: E402

DP = q.load_pipeline()


def doc(body, url='https://agency.example/x', ctype='text/html'):
    if isinstance(body, str):
        body = body.encode('utf-8')
    return q.Doc({'url': url, 'final_url': url, 'ctype': ctype}, body, DP)


def record(name='Taco Place', address='12 Main St', city='Springfield', day='2026-11-03', lines=(),
           source_id='', url='', **kw):
    r = {'name': name, 'address': address, 'city': city, 'state': 'IL', 'inspection_date': day,
         'source_id': source_id, 'source_url': url, 'risk_score': 90, 'inspection_type': 'Routine',
         'violations': [['other', 'core', t] for t in lines]}
    r.update(kw)
    return r


UNIT = {'unit': 'testunit', 'kind': 'other', 'run': 'testunit', 'labels': ['Test Source'], 'state': 'IL',
        'fetchers': [], 'group': 'Test', 'spans': [], 'size': 500, 'heavy': 0}


class NeedlesAndJsonTest(unittest.TestCase):
    def test_id_needles_drop_prefix_and_date(self):
        n = q.id_needles('abl_12345_2026-11-03')
        self.assertIn('abl_12345_2026-11-03', n)
        self.assertIn('12345', n)
        self.assertNotIn('2026-11-03', n)
        self.assertEqual(q.id_needles(''), [])
        self.assertEqual(q.id_needles('2026-11-03'), [])

    def test_arcgis_float_ids_read_as_integers(self):
        self.assertEqual(q._scalar(26001036.0), '26001036')
        self.assertEqual(q._scalar(2.5), '2.5')
        rows = {'features': [{'attributes': {'CONTROL': 26001036.0, 'DESCRIPTION': 'Raw eggs over salad'}},
                             {'attributes': {'CONTROL': 26001037.0, 'DESCRIPTION': 'Other place'}}]}
        text = q.excerpt(doc(json.dumps(rows), ctype='application/json'), ['26001036'])
        self.assertIn('Raw eggs over salad', text)
        self.assertNotIn('Other place', text)

    def test_json_rows_of_the_day_only(self):
        rows = [{'id': 'P1', 'date': '2026-11-03T00:00:00', 'comment': 'Mouse droppings in storage'},
                {'id': 'P1', 'date': '2026-09-01T00:00:00', 'comment': 'Old visit line'},
                {'id': 'P2', 'date': '2026-11-03T00:00:00', 'comment': 'Another place'}]
        text = q.excerpt(doc(json.dumps(rows), ctype='application/json'), ['P1'], day='2026-11-03')
        self.assertIn('Mouse droppings', text)
        self.assertNotIn('Old visit line', text)
        self.assertNotIn('Another place', text)


class DatedFieldTest(unittest.TestCase):
    """A feed with a row per cited item, no visit id and the date as an epoch
    moment (Suffolk County NY): a place's rows are a record's only on the
    record's own day in the agency's time zone."""
    DATES = [(re.compile('^Inspection_?Date$', re.I), 'America/New_York')]

    @staticmethod
    def feed(*rows):
        return doc(json.dumps({'features': [{'attributes': {'Facility_ID': fid, 'Inspection_Date': ms,
                                                              'Violation_Text': text}} for fid, ms, text in rows]}),
                   url='https://services.example/FeatureServer/0/query?resultOffset=0', ctype='application/json')

    def test_epoch_day_in_the_agencys_zone(self):
        # 2025-12-31 20:45 UTC is 15:45 Eastern; 2026-01-01 01:30 UTC is still New Year's Eve there
        self.assertEqual(q._epoch_day(1767213900000, 'America/New_York'), '2025-12-31')
        self.assertEqual(q._epoch_day(1767231000000, 'America/New_York'), '2025-12-31')
        self.assertEqual(q._epoch_day(1767231000000), '2026-01-01')
        self.assertEqual(q._epoch_day('1767213900000', 'America/New_York'), '2025-12-31')
        self.assertEqual(q._epoch_day(1767213900, 'America/New_York'), '2025-12-31')    # seconds
        for not_a_moment in ('12/31/2025', '', None, True, 3, 'FA0002967'):
            self.assertEqual(q._epoch_day(not_a_moment, 'America/New_York'), '')

    def test_rows_of_the_records_day_only(self):
        d = self.feed(('FA1', 1767213900000, 'Raw chicken stored over lettuce'),
                      ('FA1', 1767231000000, 'An evening line of the same visit day'),
                      ('FA1', 1751400000000, 'Mouse droppings at the July visit'),
                      ('FA2', 1767213900000, 'Another place'))
        text = q.excerpt(d, ['FA1'], day='2025-12-31', dates=self.DATES)
        self.assertIn('Raw chicken', text)
        self.assertIn('An evening line', text)          # 01:30 UTC on Jan 1 is Dec 31 in New York
        self.assertNotIn('July visit', text)
        self.assertNotIn('Another place', text)
        # read as UTC the evening row would be another day's
        utc = [(self.DATES[0][0], 'UTC')]
        self.assertNotIn('An evening line', q.excerpt(d, ['FA1'], day='2025-12-31', dates=utc))

    def test_a_page_with_only_other_days_gives_nothing(self):
        d = self.feed(('FA1', 1751400000000, 'Mouse droppings at the July visit'))
        self.assertEqual(q.excerpt(d, ['FA1'], day='2025-12-31', dates=self.DATES), '')
        # without the entry the whole place is the excerpt, as before
        self.assertIn('July visit', q.excerpt(d, ['FA1'], day='2025-12-31'))

    def test_rows_without_the_field_are_matched_on_their_text(self):
        d = doc(json.dumps([{'id': 'FA1', 'when': '2025-12-31T00:00:00', 'note': 'Kept by its text date'},
                            {'id': 'FA1', 'when': '2025-07-01T00:00:00', 'note': 'Old visit'}]),
                ctype='application/json')
        text = q.excerpt(d, ['FA1'], day='2025-12-31', dates=self.DATES)
        self.assertIn('Kept by its text date', text)
        self.assertNotIn('Old visit', text)

    def test_check_unit_leaves_an_earlier_visit_out(self):
        rows, recs = [], []
        for n in range(6):
            rows.append((f'FA000{n}77', 1767213900000, f'Cold holding at 5{n}F observed in the walk-in cooler'))
            recs.append(record(name=f'Place {n}', address=f'{n} Elm St', day='2025-12-31',
                               lines=[f'Cold holding at 5{n}F observed in the walk-in cooler'],
                               source_id=f'sfk_FA000{n}77_20251231'))
        rows.append(('FA000077', 1751400000000, 'Mouse droppings observed behind the fryer line'))
        d = self.feed(*rows)
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, 'allow.json')
            with open(path, 'w') as f:
                json.dump({'dates': {'testunit': [{'field': '^Inspection_?Date$', 'zone': 'America/New_York',
                                                   'reason': 'a row per cited item, no visit id'}]}}, f)
            allow = q.load_allowlist(path)
        chk = q.check_unit(UNIT, recs, [d], DP, allow=allow, site=None)
        self.assertEqual((chk['verdict'], chk['counts']['linked']), ('pass', 6))
        # without the entry July's line reads as text the December record left out
        chk = q.check_unit(UNIT, recs, [d], DP, allow={}, site=None)
        self.assertEqual(chk['verdict'], 'review')
        self.assertIn('Mouse droppings', chk['results'][0]['flags'][0][2])


class DaySliceTest(unittest.TestCase):
    PAGE = ('Facility: Taco Place\nInspection 12/03/2026 Routine\nCold holding at 50F observed.\n'
            'Inspection 11/01/2026 Routine\nHand sink blocked by boxes.\nFooter text')

    def test_slice_keeps_the_day(self):
        part = q.day_slice(self.PAGE, '2026-12-03')
        self.assertIn('Cold holding', part)
        self.assertNotIn('Hand sink', part)
        part = q.day_slice(self.PAGE, '2026-11-01')
        self.assertIn('Hand sink', part)
        self.assertNotIn('Cold holding', part)

    def test_one_date_or_absent_day_is_no_slice(self):
        self.assertEqual(q.day_slice('Inspection 12/03/2026\nCold holding at 50F', '2026-12-03'), '')
        self.assertEqual(q.day_slice(self.PAGE, '2026-10-01'), '')

    def test_excerpt_keeps_whole_page_when_slice_loses_the_lines(self):
        page = ('Report 12/03/2026\nprevious visit 11/01/2026\nCold holding at 50F observed in walk-in.')
        d = doc(page)
        text = q.excerpt(d, [], day='2026-12-03', lines=['Cold holding at 50F observed in walk-in.'])
        self.assertIn('Cold holding', text)


class ShortYearCellTest(unittest.TestCase):
    def test_a_cell_that_is_a_two_digit_year_date(self):
        text = 'Taco Place\n|\n12/22/26\n|\nMilk at 45.\nLast service was on 10/22/26.\nTaco Place\n|\n9/2/26\n|\nClean.\n'
        self.assertEqual([d for _, d in q._dates_in(text)], ['2026-12-22', '2026-09-02'])
        self.assertIn('Milk at 45', q.day_slice(text, '2026-12-22'))
        self.assertNotIn('Clean', q.day_slice(text, '2026-12-22'))


class LinkTest(unittest.TestCase):
    def test_own_url_beats_name_and_date(self):
        own = doc('Taco Place 11/03/2026 Cold holding at 50F observed', url='https://a.example/insp?id=9')
        other = doc('Taco Place 11/03/2026 something else entirely', url='https://a.example/list')
        r = record(lines=['Cold holding at 50F observed'], url='https://a.example/insp?id=9')
        d, text, how, picked = q.link(r, [other, own], {'https://a.example/insp?id=9': 1})
        self.assertIs(d, own)
        self.assertEqual(how, 'url')

    def test_a_url_value_every_document_holds_does_not_link(self):
        # Georgia's report links all carry rtype=food_2015 and dsn=DHD_87:
        # a clean visit (no lines to tell pages apart) tied on them with every
        # facility history and the smallest one won (2026-12-26 run).
        def history(fsim, extra=''):
            return ('{"inspections": [{"date": "12-09-2026", "printablePath": '
                    f'"_report_full.cfm?fsimID={fsim}&rtype=food_2015&dsn=DHD_87"{extra}}}]}}')
        others = [doc(history(57567000 + i), url=f'https://ga.example/API/inspectionsData/F{i}')
                  for i in range(6)]
        own = doc(history(57568138, ', "notes": "' + 'x' * 500 + '"'),
                  url='https://ga.example/API/inspectionsData/OWN', ctype='application/json')
        r = record(day='2026-12-09', source_id='ga_57568138',
                   url='https://ga.example/_report_full.cfm?fsimID=57568138&rtype=food_2015&dsn=DHD_87')
        d, text, how, picked = q.link(r, others + [own], {r['source_url']: 1})
        self.assertIs(d, own)
        self.assertEqual(how, 'id')

    def test_page_with_fewer_parameters(self):
        page = doc('Taco Place\n11/03/2026\nCold holding at 50F observed', url='https://a.example/fac?f=7')
        r = record(lines=['Cold holding at 50F observed'], url='https://a.example/fac?f=7&insp=3')
        d, text, how, picked = q.link(r, [page], {r['source_url']: 1})
        self.assertIs(d, page)

    def test_name_match_beats_address_match(self):
        store = doc('HANNAFORD FOOD & DRUG 1127 NORTH AVE 12/2/2026 floors dirty', url='https://a.example/r1')
        counter = doc('WAGO-HANNAFORD 8161 1127 NORTH AVE 12/2/2026 no violations', url='https://a.example/r2')
        r = record(name='Wago-Hannaford 8161', address='1127 North Ave', day='2026-12-02')
        d, text, how, picked = q.link(r, [store, counter], {})
        self.assertIs(d, counter)
        self.assertEqual(how, 'name+date')
        r2 = record(name='Somebody Else', address='1127 North Ave', day='2026-12-02')
        d, text, how, picked = q.link(r2, [store], {})
        self.assertEqual(how, 'address+date')

    def test_record_spread_over_two_pages(self):
        # an ArcGIS table paged in two: the inspection's rows sit on both
        page1 = doc(json.dumps({'features': [
            {'attributes': {'CONTROL': 26001036.0, 'DESCRIPTION': 'Raw chicken stored above lettuce in cooler'}},
            {'attributes': {'CONTROL': 26001099.0, 'DESCRIPTION': 'unrelated'}}]}),
            url='https://gis.example/20?offset=0', ctype='application/json')
        page2 = doc(json.dumps({'features': [
            {'attributes': {'CONTROL': 26001036.0, 'DESCRIPTION': 'Hand sink blocked with dirty pans'}}]}),
            url='https://gis.example/20?offset=1000', ctype='application/json')
        r = record(lines=['Raw chicken stored above lettuce in cooler', 'Hand sink blocked with dirty pans'],
                   source_id='sxf_100234_26001036')
        d, text, how, picked = q.link(r, [page1, page2], {})
        self.assertIn('Raw chicken', text)
        self.assertIn('Hand sink', text)
        self.assertNotIn('unrelated', text)
        self.assertEqual(how, 'id+1')
        self.assertEqual(len(picked), 2)


    def test_report_without_name_or_street_links_by_its_lines(self):
        # Vermont's report can print the licence holder and no name or street;
        # the search page that names the place holds none of its findings
        search = doc('Healthy Living Market And Cafe 129 Market St Williston, VT 11/10/2026 98',
                     url='https://vt.example/Search.aspx')
        report = doc('Licensee Name ROAD TO HANA INC 66302 Williston / VT 11/10/2026 Routine '
                     '26 5-208.26 mechanical dishwasher racks stored on floor below dishwash machine exit shelf. '
                     '39 5-217.39 all restroom vents have dust/dirt accumulation. Clean and maintain.',
                     url='https://vt.example/File.aspx?ID=1', ctype='application/pdf')
        other = doc('Licensee Name SOMEONE 66303 Burlington / VT 11/10/2026 Routine 12 floors dirty under fryer',
                    url='https://vt.example/File.aspx?ID=2', ctype='application/pdf')
        report._text, other._text = report.raw, other.raw      # no PDF reader needed for the test
        r = record(name='Healthy Living Market And Cafe', address='129 Market St', city='Williston',
                   day='2026-11-10', url='https://vt.example/Search.aspx',
                   lines=['26: 5-208.26 mechanical dishwasher racks stored on floor below dishwash machine exit shelf.',
                          '39: 5-217.39 all restroom vents have dust/dirt accumulation. Clean and maintain.'])
        d, text, how, picked = q.link(r, [search, report, other], {'https://vt.example/Search.aspx': 9})
        self.assertIs(d, report)
        self.assertEqual(how, 'lines+date')


    def test_a_list_page_gives_a_place_only_its_own_row(self):
        # Arkansas: every observation postback answers the day's whole list
        # and, below it, the panel of the one place whose lines were asked for
        rows = ''.join(f'{n} {n.upper()} ST LITTLE ROCK 11/25/2026 Routine\n'
                       for n in ('Boyd Farmhouse Inn', 'Carolyns Corner BBQ', 'Chilis Grill', 'Snack Mart Store'))
        page = doc(f'<table>{rows}</table>145 record(s) found. Inspection Observation(s): 11/25/2026 '
                   'SUBWAY 2073 4700 Towson Ave --Observation: Meatballs in hot hold measured 113F.',
                   url='https://ar.example/search.aspx')
        recs = [record(name=n, day='2026-11-25', url='https://ar.example/search.aspx')
                for n in ('Boyd Farmhouse Inn', 'Carolyns Corner BBQ', 'Chilis Grill', 'Snack Mart Store')]
        recs.append(record(name='Subway 2073', day='2026-11-25', url='https://ar.example/search.aspx',
                           lines=['Meatballs in hot hold measured 113F.']))
        names = q.NameIndex(recs)
        counts = {'https://ar.example/search.aspx': 9}
        d, text, how, _ = q.link(recs[3], [page], counts, names=names)
        self.assertEqual(how, 'name+date')
        self.assertIn('Snack Mart', text)
        self.assertNotIn('Meatballs', text)
        d, text, how, _ = q.link(recs[4], [page], counts, names=names)
        self.assertIn('Meatballs in hot hold', text)
        self.assertNotIn('Snack Mart', text)

    def test_a_row_ends_at_the_panel_of_a_place_left_out(self):
        # the panel names a school the fetcher leaves out: no run name ends
        # the last row before it, the unit's row end does
        rows = ''.join(f'{n} {n.upper()} ST 11/25/2026 Routine\n'
                       for n in ('Boyd Farmhouse Inn', 'Carolyns Corner BBQ', 'Chilis Grill', 'El Zancudo Cafe'))
        page = doc(f'<table>{rows}</table>\nInspection Observation(s): 11/25/2026\n'
                   'PLEASANT VIEW SCHOOL 5750 Hornet Lane\n--Observation: No hand wash sign.',
                   url='https://ar.example/search.aspx')
        recs = [record(name=n, day='2026-11-25', url='https://ar.example/search.aspx')
                for n in ('Boyd Farmhouse Inn', 'Carolyns Corner BBQ', 'Chilis Grill', 'El Zancudo Cafe')]
        counts = {'https://ar.example/search.aspx': 9}
        d, text, how, _ = q.link(recs[3], [page], counts, names=q.NameIndex(recs))
        self.assertIn('No hand wash', text)
        ends = [re.compile(r'^Inspection Observation\(s\):', re.I | re.M)]
        d, text, how, _ = q.link(recs[3], [page], counts, names=q.NameIndex(recs, ends=ends))
        self.assertIn('El Zancudo', text)
        self.assertNotIn('No hand wash', text)

    def test_a_report_naming_few_places_is_read_whole(self):
        names = q.NameIndex([record(name='Target Store 1234'), record(name='Starbucks Coffee')])
        text = 'Target Store 1234 Main St. Starbucks Coffee counter: milk at 50F in the reach-in.'
        self.assertIsNone(names.row(text, record(name='Target Store 1234')))

    def test_comma_separated_bytes_are_a_csv(self):
        body = ('SERIAL_NUMBER,VIOLATION_STATUS,VIOLATION_CODE,VIOLATION_DESCRIPTION,POINTS\n'
                'DA6331494,OUT OF COMPLIANCE,F122,HOT AND COLD WATER AVAILABLE,2.00\n'
                'DA6331494,OUT OF COMPLIANCE,F141,"PLUMBING: FIXTURES, BACKFLOW DEVICE, DRAINAGE",1.00\n'
                'DA6331526,OUT OF COMPLIANCE,F115,FOOD CONTACT SURFACES: CLEAN AND SANITIZED,4.00\n')
        d = doc(body, url='https://www.arcgis.com/sharing/rest/content/items/x/data', ctype='application/octet-stream')
        self.assertEqual(d.kind, 'csv')
        part = q.excerpt(d, ['DA6331494'])
        self.assertIn('PLUMBING', part)
        self.assertNotIn('FOOD CONTACT', part)
        self.assertEqual(doc('one line, of prose\nand another', ctype='text/plain').kind, 'text')

class QaEmptiesTest(unittest.TestCase):
    """The live Source QA runs of 2026-12-27: Kentucky's cited items only in
    a hover box, its county pages served at session addresses, Hedgerow
    checklists that never repeat their inspection id, and fetchers that
    failed reading as an empty window."""

    @staticmethod
    def cdp_row(name, street, day, score, items):
        # the page escapes a quote in the name and the items with a backslash
        lis = ''.join(f'<li>{i}</li>' for i in items).replace("'", "\\'")
        esc = name.replace("'", "\\'")
        return (f'<tr><td class="ttc">{name} </td><td class="ttc">{street} </td><td class="ttc">MURRAY </td>'
                f'<td class="ttc">{day} </td><td class="ttc"><span><a onclick=\'gPersist=true;\' '
                f'onmouseover="SaveMousePosition(event); detailRolloverPopup(\'{esc}\', \'\', '
                f'\'<ul>{lis}</ul>\', true, 300, 200, true);">{score}</a></span></td></tr>\n')

    def cdp_page(self, rows, county):
        url = f'https://public.cdpehs.com/KYEnvPBL/(S(abc{county}xyz))/VW_PUBLIC_EST_INSP/' \
              f'ShowVW_PUBLIC_EST_INSPTable.aspx?COUNTY={county}'
        return doc('<table>' + ''.join(self.cdp_row(*r) for r in rows) + '</table>', url=url)

    def test_hover_items_are_part_of_the_page(self):
        items = q.rollover_items("SaveMousePosition(event); detailRolloverPopup('JOE\\'S', '', "
                                 "'<ul><li>Certified food protection manager</li><li>Owner\\'s sink &amp; "
                                 "drain</li></ul>', true, 300, 200, true);")
        self.assertEqual(items, ['Certified food protection manager', "Owner's sink & drain"])
        self.assertEqual(q.rollover_items("detailRolloverPopup('X', '', '<ul></ul>', true)"), [])
        page = self.cdp_page([('KOPAN', '1 MAIN ST.', '12/10/2026', 96,
                               ['Food stored covered', 'Proper cold holding temperatures'])], 18)
        text = page.text
        self.assertIn('Proper cold holding temperatures', text)
        self.assertLess(text.index('12/10/2026'), text.index('Food stored covered'))

    def test_session_segment_is_not_part_of_the_address(self):
        self.assertEqual(q.session_free('https://h.example/KY/(S(x1y2))/VW/T.aspx?COUNTY=17'),
                         'https://h.example/KY/VW/T.aspx?COUNTY=17')
        self.assertEqual(q.session_free('https://h.example/a/(A(p)S(q))/b'), 'https://h.example/a/b')
        self.assertEqual(q.session_free('https://h.example/a/(menu)/b'), 'https://h.example/a/(menu)/b')

    def test_the_county_page_at_the_records_own_address_wins(self):
        # Pagliai's (Murray, county 18) linked to county 17's "PAGLIAI'S
        # PIZZA" by name and date; the county list is the record's own
        # address, shared by every place of the county
        filler = [('ALPHA DINER', '2 A ST.', '12/7/2026', 100, []), ('BRAVO GRILL', '3 B ST.', '11/2/2026', 98, []),
                  ('CHARLIE CAFE', '4 C ST.', '10/1/2026', 97, []), ('DELTA DONUTS', '5 D ST.', '9/9/2026', 100, [])]
        own_url = ('https://public.cdpehs.com/KYEnvPBL/VW_PUBLIC_EST_INSP/'
                   'ShowVW_PUBLIC_EST_INSPTable.aspx?COUNTY=18')
        for lines in ([], ['Food stored covered', 'Proper cold holding temperatures']):
            other = self.cdp_page([("PAGLIAI'S PIZZA", '9 E ST.', '6/17/2026', 95, ['Gloves used properly'])]
                                  + filler, 17)
            mine = self.cdp_page(filler + [("PAGLIAI'S", '970 CHESTNUT ST.', '12/7/2026', 73 if lines else 100,
                                            lines)] + filler, 18)
            recs = [record(name=n.title(), day='2026-12-07', url=own_url) for n, *_ in filler]
            r = record(name="Pagliai's", address='970 Chestnut St.', city='Murray', day='2026-12-07',
                       url=own_url, lines=lines)
            d, text, how, _ = q.link(r, [other, mine], {own_url: 9}, names=q.NameIndex(recs + [r]))
            self.assertIs(d, mine, lines)
            self.assertEqual(how, 'name+date')
            for line in lines:
                self.assertIn(line, text)

    def test_a_checklist_named_by_its_address_is_the_records(self):
        # Hedgerow: inspectionResults/<inspection id> is a bare list of the
        # form's items; the inspection's own JSON names the id and no item
        iid = 'bf784b53-ed20-4f73-a0a1-834ecfe7540c'
        base = 'https://ach-portal.example/api/disclosure/program'
        details = doc(json.dumps({'id': iid, 'facilityName': 'Bay Leaf', 'date': '2026-12-03T10:00:00',
                                  'score': 91}), url=f'{base}/inspectionDetails/{iid}', ctype='application/json')
        checklist = doc(json.dumps([
            {'id': 'c1', 'description': 'Hands clean and properly washed; gloves used properly',
             'result': 'Out of Compliance', 'writtenComment': 'Employee did not wash hands before gloving.'},
            {'id': 'c2', 'description': 'Proper hot and cold holding temperatures', 'result': 'In Compliance'}]),
            url=f'{base}/inspectionResults/{iid}', ctype='application/json')
        r = record(name='Bay Leaf', day='2026-12-03', source_id=f'alameda_{iid}',
                   lines=['Hands clean and properly washed; gloves used properly: Employee did not wash '
                          'hands before gloving.'])
        d, text, how, _ = q.link(r, [details, checklist], {})
        self.assertIs(d, checklist)
        self.assertIn('did not wash hands', text)
        # a JSON document whose address does not name the record gives nothing
        self.assertEqual(q.excerpt(doc(checklist.raw, url=f'{base}/inspectionResults/other',
                                       ctype='application/json'), [iid]), '')
        # the Food Code paragraph a citation quotes is dropped by its path,
        # the item's own title (also a 'description') is kept
        text = '[0].description: Food contact surfaces: clean and sanitized\n' \
               '[0].cannedComments[0].description: All food contact surfaces shall be clean and sanitized.'
        allow = {('field', 'alameda'): [(re.compile(r'(?:^|\.)cannedComments\.description$', re.I), '', False)]}
        kept = q.drop_fields(text, dict(UNIT, unit='alameda'), allow)
        self.assertIn('clean and sanitized', kept)
        self.assertNotIn('shall be', kept)
        repo = q.load_allowlist()
        self.assertEqual(q.drop_fields(text, dict(UNIT, unit='kentmi', labels=[]), repo), kept)

    def test_a_failed_fetch_is_an_error_not_an_empty_window(self):
        before = {'groups': {'Test': {'last_run': {'status': 'ok', 'at': '2026-12-20', 'run': '1'}}}}
        with tempfile.TemporaryDirectory() as out:
            self.assertIsNone(q.fetch_outcome(UNIT, before, out))           # nothing written
            after = {'groups': {'Test': {'last_run': {'status': 'error', 'at': '2026-12-27', 'run': '2',
                                                      'detail': 'licence list unread (HTTP 502)'}}}}
            with open(os.path.join(out, 'freshness.json'), 'w') as f:
                json.dump(after, f)
            self.assertEqual(q.fetch_outcome(UNIT, before, out)['detail'], 'licence list unread (HTTP 502)')
            self.assertIsNone(q.fetch_outcome(UNIT, after, out))            # the input's own outcome
            self.assertIsNone(q.fetch_outcome(dict(UNIT, group=''), before, out))

    def audit(self, outcome, recs, code=0):
        before = {'groups': {'Test': {'last_run': {'status': 'ok', 'run': '1'}}}}
        with tempfile.TemporaryDirectory() as root:
            out_dir = os.path.join(root, UNIT['unit'])

            def fake_run(unit, out_dir_, **kw):
                os.makedirs(out_dir_, exist_ok=True)
                if outcome:
                    with open(os.path.join(out_dir_, 'freshness.json'), 'w') as f:
                        json.dump({'groups': {'Test': {'last_run': outcome}}}, f)
                return {'start': '2026-11-24', 'end': '2026-11-26', 'exit': code, 'seconds': 1,
                        'records': recs, 'capture': os.path.join(out_dir_, 'capture'), 'log': ''}
            check = {'verdict': 'empty' if not recs else 'pass', 'counts': {}, 'flags': {}, 'note': ''}
            with unittest.mock.patch.object(q, 'run_unit', fake_run), \
                    unittest.mock.patch.object(q, 'load_capture', return_value=[]), \
                    unittest.mock.patch.object(q, 'check_unit', return_value=check), \
                    unittest.mock.patch.object(q, 'settled_days', return_value=''), \
                    unittest.mock.patch.object(q, 'write_packets', return_value=[]), \
                    unittest.mock.patch.object(q, '_examples', return_value=[]):
                return q.audit_unit(UNIT, root, DP, before, {}, days=3, minutes=20)

    def test_audit_verdict_from_the_fetch_outcome(self):
        res = self.audit({'status': 'error', 'run': '2', 'detail': 'licence list unread (HTTP 502)'}, [])
        self.assertEqual(res['verdict'], 'error')
        self.assertIn('fetch error: licence list unread (HTTP 502)', res['note'])
        res = self.audit({'status': 'skipped', 'run': '2', 'detail': '442 facilities unread'}, [])
        self.assertEqual(res['verdict'], 'error')
        # a quiet window that read fine stays empty
        self.assertEqual(self.audit({'status': 'ok', 'run': '2', 'detail': ''}, [])['verdict'], 'empty')
        self.assertEqual(self.audit(None, [])['verdict'], 'empty')
        # a partial read keeps its verdict and says so
        res = self.audit({'status': 'skipped', 'run': '2', 'detail': 'fetch deadline reached'}, [record()])
        self.assertEqual(res['verdict'], 'pass')
        self.assertIn('partial read', res['note'])
        self.assertEqual(self.audit(None, [], code='timeout')['verdict'], 'error')


class PagedReportTest(unittest.TestCase):
    """A report filed as one page of text per address: every page of it is
    the record's, however short the line it holds."""

    def test_a_short_line_on_another_page_is_still_linked(self):
        base = 'https://archive.example/PageText.aspx?i=970951&dbid=0&p='
        long_words = ('The soap dispenser behind the front counter has detached from the wall and the sanitizer test '
                      'strips were not available at the facility while one wall panel is lacking above the walk-in '
                      'freezer near the damaged north wall')
        pages = [doc('<pre>Several food handler cards were expired. Page 1 of 3 PR0517361</pre>', url=base + '1'),
                 doc(f'<pre>{long_words}. Page 2 of 3 PR0517361</pre>', url=base + '2'),
                 doc('<pre>No re-inspection planned. Page 3 of 3 PR0517361</pre>', url=base + '3'),
                 doc('<pre>Another permit entirely. Page 1 of 1 PR0999999</pre>',
                     url='https://archive.example/PageText.aspx?i=970999&dbid=0&p=1')]
        r = record(lines=['Several food handler cards were expired.', long_words, 'No re-inspection planned.'],
                   source_id='sjq_PR0517361_20261103', url='https://archive.example/DocView.aspx?id=970951&page=1')
        d, text, how, picked = q.link(r, pages, {})
        self.assertEqual(sorted(p[0].url[-1] for p in picked), ['1', '2', '3'])
        self.assertIn('food handler cards', text)
        self.assertIn('No re-inspection planned', text)

    def test_page_siblings(self):
        a = 'https://archive.example/PageText.aspx?i=1&dbid=0&p=2'
        self.assertTrue(q._page_sibling(a, a.replace('p=2', 'p=3')))
        self.assertFalse(q._page_sibling(a, a.replace('i=1', 'i=2')))
        self.assertFalse(q._page_sibling(a, a))
        self.assertFalse(q._page_sibling(a, 'https://archive.example/Other.aspx?i=1&dbid=0&p=3'))


class CoverageTest(unittest.TestCase):
    def test_form_words_and_item_numbers_do_not_count(self):
        cov = q.Coverage(['Cold holding at 50F observed in walk-in cooler'])
        self.assertTrue(cov.covers('23 Observation: Cold holding at 50F observed in walk-in cooler. Comments'))
        self.assertFalse(cov.covers('Mouse droppings observed behind the fryer line'))

    def test_concatenated_field(self):
        cov = q.Coverage(['2 door worktop refrigerator found at 67F. Determine issue and resolve.'])
        self.assertTrue(cov.covers('14850713-501.16 (A)(2) and (B)2026-09-152026-10-072 door worktop '
                                   'refrigerator found at 67F. Determine issue and resolve.'))

    def test_part_of_a_shipped_line(self):
        cov = q.Coverage(['Floors soiled under the fryer; clean and maintain. Corrected during inspection.'])
        self.assertTrue(cov.covers('Floors soiled under the fryer; clean and maintain.'))

    def test_the_sites_own_marks_are_not_looked_for_in_the_source(self):
        # Montgomery County MD, 2026-12-12: the county's value is 'Corrected
        # Onsite' and the line ends 'Corrected on site.'; three of its short
        # category lines read as words the county never published.
        doc = set(q.tokens('toxic_substances_and_pesticides: Corrected Onsite rodents_and_insects: '
                           'Not Observed workers_restricted: Corrected Onsite food_from_approved_source: '
                           'In Compliance'.replace('_', ' ')))
        marked = ('Toxic substances or pesticides not properly stored. Corrected on site.',
                  'Ill food workers not restricted from working. Corrected on site.')
        for line in marked:
            # with the mark's words counted, under six tokens in ten are the county's
            toks = set(q.tokens(line))
            self.assertLess(len(toks & doc), 0.6 * len(toks), line)
        for line in marked + ('Ill food workers not restricted from working. Corrected on site. Repeat violation.',
                              'Evidence of rodents or insects observed. Corrected on site.',
                              'Toxic substances or pesticides not properly stored'):
            self.assertTrue(q.grounded(line, doc), line)
        # words the source does not hold are still caught, marked or not
        self.assertFalse(q.grounded('Mouse droppings behind the fryer line. Corrected on site.', doc))
        self.assertFalse(q.grounded('Mouse droppings behind the fryer line', doc))

    def test_stated_counts(self):
        def counts(text):
            return [int(m.group(1)) for rx in q.STATED_COUNT_RES for m in rx.finditer(text)]
        self.assertEqual(counts('Total Violations: 3'), [3])
        self.assertEqual(counts('violations: 39. CONTAMINATION PREVENTED'), [])
        self.assertEqual(counts('PRIORITY FOUNDATION VIOLATION #7-38-005.CITATION ISSUED'), [])
        self.assertEqual(counts('4 violations were cited'), [4])
        # a numbered violation is not a count (Chicago, 2026-12-09 CI run)
        self.assertEqual(counts('FOUND VIOLATION #58 FROM PREVIOUS REPORT #2629765'), [])
        self.assertEqual(counts('SEE VIOLATION #29 FOR CITATION.'), [])
        # a date is not a count (Pennsylvania's violation popup, 2026-12-26 run)
        self.assertEqual(counts('Inspection Violations: 12/14/2026\nWYO FIT CLUBS'), [])
        self.assertEqual(counts('Violations: 12-14-2026'), [])
        self.assertEqual(counts('Violations: 12.14.2026'), [])
        self.assertEqual(counts('Violation(s): 1\n'), [1])
        self.assertEqual(counts('Total Violations: 3. 4-601.11 Keep surfaces clean'), [3])

    def test_out_marks_are_grid_marks_not_prose(self):
        def marks(text):
            return len(q.OUT_MARK_RE.findall(text))
        self.assertEqual(marks('OBSERVED FOOD ITEMS OUT OF THE ORIGINAL CONTAINERS WITHOUT LABELS'), 0)
        self.assertEqual(marks('WALK-IN COOLER OUT OF ORDER. TAKE-OUT CONTAINERS'), 0)
        self.assertEqual(marks('12 IN OUT N/A\n13 OUT\n14 IN'), 2)

    def test_the_column_legend_is_not_a_mark(self):
        marks = lambda t: len(q.OUT_MARK_RE.findall(t))
        self.assertEqual(marks('Supervision IN OUT NA NO CV\nIN = In Compliance; OUT = Out of Compliance'), 0)
        self.assertEqual(marks('Employee Health IN OUT N/A N/O\n12 OUT'), 1)

    def test_entries_joined_by_a_bar_are_separate_sentences(self):
        segs = q.segments('violations: 5. PROCEDURES - Comments: ITEMS NOT ON SITE. PRIORITY FOUNDATION VIOLATION'
                          ' | 47. FOOD & NON-FOOD CONTACT SURFACES - Comments: DAMAGED GASKET.')
        self.assertIn('PRIORITY FOUNDATION VIOLATION', ' '.join(segs))
        self.assertFalse(any('VIOLATION 47' in s for s in segs))


class AllowlistTest(unittest.TestCase):
    def test_patterns_and_fields(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, 'allow.json')
            with open(path, 'w') as f:
                json.dump({'patterns': {'testunit': [{'pattern': '^Unofficial Copy', 'reason': 'watermark'}]},
                           'fields': {'testunit': [{'field': '^code_description$', 'reason': 'title'}]}}, f)
            allow = q.load_allowlist(path)
        self.assertTrue(q.allowed('Unofficial Copy 9 2 Handling of Food', UNIT, allow))
        self.assertFalse(q.allowed('Unofficial Copy 9 2', dict(UNIT, unit='other', labels=[]), allow))
        text = 'code_description: Hot and Cold Holding (P)\ninpector_comments: walk-in at 50F\nrows[0].code_description: x'
        kept = q.drop_fields(text, UNIT, allow)
        self.assertNotIn('Hot and Cold Holding', kept)
        self.assertNotIn('rows[0]', kept)
        self.assertIn('walk-in at 50F', kept)

    def test_notes_are_split_out(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, 'allow.json')
            with open(path, 'w') as f:
                json.dump({'notes': {'testunit': [
                    {'field': '^inspection_comments$', 'reason': 'comments'},
                    {'section': {'start': '^Comments:?', 'end': '^Inspection Information$'}, 'reason': 'box'}]},
                    'records': {'testunit': [{'where': {'inspection_type': 'follow', 'risk_score': '^100$'},
                                              'reason': 'reprint'}]}}, f)
            allow = q.load_allowlist(path)
        body, notes = q.split_notes('violations: walk-in at 50F\ninspection_comments: All coolers OK.', UNIT, allow)
        self.assertEqual((body, notes), ('violations: walk-in at 50F', 'inspection_comments: All coolers OK.'))
        body, notes = q.split_notes('12 floors dirty\nComments: Follow up delayed due to holiday\nsecond line\n'
                                    'Inspection Information\nIs a follow-up required? Yes', UNIT, allow)
        self.assertEqual(notes, 'Follow up delayed due to holiday\nsecond line')
        self.assertIn('Inspection Information', body)
        self.assertTrue(q.record_known(record(inspection_type='Follow Up', risk_score=100), UNIT, allow))
        self.assertFalse(q.record_known(record(inspection_type='Routine', risk_score=100), UNIT, allow))

    def test_repository_allowlist_parses(self):
        allow = q.load_allowlist()
        self.assertTrue(allow)
        with open(q.ALLOWLIST) as f:
            data = json.load(f)
        for section, key in (('patterns', 'pattern'), ('fields', 'field'), ('strip', 'strip'), ('records', 'where'),
                             ('rows', 'end')):
            for scope, entries in (data.get(section) or {}).items():
                for e in entries:
                    self.assertTrue(e.get('reason'), f'{scope}: every entry says why')
                    self.assertIn(key, e)
        for scope, entries in (data.get('notes') or {}).items():
            for e in entries:
                self.assertTrue(e.get('reason'), f'{scope}: every note entry says why')
                self.assertTrue({'field', 'section', 'pattern'} & set(e))
        import zoneinfo
        for scope, entries in (data.get('dates') or {}).items():
            for e in entries:
                self.assertTrue(e.get('reason'), f'{scope}: every dated field says why')
                re.compile(e['field'])
                zoneinfo.ZoneInfo(e.get('zone') or 'UTC')      # an unknown zone raises
                self.assertTrue(allow.get(('dates', scope)))


class CompareSiteTest(unittest.TestCase):
    def row(self, lines, rs=90, day='2026-11-03', typ='Routine'):
        return {'date': day, 'type': typ, 'rs': rs, 'v': [{'text': t} for t in lines]}

    def test_missing_before_settled_day_fails(self):
        r = record(lines=['a line'])
        flags, row = q.compare_site(r, [], DP, '2026-11-20')
        self.assertEqual([f[1] for f in flags], ['missing_on_site'])
        self.assertEqual(flags[0][0], 'fail')
        flags, row = q.compare_site(r, [], DP, '2026-11-01')
        self.assertEqual(flags[0][:2], ('info', 'not_shipped_yet'))

    def test_identical_passes(self):
        lines = ['Cold holding at 50F', 'Hand sink blocked']
        flags, row = q.compare_site(record(lines=lines), [self.row(lines)], DP, '2026-11-20')
        self.assertEqual(flags, [])

    def test_score_and_lines(self):
        r = record(lines=['Cold holding at 50F observed in the walk-in cooler', 'Hand sink blocked'])
        site = self.row(['Cold holding at 50F observed in the walk-in cooler', 'Dish machine at 0 ppm'], rs=80)
        kinds = {f[1]: f[0] for f in q.compare_site(r, [site], DP, '2026-11-20')[0]}
        self.assertEqual(kinds['score_differs'], 'fail')
        self.assertEqual(kinds['line_missing_on_site'], 'fail')
        self.assertEqual(kinds['line_not_in_source'], 'fail')

    def test_text_edited_at_source_is_one_review(self):
        r = record(lines=['Observed 40 LBS of raw chicken thawing at room temperature on the prep table'])
        site = self.row(['Observed 440 LBS of raw chicken thawing at room temperature on the prep table'])
        flags = q.compare_site(r, [site], DP, '2026-11-20')[0]
        self.assertEqual([(f[0], f[1]) for f in flags], [('review', 'line_changed_at_source')])

    def test_cut_lines(self):
        long = 'x' * 450 + ' end of the observation'
        r = record(lines=[long])
        old = q.compare_site(r, [self.row([long[:400]])], DP, '2026-11-20')[0]
        self.assertEqual([(f[0], f[1]) for f in old], [('info', 'stored_before_full_text')])
        cut = q.compare_site(r, [self.row([long[:300]])], DP, '2026-11-20')[0]
        self.assertEqual([(f[0], f[1]) for f in cut], [('fail', 'line_cut_on_site')])

    def test_rows_stored_under_the_old_twenty_line_cap(self):
        lines = [f'finding number {i} written in full' for i in range(25)]
        flags = q.compare_site(record(lines=lines), [self.row(lines[:20])], DP, '2026-11-20')[0]
        self.assertEqual([(f[0], f[1]) for f in flags], [('info', 'stored_before_full_text')])

    def test_one_report_of_a_day_stored_before_report_ids(self):
        # LA County, 2026-09-27: an arena's stands are one place with a
        # report per stand. A day written before 2026-12-08 has one row under
        # the bare day id: the report it holds compares clean, the others are
        # missing, never paired with that row (score_differs, lines missing).
        rid = 'abcdef0123456789'
        stand1 = record(name='Lakeside Arena', source_id='la_DA1', risk_score=91,
                        lines=['Hot holding below 135F', 'Hand sink blocked'], day='2026-09-27')
        stand2 = record(name='Lakeside Arena', source_id='la_DA2', risk_score=100, day='2026-09-27')
        stand3 = record(name='Lakeside Arena', source_id='la_DA3', risk_score=97,
                        lines=['Non-food contact surfaces not clean'], day='2026-09-27')
        reads = [stand1, stand2, stand3]
        legacy = dict(self.row(['Hot holding below 135F', 'Hand sink blocked'], rs=91, day='2026-09-27'),
                      id=DP.make_inspection_id(rid, '2026-09-27'))
        flags, row = q.compare_site(stand1, [legacy], DP, '2026-11-20', rid=rid, siblings=reads)
        self.assertEqual(flags, [])
        self.assertIs(row, legacy)
        for other in (stand2, stand3):
            flags, row = q.compare_site(other, [legacy], DP, '2026-11-20', rid=rid, siblings=reads)
            self.assertEqual([(f[0], f[1]) for f in flags], [('fail', 'report_missing_on_site')])
            self.assertIn('2026-12-08', flags[0][2])
            self.assertIsNone(row)
        # not settled yet: the next refresh reads the day again
        flags, _ = q.compare_site(stand3, [legacy], DP, '2026-09-01', rid=rid, siblings=reads)
        self.assertEqual([(f[0], f[1]) for f in flags], [('info', 'not_shipped_yet')])
        # without ids or a restaurant id the old pairing stands
        flags, _ = q.compare_site(stand3, [self.row(['Hot holding below 135F'], rs=91, day='2026-09-27')],
                                  DP, '2026-11-20', siblings=reads)
        self.assertIn('score_differs', [f[1] for f in flags])

    def test_each_report_finds_its_own_row(self):
        rid = 'abcdef0123456789'
        a = record(source_id='la_DA1', risk_score=91, lines=['Hot holding below 135F'])
        b = record(source_id='la_DA2', risk_score=98, lines=['Floors not clean'])
        rows = [dict(self.row(['Hot holding below 135F'], rs=91), id=DP._d1_report_identity(rid, a)[0]),
                dict(self.row(['Floors not clean'], rs=98), id=DP._d1_report_identity(rid, b)[0])]
        for rec in (a, b):
            flags, row = q.compare_site(rec, rows, DP, '2026-11-20', rid=rid, siblings=[a, b])
            self.assertEqual(flags, [])
            self.assertEqual(row['rs'], rec['risk_score'])
        # b's row gone: b is missing, not compared with a's row
        flags, row = q.compare_site(b, rows[:1], DP, '2026-11-20', rid=rid, siblings=[a, b])
        self.assertEqual([(f[0], f[1]) for f in flags], [('fail', 'report_missing_on_site')])
        # a row under an id this read does not make (a source id that changed)
        # is still this report's to compare with
        moved = dict(rows[1], id=f'{rid}_20261103_ffffffffffffffffffff')
        flags, row = q.compare_site(b, [rows[0], moved], DP, '2026-11-20', rid=rid, siblings=[a, b])
        self.assertEqual(flags, [])
        self.assertIs(row, moved)

    def test_two_reports_of_one_place_and_day_are_two_packets(self):
        a = record(name='Lakeside Arena', source_id='la_DA1', lines=['Hot holding below 135F'])
        b = record(name='Lakeside Arena', source_id='la_DA2', risk_score=100)
        check = {'results': [{'record': r, 'flags': [], 'site_row': None, 'rid': 'abcdef0123456789',
                              'how': 'unlinked', 'doc': None, 'text': ''} for r in (a, b)]}
        with tempfile.TemporaryDirectory() as out:
            written = q.write_packets(check, out)
            self.assertEqual(len(set(written)), 2)
            self.assertEqual(sorted(os.listdir(out)), sorted(os.path.basename(p) for p in written))

    def test_namesakes(self):
        r = record(name='Golden Lake Pavilion', address='55 Water Street')
        found = [{'i': 'a1', 'n': 'Golden Lake Pavilion', 'a': '55 Water St', 's': 'IL', 'd': '2026-10-01'},
                 {'i': 'a2', 'n': 'Golden Lake Pavilion', 'a': '9 Pine St', 's': 'IL'},
                 {'i': 'self', 'n': 'Golden Lake Pavilion', 'a': '55 Water Street', 's': 'IL'},
                 {'i': 'a3', 'n': 'Golden Lake Pavilion', 'a': '55 Water St', 's': 'NY'}]
        self.assertEqual([x['i'] for x in q.namesakes(r, 'self', found)], ['a1'])


class CountedNotesTest(unittest.TestCase):
    def test_notes_jev_counted_are_not_a_score_difference(self):
        # Jev counts a note that records a problem as a finding and takes its
        # points off; the audit reads with Jev off (Tacoma, 2026-11-23: 100
        # read, 98 on the site, one note counted as priority foundation)
        note = 'Observed borderline temperatures in the walk-in cooler.'
        r = record(lines=[], risk_score=100)
        r['violations'] = [['note', 'note', note]]
        site = {'date': '2026-11-03', 'type': 'Routine', 'rs': 98,
                'v': [['note', 'note-priority_foundation', note]]}
        flags = q.compare_site(r, [site], DP, '2026-11-20')[0]
        self.assertEqual([f[:2] for f in flags], [('info', 'notes_counted')])
        # a score the counted notes do not explain still fails
        site['rs'] = 95
        flags = q.compare_site(r, [site], DP, '2026-11-20')[0]
        self.assertEqual([f[:2] for f in flags], [('fail', 'score_differs')])
        self.assertIn('note(s) counted', flags[0][2])
        # a counted note the read does not ship as a note is not taken off
        r['violations'] = [['other', 'core', note]]
        site['rs'] = 98
        kinds = [f[1] for f in q.compare_site(r, [site], DP, '2026-11-20')[0]]
        self.assertIn('score_differs', kinds)


class CheckUnitTest(unittest.TestCase):
    def page(self, name, day, body, n):
        footer = ('The department posts every routine inspection within thirty days of the visit '
                  'and corrected violations are noted on the report.')
        return doc(f'Establishment: {name}\nDate: {day}\n{body}\n{footer}', url=f'https://a.example/r?id=R{n}')

    def test_unshown_sentence_and_boilerplate(self):
        docs, recs = [], []
        for n in range(6):
            body = 'Cold holding at 50F observed in the walk-in cooler.'
            lines = [body]
            if n == 0:
                body += '\nMouse droppings observed behind the fryer line.'
            docs.append(self.page(f'Place {n}', '11/03/2026', body, n))
            recs.append(record(name=f'Place {n}', address=f'{n} Elm St', lines=lines,
                               url=f'https://a.example/r?id=R{n}', source_id=f'R{n}'))
        chk = q.check_unit(UNIT, recs, docs, DP, allow={}, site=None)
        self.assertEqual(chk['verdict'], 'review')
        first = chk['results'][0]['flags']
        self.assertEqual([(f[0], f[1]) for f in first], [('review', 'source_text_not_shown')])
        self.assertIn('Mouse droppings', first[0][2])
        # the footer every report prints is the form, not a finding
        self.assertGreaterEqual(chk['counts']['boilerplate_sentences'], 1)
        for x in chk['results'][1:]:
            self.assertEqual(x['flags'], [])

    def test_notes_are_one_flag_apart_from_findings(self):
        docs, recs = [], []
        for n in range(6):
            body = 'Cold holding at 50F observed in the walk-in cooler.'
            if n == 0:
                body += '\nComments: All observed hot holding temperatures are 135F or higher. Reviewed the complaint.'
            docs.append(self.page(f'Place {n}', '11/03/2026', body, n))
            recs.append(record(name=f'Place {n}', address=f'{n} Elm St', lines=[body.splitlines()[0]],
                               url=f'https://a.example/r?id=R{n}', source_id=f'R{n}'))
        allow = {('notes_section', 'testunit'): [(q.re.compile('^Comments:'), q.re.compile('^The department'), '')]}
        chk = q.check_unit(UNIT, recs, docs, DP, allow=allow, site=None)
        first = chk['results'][0]['flags']
        self.assertEqual([(f[0], f[1]) for f in first], [('review', 'notes_not_shown')])
        self.assertIn('hot holding temperatures', first[0][2])

    def test_linking_stops_at_its_time_budget_and_says_so(self):
        docs, recs = [], []
        for n in range(10):
            body = 'Cold holding at 50F observed in the walk-in cooler.'
            docs.append(self.page(f'Place {n}', '11/03/2026', body, n))
            recs.append(record(name=f'Place {n}', address=f'{n} Elm St', lines=[body],
                               url=f'https://a.example/r?id=R{n}', source_id=f'R{n}'))
        ticks = iter(range(100))
        chk = q.check_unit(UNIT, recs, docs, DP, allow={}, site=None, link_seconds=3,
                           clock=lambda: next(ticks))
        self.assertEqual(chk['counts']['records'], 3)
        self.assertEqual(chk['counts']['records_read'], 10)
        self.assertEqual(chk['flags']['info:check_time_cut'], 1)
        self.assertIn('3 of 10 records', chk['note'])
        # a sample, kept in the records' own order, not the first three
        names = [x['record']['name'] for x in chk['results']]
        self.assertEqual(names, sorted(names))
        self.assertNotEqual(names, [f'Place {n}' for n in range(3)])
        # the cut is a note, never a finding of its own
        self.assertFalse([k for k in chk['flags'] if 'time_cut' in k and not k.startswith('info:')])
        # no budget: everything is linked, no note
        full = q.check_unit(UNIT, recs, docs, DP, allow={}, site=None, link_seconds=None)
        self.assertEqual(full['counts']['records'], 10)
        self.assertNotIn('records_read', full['counts'])
        self.assertNotIn('note', full)

    def test_address_link_yields_to_a_firm_one(self):
        store = doc('HANNAFORD FOOD AND DRUG\n1127 NORTH AVE\n12/2/2026\nFloors in the deli cooler are dirty.',
                    url='https://a.example/r?id=H1')
        recs = [record(name='Hannaford Food And Drug', address='1127 North Ave', day='2026-12-02',
                       lines=['Floors in the deli cooler are dirty.'], url='https://a.example/r?id=H1'),
                record(name='Seafood Counter', address='1127 North Ave', day='2026-12-02')]
        chk = q.check_unit(UNIT, recs, [store], DP, allow={}, site=None)
        self.assertEqual(chk['results'][1]['how'], 'unlinked')
        self.assertEqual([f[1] for f in chk['results'][1]['flags']], ['unlinked'])

    def test_site_sample_only_settled_days(self):
        seen = []

        def history(rid, site):
            seen.append(rid)
            return []
        recs = [record(name='Old Place', day='2026-11-01'), record(name='New Place', day='2026-11-25')]
        chk = q.check_unit(UNIT, recs, [], DP, allow={}, site='https://site.example', settled='2026-11-20',
                           fetch_history=history, fetch_search=lambda name, site: [])
        self.assertEqual(len(seen), 1)
        kinds = {f[1] for f in chk['results'][0]['flags']}
        self.assertIn('missing_on_site', kinds)
        self.assertEqual(chk['verdict'], 'fail')

    def test_reports_sharing_one_key_are_compared_as_the_one_stored(self):
        # San Francisco's dataset gives two rows of one permit and day one key
        # (no type, no id): D1 stores the worse under it, by design
        clean = record(name='Prive', day='2026-11-01', source_id='06762877_2026-11-01', risk_score=100,
                       inspection_type='')
        worse = record(name='Prive', day='2026-11-01', source_id='06762877_2026-11-01', risk_score=98,
                       inspection_type='', lines=['Maintain nonfood contact surfaces clean'])
        only = record(name='Prive', day='2026-11-01', source_id='06762877_2026-11-01', risk_score=100,
                      inspection_type='', lines=['Hand sink blocked by a mop bucket'])
        row = {'date': '2026-11-01', 'type': '', 'rs': 98, 'v': [{'text': 'Maintain nonfood contact surfaces clean'}]}
        merged = q.same_key_merges({'rid1': [clean, worse]}, DP)
        self.assertIs(merged.get(id(clean)), worse)
        self.assertNotIn(id(worse), merged)
        chk = q.check_unit(UNIT, [clean, worse], [], DP, allow={}, site='https://site.example',
                           settled='2026-11-20', fetch_history=lambda rid, site: [row],
                           fetch_search=lambda name, site: [])
        kinds = {f[1]: f[0] for res in chk['results'] for f in res['flags']}
        self.assertNotIn('score_differs', kinds)
        self.assertNotIn('line_not_in_source', kinds)
        self.assertEqual(kinds.get('same_key_report'), 'info')
        # a line only the merged-away report has is a review, not lost silently
        flags = q.merged_report_flags(only, worse, row, [], DP, '2026-11-20')
        self.assertIn(('review', 'same_key_line_dropped'), [f[:2] for f in flags])
        # reports with keys of their own are compared one by one as before
        other = dict(clean, source_id='06762877_2026-11-01_b')
        self.assertEqual(q.same_key_merges({'rid1': [other, worse]}, DP), {})

    def test_branch_mode_reports_site_differences(self):
        recs = [record(name='Old Place', day='2026-11-01')]
        chk = q.check_unit(UNIT, recs, [], DP, allow={}, site='https://site.example', settled='2026-11-20',
                           mode='branch', fetch_history=lambda rid, site: [],
                           fetch_search=lambda name, site: [])
        self.assertNotEqual(chk['verdict'], 'fail')


class WindowTest(unittest.TestCase):
    def test_late_posting_group_margin(self):
        u = dict(UNIT, group=sorted(DP.LATE_POSTING_GROUPS)[0])
        self.assertGreaterEqual(q.unit_margin(u, DP), DP.LATE_POSTING_REREAD_DAYS)
        self.assertEqual(q.unit_margin(UNIT, DP), q.WEEKLY_WINDOW_DAYS)

    def test_fetcher_reread_constant(self):
        u = dict(UNIT, fetchers=['fetch_cambridge'])
        self.assertGreaterEqual(q.unit_margin(u, DP), DP.CAMB_REREAD_DAYS)

    def test_settled_days(self):
        today = date(2026, 12, 9)
        fresh = {'sources': {'Test Source': {'latest': '2026-12-05'}}, 'groups': {'Test': {'latest': '2026-12-06'}}}
        s = q.settled_days(UNIT, fresh, DP, today=today)
        self.assertEqual(s['Test Source'], '2026-12-01')     # today - 8, earlier than latest - 1
        fresh['sources']['Test Source']['latest'] = '2026-11-20'
        s = q.settled_days(UNIT, fresh, DP, today=today)
        self.assertEqual(s['Test Source'], '2026-11-19')
        self.assertEqual(q.window_end(s), '2026-11-30')

    def test_record_settled(self):
        self.assertEqual(q.record_settled({'source': 'A'}, {'A': '2026-11-01', '*': '2026-11-05'}), '2026-11-01')
        self.assertEqual(q.record_settled({'source': 'B'}, {'A': '2026-11-01', '*': '2026-11-05'}), '2026-11-05')
        self.assertEqual(q.record_settled({}, '2026-11-07'), '2026-11-07')

    def test_window_days_by_size(self):
        self.assertEqual(q.window_days(50000), q.WINDOW_DAYS)
        self.assertEqual(q.window_days(10), q.MAX_WINDOW_DAYS)
        self.assertTrue(q.WINDOW_DAYS <= q.window_days(1500) <= q.MAX_WINDOW_DAYS)
        self.assertLess(q.due_days(50000), q.due_days(100))


class PlanTest(unittest.TestCase):
    def units(self):
        out = {}
        for i, st in enumerate(['TX', 'TX', 'CA', 'NY', 'FL']):
            out[f'u{i}'] = dict(UNIT, unit=f'u{i}', run=f'u{i}', state=st, size=5000 - i)
        for i in range(20):
            out[f'm{i}'] = dict(UNIT, unit=f'm{i}', run=f'm{i}', kind='mhd', state='OH', size=200)
        return out

    def test_failed_units_come_back_and_states_spread(self):
        units = self.units()
        log = {'units': {'u4': {'verdict': 'fail', 'audited': '2026-12-01'},
                         'u0': {'verdict': 'pass', 'audited': '2026-12-08'}}}
        picked = q.plan(units, log, today=date(2026, 12, 9), max_units=5)
        names = [p['unit'] for p in picked]
        self.assertEqual(names[0], 'u4')
        self.assertNotIn('u0', names)                    # passed yesterday: not due
        first_states = [units[n]['state'] for n in names[:4]]
        self.assertEqual(len(set(first_states)), len(first_states))
        self.assertEqual(picked, q.plan(units, log, today=date(2026, 12, 9), max_units=5))

    def test_mhd_cap(self):
        picked = q.plan(self.units(), {}, today=date(2026, 12, 9), max_units=40)
        self.assertLessEqual(sum(1 for p in picked if p['kind'] == 'mhd'), q.MAX_MHD_UNITS)

    def test_forced_and_changed_first(self):
        picked = q.plan(self.units(), {}, today=date(2026, 12, 9), max_units=3, changed={'u3'}, force=('u2',))
        self.assertEqual([p['unit'] for p in picked][:2], ['u2', 'u3'])


class RelayTest(unittest.TestCase):
    """Only an audit that reads through the relay waits for the refresh."""

    def test_portal_units_use_the_relay(self):
        units = q.inventory(DP)
        mhd = next(n for n, u in units.items() if u['kind'] == 'mhd')
        self.assertTrue(q.uses_relay(DP, [mhd]))
        self.assertTrue(q.uses_relay(DP, ['florida', 'vegas']))         # SNHD
        self.assertTrue(q.uses_relay(DP, ['orangecounty']))

    def test_other_units_do_not(self):
        self.assertFalse(q.uses_relay(DP, ['florida', 'cambridge', 'vermont', 'chicago']))
        self.assertFalse(q.uses_relay(DP, []))


class DiffTest(unittest.TestCase):
    def test_comment_and_blank_changes_are_ignored(self):
        diff = ('--- a/dinescores_pipeline.py\n+++ b/dinescores_pipeline.py\n'
                '@@ -10,2 +10,3 @@\n+# a comment\n+\n+x = 1\n'
                '@@ -40,1 +41,0 @@\n-y = 2\n')
        self.assertEqual(q.lines_from_diff(diff), {12, 40, 41})


class GateTest(unittest.TestCase):
    REPO = 'owner/repo'

    def api(self, runs):
        return lambda path, token: runs[path.rsplit('/', 1)[1]]

    def run_ok(self, **kw):
        r = {'path': '.github/workflows/source-qa.yml', 'conclusion': 'success', 'head_branch': 'feat',
             'head_sha': 'abc', 'display_title': 'Source QA: florida cambridge'}
        r.update(kw)
        return r

    def test_nothing_affected(self):
        ok, notes = q.gate('', [], 'abc', 'feat', self.REPO, 't', api=None, blob=None)
        self.assertTrue(ok)

    def test_skip_needs_a_reason(self):
        ok, _ = q.gate('Source QA: skip (comment-only change)', ['florida'], 'abc', 'feat', self.REPO, 't',
                       api=None, blob=lambda sha: 'b1')
        self.assertTrue(ok)
        ok, _ = q.gate('Source QA: skip', ['florida'], 'abc', 'feat', self.REPO, 't', api=None,
                       blob=lambda sha: 'b1')
        self.assertFalse(ok)

    def test_run_must_cover_the_units_and_match_the_head(self):
        body = 'Fixes things.\n\nSource QA: https://github.com/owner/repo/actions/runs/77'
        blob = lambda sha: 'b1'
        ok, notes = q.gate(body, ['florida', 'cambridge'], 'abc', 'feat', self.REPO, 't',
                           api=self.api({'77': self.run_ok()}), blob=blob)
        self.assertTrue(ok, notes)
        ok, notes = q.gate(body, ['florida', 'vermont'], 'abc', 'feat', self.REPO, 't',
                           api=self.api({'77': self.run_ok()}), blob=blob)
        self.assertFalse(ok)
        self.assertIn('vermont', notes[-1])
        for bad in ({'conclusion': 'failure'}, {'head_branch': 'other'}, {'path': '.github/workflows/x.yml'}):
            ok, _ = q.gate(body, ['florida'], 'abc', 'feat', self.REPO, 't',
                           api=self.api({'77': self.run_ok(**bad)}), blob=blob)
            self.assertFalse(ok, bad)
        ok, notes = q.gate(body, ['florida'], 'abc', 'feat', self.REPO, 't',
                           api=self.api({'77': self.run_ok(head_sha='old')}),
                           blob=lambda sha: 'b1' if sha == 'abc' else 'b0')
        self.assertFalse(ok)

    def test_no_line(self):
        ok, notes = q.gate('A change.', ['florida'], 'abc', 'feat', self.REPO, 't', api=None, blob=lambda s: 'b')
        self.assertFalse(ok)
        self.assertIn('florida', notes[-1])


class CaptureTest(unittest.TestCase):
    def test_credentials_never_saved(self):
        self.assertEqual(cap.clean_url('https://d.example/x.json?$$app_token=SECRET&$limit=5'),
                         'https://d.example/x.json?%24limit=5')
        self.assertEqual(cap.clean_params({'api_key': 'k', 'q': 'pizza'}), [('q', 'pizza')])
        url = cap.logical_url('https://relay.example/api/relay', {'url': 'https://portal.example/a?b=1', 'token': 'T'},
                              'https://relay.example/api/relay')
        self.assertEqual(url, 'https://portal.example/a?b=1')

    def test_saved_entry_has_no_headers(self):
        class Resp:
            content = b'<html>ok</html>'
            url = 'https://portal.example/p?id=1&signature=zzz'
            status_code = 200
            headers = {'content-type': 'text/html'}
        with tempfile.TemporaryDirectory() as tmp:
            c = cap.Capture(tmp)
            c.save('get', 'https://portal.example/p', {'id': '1', 'access_token': 'zzz'}, Resp())
            c.index.close()
            with open(os.path.join(tmp, 'index.jsonl')) as f:
                entry = json.loads(f.readline())
            with gzip.open(os.path.join(tmp, 'bodies', entry['body'])) as f:
                self.assertEqual(f.read(), b'<html>ok</html>')
            raw = json.dumps(entry)
            self.assertNotIn('zzz', raw)
            self.assertNotIn('headers', entry)
            docs = q.load_capture(tmp, DP)
            self.assertEqual(len(docs), 1)
            self.assertEqual(docs[0].kind, 'html')


if __name__ == '__main__':
    unittest.main()
