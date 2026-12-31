"""Macomb County MI: the Health Department's inspection result pages.

Pages are built here in the site's markup with made-up places; nothing is
fetched.
"""
import os
import re
import sys
import unittest
from datetime import datetime, timedelta
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import dinescores_pipeline as dp
import jev_reader

RULE = '(A) Standard rule text the county prints for the section; it is never shipped.'


def _guid(n):
    return f'0000aaaa-bbbb-4ccc-8ddd-{n:012d}'


def _day(days_ago):
    return datetime.now() - timedelta(days=days_ago)


def _us(d):
    return d.strftime('%m/%d/%Y')


def _iso(d):
    return d.strftime('%Y-%m-%d')


def facility(name='BLUE HERON DINER', street='123 MAPLE RD.', place='Warren, MI 48089',
             date='11/05/2026', rows=None):
    """A facility page. A dated page with rows None has no table (nothing
    cited); a page with a blank date prints the table's header row alone."""
    head = ('<p align="center"><b><font face="Verdana" size="2" color="#000080"> '
            f'{name}<br />\n {street}<br />\n {place}<br />\n Inspection Date: {date}<br />\n'
            ' Priority & Priority Foundation Violations\n </font></b></p>')
    table = ''
    if rows is not None or not date:
        body = ''.join(
            '<tr><td width="33%"><font size=1 face="Verdana">'
            f'<a href="Citation.aspx?NarrativeID={_guid(900 + i)}">{ref}</a></font></td>'
            f'<td width="33%"><font size=1 face="Verdana" color="#000000">{text}</font></td>'
            f'<td width="34%"><font face="Verdana" size="1">{fixed}</font></td></tr>'
            for i, (ref, text, fixed) in enumerate(rows or []))
        table = ('<div id="divViolations"><table border="1" width="100%" ><tr>'
                 '<td width="33%"><u><b><font size="1" face="Verdana">Reference Number</font></b></u></td>'
                 '<td width="33%"><u><b><font size="1" face="Verdana">Description</font></b></u></td>'
                 '<td width="34%"><u><b><font size="1" face="Verdana">Violation Corrected*</font></b></u></td>'
                 f'</tr>{body}</table></div>')
    return (f'<html><body><table>{PREAMBLE}<tr><td width="634" height="5" valign="top"><P>{head}</td></tr>'
            f'<tr><td>{table}</td></tr></table></body></html>')


# The title block and introduction the site prints above every facility's
# block, as on the live pages (2026-12-29): the title closes with an unmatched
# <P>, and until then the header match ran on into the facility's name.
PREAMBLE = (
    '<tr><td width="634" height="3" valign="top">\n'
    '<p align="center"><B><font face="Verdana" color="#000000" size="2">Macomb County Health Department</font></B><P>\n'
    '</td></tr>\n<tr>\n'
    '<td width="634" height="1" valign="top"><b><font face="Verdana" color="#000000" size="2"><p>The following is a '
    'listing of the "priority" and "priority foundation" violations <u>only</u> which were cited during the most '
    'recent Routine inspection. An expanded description of the code violation may be viewed by selecting the '
    'reference number.</p></font></b></td>\n</tr>\n')


def zip_page(zips):
    opts = ''.join(f'<option value="{z}">{z}</option>' for z in zips)
    return f'<html><body><select name="ddZipCodes" id="ddZipCodes">{opts}</select></body></html>'


def list_page(guids):
    links = ''.join(f'<a href="InspectionReport.aspx?FacilityID={g}">PLACE (STREET)</a><br />' for g in guids)
    return f'<html><body><table><tr><td>{links or "&nbsp;"}</td></tr></table><!-- InspectionReport.aspx --></body></html>'


class Site:
    """What _mcmb_get answers, by address."""

    def __init__(self, zips):
        self.pages = {dp.MCMB_ZIPS_URL: zip_page(list(zips))}
        for z, places in zips.items():
            self.pages[dp.MCMB_LIST_URL + z] = list_page([g for g, _ in places])
            for g, page in places:
                self.pages[dp.MCMB_REPORT_URL + g] = page
        self.asked = []

    def get(self, url):
        self.asked.append(url)
        page = self.pages[url]
        if isinstance(page, Exception):
            raise page
        return page


class _Base(unittest.TestCase):

    def setUp(self):
        for name, value in (('MCMB_DELAY', 0), ('MCMB_MIN_ZIPS', 1), ('MCMB_MIN_FACILITIES', 1)):
            p = mock.patch.object(dp, name, value)
            p.start()
            self.addCleanup(p.stop)
        dp._GROUP_STATUS.pop(dp.MCMB_GROUP, None)
        dp._GROUP_NOTES.pop(dp.MCMB_GROUP, None)
        self.addCleanup(dp._GROUP_STATUS.pop, dp.MCMB_GROUP, None)
        self.addCleanup(dp._GROUP_NOTES.pop, dp.MCMB_GROUP, None)

    def run_site(self, site, **kw):
        with mock.patch.object(dp, '_mcmb_get', side_effect=site.get):
            return dp.fetch_macomb(**kw)


class PageTests(unittest.TestCase):

    def test_a_page_with_rows(self):
        page = dp._mcmb_page(facility(rows=[('3-501.16P', RULE, 'No'), ('6-301.12Pf', RULE, 'Yes')]))
        self.assertEqual(page['name'], 'BLUE HERON DINER')
        self.assertEqual(page['street'], '123 MAPLE RD.')
        self.assertEqual(page['place'], 'Warren, MI 48089')
        self.assertEqual(page['date'], '2026-11-05')
        self.assertEqual(page['rows'], [('3-501.16P', RULE, False), ('6-301.12Pf', RULE, True)])

    def test_the_title_and_introduction_stay_out_of_the_name(self):
        # Every live page carries them; until 2026-12-29 the name began with both.
        page = dp._mcmb_page(facility(name='Abe &amp; I'))
        self.assertEqual(page['name'], 'Abe & I')
        self.assertNotIn('following is a listing', facility()[facility().index('BLUE HERON'):])

    def test_a_name_that_carries_the_introduction_does_not_read(self):
        page = facility(name='The following is a listing of the violations. BLUE HERON DINER')
        with self.assertRaisesRegex(ValueError, 'header does not read'):
            dp._mcmb_page(page)

    def test_a_dated_page_with_no_table_cited_nothing(self):
        page = dp._mcmb_page(facility(rows=None))
        self.assertEqual(page['date'], '2026-11-05')
        self.assertIsNone(page['rows'])

    def test_a_page_with_no_date_has_an_empty_table(self):
        page = dp._mcmb_page(facility(date=''))
        self.assertEqual(page['date'], '')
        self.assertEqual(page['rows'], [])

    def test_a_page_that_is_not_a_facility_page(self):
        with self.assertRaisesRegex(ValueError, 'no facility header'):
            dp._mcmb_page(zip_page(['48089']))

    def test_a_header_with_a_line_missing_does_not_read(self):
        page = facility().replace(' 123 MAPLE RD.<br />\n', '')
        with self.assertRaisesRegex(ValueError, 'header does not read'):
            dp._mcmb_page(page)

    def test_a_row_the_pattern_misses_leaves_the_page_unread(self):
        page = facility(rows=[('3-501.16P', RULE, 'No'), ('6-301.12Pf', RULE, 'Yes')])
        page = page.replace('<font face="Verdana" size="1">Yes</font>', '<span>Yes</span>')
        with self.assertRaisesRegex(ValueError, 'violation table does not read'):
            dp._mcmb_page(page)

    def test_a_row_with_no_reference_leaves_the_page_unread(self):
        with self.assertRaisesRegex(ValueError, 'violation table does not read'):
            dp._mcmb_page(facility(rows=[('', RULE, 'No')]))

    def test_a_date_that_is_no_date(self):
        self.assertEqual(dp._mcmb_date('Inspection Date: 13/45/2026'), '')
        self.assertEqual(dp._mcmb_date('Inspection Date: 3/9/2026'), '2026-03-09')


class TownTests(unittest.TestCase):

    def test_towns_as_the_county_types_them(self):
        for place, want in (
                ('Warren, MI 48089', ('Warren', '48089')),
                ('Clinton Twp., MI 48035', ('Clinton Township', '48035')),
                ('Shelby Charter Township, MI 48316', ('Shelby Township', '48316')),
                ('Mt. Clemens, MI 48043', ('Mount Clemens', '48043')),
                ('St. Clair Shores, MI 48080', ('St. Clair Shores', '48080')),
                ('Saint Clair Shores MI 48081', ('St. Clair Shores', '48081')),
                ('Sterling Hts., MI 48312', ('Sterling Heights', '48312')),
                ('Macomb, MI 48044', ('Macomb Township', '48044')),
                ('Washington, MI 48094', ('Washington Township', '48094')),
                ('Chesterfield, MI 48047', ('Chesterfield Township', '48047')),
                ('Utica, MI 48317-1234', ('Utica', '48317')),
                ('Fraser, MM 48026', ('Fraser', '48026'))):
            self.assertEqual(dp._mcmb_town(place), want, place)

    def test_typing_slips_map_to_the_town(self):
        for place, want in (
                ('Eastpoine, MI 48021', ('Eastpointe', '48021')),
                ('Shelbly Twp, MI 48315', ('Shelby Township', '48315')),
                ('Rosville, MI 48066', ('Roseville', '48066')),
                ('S.H., MI 48313', ('Sterling Heights', '48313'))):
            self.assertEqual(dp._mcmb_town(place), want, place)

    def test_a_zip_that_is_not_the_countys_is_dropped(self):
        self.assertEqual(dp._mcmb_town('Warren, MI 48999'), ('Warren', ''))
        self.assertEqual(dp._mcmb_town('New Baltimore, MI 4804'), ('New Baltimore', ''))

    def test_an_address_outside_the_county_ships_nothing(self):
        self.assertEqual(dp._mcmb_town('Troy, MI 48083'), (None, 'outside the county'))
        self.assertEqual(dp._mcmb_town('Parker City, IN 47368'), (None, 'outside Michigan (IN)'))
        self.assertEqual(dp._mcmb_town('Warren'), (None, 'no town'))
        self.assertEqual(dp._mcmb_town(''), (None, 'no town'))

    def test_every_zip_town_is_a_known_town(self):
        towns = set(dp.MCMB_TOWNS.values())
        for z, town in dp.MCMB_ZIP_TOWNS.items():
            self.assertRegex(z, r'^48\d{3}$')
            self.assertIn(town, towns, z)


class NameTests(unittest.TestCase):

    def test_names_are_cleaned(self):
        for raw, want in (
                ('BLUE HERON DINER', 'Blue Heron Diner'),
                ('Blue Heron Diner, Inc.', 'Blue Heron Diner'),
                ('Pine Lake Pizza Inc #12', 'Pine Lake Pizza #12'),
                ('Copper Kettle / Lakeshore Foods LLC', 'Copper Kettle'),
                ('Tom &amp; Dot&#39;s Grill', "Tom & Dot's Grill")):
            self.assertEqual(dp._mcmb_name(raw), (want, '', ''), raw)

    def test_a_name_cut_at_the_sites_cap_loses_its_dangling_words(self):
        raw = 'Willow Lanes and Tap/Cantina on the'
        self.assertEqual(len(raw), dp.MCMB_NAME_CAP)
        self.assertEqual(dp._mcmb_name(raw)[0], 'Willow Lanes and Tap/Cantina')
        # a shorter name keeps its last word
        self.assertEqual(dp._mcmb_name('Pizza on the')[0], 'Pizza on the')

    def test_the_senior_nutrition_program(self):
        self.assertEqual(dp._mcmb_name('MCSCNP'), (dp.MCMB_SENIOR_PROGRAM, 'senior', ''))
        self.assertEqual(dp._mcmb_name('MCSCNP/Oakwood Manor'),
                         (f'{dp.MCMB_SENIOR_PROGRAM} (Oakwood Manor)', 'senior', ''))
        self.assertEqual(dp._mcmb_name('MCSCNP - Birch Hall'),
                         (f'{dp.MCMB_SENIOR_PROGRAM} (Birch Hall)', 'senior', ''))

    def test_places_a_diner_does_not_walk_into(self):
        for raw in ('Taco Wagon Truck #2', 'Maple Street Tent', 'Pine Lake Commissary', 'Lions Club Pavilion',
                    'Elm Park - Concession', 'Northgate High School Concessions',
                    'Northgate Middle School Conc Stand', 'Iron Works Gym', 'Northgate Locker Room',
                    'Birchwood Tobacco & Vape', 'Grace Lutheran Church', 'Hampton Inn Lakeside',
                    'Lakeside Catering'):
            name, kind, why = dp._mcmb_name(raw)
            self.assertTrue(why, raw)
            self.assertEqual(kind, '', raw)
        self.assertEqual(dp._mcmb_name('Lakeside Catering')[2], 'catering only (by name)')
        self.assertEqual(dp._mcmb_name('')[2], 'no name')

    def test_bars_and_restaurants_the_shared_rules_would_drop(self):
        for raw in ('The Locker Room Bar & Grill', 'Smoke Ring Cigar Bar & Bistro', 'Lakeside BBQ & Catering',
                    'Shelby Township Coney Island', 'Elmwood Banquet Manor'):
            self.assertEqual(dp._mcmb_name(raw), (raw, '', ''), raw)

    def test_kitchens_ship_tagged(self):
        for raw, kind in (('Lakeview Elementary School', 'school'), ('Northgate Academy', 'school'),
                          ('Birchwood College Cafeteria', 'school'), ('Birchwood Assisted Living', 'care'),
                          ('Birchwood Senior Living', 'care'), ("St. Mary's Hospital Cafeteria", 'hospital'),
                          ('Little Sprouts Child Care Center', 'childcare')):
            self.assertEqual(dp._mcmb_name(raw), (raw, kind, ''), raw)

    def test_a_schools_store_or_parent_group_is_not_its_kitchen(self):
        for raw in ('Lakeview High School Store', 'Northgate High School PTO'):
            self.assertEqual(dp._mcmb_name(raw)[2], "a school's store, stand or class (by name)", raw)


class TierAndLineTests(unittest.TestCase):

    def test_the_tier_the_reference_prints(self):
        self.assertEqual(dp._mcmb_tier('3-501.16P'), ('3-501.16', 'priority', 'suffix'))
        self.assertEqual(dp._mcmb_tier('3-501.16 (P)'), ('3-501.16', 'priority', 'suffix'))
        self.assertEqual(dp._mcmb_tier('4-601.11Pf'), ('4-601.11', 'priority_foundation', 'suffix'))
        self.assertEqual(dp._mcmb_tier('5-205.11PF'), ('5-205.11', 'priority_foundation', 'suffix'))
        self.assertEqual(dp._mcmb_tier('6-301.12 (Pf)'), ('6-301.12', 'priority_foundation', 'suffix'))
        self.assertEqual(dp._mcmb_tier('3-304.11f'), ('3-304.11', 'priority_foundation', 'suffix'))

    def test_a_bare_section_takes_the_food_codes_tier(self):
        self.assertEqual(dp._mcmb_tier('3-501.16'), ('3-501.16', 'priority', 'table'))
        self.assertEqual(dp._mcmb_tier('2-301.14'), ('2-301.14', 'priority', 'table'))
        self.assertEqual(dp._mcmb_tier('6-301.12'), ('6-301.12', 'priority_foundation', 'table'))
        self.assertEqual(dp._mcmb_tier('6-501.111'), ('6-501.111', 'priority_foundation', 'table'))

    def test_a_section_with_no_known_tier_is_priority_foundation_and_counted(self):
        self.assertEqual(dp._mcmb_tier('8-999.99'), ('8-999.99', 'priority_foundation', 'default'))

    def test_a_reference_that_is_not_a_section(self):
        self.assertEqual(dp._mcmb_tier('See notes'), (None, None, None))
        self.assertEqual(dp._mcmb_tier(''), (None, None, None))

    def test_a_line_is_a_plain_title_and_the_section(self):
        self.assertEqual(dp._mcmb_line('5-205.11', False),
                         'Handwashing sink blocked or used for something else (Food Code 5-205.11)')
        self.assertEqual(dp._mcmb_line('5-205.11', True),
                         'Handwashing sink blocked or used for something else (Food Code 5-205.11), corrected on site')
        self.assertEqual(dp._mcmb_line('9-999.99', False), 'Food Code 9-999.99')

    def test_the_pest_section_ships_the_registered_title_whole(self):
        for corrected in (False, True):
            line = dp._mcmb_line('6-501.111', corrected)
            self.assertEqual(line, dp.MHD_PEST_ITEM_TITLE)
            self.assertFalse(dp.has_active_pest_or_sewage(line))
            self.assertIn('pests', dp.detect_infractions(line))

    def test_no_title_reads_as_a_pest_or_sewage_finding(self):
        sections = set(dp.MCMB_SECTION_TITLES) | set(dp.MCMB_SECTION_TIERS) | set(dp.NH_SECTION_TITLES)
        for section in sections - {dp.MCMB_PEST_SECTION}:
            for corrected in (False, True):
                line = dp._mcmb_line(section, corrected)
                self.assertFalse(dp.has_active_pest_or_sewage(line), line)

    def test_every_section_with_a_tier_has_a_title(self):
        for section in dp.MCMB_SECTION_TIERS:
            self.assertNotEqual(dp._mcmb_line(section, False), f'Food Code {section}', section)


class RecordTests(unittest.TestCase):

    def _rec(self, **kw):
        return dp._mcmb_record(_guid(1), dp._mcmb_page(facility(**kw)))

    def test_a_cited_visit(self):
        rec, why = self._rec(rows=[('3-501.16P', RULE, 'No'), ('3-501.16', RULE, 'Yes'),
                                   ('6-301.12Pf', RULE, 'Yes'), ('6-501.111Pf', RULE, 'No')])
        self.assertEqual(why, '')
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['state'], rec['zip']),
                         ('Blue Heron Diner', '123 Maple Rd.', 'Warren', 'MI', '48089'))
        self.assertEqual(rec['inspection_date'], '2026-11-05')
        self.assertIsNone(rec['original_score'])
        # each section once at its most severe tier: one priority, two priority foundation
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'],
                          rec['core_violations'], rec['total_violations']), (1, 2, 0, 3))
        self.assertEqual(rec['risk_score'], 100 - 5 - 2 - 2)
        self.assertEqual(rec['results'], '1 priority, 2 priority foundation')
        self.assertEqual([v[1] for v in rec['violations']],
                         ['priority', 'priority', 'priority_foundation', 'priority_foundation'])
        texts = [v[2] for v in rec['violations']]
        self.assertTrue(texts[0].endswith('(Food Code 3-501.16)'))
        self.assertTrue(texts[1].endswith('(Food Code 3-501.16), corrected on site'))
        self.assertTrue(texts[2].endswith('(Food Code 6-301.12), corrected on site'))
        self.assertEqual(texts[3], dp.MHD_PEST_ITEM_TITLE)
        self.assertNotIn(RULE, ' '.join(texts))                      # the rule's text never ships
        self.assertEqual(rec['inspection_type'], 'Routine')
        self.assertEqual(rec['source'], dp.MCMB_SOURCE)
        self.assertEqual(rec['source_url'], dp.MCMB_REPORT_URL + _guid(1))
        self.assertEqual(rec['source_id'], f'macomb_{_guid(1)}_20261105')
        self.assertEqual(dict(rec['_tier_sources']), {'suffix': 3, 'table': 1})
        self.assertNotIn('facility_kind', rec)

    def test_a_priority_line_after_a_foundation_line_of_the_same_section(self):
        rec, _ = self._rec(rows=[('3-501.16Pf', RULE, 'No'), ('3-501.16P', RULE, 'No')])
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations']), (1, 0))
        self.assertEqual(rec['risk_score'], 95)

    def test_a_visit_that_cited_nothing(self):
        rec, why = self._rec(rows=None)
        self.assertEqual(why, '')
        self.assertEqual(rec['risk_score'], 100)
        self.assertEqual(rec['violations'], [])
        self.assertEqual(rec['results'], 'No priority or priority foundation violations')

    def test_no_inspection_on_file(self):
        self.assertEqual(self._rec(date=''), (None, 'no inspection on file'))

    def test_a_dated_page_with_an_empty_table_is_not_a_clean_visit(self):
        self.assertEqual(self._rec(rows=[]), (None, 'an empty violation table'))

    def test_a_reference_that_is_not_a_section_leaves_the_page_unread(self):
        with self.assertRaisesRegex(ValueError, 'not a Food Code section'):
            self._rec(rows=[('See report', RULE, 'No')])

    def test_scope_and_town_reasons(self):
        self.assertEqual(self._rec(name='Taco Wagon Truck #2')[1], 'not a restaurant (by name)')
        self.assertEqual(self._rec(place='Troy, MI 48083')[1], 'outside the county')
        self.assertEqual(self._rec(street=' ')[1], 'no street address')

    def test_a_school_kitchen_ships_tagged(self):
        rec, _ = self._rec(name='LAKEVIEW ELEMENTARY SCHOOL')
        self.assertEqual(rec['facility_kind'], 'school')

    def test_the_score_never_goes_below_zero(self):
        rows = [(f'3-{500 + i}.11P', RULE, 'No') for i in range(25)]
        rec, _ = self._rec(rows=rows)
        self.assertEqual(rec['risk_score'], 0)


class _Resp:
    def __init__(self, status, text):
        self.status_code, self.text = status, text


class GetTests(_Base):

    def test_each_page_is_asked_with_no_cookies_and_the_sites_own_user_agent(self):
        with mock.patch.object(dp.requests, 'get', return_value=_Resp(200, facility())) as get, \
                mock.patch.object(dp.requests, 'Session') as session:
            page = dp._mcmb_get(dp.MCMB_REPORT_URL + _guid(1))
        self.assertIn('BLUE HERON DINER', page)
        session.assert_not_called()                 # a session's cookie answers another place's page
        (url,), kw = get.call_args
        self.assertEqual(url, dp.MCMB_REPORT_URL + _guid(1))
        self.assertEqual(kw['headers'], {'User-Agent': dp.NOMINATIM_USER_AGENT})
        self.assertNotIn('cookies', kw)
        self.assertNotIn('verify', kw)

    def test_a_refusal_is_a_block_and_is_not_asked_again(self):
        for status in (401, 403):
            with mock.patch.object(dp.requests, 'get', return_value=_Resp(status, 'Forbidden')) as get:
                with self.assertRaises(dp._McmbBlocked):
                    dp._mcmb_get(dp.MCMB_ZIPS_URL)
            self.assertEqual(get.call_count, 1)

    def test_a_challenge_page_is_a_block(self):
        page = '<html><body>Request unsuccessful. Incapsula incident ID: 0-0</body></html>'
        with mock.patch.object(dp.requests, 'get', return_value=_Resp(200, page)) as get:
            with self.assertRaises(dp._McmbBlocked):
                dp._mcmb_get(dp.MCMB_ZIPS_URL)
        self.assertEqual(get.call_count, 1)

    def test_a_page_that_is_not_the_sites_is_tried_again_then_unread(self):
        with mock.patch.object(dp.requests, 'get', return_value=_Resp(500, 'Server Error')) as get, \
                mock.patch.object(dp.time, 'sleep'):
            with self.assertRaises(RuntimeError) as cm:
                dp._mcmb_get(dp.MCMB_ZIPS_URL)
        self.assertNotIsInstance(cm.exception, dp._McmbBlocked)
        self.assertEqual(get.call_count, dp.MCMB_TRIES)


class FetchTests(_Base):

    def _site(self):
        recent, older = _day(10), _day(100)
        return Site({
            '48089': [(_guid(1), facility(name='BLUE HERON DINER', date=_us(recent),
                                          rows=[('3-501.16P', RULE, 'No')])),
                      (_guid(2), facility(name='COPPER KETTLE CAFE', street='45 ELM ST', date=_us(older), rows=None)),
                      (_guid(3), facility(name='NEW PLACE GRILL', street='9 OAK AVE', date=''))],
            '48312': [(_guid(4), facility(name='PINE LAKE PIZZA', street='700 LAKE DR',
                                          place='Sterling Hts., MI 48312', date=_us(_day(-1)), rows=None)),
                      (_guid(5), facility(name='TACO WAGON TRUCK #2', street='1 DOCK RD', date=_us(recent), rows=None)),
                      (_guid(2), facility(name='COPPER KETTLE CAFE', street='45 ELM ST', date=_us(older), rows=None))],
        }), recent, older

    def test_the_first_read_ships_every_latest_visit_since_the_history_start(self):
        site, recent, older = self._site()
        records = self.run_site(site)
        self.assertEqual([(r['name'], r['inspection_date']) for r in records],
                         [('Copper Kettle Cafe', _iso(older)), ('Blue Heron Diner', _iso(recent))])
        self.assertTrue(all('_tier_sources' not in r for r in records))
        self.assertNotIn(dp.MCMB_GROUP, dp._GROUP_STATUS)
        # a facility two ZIP lists name is opened once
        self.assertEqual(site.asked.count(dp.MCMB_REPORT_URL + _guid(2)), 1)

    def test_a_weekly_window_never_starts_later_than_the_reread_margin(self):
        site, recent, older = self._site()
        records = self.run_site(site, since_date=_iso(_day(3)))
        self.assertEqual([r['name'] for r in records], ['Blue Heron Diner'])
        records = self.run_site(site, since_date=_iso(_day(200)))
        self.assertEqual(len(records), 2)

    def test_a_window_never_starts_before_the_history_start(self):
        site = Site({'48089': [(_guid(1), facility(date='12/30/2024', rows=None))]})
        self.assertEqual(self.run_site(site, since_date='2020-01-01'), [])

    def test_an_until_date_ends_the_window(self):
        site, recent, older = self._site()
        records = self.run_site(site, since_date=_iso(_day(300)), until_date=_iso(_day(50)))
        self.assertEqual([r['name'] for r in records], ['Copper Kettle Cafe'])

    def test_a_test_run_reads_two_zip_lists_and_a_month(self):
        site, recent, older = self._site()
        site.pages[dp.MCMB_ZIPS_URL] = zip_page(['48089', '48312', '48313'])
        records = self.run_site(site, limit=5)
        self.assertEqual([r['name'] for r in records], ['Blue Heron Diner'])
        self.assertNotIn(dp.MCMB_LIST_URL + '48313', site.asked)

    def test_a_limit_keeps_the_newest(self):
        site, recent, older = self._site()
        site.pages[dp.MCMB_REPORT_URL + _guid(2)] = facility(name='COPPER KETTLE CAFE', street='45 ELM ST',
                                                             date=_us(_day(20)), rows=None)
        records = self.run_site(site, limit=1)
        self.assertEqual([r['name'] for r in records], ['Blue Heron Diner'])

    def test_a_short_zip_list_or_facility_list_raises(self):
        site, _, _ = self._site()
        with mock.patch.object(dp, 'MCMB_MIN_ZIPS', 30):
            with self.assertRaisesRegex(RuntimeError, 'ZIP list holds 2 ZIPs'):
                self.run_site(site)
        with mock.patch.object(dp, 'MCMB_MIN_FACILITIES', 2000):
            with self.assertRaisesRegex(RuntimeError, 'hold 5 facilities'):
                self.run_site(site)
            self.assertEqual(len(self.run_site(site, limit=5)), 1)      # a test run is not held to it

    def test_a_refusal_at_the_zip_list_is_blocked(self):
        site, _, _ = self._site()
        site.pages[dp.MCMB_ZIPS_URL] = dp._McmbBlocked('HTTP 403')
        self.assertEqual(self.run_site(site), [])
        self.assertEqual(dp._GROUP_STATUS[dp.MCMB_GROUP][0], 'blocked')

    def test_a_refusal_part_way_is_blocked_and_keeps_what_was_read(self):
        site, _, _ = self._site()
        site.pages[dp.MCMB_REPORT_URL + _guid(4)] = dp._McmbBlocked('a bot challenge page')
        with mock.patch.object(dp, 'MCMB_WORKERS', 1):
            records = self.run_site(site)
        self.assertEqual(dp._GROUP_STATUS[dp.MCMB_GROUP][0], 'blocked')
        self.assertEqual([r['name'] for r in records], ['Copper Kettle Cafe', 'Blue Heron Diner'])
        # nothing more is asked of the site after the refusal
        self.assertNotIn(dp.MCMB_REPORT_URL + _guid(5), site.asked)

    def test_a_few_unread_pages_are_a_note_and_many_an_error(self):
        site, _, _ = self._site()
        site.pages[dp.MCMB_REPORT_URL + _guid(3)] = RuntimeError('HTTP 500, 12 bytes, not a page of the site')
        site.pages[dp.MCMB_REPORT_URL + _guid(5)] = zip_page(['48089'])         # not a facility page
        records = self.run_site(site)
        self.assertEqual(len(records), 2)
        self.assertNotIn(dp.MCMB_GROUP, dp._GROUP_STATUS)
        self.assertIn('2 facility pages unread', dp._GROUP_NOTES[dp.MCMB_GROUP])
        with mock.patch.object(dp, 'MCMB_UNREAD_ERROR_MIN', 2):
            self.run_site(site)
        self.assertEqual(dp._GROUP_STATUS[dp.MCMB_GROUP][0], 'error')

    def test_the_deadline_skips_the_run(self):
        site, _, _ = self._site()
        with mock.patch.object(dp, '_past_deadline', return_value=True):
            self.assertEqual(self.run_site(site), [])
        self.assertEqual(dp._GROUP_STATUS[dp.MCMB_GROUP][0], 'skipped')
        self.assertEqual(site.asked, [])

    def test_too_many_sections_with_no_known_tier_raise(self):
        rows = [(f'8-{100 + i}.11', RULE, 'No') for i in range(30)] + \
               [(f'3-{500 + i}.11P', RULE, 'No') for i in range(30)]
        site = Site({'48089': [(_guid(1), facility(date=_us(_day(5)), rows=rows))]})
        with self.assertRaisesRegex(RuntimeError, 'no known tier'):
            self.run_site(site)

    def test_a_zip_option_typed_with_four_digits_is_still_read(self):
        site = Site({'4802': [(_guid(1), facility(place='Eastpointe, MI 48021', date=_us(_day(5)), rows=None))]})
        records = self.run_site(site)
        self.assertEqual([(r['city'], r['zip']) for r in records], [('Eastpointe', '48021')])


class RegistrationTests(unittest.TestCase):

    def test_the_source_is_scored_on_the_tiers_it_states(self):
        self.assertIn(dp.MCMB_SOURCE, jev_reader.SOURCE_TIER_SOURCES)
        self.assertIn(dp.MCMB_SOURCE, jev_reader.SOURCE_TIER_SCORE_SOURCES)
        self.assertEqual(jev_reader.tier_policy(dp.MCMB_SOURCE), 'fixed')

    def test_on_the_sunday_list(self):
        path = os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows', 'refresh-data.yml')
        with open(path) as f:
            wf = f.read()
        self.assertIn('macomb', re.search(r'SUNDAY="([^"]*)"', wf).group(1).split())

    def test_the_slug_runs_the_fetcher(self):
        with open(dp.__file__) as f:
            src = f.read()
        self.assertIn("(('macomb', 'macombcounty'), MCMB_GROUP, fetch_macomb)", src)

    def test_the_official_record_is_the_facilitys_own_page(self):
        self.assertTrue(dp.MCMB_REPORT_URL.startswith('https://apps.macombgov.org/inspectionresult/'))
        self.assertTrue(dp.MCMB_REPORT_URL.endswith('?FacilityID='))


if __name__ == '__main__':
    unittest.main()
