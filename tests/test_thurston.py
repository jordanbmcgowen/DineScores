"""Thurston County WA: the lookup page's entries and the county's address
points into records (markup in the page's shape, made-up places)."""
import logging
import unittest
from unittest import mock

import dinescores_pipeline as P
import jev_reader

HEADER = ('<tr>' + ''.join(f'<td><div><p><span><strong>{h}</strong></span></p></div></td>' for h in (
    'Permit Type', 'Inspection Date', 'Red Points', 'Blue Points', 'Total Points', 'Deficiencies',
    'Inspection Notes')) + '</tr>')


def row(*cells):
    return '<tr>' + ''.join(f'<td><div><p><span>{c}</span>&nbsp;</p></div></td>' for c in cells) + '</tr>'


def entry(head, *rows):
    return (f'<div><p><span><strong>{head}&nbsp;</strong></span></p></div>'
            f'<table dir="ltr"><tbody>{HEADER}{"".join(rows)}</tbody></table>')


def page(*entries):
    return ('<html><h2>Food Safety Inspection Lookup</h2><p>Scores below.</p><p><strong>All Inspections - Last 30 '
            'Days</strong></p>' + ''.join(entries) + '<table><tr><td>Example permit</td></tr></table></html>')


def day(n):
    d = P.datetime.now() - P.timedelta(days=n)
    return d, f'{d.month}/{d.day}/{d.year % 100:02d}', d.strftime('%Y-%m-%d')


def point(number, street, town, zip_code, lat=47.03, lng=-122.82, kind='Restaurant'):
    return {'attributes': {'Add_Number': number, 'STREET': street, 'Post_Comm': town, 'Post_Code': zip_code,
                           'Place_Type': kind, 'Lat': lat, 'Long': lng}}


class HeadTest(unittest.TestCase):
    def test_name_street_town_and_zip(self):
        self.assertEqual(P._thur_head('Example Wholesale #64 Grocery-5500 Example Rd, Tumwater'),
                         ('Example Wholesale #64 Grocery', '5500 Example Rd', 'Tumwater', ''))
        self.assertEqual(P._thur_head('Miso \u2013 Example Bistro \u2013 4514 Lacey BLVD Unit B'),
                         ('Miso \u2013 Example Bistro', '4514 Lacey BLVD', '', ''))
        self.assertEqual(P._thur_head('Example Pizza #033696- 4660 Whitman Lane SE Ste F- Lacey'),
                         ('Example Pizza #033696', '4660 Whitman Lane SE', 'Lacey', ''))
        self.assertEqual(P._thur_head('Example Subs \u2013 1010 Yelm Ave E Suite 1 Yelm, WA 98597'),
                         ('Example Subs', '1010 Yelm Ave E', 'Yelm', '98597'))
        self.assertEqual(P._thur_head('Example Sushi at Lacey - 2515 MARVIN Road NE, Olympia, Washington, 98516, USA'),
                         ('Example Sushi at Lacey', '2515 MARVIN Road NE', 'Olympia', '98516'))
        self.assertEqual(P._thur_head('Example Deli Mart 6131 Capitol Blvd S'),
                         ('Example Deli Mart', '6131 Capitol Blvd S', '', ''))
        self.assertEqual(P._thur_head('Example Grill - 8200 Steilacoom Rd SE')[1], '8200 Steilacoom Rd SE')

    def test_a_stall_with_no_street_is_none(self):
        for head in ('Example Sauce, Olympia Farmer\u2019s Market, Olympia', 'Example Teriyaki - Capital Mall',
                     'Example Ice #2 (C31183X) - Various Locations in Thurston County', ''):
            self.assertIsNone(P._thur_head(head), head)

    def test_the_word_asked_of_the_address_layer(self):
        for street, want in (('17100 State Route 507 SE', '507'), ('21000 Old Highway 99 SW', '99'),
                             ('748 6th Avenue', '6TH'), ('669 East Lincoln Avenue', 'LINCOLN'),
                             ('532 Sleater-Kinney Rd', 'SLEATER'), ('114 E Street', 'E ST'),
                             ('8021 Yelm Hwy SE', 'YELM')):
            number, words = P._thur_street_tokens(street)
            self.assertEqual(P._thur_street_word(words), want, street)
        self.assertEqual(P._thur_head('Example Grocery - 6140 128 th Ave SW')[1], '6140 128th Ave SW')


class PlaceTest(unittest.TestCase):
    def place(self, street, town='', zip_code='', points=()):
        number, words = P._thur_street_tokens(street)
        return P._thur_place_at(number, words, town, zip_code, [p['attributes'] for p in points])

    def test_the_county_spelling_town_zip_and_point(self):
        got = self.place('4514 Lacey BLVD', points=[point(4514, 'LACEY BLVD SE', 'Lacey', '98503', 47.0367, -122.8258)])
        self.assertEqual(got, ('4514 Lacey Blvd SE', 'Lacey', '98503', 47.0367, -122.8258))

    def test_the_typed_direction_picks_the_street(self):
        pts = [point(500, 'CAPITOL WAY N', 'Olympia', '98501'), point(500, 'CAPITOL WAY S', 'Olympia', '98501', 47.04)]
        self.assertEqual(self.place('500 Capitol Way S', points=pts)[0], '500 Capitol Way S')
        self.assertIsNone(self.place('500 Capitol Way', points=pts))

    def test_two_towns_need_the_typed_town(self):
        pts = [point(100, 'MAIN ST', 'Tenino', '98589'), point(100, 'MAIN ST', 'Rainier', '98576')]
        self.assertIsNone(self.place('100 Main St', points=pts))
        self.assertEqual(self.place('100 Main St', town='Rainier', points=pts)[1:3], ('Rainier', '98576'))

    def test_a_point_outside_the_county_is_dropped(self):
        got = self.place('1 Example Rd', points=[point(1, 'EXAMPLE RD', 'Yelm', '98597', 32.7, -96.8)])
        self.assertEqual(got, ('1 Example Rd', 'Yelm', '98597', None, None))
        self.assertIsNone(self.place('1 Example Rd'))


class DayTest(unittest.TestCase):
    def test_typed_dates(self):
        today = P.datetime(2026, 12, 24)
        self.assertEqual(P._thur_day('12/22/26', today), '2026-12-22')
        self.assertEqual(P._thur_day('9/2/2026', today), '2026-09-02')
        self.assertEqual(P._thur_day('12/22/826', today), '2026-12-22')      # a slip of the hand
        for bad in ('', '13/40/26', '12/22/2062', '1/5/24', 'December'):
            self.assertEqual(P._thur_day(bad, today), '', bad)


class LinesTest(unittest.TestCase):
    DEFS = ('#01- PIC Certified by Accredited Program #21 proper cold holding temperatures (5pts if 42 Deg F to 45 '
            'Deg F) #34- Wiping Cloths Properly Used, Stored #32 Insects, rodents, animals not present')
    NOTES = ('Rice, hot hold 150 Deg F Carnitas, cook temp: 168 Deg F #1 No certified manager on staff. Correction: '
             'Obtain within 60 days. #21 Lettuce in the produce cooler 44-45 Deg F. CDI. #34 In use quat sanitizer '
             'less than 150 ppm. Note: Left a date marking handout. #48 Floor drain cover missing. Ensure covers.')

    def test_a_line_per_item_in_the_inspectors_words(self):
        lines, notes = P._thur_lines(self.DEFS, self.NOTES)
        self.assertEqual([(v[1], v[2]) for v in lines], [
            ('priority', '1: No certified manager on staff. Corrective action: Obtain within 60 days.'),
            ('priority', '21: Lettuce in the produce cooler 44-45 Deg F. Corrected during inspection.'),
            ('core', '34: In use quat sanitizer less than 150 ppm.'),
            ('core', '32: ' + P.THUR_PEST_TITLE)])
        self.assertEqual(jev_reader.cited_pest_item(P.THUR_PEST_TITLE), 'pests_unspecified')
        self.assertEqual([(v[1], v[2]) for v in notes], [
            (P.NOTE_TIER_ON_CITED, 'Rice, hot hold 150 Deg F Carnitas, cook temp: 168 Deg F'),
            (P.NOTE_TIER, 'Left a date marking handout.'),
            (P.NOTE_TIER, '#48 Floor drain cover missing. Ensure covers.')])

    def test_marks_typed_loosely(self):
        lines, notes = P._thur_lines(
            '#11Proper disposition of returned food #15 Proper preparation of raw shell eggs #25 Toxic substances',
            '#11 Milk undated. correction: date it. #15 Pooled eggs. CDI-corrected during inspection: discarded. '
            'Correction- crack to order. #25 Sanitizer at 400 ppm. PIC remade. (CDI)')
        self.assertEqual([v[2] for v in lines], [
            '11: Milk undated. Corrective action: date it.',
            '15: Pooled eggs. Corrected during inspection. discarded. Corrective action: crack to order.',
            '25: Sanitizer at 400 ppm. PIC remade. Corrected during inspection.'])
        self.assertEqual(notes, [])

    def test_nothing_cited(self):
        lines, notes = P._thur_lines('No violations observed at time of inspection', 'Walk in 38 Deg F. Store #1503.')
        self.assertEqual(lines, [])
        self.assertEqual([(v[1], v[2]) for v in notes], [(P.NOTE_TIER, 'Walk in 38 Deg F. Store #1503.')])

    def test_an_item_with_no_words_ships_its_title(self):
        lines, _ = P._thur_lines('#41- Warewashing Facilities Properly Installed #45 Sewage, wastewater properly '
                                 'disposed', 'Walk in 38 Deg F')
        self.assertEqual([v[2] for v in lines], ['41: Warewashing Facilities Properly Installed',
                                                 '45: ' + P.THUR_SEWAGE_TITLE])


class FetchTest(unittest.TestCase):
    def setUp(self):
        logging.disable(logging.CRITICAL)
        self.addCleanup(logging.disable, logging.NOTSET)
        self.status = []
        for name, sink in (('_set_group_status', lambda *a, **k: self.status.append(a)),
                           ('_note_source_lag', lambda *a, **k: None), ('THUR_MIN_ENTRIES', 3)):
            patch = mock.patch.object(P, name, sink)
            patch.start()
            self.addCleanup(patch.stop)
        self.asked = []

    def site(self, html, points):
        class Answer:
            status_code, encoding = 200, 'utf-8'

            def __init__(self, text='', data=None):
                self.text, self._data = text, data

            def json(self):
                return self._data

        def get(url, params=None):
            self.asked.append((url, params))
            if url == P.THUR_PAGE:
                return Answer(html)
            hits = [p for p in points if f"Add_Number={p['attributes']['Add_Number']} " in params['where']]
            return Answer(data={'features': hits})
        return get

    def run_fetch(self, html, points, **kw):
        with mock.patch.object(P, '_thur_get', self.site(html, points)):
            return P.fetch_thurston(**kw)

    def test_a_page(self):
        _, typed, iso = day(3)
        html = page(
            entry('Example Bistro \u2013 4514 Lacey BLVD Unit B',
                  row('Food Service Establishment', typed, '25', '5', '30', '#17- Proper Hot Holding Temperatures '
                      '#34- Wiping Cloths Properly Used, Stored',
                      'Chili, hot hold 118 Deg F #17 Chili at 118-130 Deg F. Correction: discarded. #34 No sanitizer.')),
            entry('Example Market - 1313 Example Point RD SW, Olympia',
                  row('Deli', typed, '0', '0', '0', '', 'Deli case 39 Deg F'),
                  row('Food Service Establishment (Example Express)', typed, '0', '5', '5',
                      '#34- Wiping Cloths Properly Used, Stored', '#34 Sanitizer under 150 ppm.')),
            entry('Example Tacos #2 - Example Tree Lighting', row('Mobile Food Unit', typed, '0', '0', '0', '', '')),
            entry('Example Truck - 100 Example Rd, Yelm', row('Mobile Food Unit', typed, '0', '0', '0', '', '')),
            entry('Example Chevron - 200 Example Rd, Yelm', row('Food Service Establishment', typed, '0', '0', '0', '', '')),
            entry('Example Diner - 300 Unknown Ln', row('Food Service Establishment', typed, '0', '0', '0', '', '')),
            entry('Example Pub - 400 Example Ave, Tenino',
                  row('Food Service Establishment', typed, '10', '0', '15', '#21 cold holding', '#21 Milk at 45.')),
            entry('Example Cafe - 500 Example Way, Rainier',
                  row('Food Service Establishment', typed, '0', '0', '0', 'No items cited', 'Milk 38 Deg F')))
        points = [point(4514, 'LACEY BLVD SE', 'Lacey', '98503', 47.0367, -122.8258),
                  point(1313, 'EXAMPLE POINT RD SW', 'Olympia', '98502', 47.03, -122.93),
                  point(200, 'EXAMPLE RD SE', 'Yelm', '98597')]
        recs = self.run_fetch(html, points)
        got = [(r['name'], r['address'], r['city'], r['zip'], r['inspection_type'], r['risk_score'],
                r['original_score']) for r in recs]
        self.assertEqual(sorted(got), sorted([
            ('Example Bistro', '4514 Lacey Blvd SE', 'Lacey', '98503', 'Inspection', 70, 30),
            ('Example Market', '1313 Example Point Rd SW', 'Olympia', '98502', 'Inspection (Deli)', 100, 0),
            ('Example Market', '1313 Example Point Rd SW', 'Olympia', '98502', 'Inspection (Example Express)', 95, 5),
            ('Example Cafe', '500 Example Way', 'Rainier', '', 'Inspection', 100, 0)]))
        bistro = next(r for r in recs if r['name'] == 'Example Bistro')
        self.assertEqual((bistro['latitude'], bistro['longitude'], bistro['inspection_date']),
                         (47.0367, -122.8258, iso))
        self.assertEqual([(v[1], v[2]) for v in bistro['violations']], [
            ('priority', '17: Chili at 118-130 Deg F. Corrective action: discarded.'),
            ('core', '34: No sanitizer.'),
            (P.NOTE_TIER_ON_CITED, 'Chili, hot hold 118 Deg F')])
        self.assertEqual(bistro['results'], '25 red and 5 blue points')
        self.assertEqual(bistro['source_url'], P.THUR_PAGE)
        market = [r for r in recs if r['name'] == 'Example Market']
        self.assertEqual(len({r['source_id'] for r in market}), 2)
        # one page, then the address layer a few addresses at a time
        self.assertEqual(self.asked[0][0], P.THUR_PAGE)
        self.assertTrue(all(u.startswith(P.THUR_ADDRESS_LAYER) for u, _ in self.asked[1:]))
        self.assertIn('STREET LIKE', self.asked[1][1]['where'])

    def test_the_window(self):
        _, new, _ = day(2)
        _, old, _ = day(80)
        html = page(*[entry(f'Example {n} - {n}00 Example Rd, Yelm',
                            row('Food Service Establishment', new if n < 3 else old, '0', '0', '0', '', ''))
                      for n in range(1, 6)])
        self.assertEqual(len(self.run_fetch(html, [])), 5)                       # no since date: the whole page
        since = (P.datetime.now() - P.timedelta(days=5)).strftime('%Y-%m-%d')
        self.assertEqual(len(self.run_fetch(html, [], since_date=since)), 2)     # never later than 45 days ago

    def test_a_changed_page_raises(self):
        _, typed, _ = day(2)
        with self.assertRaises(RuntimeError):
            self.run_fetch(page(entry('Example - 100 Example Rd, Yelm', row('Food Service Establishment', typed,
                                                                             '0', '0', '0', '', ''))), [])
        bad = page(*[entry(f'Example {n} - {n}00 Example Rd, Yelm',
                           row('Food Service Establishment', typed, '5', '5', '99', '#21 x', '#21 y'))
                     for n in range(1, 9)])
        with self.assertRaises(RuntimeError):
            self.run_fetch(bad, [])

    def test_a_refusal_is_blocked(self):
        def refuse(url, params=None):
            raise P._ThurBlocked('HTTP 403')
        with mock.patch.object(P, '_thur_get', refuse):
            self.assertEqual(P.fetch_thurston(), [])
        self.assertEqual(self.status[0][:2], (P.THUR_GROUP, 'blocked'))

    def test_source_lists(self):
        self.assertIn(P.THUR_SOURCE, jev_reader.SOURCE_TIER_SOURCES)


if __name__ == '__main__':
    unittest.main()
