"""Allen County IN (Fort Wayne): the inspection search site's pages into
records (markup in the site's shape, made-up places and people)."""
import unittest
from unittest import mock

import dinescores_pipeline as P


def results_page(*places):
    rows = ''.join(f'<li><a href="/searches/inspections_{k}/{i}"><img src="/img/x.png" alt="" /><h2>{n}</h2>\n'
                   f'<p>{s}</p>\n' + (f'<p>Last Routine Inspection: {d}</p>\n' if d else '') + '</a></li>\n'
                   for k, i, n, s, d in places)
    return ('<html><body><div id="listView" class="results"><ul data-role="listview" data-inset="false">'
            + rows + '</ul></div></body></html>')


def place_page(name, street, town, groups):
    body = ''.join(
        f"<div data-role='collapsible' data-collapsed='false'><h4>{kind}</h4><ul data-role='listview'>"
        + ''.join(f'<li><a href="/searches/details_food/{v}">{d} <span class=\'ui-li-count\'>{c}</span></a></li>\n'
                  for v, d, c in visits) + '</ul></div>'
        for kind, visits in groups)
    return (f'<div data-role="content" class="shorter"><p><span style="font-weight: bold;">{name}</span><br />'
            f'{street}<br />{town}</p><div id="listView"><ul data-role="listview">{body} </ul></div></div>')


def details_page(day, cited, in_items, comments=None):
    out = (f'<div data-role="content" class="shorter"><p><span style="font-weight: bold;">X</span><br />1 Main St.'
           f'<br />Fort Wayne IN 46802<br /><span style="text-align: right; display: block;">Inspection Date: {day}'
           f'</span></p><ul data-role="listview" data-inset="true" data-divider-theme="a">')
    if cited:
        out += ("<div data-role='collapsible' data-collapsed='false'><h4 class='critical'>Not In Compliance</h4>"
                "<ul data-role='listview'>" + ''.join(f'<li><p>{c}</p></li>' for c in cited) + '</ul></div>')
    if in_items:
        out += ("<div data-role='collapsible' data-collapsed='false'><h4>In Compliance</h4><ul data-role='listview'>"
                + ''.join(f'<li><p>{c} </p></li>' for c in in_items) + '</ul></div>')
    out += ' </ul>'
    if comments is not None:
        out += f'<h4>Inspection Comments</h4><p>{comments}</p> </div>'
    return out + '</div>'


OLD_DETAILS = ('<div data-role="content" class="shorter"><p><span style="font-weight: bold;">X</span><br />1 Main'
               '<br />Fort Wayne IN 46802<br /><span>Inspection Date: 10/2/2024</span></p><ul data-role="listview">'
               "<div data-role='collapsible' data-collapsed='false'><h4>Non-Critical</h4><ul data-role='listview'>"
               '<li><p>218 Observed a torn door seal. <br />To be corrected by: 30 days</p></li></ul></div> </ul></div>')

IN_ITEMS = [f'{n}. Item title {n}' for n in (1, 2, 3, 4, 5, 6, 7, 8, 9, 10)]
CITED = ['16. Food-contact surfaces; cleaned &amp; sanitized Section 307: Observed debris build-up inside the soda '
         'nozzles. <br />To be corrected by: 90 days',
         '22. Proper cold holding temperatures Section 330: Observed sliced tomatoes at 50F in the prep cooler. '
         'Person in charge discarded them. <br />Corrected on site',
         '47. Food &amp; non-food contact surfaces cleanable Section 286: Observed a cracked shelf. <br />'
         'To be corrected by: 90 days']


class AllenParseTests(unittest.TestCase):
    def test_results(self):
        page = results_page(('food', '4100001', 'Example Pizza &amp; Grill', '123 Example Blvd.', '6/17/2026'),
                            ('pool', '4100002', 'Example Apartments', '9 Pool Ln', '5/12/2026'),
                            ('food', '4100003', 'Example Bakery', '50 Main St.', ''))
        self.assertEqual(P._aln_results(page), [
            ('food', '4100001', 'Example Pizza & Grill', '123 Example Blvd.', '2026-06-17'),
            ('pool', '4100002', 'Example Apartments', '9 Pool Ln', '2026-05-12'),
            ('food', '4100003', 'Example Bakery', '50 Main St.', '')])

    def test_place(self):
        page = place_page('Example Pizza', '123 Example Blvd.', 'Fort Wayne IN 46805', [
            ('Routine Inspection', [('5000001', '12/15/2026', 13), ('4000001', '10/02/2024', 1)]),
            ('Complaint', [('2900001', '12/31/1969', 0)])])
        got = P._aln_place(page)
        self.assertEqual((got['name'], got['street'], got['town'], got['zip']),
                         ('Example Pizza', '123 Example Blvd.', 'Fort Wayne', '46805'))
        self.assertEqual(got['visits'], [('Routine Inspection', '5000001', '2026-12-15', 13),
                                         ('Routine Inspection', '4000001', '2024-10-02', 1)])

    def test_report_and_record(self):
        rep = P._aln_report(details_page('12/15/2026', CITED, IN_ITEMS,
                                         'Hot holding ok.<br /> <br />Report and response sheet emailed.<br /><br />'))
        self.assertEqual((rep['day'], rep['form'], rep['items']), ('2026-12-15', '7-26', 13))
        self.assertEqual([(c['item'], c['section'], c['cos']) for c in rep['cited']],
                         [(16, '307', False), (22, '330', True), (47, '286', False)])
        place = {'name': 'EXAMPLE PIZZA', 'street': '123 Example Blvd.', 'town': 'Fort Wayne', 'zip': '46805'}
        rec, why, _ = P._aln_record(place, '4100001', ('Routine Inspection', '5000001', '2026-12-15', 13), rep)
        self.assertEqual(why, '')
        self.assertEqual((rec['city'], rec['state'], rec['zip'], rec['source']),
                         ('Fort Wayne', 'IN', '46805', 'Allen County Department of Health (IN)'))
        self.assertEqual(rec['source_url'], 'https://allencountyhealthinspector.acfw.net/searches/details_food/5000001')
        self.assertEqual(rec['source_id'], 'aln_4100001_5000001')
        # 16 and 22 are priority items, 47 core: 100 - 10 - 1
        self.assertEqual((rec['priority_violations'], rec['core_violations'], rec['risk_score']), (2, 1, 89))
        lines = [v[2] for v in rec['violations']]
        self.assertEqual(lines[0], '16: Observed debris build-up inside the soda nozzles.')
        self.assertTrue(lines[1].startswith('22: Observed sliced tomatoes'))
        # the words already say what was done ('discarded'): no 'Corrected on site.'
        self.assertFalse(lines[1].endswith('Corrected on site.'))
        self.assertEqual(lines[2], '47: Observed a cracked shelf.')
        self.assertEqual([v[2] for v in rec['violations'] if v[0] == 'note'], ['Hot holding ok.'])

    def test_sections_split_and_tidied(self):
        cited = ['39. Contamination prevented during food preparation Section 189: Observed boxes of food on the '
                 'freezer floor.<br />To be corrected: 90 days<br /><br />Section 190: Observed ice on the '
                 'packaging in the walk-in freezer. To be corrected in 90 days.<br />To be corrected: 90 days',
                 '2. Certified Food Protection Manager Section 113: Person in charge stated the manager is Pat '
                 'Example. The certificate expired.<br />To be corrected: 90 days',
                 '54. Garbage &amp; refuse properly disposed Section 400: Observed no trash can at the server\ufffds '
                 'hand sink.<br />Follow-up required']
        rep = P._aln_report(details_page('11/2/2026', cited, IN_ITEMS))
        self.assertEqual(rep['items'], 13)
        self.assertEqual([(c['item'], c['section']) for c in rep['cited']],
                         [(39, '189'), (39, '190'), (2, '113'), (54, '400')])
        lines = [P._aln_line(c) for c in rep['cited']]
        self.assertEqual(lines[0], '39: Observed boxes of food on the freezer floor.')
        self.assertEqual(lines[1], '39: Observed ice on the packaging in the walk-in freezer.')
        self.assertNotIn('Example', lines[2])
        self.assertEqual(lines[3], "54: Observed no trash can at the server's hand sink.")

    def test_clean_report(self):
        rep = P._aln_report(details_page('11/2/2026', [], IN_ITEMS))
        place = {'name': 'Example Cafe', 'street': '1 Main St.', 'town': 'New Haven', 'zip': '46774'}
        rec, why, _ = P._aln_record(place, '1', ('Routine Inspection', '2', '2026-11-02', 10), rep)
        self.assertEqual((rec['risk_score'], rec['violations']), (100, []))

    def test_unread_and_old(self):
        place = {'name': 'Example Cafe', 'street': '1 Main St.', 'town': 'Fort Wayne', 'zip': '46802'}
        rep = P._aln_report(details_page('11/2/2026', CITED, IN_ITEMS))
        with self.assertRaises(P._AlnUnread):         # the listed count is not the report's
            P._aln_record(place, '1', ('Routine Inspection', '2', '2026-11-02', 12), rep)
        with self.assertRaises(P._AlnUnread):         # another day
            P._aln_record(place, '1', ('Routine Inspection', '2', '2026-11-03', 13), rep)
        old = P._aln_report(OLD_DETAILS)
        self.assertEqual(old['form'], '7-24')
        rec, why, _ = P._aln_record(place, '1', ('Routine Inspection', '2', '2024-10-02', 1), old)
        self.assertIsNone(rec)
        self.assertEqual(why, 'a report on the older 7-24 form')
        with self.assertRaises(P._AlnUnread):
            P._aln_report(details_page('11/2/2026', ['16 Observed something'], IN_ITEMS))

    def test_name_rules(self):
        rep = P._aln_report(details_page('11/2/2026', [], IN_ITEMS))
        place = {'name': 'Example Marathon Gas Station', 'street': '1 Main St.', 'town': 'Fort Wayne', 'zip': '46802'}
        rec, why, _ = P._aln_record(place, '1', ('Routine Inspection', '2', '2026-11-02', 10), rep)
        self.assertIsNone(rec)
        self.assertTrue(why)


class AllenFetchTests(unittest.TestCase):
    def test_fetch(self):
        pages = {
            'POST': results_page(('food', '4100001', 'Example Pizza', '123 Example Blvd.', '12/15/2026'),
                                 ('food', '4100009', 'Example Old Diner', '9 Example Rd.', '3/2/2024'),
                                 ('lodging', '4100002', 'Example Inn', '5 Example Way', '12/1/2026')),
            '/searches/inspections_food/4100001': place_page(
                'Example Pizza', '123 Example Blvd.', 'Fort Wayne IN 46805', [
                    ('Routine Inspection', [('5000001', '12/15/2026', 13)]),
                    ('Follow-up Inspection', [('5000002', '12/20/2026', 13)])]),
            '/searches/details_food/5000001': details_page('12/15/2026', CITED, IN_ITEMS),
        }

        def request(session, method, url, data=None):
            if method == 'POST':
                return pages['POST'] if data['data[Search][address]'] == '123' else ''
            return pages[url.replace(P.ALN_HOST, '')]
        with mock.patch.object(P, '_aln_request', side_effect=request), \
                mock.patch.object(P, 'ALN_MIN_PLACES', 1), \
                mock.patch.object(P, '_backfill_until', return_value=''):
            recs = P.fetch_allen_in(since_date='2026-12-01')
        self.assertEqual([r['source_id'] for r in recs], ['aln_4100001_5000001'])


if __name__ == '__main__':
    unittest.main()
