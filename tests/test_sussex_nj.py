"""Sussex County NJ: the county's healthinspections.us pages into records
(markup in the site's shape, made-up places)."""
import unittest
from unittest import mock

import dinescores_pipeline as P

CHECK = '<img src="../images/check.png" />'
BLANK = '&nbsp;'


def list_page(total, rows):
    body = ''.join(
        f'<a href="estab.cfm?facilityID={f}&inspectionID={i}"><b>{n}</b></a>\n'
        f'<div style="margin-bottom:10px;">\n{s} <br />\n{t}\n<div style="color:green;">\n'
        f'Last Inspection Date: <a href="estab.cfm?facilityID={f}&inspectionID={i}">{d}</a>\n</div>\n'
        f'Inspection Result: {r}\n</div>\n'
        for f, i, n, s, t, d, r in rows)
    return f'<b>{total} Facilities matched</b><br />Displaying results 1 &ndash; 10 of {total}<hr />{body}'


def facility_page(name, street, town, visits):
    blocks = ''.join(
        '<div style="border:1px solid #003399;width:95%;margin-bottom:10px;">'
        f'<div style="background-color:#003366;color:#FFFFFF;padding-left:5px;"><b>{name}</b></div>'
        f'<div style="padding:5px;">\n<b>Date:</b> {d}<br />\nInspection Result: {r}\n<br />\n</div>'
        '<div style="background-color:#003366;color:#FFFFFF;padding-left:5px;">&nbsp;'
        f'<a href="../_templates/119/Retail Food Inspection/_report_full.cfm?inspectionID={i}&domainID=119" '
        'style="color:#DDDDFF;" target="_blank">View Full Inspection Report</a></div></div>'
        for i, d, r in visits)
    return (f'<H3>Facility</H3><div id="demographic">\n<b style="font-size:14px;">{name}</b>\n<br />\n<i>\n'
            f'{street}\n<br />\n{town}\n<br />\n<a href="javascript:history.go(-1);">&laquo; Back</a></i></div>'
            f'<hr /><b>Related Reports</b><hr />{blocks}')


def report_page(day, kind, rating, out=(), repeat=(), comments=None, cos=()):
    """A report with items 1-24 marked IN unless listed in out."""
    rows = ''
    for n in range(1, 25):
        cells = [BLANK] * 5
        if n in out:
            cells[1] = CHECK
        elif n in repeat:
            cells[1] = '&nbsp;R'
        else:
            cells[0] = CHECK
        if n in cos:
            cells[4] = CHECK
        rows += (f'<tr>\n<td>{n}</td>\n<td class="item" style="text-align: left;">Risk item {n}</td>\n'
                 + ''.join(f'<td>{c}</td>\n' for c in cells) + '</tr>\n')
    for n in range(25, 53):
        mark = CHECK if n in out else ('&nbsp;R' if n in repeat else BLANK)
        rows += (f'<tr>\n<td>{n}</td>\n<td class="item" style="text-align: left;">Practice item {n}</td>\n'
                 f'<td>{mark}</td>\n<td>{BLANK}</td>\n</tr>\n')
    remarks = ''
    for n in range(1, 53):
        words = (comments or {}).get(n, '')
        code = '8:24-3.5(f)2' if words else BLANK
        remarks += ('<tr>\n<td style="vertical-align: top;">' + code + '</td>\n'
                    f'<td width="15" style="vertical-align: top;">{n}</td>\n<td style="vertical-align: top;">\n'
                    f'Rule text.<br /><br />Comments: {words}\n</td>\n<td style="vertical-align: top;">&nbsp;</td>\n</tr>\n')
    return ('<table class="header"><tr><td class="title">Retail Food Establishment Inspection Report</td>\n'
            f'<td class="info"> Date {day}<br />\nBegin 12:45 PM<br />\nEnd 01:00 PM<br />\nType Inspection\n\n{kind} </td>'
            '</tr></table><table class="header2"><tr><td>Municipalilty/Block/Lot<br />Town (1) / 1 / 1 &nbsp;</td>\n'
            f'<td style="font-size: 20px; text-align:center; color: red">\n{rating}&nbsp; \n</td></tr></table>'
            f'<table>{rows}</table><table>{remarks}</table>')


class SussexPagesTests(unittest.TestCase):
    def test_list_rows(self):
        page = list_page(3, [('16', '297012', 'Corner Bagels', '470 Route 206', 'Andover Twp., NJ', '03/18/2026',
                              'Satisfactory'),
                             ('54', '0', 'Old Pizza', '3 Mill ST', 'BRANCHVILLE, NJ 07826', '', '')])
        self.assertEqual(P._ssx_rows(page), [('16', '297012', 'Corner Bagels', '2026-03-18', 'Satisfactory'),
                                             ('54', '0', 'Old Pizza', '', '')])

    def test_facility(self):
        fac = P._ssx_facility(facility_page('Hilltop Diner', '51 County Road 639', 'Wantage, NJ 07461',
                                            [('305622', '12/11/2026', 'Satisfactory'),
                                             ('300107', '05/05/2026', 'Conditionally Satisfactory')]))
        self.assertEqual(fac['name'], 'Hilltop Diner')
        self.assertEqual((fac['city'], fac['zip']), ('Wantage', '07461'))
        self.assertEqual(fac['inspections'], [('305622', '2026-12-11', 'Satisfactory'),
                                              ('300107', '2026-05-05', 'Conditionally Satisfactory')])

    def test_report_and_record(self):
        page = report_page('05/05/2026', 'Routine', 'Conditionally Satisfactory', out=(17, 49), repeat=(27,),
                           comments={17: 'Deli case held cut melon at 50F.', 27: 'Food stored on the floor.',
                                     49: 'General cleaning needed.'})
        rep, why = P._ssx_report(page)
        self.assertEqual(why, '')
        self.assertEqual((rep['date'], rep['activity'], rep['evaluation'], rep['marks']),
                         ('2026-05-05', 'Routine', 'Conditionally Satisfactory', 24))
        self.assertEqual(rep['out'], {17, 27, 49})
        self.assertEqual([l[0] for l in rep['lines']], [17, 27, 49])
        fac = {'name': 'HILLTOP DINER', 'address': '51 COUNTY ROAD 639', 'city': 'WANTAGE TWP.', 'zip': '07461'}
        rec = P._ssx_record(fac, ('300107', '2026-05-05', 'Conditionally Satisfactory'), rep)
        self.assertEqual(rec['source'], P.SSX_SOURCE)
        self.assertEqual(rec['source_id'], 'ssnj_300107')
        self.assertIn('inspectionID=300107', rec['source_url'])
        self.assertEqual(rec['city'], 'Wantage Township')
        self.assertEqual(rec['inspection_type'], 'Routine')
        # item 17 (cold holding) is a priority item; 27 and 49 are core: 100 - 5 - 2 = 93, capped at 79
        self.assertEqual((rec['priority_violations'], rec['core_violations']), (1, 2))
        self.assertEqual(rec['risk_score'], P.VERDICT_CONDITIONAL_RISK_CAP)

    def test_marked_item_without_words_ships_under_its_title(self):
        rep, _ = P._ssx_report(report_page('03/04/2026', 'Follow-Up', 'Satisfactory', out=(41,)))
        self.assertEqual(rep['lines'], [(41, '', 'Practice item 41')])
        self.assertEqual(rep['activity'], 'Follow-Up')

    def test_comment_on_an_item_in_compliance_is_a_note(self):
        rep, why = P._ssx_report(report_page('03/04/2026', 'Routine', 'Satisfactory',
                                             comments={12: 'All cold holding temperatures maintained.',
                                                       2: 'Certificate holder Robin Placeholder, expires 2028.'}))
        self.assertEqual((why, rep['lines'], rep['notes']), ('', [], ['All cold holding temperatures maintained.']))
        fac = {'name': 'HILLTOP DINER', 'address': '51 COUNTY ROAD 639', 'city': 'NEWTON', 'zip': '07860'}
        rec = P._ssx_record(fac, ('300108', '2026-03-04', 'Satisfactory'), rep)
        self.assertEqual(rec['risk_score'], 100)
        self.assertEqual([v[1] for v in rec['violations']], ['note'])
        self.assertNotIn('Placeholder', str(rec))

    def test_general_comments_ship_as_notes_without_names(self):
        box = ('<table><tr>\n<th colspan="4"><p style="border:none; ">Comments</p></th>\n</tr>\n<tr>\n'
               '<td colspan="4" style="height: 100px; vertical-align: top;">\n&nbsp;\n'
               'A deep clean of facility must be conducted.<br /><br />All freezer items observed frozen.<br />'
               'Mabel Otis SERV Safe Manager EXP 12/2026 (Must renew)\n</td>\n</tr>\n'
               '<tr><td colspan="3">Person in Charge: Sample Holder</td><td>Date:<br />03/04/2026</td></tr></table>')
        rep, why = P._ssx_report(report_page('03/04/2026', 'Routine', 'Satisfactory') + box)
        self.assertEqual((why, rep['lines']), ('', []))
        self.assertEqual(rep['notes'], ['A deep clean of facility must be conducted.',
                                        'All freezer items observed frozen.'])
        fac = {'name': 'HILLTOP DINER', 'address': '51 COUNTY ROAD 639', 'city': 'NEWTON', 'zip': '07860'}
        rec = P._ssx_record(fac, ('300108', '2026-03-04', 'Satisfactory'), rep)
        self.assertEqual(rec['risk_score'], 100)
        self.assertNotIn('Mabel', str(rec))
        self.assertNotIn('Sample Holder', str(rec))

    def test_corrected_on_site_alone_is_cited(self):
        rep, _ = P._ssx_report(report_page('03/04/2026', 'Routine', 'Satisfactory', cos=(22,),
                                           comments={22: 'Time log not in use; pies discarded.'}))
        self.assertEqual([l[0] for l in rep['lines']], [22])

    def test_no_rating_is_unread(self):
        rep, why = P._ssx_report('<html><body>Nothing here</body></html>')
        self.assertIsNone(rep)


class SussexFetchTests(unittest.TestCase):
    def test_fetch_ships_routine_and_follow_up_only(self):
        pages = {
            'list': list_page(2, [('1', '11', 'Hilltop Diner', '1 Main ST', 'NEWTON, NJ 07860', '12/11/2026',
                                   'Satisfactory'),
                                  ('2', '0', 'Never Opened', '2 Main ST', 'NEWTON, NJ 07860', '', '')]),
            'estab': facility_page('Hilltop Diner', '1 Main ST', 'NEWTON, NJ 07860',
                                   [('11', '12/11/2026', 'Satisfactory'), ('10', '11/20/2026', 'Satisfactory'),
                                    ('9', '10/01/2026', 'Satisfactory')]),
            '11': report_page('12/11/2026', 'Field Investigation', 'Satisfactory', out=(50,),
                              comments={50: 'A light is out.'}),
            '10': report_page('11/20/2026', 'Follow-Up', 'Satisfactory'),
            '9': report_page('10/01/2026', 'Routine', 'Satisfactory', out=(41,), comments={41: 'No thermometer.'}),
        }

        def fake_get(url, referer=None):
            if 'search.cfm' in url:
                return pages['list']
            if 'estab.cfm' in url:
                return pages['estab']
            return pages[url.split('inspectionID=')[1].split('&')[0]]

        with mock.patch.object(P, '_lake_get', side_effect=fake_get), \
                mock.patch.object(P, '_past_deadline', return_value=False), \
                mock.patch.object(P, '_note_source_lag'):
            out = P.fetch_sussex_nj(since_date='2026-09-01')
        self.assertEqual([(r['inspection_date'], r['inspection_type']) for r in out],
                         [('2026-10-01', 'Routine'), ('2026-11-20', 'Follow-Up')])
        self.assertEqual(out[0]['risk_score'], 98)   # item 41: thermometers, priority foundation
        self.assertEqual(out[1]['risk_score'], 100)


if __name__ == '__main__':
    unittest.main()
