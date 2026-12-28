"""Washoe County NV (Reno, Sparks: Northern Nevada Public Health's Accela
Citizen Access records, one SSRS report PDF per inspection). Fixtures are
reports captured 2026-12-11 with their image and embedded-font streams
emptied (the text, the font maps and the layout are untouched;
tests/fixtures/washoe)."""
import os
import re
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402

FIX = os.path.join(os.path.dirname(__file__), 'fixtures', 'washoe')


def _pdf(name):
    with open(os.path.join(FIX, name), 'rb') as f:
        return f.read()


def _report(name):
    rep, why = dp._wash_report(_pdf(name))
    assert why == '', why
    return rep


class WashoeReportTest(unittest.TestCase):

    def test_conditional_pass_header_and_items(self):
        rep = _report('report_conditional_clarys.pdf')
        self.assertEqual((rep['name'], rep['date'], rep['status'], rep['visit'], rep['critical']),
                         ('CLARYS BAR & GRILL', '2025-05-29', 'Conditional Pass', 'Routine Inspection', 4))
        self.assertEqual(rep['permit'], 'H19-0963FOOD')
        # the report prints the street alone
        self.assertEqual((rep['street'], rep['city'], rep['zip']), ('2780 S VIRGINIA ST', '', ''))
        # 15b: the grid's lettered item; an item written up under an item the
        # grid leaves IN still counts
        self.assertIn('15b', rep['outs'])
        self.assertEqual(len(rep['outs']), 12)

    def test_score_counts_each_item_once_and_caps_on_the_verdict(self):
        rec = dp._wash_record(_report('report_conditional_clarys.pdf'), '20250529165107', 'capID1=A', 'Restaurant')
        # 4 critical (5 each), 4 more risk factors (2 each), 4 good-retail items (1 each)
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'],
                          rec['core_violations'], rec['risk_score']), (4, 4, 4, 68))
        self.assertEqual(rec['results'], 'Conditional Pass')
        self.assertEqual(rec['source_id'], 'washoe_H19-0963FOOD_20250529165107')
        self.assertTrue(rec['source_url'].endswith('Cap/CapDetail.aspx?capID1=A'))
        # a Conditional Pass never reads above a C
        rep = _report('report_h17_0073.pdf')
        rep['status'] = 'Conditional Pass'
        self.assertEqual(dp._wash_record(rep, '1', 'q', 'Grocery Store')['risk_score'], 79)
        rep['status'] = 'Closed'
        self.assertEqual(dp._wash_record(rep, '1', 'q', 'Grocery Store')['risk_score'], 65)

    def test_town_from_the_zip(self):
        rec = dp._wash_record(_report('report_h17_0073.pdf'), '20261116114558', 'q', 'Grocery Store')
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['zip'], rec['risk_score']),
                         ('Jacksons Food Store #163', '295 Sparks Blvd', 'Sparks', '89434', 99))
        self.assertEqual(rec['violations'][0][1], 'core')
        self.assertTrue(rec['violations'][0][2].startswith('46: Observed grind buildup'))

    def test_announced_routine_ships(self):
        rep = _report('report_hong_kong_express.pdf')
        self.assertEqual(rep['visit'], 'Announced Routine')
        self.assertTrue(dp.WASH_ROUTINE_RE.match(rep['visit']))
        self.assertIn('13a', rep['outs'])
        self.assertEqual(dp._wash_record(rep, '1', 'q', 'Restaurant')['risk_score'], 67)

    def test_reinspection_is_not_read_further(self):
        rep, why = dp._wash_report(_pdf('report_reinspection_clarys.pdf'))
        self.assertEqual(why, '')
        self.assertEqual(rep, {'visit': 'Routine Reinspection w/o', 'date': '2025-07-14'})
        self.assertFalse(dp.WASH_ROUTINE_RE.match(rep['visit']))

    def test_street_only_report_takes_the_record_page_town(self):
        rep = _report('report_h17_0110.pdf')
        places = [('PO BOX 1', 'CARSON CITY', '89701'), ('490 Mill Street', 'RENO', '89502')]
        dp._wash_place_town(rep, places)
        self.assertEqual((rep['city'], rep['zip']), ('RENO', '89502'))
        rep = _report('report_h17_0110.pdf')
        dp._wash_place_town(rep, [('490 MILL ST', 'WASHOE COUNTY', '89433')])
        self.assertEqual((rep['city'], rep['zip']), ('Sun Valley', '89433'))

    def test_suite_and_number_sign_are_one_street(self):
        rep = {'street': '1180 SCHEELS DR, Suite 111', 'city': '', 'zip': ''}
        dp._wash_place_town(rep, [('PO BOX 9', 'RENO', '89501'), ('1180 SCHEELS DR #111', 'SPARKS', '89434')])
        self.assertEqual((rep['city'], rep['zip']), ('SPARKS', '89434'))
        rep = {'street': '395 E 4TH ST', 'city': '', 'zip': ''}
        dp._wash_place_town(rep, [('325 E 4th St', 'RENO', '89512')])
        self.assertEqual(rep['city'], '')          # another house: no town guessed

    # Reports that did not read in the first history load (2026-12-12):
    def test_empty_date_box_takes_the_upload_day(self):
        rep, why = dp._wash_report(_pdf('report_blank_date_school.pdf'), '20261201')
        self.assertEqual(why, '')
        self.assertEqual((rep['date'], rep['visit'], rep['status']),
                         ('2026-12-01', 'School Kitchen Routine', 'Pass'))
        self.assertTrue(dp.WASH_ROUTINE_RE.match(rep['visit']))
        self.assertEqual(dp._wash_report(_pdf('report_blank_date_school.pdf'))[1], 'no date')

    def test_failed_caps_like_fail(self):
        rec = dp._wash_record(_report('report_failed.pdf'), '20260113161241', 'q', 'Restaurant')
        self.assertEqual(rec['results'], 'Failed')
        self.assertLessEqual(rec['risk_score'], 65)

    def test_status_left_unset_is_graded_on_its_items(self):
        rep = _report('report_status_unset.pdf')
        self.assertEqual((rep['status'], rep['date']), ('', '2026-12-03'))
        self.assertEqual(dp._wash_record(rep, '1', 'q', 'Snack Bar')['risk_score'], 100)

    def test_items_left_unmarked_still_read(self):
        rep = _report('report_part_marked.pdf')
        self.assertEqual(rep['outs'], ['8b', '28', '46'])
        rec = dp._wash_record(rep, '1', 'q', 'Restaurant')
        # both risk factors are critical (the header's count): 100 - 5 - 5 - 1
        self.assertEqual((rec['priority_violations'], rec['risk_score']), (2, 89))
        self.assertTrue(rec['violations'][0][2].startswith('8b: Hand washing sink'))

    def test_spring_2025_layout_marks_after_the_title(self):
        rep = _report('report_spring_2025_layout.pdf')
        self.assertEqual((rep['date'], rep['visit'], rep['status'], rep['outs']),
                         ('2025-05-13', 'School Kitchen Routine', 'Pass', []))
        self.assertEqual(rep['grid']['27'], 'IN')
        self.assertEqual(len(rep['grid']), len(rep['titles']))

    def test_blank_and_one_item_reports_are_left_out_not_held(self):
        self.assertEqual(dp._wash_report(_pdf('report_not_filled_in.pdf'), '20261112')[1], 'not filled in')
        # a car through the wall: Closed, one item marked, no pest or sewage
        self.assertEqual(dp._wash_report(_pdf('report_one_item_closed.pdf'), '20260820')[1],
                         'part of the form only')
        self.assertIn('not filled in', dp.WASH_NOT_READ)
        self.assertIn('part of the form only', dp.WASH_NOT_READ)

    def test_titles_never_trip_the_text_rule(self):
        rep = _report('report_h17_0073.pdf')
        rep['outs'] = ['27', '30', '46']
        rep['cited'] = {}
        texts = [v[2] for v in dp._wash_record(rep, '1', 'q', 'Restaurant')['violations']]
        self.assertEqual(texts[0], dp.MHD_PEST_ITEM_TITLE)
        self.assertEqual(texts[1], 'Wastewater properly disposed')
        self.assertFalse(any(dp.has_active_pest_or_sewage(t) for t in texts))

    def test_not_a_pdf(self):
        self.assertEqual(dp._wash_report(b'<html>error</html>')[0], None)

    def test_ships_by_type_and_name(self):
        self.assertTrue(dp._wash_ships('OUTBACK STEAKHOUSE', 'Restaurant'))
        self.assertFalse(dp._wash_ships('SOME MOBILE CART', 'Mobile Food Unit'))
        self.assertEqual(dp._wash_record(_report('report_h17_0073.pdf'), '1', 'q',
                                         'School Kitchen')['facility_type'], 'School Kitchen')


class _FakeSession:
    pdfs = {}

    def export(self):
        return [
            {'Record Number': 'H19-0963FOOD', 'Record Type': 'Food Permit', 'Status': 'Active',
             'Short Notes': 'Restaurant', 'Project Name': 'CLARYS BAR & GRILL'},
            {'Record Number': 'H17-0073FOOD', 'Record Type': 'Food Permit', 'Status': 'Renewal',
             'Short Notes': 'Grocery Store', 'Project Name': 'JACKSONS FOOD STORE #163'},
            {'Record Number': 'H99-0001FOOD', 'Record Type': 'Food Permit', 'Status': 'Closed',
             'Short Notes': 'Restaurant', 'Project Name': 'GONE'},
        ]

    def record(self, permit):
        files = {
            'H19-0963FOOD': [
                ('Food_Establishment_Inspection_Report_SSRS_20250529165107.pdf', 'report_conditional_clarys.pdf'),
                ('Food_Establishment_Inspection_Report_SSRS_20250714125948.pdf', 'report_reinspection_clarys.pdf'),
                ('ehs amo food establishment 2019.pdf', 'x')],
            'H17-0073FOOD': [
                ('Food_Establishment_Inspection_Report_SSRS_20261116114558.pdf', 'report_h17_0073.pdf')],
        }[permit]
        places = [('2780 S Virginia St', 'RENO', '89502')]
        return 'capID1=' + permit, files, None, places

    def download(self, page, target):
        return _pdf(target)


class WashoeFetchTest(unittest.TestCase):

    def setUp(self):
        dp._FRESHNESS_HOLDS.pop(dp.WASH_SOURCE, None)
        dp._GROUP_STATUS.pop(dp.WASH_GROUP, None)

    tearDown = setUp

    def test_fetch_ships_routine_reports_in_the_window(self):
        with mock.patch.object(dp, '_WashSession', _FakeSession), \
                mock.patch.object(dp, 'WASH_DELAY', 0), \
                mock.patch.object(dp, 'WASH_MIN_PERMITS', 1), \
                mock.patch.object(dp, 'WASH_REREAD_DAYS', 100000):
            recs = dp.fetch_washoe(since_date='2025-05-01')
        self.assertEqual([(r['name'], r['city'], r['inspection_date'], r['risk_score']) for r in recs],
                         [('Clarys Bar & Grill', 'Reno', '2025-05-29', 68),
                          ('Jacksons Food Store #163', 'Sparks', '2026-11-16', 99)])
        self.assertNotIn(dp.WASH_SOURCE, dp._FRESHNESS_HOLDS)
        self.assertNotIn(dp.WASH_GROUP, dp._GROUP_STATUS)

    def test_unread_report_is_held(self):
        class Broken(_FakeSession):
            def download(self, page, target):
                return b'<html>error</html>' if 'h17' in target else _pdf(target)
        with mock.patch.object(dp, '_WashSession', Broken), \
                mock.patch.object(dp, 'WASH_DELAY', 0), \
                mock.patch.object(dp, 'WASH_MIN_PERMITS', 1), \
                mock.patch.object(dp, 'WASH_REREAD_DAYS', 100000), \
                mock.patch.object(dp.time, 'sleep'):
            recs = dp.fetch_washoe(since_date='2025-05-01')
        self.assertEqual([r['name'] for r in recs], ['Clarys Bar & Grill'])
        self.assertIn(dp.WASH_SOURCE, dp._FRESHNESS_HOLDS)


    def test_permit_the_site_did_not_answer_is_read_again_at_the_end(self):
        calls = {}

        class Busy(_FakeSession):
            def record(self, permit):
                calls[permit] = calls.get(permit, 0) + 1
                if permit == 'H17-0073FOOD' and calls[permit] <= 2:
                    self.why = 'search HTTP 503'
                    return None
                return super().record(permit)
        with mock.patch.object(dp, '_WashSession', Busy), \
                mock.patch.object(dp, 'WASH_DELAY', 0), \
                mock.patch.object(dp, 'WASH_MIN_PERMITS', 1), \
                mock.patch.object(dp, 'WASH_REREAD_DAYS', 100000), \
                mock.patch.object(dp.time, 'sleep'):
            recs = dp.fetch_washoe(since_date='2025-05-01')
        self.assertEqual(calls['H17-0073FOOD'], 3)
        self.assertEqual(len(recs), 2)
        self.assertNotIn(dp.WASH_SOURCE, dp._FRESHNESS_HOLDS)
        self.assertNotIn(dp.WASH_GROUP, dp._GROUP_STATUS)

    def test_permit_listed_without_a_link_is_left_out_not_held(self):
        calls = {}

        class Hidden(_FakeSession):
            def record(self, permit):
                calls[permit] = calls.get(permit, 0) + 1
                if permit == 'H17-0073FOOD':
                    self.why = dp.WASH_NOT_PUBLIC
                    return None
                return super().record(permit)
        with mock.patch.object(dp, '_WashSession', Hidden), \
                mock.patch.object(dp, 'WASH_DELAY', 0), \
                mock.patch.object(dp, 'WASH_MIN_PERMITS', 1), \
                mock.patch.object(dp, 'WASH_REREAD_DAYS', 100000), \
                mock.patch.object(dp.time, 'sleep'):
            recs = dp.fetch_washoe(since_date='2025-05-01')
        self.assertEqual(calls['H17-0073FOOD'], 1)
        self.assertEqual([r['name'] for r in recs], ['Clarys Bar & Grill'])
        self.assertNotIn(dp.WASH_SOURCE, dp._FRESHNESS_HOLDS)
        self.assertNotIn(dp.WASH_GROUP, dp._GROUP_STATUS)


# The search's answer for H17-0459FOOD on 2026-12-28, the result row cut down:
# a one-row list whose record number is plain text, with no link to the record.
UNLINKED_LIST = '''<span>1 Record results matching your search results</span>
<table id="ctl00_PlaceHolderMain_dgvPermitList_gdvPermitList"><tr><td class="ACA_AlignLeftOrRightTop" style="width:110px;">
                        <div>
                            <strong>
                                <span id="ctl00_PlaceHolderMain_dgvPermitList_gdvPermitList_ctl02_lblPermitNumber">H17-0459FOOD</span></strong>
</div></td><td>Food Permit</td><td>GROCERY</td><td>MAVERIK INC #564</td><td>Active</td></tr></table>'''


class WashoeSearchAnswerTest(unittest.TestCase):

    def test_unlinked_one_row_list(self):
        self.assertTrue(dp._wash_listed_without_link(UNLINKED_LIST, 'H17-0459FOOD'))
        self.assertFalse(dp._wash_listed_without_link(UNLINKED_LIST, 'H17-0593FOOD'))
        linked = UNLINKED_LIST.replace('<strong>', '<a href="/one/Cap/CapDetail.aspx?Module=Health"><strong>')
        self.assertFalse(dp._wash_listed_without_link(linked, 'H17-0459FOOD'))
        self.assertFalse(dp._wash_listed_without_link('<html>search form</html>', 'H17-0459FOOD'))


class WashoeWiringTest(unittest.TestCase):

    def test_score_is_never_re_tiered(self):
        self.assertIn(dp.WASH_SOURCE, jev_reader.SOURCE_TIER_SOURCES)

    def test_on_the_sunday_list(self):
        path = os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows', 'refresh-data.yml')
        with open(path) as f:
            wf = f.read()
        sunday = re.search(r'SUNDAY="([^"]*)"', wf).group(1).split()
        self.assertIn('washoe', sunday)


if __name__ == '__main__':
    unittest.main()
