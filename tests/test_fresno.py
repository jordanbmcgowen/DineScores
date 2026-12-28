"""Fresno County CA (the Environmental Health Document Portal: one text PDF
inspection report per visit). Fixtures captured 2026-12-07."""
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import dinescores_pipeline as dp  # noqa: E402

FIX = os.path.join(os.path.dirname(__file__), 'fixtures', 'fresno')


def _pdf(name):
    with open(os.path.join(FIX, name), 'rb') as f:
        return f.read()


class FresnoTest(unittest.TestCase):

    def setUp(self):
        dp._FRESHNESS_HOLDS.pop(dp.FRES_SOURCE, None)
        dp._GROUP_STATUS.pop(dp.FRES_GROUP, None)

    tearDown = setUp

    def test_report_header_and_items(self):
        rep, why = dp._fres_report(_pdf('report_routine_bowlzeye.pdf'))
        self.assertEqual(why, '')
        self.assertEqual((rep['facility_id'], rep['name'], rep['street'], rep['city'], rep['zip'], rep['date']),
                         ('FA00275028', 'BOWLZEYE', '75 BULLARD', 'CLOVIS', '93612', '2026-12-02'))
        self.assertEqual(rep['visit'], dp.FRES_ROUTINE_TITLE)
        self.assertEqual(rep['ptype'], 'Permanent Food Facility - Restaurant w/ Seating 1-50 Seats')
        self.assertEqual(sorted(rep['cited']), ['21', '35', '7'])
        self.assertIn('1a', rep['ok'])
        self.assertIn('23', rep['ok'])

    def test_record_scores_each_item_once(self):
        rep, _ = dp._fres_report(_pdf('report_routine_carrillos.pdf'))
        self.assertEqual(sorted(rep['cited'], key=dp._fres_item_no), ['1a', '7', '34', '35', '38', '44'])
        rec = dp._fres_record(rep, '5030999')
        # 1a and 7 are risk factors (2 each), 34, 35, 38 and 44 good practices (1 each)
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'],
                          rec['core_violations'], rec['risk_score']), (0, 2, 4, 92))
        self.assertEqual((rec['name'], rec['city'], rec['state'], rec['zip']), ('Carrillos', 'Clovis', 'CA', '93612'))
        texts = [v[2] for v in rec['violations']]
        self.assertTrue(texts[1].startswith('7: 1. Tomato inside the small prep refrigerator observed at 49'))
        # the corrective lines starting with '*' do not ship
        self.assertFalse(any('Maintain refrigerated foods' in t for t in texts))
        self.assertEqual(rec['source_id'], 'fresno_5030999')

    def test_recorded_rodents_reach_the_text_rule(self):
        rep, _ = dp._fres_report(_pdf('report_rodents.pdf'))
        rec = dp._fres_record(rep, '1')
        line = next(v[2] for v in rec['violations'] if v[2].startswith('23:'))
        self.assertIn('Rodent dropping', line)
        self.assertTrue(dp.has_active_pest_or_sewage(line))

    def test_item_titles_never_trip_the_text_rule(self):
        rep = {'facility_id': 'FA1', 'name': 'X', 'street': '1 Main', 'city': 'FRESNO', 'zip': '93701',
               'date': '2026-12-01', 'visit': dp.FRES_ROUTINE_TITLE, 'ptype': 'Permanent Food Facility - Bar',
               'ok': set(), 'cited': {
                   '22': {'title': 'Sewage and wastewater properly disposed', 'words': ['.']},
                   '23': {'title': 'No rodents, insects, birds, or animals observed', 'words': ['-']},
                   '44': {'title': 'Premises maintained; vermin-proofing adequate', 'words': []}}}
        rec = dp._fres_record(rep, '2')
        self.assertFalse(any(dp.has_active_pest_or_sewage(v[2]) for v in rec['violations']))
        self.assertIn('23. No rodents, insects, birds or animals', [v[2] for v in rec['violations']])

    def test_imminent_hazard_caps(self):
        rep, _ = dp._fres_report(_pdf('report_routine_bowlzeye.pdf'))
        rep['cited']['51'] = {'title': 'No imminent health hazard', 'words': ['Closed: no hot water.']}
        rec = dp._fres_record(rep, '3')
        self.assertLessEqual(rec['risk_score'], 65)
        self.assertFalse(any(v[2].startswith('51:') for v in rec['violations']))

    def test_a_first_page_with_et_in_its_words_reads(self):
        # 'PROMETRIC' on its first page ended the reader's text block until
        # 2026-12-10, and the visit row and permit type were lost
        rep, why = dp._fres_report(_pdf('report_no_type.pdf'), dp.FRES_ROUTINE_TITLE)
        self.assertEqual(why, '')
        self.assertEqual((rep['ptype'], rep['date']),
                         ('Permanent Food Facility - Restaurant w/ Seating 1-50 Seats', '2026-12-01'))
        self.assertTrue(dp._fres_ships('HAMMYS', rep['ptype']))
        self.assertFalse(dp._fres_ships('HAMMYS', ''))           # a type that does not read ships nothing
        self.assertEqual(dp._fres_report(b'<html>Error: Document not found</html>'), (None, 'not a readable PDF'))

    def test_permit_types(self):
        rep, _ = dp._fres_report(_pdf('report_school.pdf'))
        self.assertEqual(rep['ptype'], 'Permanent Food Facility - School Cafeteria')
        self.assertTrue(dp._fres_ships(rep['name'], rep['ptype']))          # since 2026-12-09
        self.assertFalse(dp._fres_ships('Fresno County Jail Kitchen', 'Permanent Food Facility - Commercial Kitchen'))
        self.assertTrue(dp._fres_ships('Bowlzeye', 'Permanent Food Facility - Restaurant w/ Seating 1-50 Seats'))
        self.assertFalse(dp._fres_ships('Fair Price', 'Permanent Food Facility - Market w/o Meat Dept. 500-3000 Sq.'))
        self.assertFalse(dp._fres_ships('X', 'Mobile Food Facility - Truck'))

    def test_fetch_reads_routine_reports_in_the_window(self):
        with open(os.path.join(FIX, 'facility_docs.html'), encoding='utf-8') as f:
            docs_page = f.read()

        class Resp:
            def __init__(self, text='', content=b''):
                self.text, self.content, self.status_code = text, content, 200

        fetched = []

        def fake_get(session, url, tries=3, timeout=90):
            fetched.append(url)
            if 'facility?id=' in url:
                return Resp(docs_page)
            if url.endswith('id=routine'):
                return Resp(content=_pdf('report_routine_bowlzeye.pdf'))
            return None

        facilities = [{'ID': 'FA00275028', 'Name': 'BOWLZEYE', 'State': 'CA'}]
        with mock.patch.object(dp, '_fres_list', return_value=facilities), \
                mock.patch.object(dp, '_fres_get', side_effect=fake_get), \
                mock.patch.object(dp, 'FRES_DELAY', 0):
            recs = dp.fetch_fresno(since_date='2026-11-20', limit=5)
        self.assertEqual([r['source_id'] for r in recs], ['fresno_5030500'])
        self.assertFalse(any(u.endswith(('id=cupa', 'id=old', 'id=permit')) for u in fetched))
        self.assertNotIn(dp.FRES_SOURCE, dp._FRESHNESS_HOLDS)

    def test_reports_after_the_until_date_are_not_downloaded(self):
        # a history chunk or the Source QA re-read (BACKFILL_UNTIL_DATE)
        # downloads no report after its until date: on 2026-12-27 the
        # re-read spent its deadline on the site and read nothing
        with open(os.path.join(FIX, 'facility_docs.html'), encoding='utf-8') as f:
            docs_page = f.read()

        class Resp:
            def __init__(self, text='', content=b''):
                self.text, self.content, self.status_code = text, content, 200

        for until, want in (('2026-12-01', []), ('2026-12-02', ['fresno_5030500'])):
            fetched = []

            def fake_get(session, url, tries=3, timeout=90):
                fetched.append(url)
                if 'facility?id=' in url:
                    return Resp(docs_page)
                if url.endswith('id=routine'):
                    return Resp(content=_pdf('report_routine_bowlzeye.pdf'))
                return None

            facilities = [{'ID': 'FA00275028', 'Name': 'BOWLZEYE', 'State': 'CA'}]
            with mock.patch.dict(os.environ, {'BACKFILL_UNTIL_DATE': until, 'FRES_UNTIL_DATE': ''}), \
                    mock.patch.object(dp, '_fres_list', return_value=facilities), \
                    mock.patch.object(dp, '_fres_get', side_effect=fake_get), \
                    mock.patch.object(dp, 'FRES_DELAY', 0):
                recs = dp.fetch_fresno(since_date='2026-11-20', limit=5)
            self.assertEqual([r['source_id'] for r in recs], want, until)
            self.assertEqual(any(u.endswith('id=routine') for u in fetched), bool(want), until)

    def test_error_page_downloads_are_read_again(self):
        with open(os.path.join(FIX, 'facility_docs.html'), encoding='utf-8') as f:
            docs_page = f.read()

        class Resp:
            def __init__(self, text='', content=b''):
                self.text, self.content, self.status_code = text, content, 200

        calls = []

        def fake_get(session, url, tries=3, timeout=90):
            if 'facility?id=' in url:
                calls.append('fac')
                return None if calls.count('fac') == 1 else Resp(docs_page)
            if url.endswith('id=routine'):
                calls.append('pdf')
                if calls.count('pdf') <= 3:
                    return Resp(content=b'<html>Error: Document not found</html>')
                return Resp(content=_pdf('report_routine_bowlzeye.pdf'))
            return None

        facilities = [{'ID': 'FA00275028', 'Name': 'BOWLZEYE', 'State': 'CA'}]
        with mock.patch.object(dp, '_fres_list', return_value=facilities), \
                mock.patch.object(dp, '_fres_get', side_effect=fake_get), \
                mock.patch.object(dp, 'FRES_DELAY', 0), mock.patch.object(dp, 'FRES_REREAD_PAUSE', 0), \
                mock.patch.object(dp.time, 'sleep'):
            recs = dp.fetch_fresno(since_date='2026-11-20', limit=5)
        self.assertEqual([r['source_id'] for r in recs], ['fresno_5030500'])
        self.assertNotIn(dp.FRES_SOURCE, dp._FRESHNESS_HOLDS)

    def test_facility_page_waits_for_a_long_document_list(self):
        # FA00168785 lists 3,241 documents (1.25 MB); its page took 127 s on
        # 2026-12-28 and timed out at 90 s on every run since 2026-11-16
        timeouts = {}

        def fake_get(session, url, tries=3, timeout=90):
            timeouts[url.rsplit('/', 2)[-1].split('?')[0]] = timeout
            return None

        facilities = [{'ID': 'FA00168785', 'Name': 'X', 'State': 'CA'}]
        with mock.patch.object(dp, '_fres_list', return_value=facilities), \
                mock.patch.object(dp, '_fres_get', side_effect=fake_get), \
                mock.patch.object(dp, 'FRES_DELAY', 0), mock.patch.object(dp, 'FRES_REREAD_PAUSE', 0), \
                mock.patch.object(dp.time, 'sleep'):
            dp.fetch_fresno(since_date='2026-11-20', limit=5)
        self.assertGreaterEqual(timeouts['facility'], 180)
        self.assertEqual(dp.FRES_FACILITY_TIMEOUT, timeouts['facility'])
        dp._FRESHNESS_HOLDS.pop(dp.FRES_SOURCE, None)
        dp._GROUP_STATUS.pop(dp.FRES_GROUP, None)

    def test_schedule(self):
        with open(os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows',
                               'refresh-data.yml')) as f:
            sunday = next(l for l in f.read().splitlines() if l.strip().startswith('SUNDAY='))
        self.assertIn('fresno', sunday.replace('"', ' ').split())


if __name__ == '__main__':
    unittest.main()
