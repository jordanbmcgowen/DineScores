"""Cincinnati's open dataset stopped at 2026-11-23 when the Health Department
moved its inspections to the ezTrak permit site: a stale read says why."""
import os
import sys
import unittest
from datetime import datetime, timedelta
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import dinescores_pipeline as dp  # noqa: E402


def _row(day, insp='A-26IN1'):
    return {'recordnum_insp': insp, 'business_name': 'TEST KITCHEN', 'address': '1 MAIN ST',
            'city': 'CINCINNATI', 'postal_code': '45202', 'action_date': day + 'T00:00:00.000',
            'action_status': 'Approved - Minor Violations', 'insp_type': 'ROUTINE',
            'violation_description': '3.2(C)(8) - Protection from Contamination',
            'violation_comments': 'Uncovered food.'}


class CincinnatiLagNoteTest(unittest.TestCase):

    def setUp(self):
        self._notes = dict(dp._GROUP_NOTES)
        dp._GROUP_NOTES.pop('Cincinnati', None)

    def tearDown(self):
        dp._GROUP_NOTES.clear()
        dp._GROUP_NOTES.update(self._notes)

    def test_fresh_rows_leave_no_note(self):
        day = (datetime.now() - timedelta(days=3)).strftime('%Y-%m-%d')
        with mock.patch.object(dp, '_socrata_fetch_pages', return_value=[_row(day)]):
            out = dp.fetch_cincinnati(since_date='2026-01-01')
        self.assertEqual(len(out), 1)
        self.assertNotIn('Cincinnati', dp._GROUP_NOTES)

    def test_old_rows_say_where_the_inspections_went(self):
        day = (datetime.now() - timedelta(days=40)).strftime('%Y-%m-%d')
        with mock.patch.object(dp, '_socrata_fetch_pages', return_value=[_row(day)]):
            dp.fetch_cincinnati(since_date='2026-01-01')
        note = dp._GROUP_NOTES['Cincinnati']
        self.assertIn(day, note)
        self.assertIn('ezTrak', note)

    def test_an_empty_window_asks_the_dataset_for_its_newest_day(self):
        answer = mock.Mock()
        answer.json.return_value = [{'newest': '2026-11-23T00:00:00.000'}]
        answer.raise_for_status.return_value = None
        with mock.patch.object(dp, '_socrata_fetch_pages', return_value=[]), \
                mock.patch.object(dp.requests, 'get', return_value=answer) as get:
            out = dp.fetch_cincinnati(since_date='2026-12-01')
        self.assertEqual(out, [])
        self.assertEqual(get.call_args.kwargs['params'], {'$select': 'max(action_date) as newest'})
        if (datetime.now() - datetime(2026, 11, 23)).days > dp.SOURCE_LAG_NOTE_DAYS:
            self.assertIn('2026-11-23', dp._GROUP_NOTES['Cincinnati'])
            self.assertIn('ezTrak', dp._GROUP_NOTES['Cincinnati'])

    def test_a_failed_ask_is_not_an_error(self):
        with mock.patch.object(dp, '_socrata_fetch_pages', return_value=[]), \
                mock.patch.object(dp.requests, 'get', side_effect=dp.requests.ConnectionError('down')):
            self.assertEqual(dp.fetch_cincinnati(since_date='2026-12-01'), [])
        self.assertNotIn('Cincinnati', dp._GROUP_NOTES)

    def test_a_test_run_sets_no_note(self):
        day = (datetime.now() - timedelta(days=40)).strftime('%Y-%m-%d')
        with mock.patch.object(dp, '_socrata_fetch_pages', return_value=[_row(day)]):
            dp.fetch_cincinnati(since_date='2026-01-01', limit=5)
        self.assertNotIn('Cincinnati', dp._GROUP_NOTES)


if __name__ == '__main__':
    unittest.main()
