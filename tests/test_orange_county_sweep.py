"""Orange County CA permit sweep: every permit's latest inspection, listed
ZIP by ZIP through the portal's search (a LIKE pattern over the address, one
row a permit, 225 rows an answer), for the places the daily poll never saw.

The portal here is a stand-in that answers as the real one measured on
2026-12-24: a search term is a LIKE pattern (spaces any run of characters,
'_' any one), an inspectionID sort gives one end of the ordering, and an
answer stops at 225 rows. Places are made up."""
import os
import re
import sys
import unittest
import uuid
from datetime import datetime, timedelta
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import dinescores_pipeline as dp  # noqa: E402

CAP = dp.MHD_QUERY_CAP


def _guid(n):
    return str(uuid.UUID(int=(n * 2654435761) % (1 << 128) + n)).upper()


def _permit(n, zip5, plus4=None, day='2026-06-15', result='Pass'):
    return {'inspectionID': _guid(n), 'establishmentName': f'Sample Kitchen {n}',
            'addressLine1': f'{1000 + n} Example Blvd', 'city': 'Irvine', 'state': 'CA',
            'zip': zip5 + (f'-{plus4:04d}' if plus4 is not None else ''),
            'inspectionDate': f'{day}T00:00:00.000Z', 'purpose': 'Routine Inspection',
            'programName': 'RETAIL FOOD', 'permitType': 'RESTAURANT',
            'inspectionType': 'Retail Food Facility Inspection', 'score': 0, 'result': result}


class _Portal:
    """The search as measured: LIKE over 'street city zip', capped, sortable."""

    def __init__(self, permits):
        self.permits = permits
        self.calls = []

    def search(self, session, path, date_range, search_str='', purpose='', sort=None, label=''):
        self.calls.append((search_str, (sort or {}).get('field'), (sort or {}).get('direction')))
        pattern = '.*'.join(re.escape(tok).replace('_', '.') for tok in search_str.split())
        rx = re.compile(pattern, re.I)
        rows = [p for p in self.permits
                if rx.search(f"{p['addressLine1']} {p['city']} {p['zip']}")]
        field = (sort or {}).get('field')
        if field:
            rows.sort(key=lambda p: str(p.get(field) or ''), reverse=(sort.get('direction') == 'desc'))
        return rows[:CAP]


def _read_all(records):
    for r in records:
        r['_pdf'] = 'ok'
        r['violations'] = [['Food Safety', 'core', '40. Sample finding']]
    return len(records), 0, 0


class SweepCase(unittest.TestCase):

    def setUp(self):
        self._saved = (dp._FRESHNESS, dp._MHD_PORTAL_BLOCKED, dp._OC_PDF_BLOCKED, dp._FETCH_DEADLINE,
                       dict(dp._GROUP_NOTES), dict(dp._GROUP_STATUS))
        dp._FRESHNESS = {'sources': {}, 'groups': {}}
        dp._MHD_PORTAL_BLOCKED = False
        dp._OC_PDF_BLOCKED = False
        dp._FETCH_DEADLINE = None
        dp._GROUP_NOTES.pop(dp.OC_DISPLAY_NAME, None)
        dp._GROUP_STATUS.pop(dp.OC_DISPLAY_NAME, None)
        for target in ('time.sleep', '_mhd_session'):
            p = mock.patch.object(dp.time, 'sleep') if target == 'time.sleep' else \
                mock.patch.object(dp, '_mhd_session', return_value=object())
            p.start()
            self.addCleanup(p.stop)

    def tearDown(self):
        (dp._FRESHNESS, dp._MHD_PORTAL_BLOCKED, dp._OC_PDF_BLOCKED, dp._FETCH_DEADLINE,
         notes, status) = self._saved
        dp._GROUP_NOTES.clear()
        dp._GROUP_NOTES.update(notes)
        dp._GROUP_STATUS.clear()
        dp._GROUP_STATUS.update(status)

    def run_sweep(self, permits, zips, pdfs=_read_all, **kw):
        portal = _Portal(permits)
        with mock.patch.object(dp, '_mhd_search_all_pages', side_effect=portal.search), \
                mock.patch.object(dp, '_oc_fetch_pdfs_bulk', side_effect=pdfs), \
                mock.patch.object(dp, '_ocs_zips', return_value=list(zips)):
            out = dp.fetch_orange_county_sweep(**kw)
        return out, portal


class EnumerationTests(SweepCase):

    def test_a_small_zip_is_one_search(self):
        permits = [_permit(n, '92602', n) for n in range(80)]
        out, portal = self.run_sweep(permits, ['92602'])
        self.assertEqual(len(out), 80)
        self.assertEqual(portal.calls, [('92602', 'inspectionID', 'asc')])

    def test_two_ends_that_meet_are_the_whole_zip(self):
        permits = [_permit(n, '92780', n) for n in range(325)]
        out, portal = self.run_sweep(permits, ['92780'])
        self.assertEqual({r['source_id'] for r in out}, {p['inspectionID'] for p in permits})
        self.assertEqual([c[0] for c in portal.calls], ['92780', '92780'])
        self.assertEqual({c[2] for c in portal.calls}, {'asc', 'desc'})

    def test_a_zip_of_450_or_more_is_split_by_zip_plus_four(self):
        permits = [_permit(n, '92801', (n * 37) % 10000) for n in range(900)]
        out, portal = self.run_sweep(permits, ['92801'])
        self.assertEqual({r['source_id'] for r in out}, {p['inspectionID'] for p in permits})
        terms = {c[0] for c in portal.calls}
        self.assertTrue({f'92801-{d}' for d in '0123456789'} <= terms)

    def test_a_zip_plus_four_digit_that_is_still_too_big_is_split_again(self):
        permits = [_permit(n, '92802', 5000 + (n * 7) % 1000) for n in range(600)]   # every +4 starts with 5
        out, portal = self.run_sweep(permits, ['92802'])
        self.assertEqual(len(out), 600)
        self.assertIn('92802-50', {c[0] for c in portal.calls})

    def test_rows_with_no_plus_four_in_a_split_zip_come_from_the_other_orderings(self):
        permits = [_permit(n, '92803', (n * 37) % 10000) for n in range(700)]
        plain = [_permit(5000 + n, '92803', None) for n in range(40)]
        out, portal = self.run_sweep(permits + plain, ['92803'])
        found = {r['source_id'] for r in out}
        self.assertTrue({p['inspectionID'] for p in permits} <= found)       # every +4 row, exactly
        fields = {c[1] for c in portal.calls if c[0] == '92803'}
        self.assertEqual(fields, {'inspectionID', 'establishmentName', 'inspectionDate'})
        self.assertGreaterEqual(len(found & {p['inspectionID'] for p in plain}), 30)

    def test_a_zip_with_no_permit_is_remembered_and_costs_one_search(self):
        out, portal = self.run_sweep([_permit(1, '92602', 1)], ['92899', '92602'])
        self.assertEqual(len(out), 1)
        done = dp._FRESHNESS['sources'][dp.OC_SOURCE]['sweep']['done']
        self.assertEqual(done, {'92602': 1, '92899': 0})


class WindowTests(SweepCase):

    def test_only_permits_last_inspected_in_the_window_ship(self):
        year_ago = (datetime.now() - timedelta(days=500)).strftime('%Y-%m-%d')
        permits = [_permit(1, '92602', 1, day='2026-06-15'),
                   _permit(2, '92602', 2, day='2026-10-06'),
                   _permit(3, '92602', 3, day=dp.OCS_POLL_FIRST_DAY),       # the poll has it
                   _permit(4, '92602', 4, day='2026-11-20'),
                   _permit(5, '92602', 5, day=year_ago)]                     # most likely closed
        out, _ = self.run_sweep(permits, ['92602'], since_date='2025-12-24')
        self.assertEqual(sorted(r['inspection_date'] for r in out), ['2026-06-15', '2026-10-06'])

    def test_until_never_reaches_into_the_polls_days(self):
        permits = [_permit(1, '92602', 1, day='2026-11-20')]
        out, _ = self.run_sweep(permits, ['92602'], since_date='2026-01-01', until_date='2026-12-24')
        self.assertEqual(out, [])

    def test_a_record_is_the_polls_record(self):
        out, _ = self.run_sweep([_permit(7, '92602', 7, result='Reinspection')], ['92602'],
                                since_date='2026-01-01')
        rec = out[0]
        self.assertEqual(rec['source'], dp.OC_SOURCE)
        self.assertEqual(rec['metro'], dp.OC_METRO)
        self.assertEqual(rec['risk_score'], dp.OC_RESULT_RISK['REINSPECTION'])
        self.assertIsNone(rec['original_score'])
        self.assertIn('pKey=' + _guid(7), rec['source_url'])
        self.assertFalse([k for k in rec if k.startswith('_')])


class ProgressTests(SweepCase):

    def test_a_finished_zip_is_not_read_again(self):
        permits = [_permit(n, '92602', n) for n in range(30)] + [_permit(100 + n, '92603', n) for n in range(20)]
        out, _ = self.run_sweep(permits, ['92602', '92603'], since_date='2026-01-01')
        self.assertEqual(len(out), 50)
        out2, portal2 = self.run_sweep(permits, ['92602', '92603'], since_date='2026-01-01')
        self.assertEqual((out2, portal2.calls), ([], []))

    def test_another_window_starts_the_sweep_again(self):
        permits = [_permit(n, '92602', n) for n in range(5)]
        self.run_sweep(permits, ['92602'], since_date='2026-01-01')
        out, _ = self.run_sweep(permits, ['92602'], since_date='2026-02-01')
        self.assertEqual(len(out), 5)

    def test_a_zip_whose_printables_mostly_failed_is_left_for_the_next_run(self):
        def half(records):
            for i, r in enumerate(records):
                r['_pdf'] = 'ok' if i % 2 else 'failed'
            return len(records) // 2, len(records) - len(records) // 2, 0
        permits = [_permit(n, '92602', n) for n in range(20)]
        out, _ = self.run_sweep(permits, ['92602'], pdfs=half, since_date='2026-01-01')
        self.assertTrue(0 < len(out) < 20)
        self.assertNotIn('92602', dp._FRESHNESS['sources'][dp.OC_SOURCE]['sweep']['done'])

    def test_a_printable_ban_is_waited_out(self):
        state = {'calls': 0}

        def banned_once(records):
            state['calls'] += 1
            if state['calls'] == 1:
                dp._OC_PDF_BLOCKED = True
                return 0, 0, len(records)
            return _read_all(records)
        permits = [_permit(n, '92602', n) for n in range(10)]
        out, _ = self.run_sweep(permits, ['92602'], pdfs=banned_once, since_date='2026-01-01')
        self.assertEqual(len(out), 10)
        self.assertIn(mock.call(dp.MHD_BAN_COOLDOWN), dp.time.sleep.call_args_list)
        self.assertFalse(dp._OC_PDF_BLOCKED)

    def test_a_ban_that_outlasts_the_cooldowns_ends_the_run_as_blocked(self):
        def banned(records):
            dp._OC_PDF_BLOCKED = True
            return 0, 0, len(records)
        permits = [_permit(n, '92602', n) for n in range(10)] + [_permit(50, '92603', 1)]
        out, portal = self.run_sweep(permits, ['92602', '92603'], pdfs=banned, since_date='2026-01-01')
        self.assertEqual(out, [])
        self.assertEqual({c[0] for c in portal.calls}, {'92602'})            # the next ZIP is not started
        self.assertEqual(dp._GROUP_STATUS[dp.OC_DISPLAY_NAME][0], 'blocked')
        self.assertEqual(dp._FRESHNESS['sources'][dp.OC_SOURCE]['sweep']['done'], {})

    def test_the_deadline_stops_between_zips_and_keeps_what_was_done(self):
        def read_then_expire(records):
            out = _read_all(records)
            dp._FETCH_DEADLINE = 1.0                                         # long past
            return out
        permits = [_permit(n, '92602', n) for n in range(5)] + [_permit(50, '92603', 1)]
        out, _ = self.run_sweep(permits, ['92602', '92603'], pdfs=read_then_expire, since_date='2026-01-01')
        self.assertEqual(len(out), 5)
        self.assertEqual(dp._GROUP_STATUS[dp.OC_DISPLAY_NAME][0], 'skipped')
        self.assertEqual(list(dp._FRESHNESS['sources'][dp.OC_SOURCE]['sweep']['done']), ['92602'])

    def test_a_search_that_does_not_read_leaves_its_zip_and_goes_on(self):
        portal = _Portal([_permit(1, '92603', 1)])

        def flaky(session, path, date_range, search_str='', **kw):
            return None if search_str == '92602' else portal.search(session, path, date_range, search_str, **kw)
        with mock.patch.object(dp, '_mhd_search_all_pages', side_effect=flaky), \
                mock.patch.object(dp, '_oc_fetch_pdfs_bulk', side_effect=_read_all), \
                mock.patch.object(dp, '_ocs_zips', return_value=['92602', '92603']):
            out = dp.fetch_orange_county_sweep(since_date='2026-01-01')
        self.assertEqual(len(out), 1)
        self.assertEqual(dp._GROUP_STATUS[dp.OC_DISPLAY_NAME][0], 'error')
        self.assertEqual(list(dp._FRESHNESS['sources'][dp.OC_SOURCE]['sweep']['done']), ['92603'])

    def test_a_test_run_reads_one_zip_and_remembers_nothing(self):
        permits = [_permit(n, dp.OCS_TEST_ZIPS[0], n) for n in range(30)]
        portal = _Portal(permits)
        with mock.patch.object(dp, '_mhd_search_all_pages', side_effect=portal.search), \
                mock.patch.object(dp, '_oc_fetch_pdfs_bulk', side_effect=_read_all):
            out = dp.fetch_orange_county_sweep(since_date='2026-01-01', limit=5)
        self.assertEqual(len(out), 5)
        self.assertNotIn(dp.OC_SOURCE, dp._FRESHNESS['sources'])


class WiringTests(unittest.TestCase):

    def test_the_zip_list_covers_the_county(self):
        zips = dp._ocs_zips()
        for z in ('90620', '90680', '90720', '90740', '92602', '92651', '92780', '92801', '92887'):
            self.assertIn(z, zips)
        self.assertEqual(len(zips), len(set(zips)))

    def test_it_reads_through_the_relay_and_never_in_a_lane(self):
        self.assertTrue(dp._wants_portal_sources([dp.OCS_SLUG]))
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'scripts'))
        import refresh_lane
        self.assertTrue(refresh_lane.check('a', '2026-10-06', [dp.OCS_SLUG], dp))

    def test_it_is_on_no_weekly_list(self):
        wf = os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows', 'refresh-data.yml')
        with open(wf) as fh:
            text = fh.read()
        for day, slugs in re.findall(r'^\s*(SUNDAY|MIDWEEK|THURSDAY)="([^"]*)"', text, re.M):
            self.assertNotIn(dp.OCS_SLUG, slugs.split(), day)


if __name__ == '__main__':
    unittest.main()
