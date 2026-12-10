"""Springfield-Greene County MO: the seven-day feed (no network)."""
import os
import sys
import unittest
from datetime import datetime
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import dinescores_pipeline as p  # noqa: E402

FIXTURE = os.path.join(os.path.dirname(__file__), 'fixtures', 'springfield_mo_rss.xml')


def _feed():
    with open(FIXTURE, encoding='utf-8') as f:
        return f.read()


class SpringfieldMoTest(unittest.TestCase):
    def fetch(self, since='2026-11-26', feed=None):
        with mock.patch.object(p, '_sgf_get', return_value=feed or _feed()), \
                mock.patch.object(p, 'SGF_MIN_ITEMS', 1):
            return p.fetch_springfield_mo(since_date=since)

    def test_records(self):
        recs = {r['name']: r for r in self.fetch()}
        self.assertEqual(p.record_facility_kind(recs["Bois D'Arc School Cafeteria"]), 'school')   # since 2026-12-09
        self.assertNotIn('Mcalister\'s Deli', recs)                 # a re-inspection
        a = recs["Applebee's Neighborhood Grill & Bar"]
        self.assertEqual((a['address'], a['city'], a['state']), ('1855 E Primrose St', 'Springfield', 'MO'))
        self.assertEqual(a['inspection_date'], '2026-12-02')
        self.assertEqual((a['priority_violations'], a['core_violations']), (1, 2))
        self.assertEqual(a['risk_score'], 100 - 5 - 2)
        self.assertEqual(a['results'], 'Permitted with Reinspection')
        self.assertTrue(a['violations'][0][2].startswith('Prep Cooler 1 cooked rice tested at 59'))
        for _, _, text in a['violations']:       # the department's advice never ships
            self.assertNotIn('Education Provided', text)
            self.assertNotIn('Corrective Action', text)
        self.assertEqual(a['source_id'], 'sgf_61040_2026-12-02')
        self.assertEqual(recs['Am Pm Food Mart']['core_violations'], 2)

    def test_count_mismatch_is_unread_and_held(self):
        feed = _feed().replace('Nonpriority Violations Found: 2', 'Nonpriority Violations Found: 3', 1)
        with mock.patch.object(p, '_hold_freshness') as hold:
            recs = self.fetch(feed=feed)
        self.assertEqual(hold.call_count, 1)
        self.assertEqual(len(recs), len(self.fetch()) - 1)

    def test_suspension_caps(self):
        feed = _feed().replace('Result: Active', 'Result: Permit Suspended', 1)
        recs = self.fetch(feed=feed)
        self.assertTrue(any(r['risk_score'] <= p.SGF_SUSPENDED_RISK_CAP for r in recs))

    def test_window_and_note(self):
        p._GROUP_NOTES.pop(p.SGF_GROUP, None)
        self.assertEqual(self.fetch(since='2026-12-04'), [])         # the feed's newest is 2026-12-03
        self.fetch(since='2000-01-01')
        self.assertIn('feed reaches back', p._GROUP_NOTES.get(p.SGF_GROUP, ''))

    def test_split_title(self):
        self.assertEqual(p._sgf_split_title('JOE - THE DINER - 100 E MILL ST WILLARD'),
                         ('JOE - THE DINER', '100 E Mill St', 'Willard'))
        self.assertEqual(p._sgf_split_title("X - 10315 W STATE HIGHWAY T   BOIS D'ARC")[2], "Bois D'Arc")
        self.assertIsNone(p._sgf_split_title('X - 12 MAIN ST TULSA'))

    def test_empty_feed_raises(self):
        with mock.patch.object(p, '_sgf_get', return_value='<rss><channel></channel></rss>'):
            with self.assertRaises(RuntimeError):
                p.fetch_springfield_mo(since_date='2026-11-26')

    def test_registered(self):
        import jev_reader
        self.assertIn(p.SGF_SOURCE, jev_reader.SOURCE_TIER_SOURCES)
        self.assertIn(p.SGF_SOURCE, jev_reader.SOURCE_TIER_SCORE_SOURCES)
        with open(os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows',
                               'refresh-data.yml')) as f:
            wf = f.read()
        sunday = next(line for line in wf.splitlines() if line.strip().startswith('SUNDAY='))
        thursday = next(line for line in wf.splitlines() if line.strip().startswith('THURSDAY='))
        self.assertIn('springfieldmo', sunday)
        self.assertIn('springfieldmo', thursday)


if __name__ == '__main__':
    unittest.main()
