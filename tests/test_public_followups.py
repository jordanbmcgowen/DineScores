"""Keep documented reopening clearances public without grading placeholders."""
import gzip
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest import mock

import dinescores_pipeline as dp
from tests.test_mhd_buckets import _row

FOLLOW_ID = '8C182CE3-DA66-47BE-87B9-1EC6CC4D254A'
REPORT = 'https://inspections.myhealthdepartment.com/orangecotx/inspection/?inspectionID=' + FOLLOW_ID
RID = '14b5d092c3831980'


def page(purpose='Follow-Up', comment='', observation=''):
    return f'''<h1>Retail Food Establishment | {purpose}</h1>
<h3 class="observations-header">Observations &amp; Corrective Actions</h3>
<p class="observations-text">{observation}</p>
<h3 class="observations-header">Additional Comments</h3>
<p class="observations-text">{comment}</p><a href="#top">Return to top of page</a>'''


CLEARANCE = 'All violations and updates have been corrected.  Ok to reopen and resume operations.'


class PublicFollowupTests(unittest.TestCase):
    def test_only_affirmative_inspector_comment(self):
        self.assertTrue(dp._mhd_reopening_verdict(page(comment=CLEARANCE)))
        for comment in ('', 'Not ok to reopen.', 'Denied. Ok to reopen.',
                        'Ok to reopen. Not until fixes are done.', 'Ok to reopen if clean.',
                        'Manager asked if they are allowed to reopen.',
                        'Ok to reopen. Facility will remain closed.'):
            with self.subTest(comment=comment):
                self.assertFalse(dp._mhd_reopening_verdict(page(comment=comment)))
        self.assertFalse(dp._mhd_reopening_verdict(page(observation=CLEARANCE)))

    def test_shared_importer_not_restaurant_or_county_specific(self):
        for key in ('orangecotx', 'aaphd'):
            with self.subTest(key=key):
                ids = [FOLLOW_ID, 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa',
                       'bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb', 'cccccccc-cccc-cccc-cccc-cccccccccccc']
                cfg = dict(dp.MHD_METRO_JURISDICTIONS[key])
                cfg.pop('inspection_types', None)
                visits = [_row(i, name='Example Restaurant', addr='123 Food St',
                               city='Orange', state='TX', program=cfg['programs'][0],
                               date='2026-11-16T00:00:00.000Z', score=0,
                               purpose='Follow-Up' if n < 3 else 'Routine')
                          for n, i in enumerate(ids)]
                for visit in visits:
                    visit['permitType'] = 'Food Establishment'
                pages = dict(zip(ids, [page(comment=CLEARANCE), page(),
                                       page(observation='16: Observed food residue on utensils.'),
                                       page('Routine', comment=CLEARANCE)]))
                sess = mock.Mock()
                sess.get.side_effect = lambda url, params, **kwargs: mock.Mock(
                    status_code=200, text=pages[params['inspectionID']])
                with mock.patch.object(dp, '_mhd_fetch_window', return_value=visits), \
                     mock.patch.object(dp, '_mhd_session', return_value=sess), \
                     mock.patch.object(dp.time, 'sleep'):
                    found = dp._fetch_mhd_jurisdiction_api(sess, key, cfg,
                        since_date='2026-11-16', until_date='2026-11-16')
                by_id = {x['source_id']: x for x in found}
                self.assertEqual(set(by_id), {ids[0], ids[2]})
                self.assertEqual(by_id[ids[0]]['followup_status'], 'cleared_to_reopen')
                self.assertIsNone(by_id[ids[0]]['risk_score'])
                self.assertIsNone(by_id[ids[0]]['original_score'])
                self.assertTrue(by_id[ids[2]]['violations'])
                self.assertNotIn('followup_status', by_id[ids[2]])
                self.assertNotIn(CLEARANCE, json.dumps(found))

    def test_preserves_scored_grade_and_handles_repeat_seed(self):
        with tempfile.TemporaryDirectory() as d:
            sql = Path(d) / 'out.sql'
            data = Path(d) / 'data.js'
            db = sqlite3.connect(':memory:')
            routine = dict(name='Mongolian Grill And Sushi', address='3104 Edgar Brown Dr',
                           city='Orange', state='TX', _id=RID,
                           latitude=30.1, longitude=-93.7, inspection_date='2026-11-10',
                           original_score=61, risk_score=61)
            followup = dict(routine, inspection_date='2026-11-16', original_score=None,
                            risk_score=None, source_url=REPORT,
                            followup_status='cleared_to_reopen')
            dp.write_d1_sql([routine, followup], sql)
            for _ in range(2):
                db.executescript(sql.read_text())
            self.assertEqual(db.execute('SELECT original_score, vetted_grade, inspection_date, inspection_count FROM restaurants').fetchall(),
                             [(61, 'F', '2026-11-10', 1)])
            self.assertEqual(db.execute('SELECT inspection_date, status, source_url FROM inspection_followups').fetchall(),
                             [('2026-11-16', 'cleared_to_reopen', REPORT)])
            self.assertEqual(db.execute('SELECT COUNT(*) FROM inspections').fetchone(), (1,))
            dp.write_data_js([routine, followup], data)
            text = data.read_text()
            record = json.loads(text[text.index('['):text.rstrip().rindex(';')])[0]
            # Ungraded: not in the score history, the date or the grade; only
            # the "Reopened" tag (owner decision 2026-12-02).
            self.assertEqual((record['d'], record['h'], record['vg']), ('2026-11-10', [['2026-11-10', 61]], 'F'))
            self.assertEqual(record['ro'], '2026-11-16')
            with gzip.open('data/d1_seed_2026-12-02_orange_tx_reopening_followup.sql.gz', 'rt') as f:
                db.executescript(f.read())
            self.assertEqual(db.execute('SELECT COUNT(*) FROM inspection_followups').fetchone(), (1,))


if __name__ == '__main__':
    unittest.main()
