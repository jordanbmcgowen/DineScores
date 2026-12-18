"""scripts/summary_phrase_heal.py: renaming stored summaries the guard reads otherwise."""
import gzip
import json
import os
import sys
import tempfile
import unittest
from collections import Counter

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), 'scripts'))
sys.path.insert(0, os.path.dirname(HERE))

import summary_phrase_heal as h  # noqa: E402

PEST = 'No pest control records'
GAPS = 'Gaps/Openings (Risk of entry)'


def item(text, verbatim, sev='INFO', cat='Documentation'):
    return {'text': text, 'verbatim': verbatim, 'severity': sev, 'category': cat}


class HealItems(unittest.TestCase):
    def test_grease_report_renamed(self):
        items = [item(PEST, '52: 19-126.2(c) MISSING GREASE REPORT')]
        new = h.heal_items(items)
        self.assertEqual(new[0]['text'], 'No grease trap records')
        self.assertEqual((new[0]['severity'], new[0]['category']), ('INFO', 'Documentation'))
        self.assertEqual(new[0]['verbatim'], items[0]['verbatim'])

    def test_real_pest_records_left(self):
        items = [item(PEST, 'No pest control service reports available on site.')]
        self.assertIsNone(h.heal_items(items))

    def test_gasket_gets_maintenance_level(self):
        items = [item(GAPS, 'Torn door gasket on the walk-in cooler.', 'INFO', 'Structural Risk')]
        new = h.heal_items(items)
        self.assertEqual(new[0]['text'], 'Door gaskets torn or dirty')
        self.assertEqual((new[0]['severity'], new[0]['category']), ('INFO', 'Maintenance'))

    def test_level_a_hazard_set_stays(self):
        items = [item(GAPS, 'Dumpster lid left open.', 'CRITICAL', 'Active Hazard')]
        new = h.heal_items(items)
        self.assertEqual(new[0]['text'], 'Trash bins open or damaged')
        self.assertEqual((new[0]['severity'], new[0]['category']), ('CRITICAL', 'Active Hazard'))

    def test_real_gap_left(self):
        items = [item(GAPS, 'Gap under the back door.', 'INFO', 'Structural Risk')]
        self.assertIsNone(h.heal_items(items))

    def test_duplicate_text_dropped(self):
        items = [item('Door gaskets torn or dirty', 'Gasket torn on reach-in.', 'INFO', 'Maintenance'),
                 item(GAPS, 'Freezer door seal torn.', 'INFO', 'Structural Risk')]
        stats = Counter()
        new = h.heal_items(items, stats)
        self.assertEqual(len(new), 1)
        self.assertEqual(stats['duplicate_dropped'], 1)

    def test_cut_verbatim_left_without_cache(self):
        long = 'Grease ' + 'x' * 250
        items = [item(PEST, long[:200])]
        stats = Counter()
        self.assertIsNone(h.heal_items(items, stats))
        self.assertEqual(stats['cut_left_alone'], 1)

    def test_cut_verbatim_read_whole_from_cache(self):
        whole = 'Missing grease trap pumping manifests for the last ' + 'six months ' * 30
        items = [item(PEST, whole[:200])]
        with tempfile.TemporaryDirectory() as d:
            with gzip.open(os.path.join(d, '2026-12-01.jsonl.gz'), 'wt') as f:
                f.write(json.dumps({'t': whole}) + '\n')
            keys = set()
            h.collect_cut(items, keys)
            fulls = h.load_fulls(d, keys)
        stats = Counter()
        new = h.heal_items(items, stats, fulls)
        self.assertEqual(new[0]['text'], 'No grease trap records')
        self.assertEqual(stats['cut_read_whole'], 1)

    def test_cut_verbatim_with_disagreeing_lines_left(self):
        head = 'Records not available on site for the operation, ' + 'see notes ' * 20
        a = head + ' grease trap pumping'
        b = head + ' pest control service'
        items = [item(PEST, head[:200])]
        fulls = {h._key(head)[:h.PREFIX]: {h._key(a), h._key(b)}}
        stats = Counter()
        self.assertIsNone(h.heal_items(items, stats, fulls))
        self.assertEqual(stats['cut_lines_disagree'], 1)


class Seed(unittest.TestCase):
    def test_update_guarded_by_stored_text(self):
        raw = json.dumps([item(PEST, '52: 19-126.2(c) MISSING GREASE REPORT')])
        rows = [('abc', raw, json.loads(raw))]
        changes = h.heal_export(rows, Counter())
        sql = h.seed_sql(changes)
        self.assertEqual(sql.count('UPDATE restaurants SET summaries = '), 1)
        self.assertIn("WHERE id = 'abc' AND summaries = ", sql)
        self.assertIn('No grease trap records', sql)
        self.assertIn(raw.replace("'", "''"), sql)

    def test_nothing_to_change_writes_nothing(self):
        raw = json.dumps([item(PEST, 'Pest control log not on site.')])
        self.assertEqual(h.seed_sql(h.heal_export([('x', raw, json.loads(raw))], Counter())), '')


if __name__ == '__main__':
    unittest.main()
