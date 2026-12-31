"""scripts/macomb_names.py: healing Macomb names that began with the county
page's introduction. Made-up places in the site's markup; nothing is fetched."""
import gzip
import json
import os
import sys
import tempfile
import unittest

HERE = os.path.dirname(__file__)
sys.path.insert(0, os.path.join(HERE, '..'))
sys.path.insert(0, os.path.join(HERE, '..', 'scripts'))
sys.path.insert(0, HERE)
import dinescores_pipeline as dp  # noqa: E402
import macomb_names as mn  # noqa: E402
from test_macomb import facility, _guid, RULE  # noqa: E402


def stored_row(guid, page, date='20261105'):
    """The stored place the old reader made from this page."""
    old = mn.both_readings(guid, page)['old']
    return {'id': mn.raw_id(old['name'], old['address'], old['city']), 'name': old['name'],
            'source': dp.MCMB_SOURCE,
            'inspections': [{'inspection_date': '2026-11-05', 'source_id': f'macomb_{guid}_{date}'}]}


class HealTests(unittest.TestCase):

    def setUp(self):
        self.dir = tempfile.mkdtemp()

    def page(self, guid, **kw):
        page = facility(**kw)
        with open(os.path.join(self.dir, f'{guid}.html'), 'w', encoding='utf-8') as f:
            f.write(page)
        return page

    def test_the_old_reader_put_the_introduction_in_front(self):
        row = stored_row(_guid(1), facility())
        self.assertTrue(row['name'].startswith(mn.INTRO_START))
        self.assertTrue(row['name'].endswith('BLUE HERON DINER'))   # mixed case, so never title-cased

    def test_a_place_takes_its_name_from_its_page_and_keeps_its_id(self):
        page = self.page(_guid(1), rows=[('3-501.16P', RULE, 'No')])
        row = stored_row(_guid(1), page)
        [e] = mn.plan([row], self.dir)
        self.assertEqual(e['name'], 'Blue Heron Diner')
        self.assertEqual(e['how'], 'page')
        self.assertEqual(e['id'], row['id'])
        new = mn.both_readings(_guid(1), page)['new']
        self.assertEqual(e['alias'], mn.raw_id(new['name'], new['address'], new['city']))
        self.assertNotEqual(e['alias'], row['id'])

    def test_the_seed_renames_in_place_guarded_on_the_stored_name(self):
        row = stored_row(_guid(1), self.page(_guid(1), name="MIMI'S PIZZA"))
        sql = mn.seed_sql(mn.plan([row], self.dir))
        self.assertIn("SET name = 'Mimi''s Pizza' WHERE id = '" + row['id'] + "'", sql)
        self.assertIn("AND name = '" + row['name'].replace("'", "''") + "';", sql)
        self.assertNotIn('DELETE', sql)

    def test_a_name_rule_anchored_at_the_start_now_gives_a_kind(self):
        row = stored_row(_guid(2), self.page(_guid(2), name='SENIOR NUTRITION - WARREN'))
        [e] = mn.plan([row], self.dir)
        self.assertEqual(e['kind'], 'senior')
        self.assertIn("kind = 'senior'", mn.seed_sql([e]))

    def test_a_page_that_no_longer_matches_falls_back_to_the_stored_name(self):
        row = stored_row(_guid(3), facility(name='OLD NAME GRILL'))
        self.page(_guid(3), name='NEW OWNER CAFE')                  # renamed since it was stored
        [e] = mn.plan([row], self.dir)
        self.assertEqual((e['name'], e['how'], e['alias']), ('Old Name Grill', 'stored name', None))

    def test_a_place_with_no_page_falls_back_to_the_stored_name(self):
        row = stored_row(_guid(4), facility(name='GONE DINER'))
        [e] = mn.plan([row], self.dir)                              # no cached page, no fetch
        self.assertEqual((e['name'], e['how']), ('Gone Diner', 'stored name'))

    def test_an_alias_onto_another_stored_place_is_refused(self):
        row = stored_row(_guid(1), self.page(_guid(1)))
        [e] = mn.plan([row], self.dir)
        taken = e['alias']
        bad = mn.check_aliases([e], {}, {row['id'], taken})
        self.assertEqual(bad, [(row['id'], taken)])
        self.assertIsNone(e['alias'])

    def test_an_alias_never_chains(self):
        row = stored_row(_guid(1), self.page(_guid(1)))
        [e] = mn.plan([row], self.dir)
        self.assertEqual(len(mn.check_aliases([e], {row['id']: 'ffff000011112222'}, {row['id']})), 1)

    def test_embedded_records_are_renamed_by_id(self):
        row = stored_row(_guid(1), self.page(_guid(1)))
        entries = mn.plan([row], self.dir)
        path = os.path.join(self.dir, 'data.js')
        recs = [{'i': row['id'], 'n': row['name']}, {'i': 'other', 'n': 'Other'}]
        with open(path, 'w', encoding='utf-8') as f:
            f.write('window.RESTAURANT_DATA = ' + json.dumps(recs) + ';\n')
        self.assertEqual(mn.heal_data_js(path, entries), 1)
        with open(path, encoding='utf-8') as f:
            text = f.read()
        self.assertTrue(text.startswith('window.RESTAURANT_DATA = ['))
        got = json.loads(text[text.index('['):text.rindex(']') + 1])
        self.assertEqual([r['n'] for r in got], ['Blue Heron Diner', 'Other'])


if __name__ == '__main__':
    unittest.main()
