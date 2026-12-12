"""data.js budget trimming (write_data_js / _embed_trim) and the D1 line cut."""
import json
import os
import tempfile
import unittest

import dinescores_pipeline as dp


def _rec(city, state, day, name):
    return {
        'name': name, 'address': f'{day} Main St', 'city': city, 'state': state, 'zip': '00000',
        'latitude': 33.0, 'longitude': -97.0, 'inspection_date': f'2026-{day:02d}-01',
        'original_score': 95, 'risk_score': 95, 'priority_violations': 0,
        'priority_foundation_violations': 0, 'core_violations': 0, 'total_violations': 0,
        'violations': [], 'inspection_type': 'Routine', 'results': '', 'source': 'Test',
        'source_url': '', 'source_id': name, 'metro': '',
    }


class EmbedTrimTests(unittest.TestCase):
    def _compact(self, city, state, n):
        # newest first, like write_data_js builds by_city
        return [{'i': f'{city}{state}{k}', 'c': city, 's': state, 'd': f'2026-{12 - k // 28:02d}-{28 - k % 28:02d}'}
                for k in range(n)]

    def test_every_city_keeps_the_same_share_never_below_the_floor(self):
        big = self._compact('Dallas', 'TX', 300)
        mid = self._compact('Plano', 'TX', 100)
        town = self._compact('Rome', 'GA', 2 * dp.EMBED_CITY_FLOOR)
        by_city = {('Dallas', 'TX'): list(big), ('Plano', 'TX'): list(mid), ('Rome', 'GA'): list(town)}
        final = big + mid + town
        kept = dp._embed_trim(final, by_city, 250)
        counts = {}
        for r in kept:
            counts[r['c']] = counts.get(r['c'], 0) + 1
        self.assertLessEqual(abs(len(kept) - (len(final) - 250)), 2)
        # a common fraction: Dallas keeps ~3x Plano; Rome, below the share, keeps its floor
        self.assertEqual(counts['Rome'], dp.EMBED_CITY_FLOOR)
        self.assertLessEqual(abs(counts['Dallas'] - 3 * counts['Plano']), 3)
        # the newest records of every city survive
        for city, recs in (('Dallas', big), ('Plano', mid)):
            kept_ids = {r['i'] for r in kept if r['c'] == city}
            self.assertTrue(all(r['i'] in kept_ids for r in recs[:counts[city]]))
        # asking for more than the floors allow stops at the floors
        kept = dp._embed_trim(final, by_city, 10_000)
        self.assertEqual({r['c'] for r in kept}, {'Dallas', 'Plano', 'Rome'})
        self.assertTrue(all(sum(1 for r in kept if r['c'] == c) == dp.EMBED_CITY_FLOOR for c in ('Dallas', 'Plano', 'Rome')))
        # a town smaller than the floor keeps everything
        tiny = self._compact('Ty Ty', 'GA', 3)
        kept = dp._embed_trim(big + tiny, {('Dallas', 'TX'): list(big), ('Ty Ty', 'GA'): list(tiny)}, 100)
        self.assertEqual(sum(1 for r in kept if r['c'] == 'Ty Ty'), 3)

    def test_a_step_of_many_equal_towns_is_filled_to_the_target(self):
        # Two thousand towns of floor + 2 records lose a record each at the
        # same fraction. Asking for 100 fewer must cost 100 records, not
        # the whole step of 2,000 (the 2026-12-12 rebuild left about 1 MB of
        # the byte cap unused that way).
        size = dp.EMBED_CITY_FLOOR + 2
        by_city, final = {}, []
        for t in range(2000):
            recs = self._compact(f'Town{t}', 'TX', size)
            by_city[(f'Town{t}', 'TX')] = list(recs)
            final += recs
        kept = dp._embed_trim(final, by_city, 100)
        self.assertEqual(len(kept), len(final) - 100)
        counts = {}
        for r in kept:
            counts[r['c']] = counts.get(r['c'], 0) + 1
        self.assertTrue(all(size - 1 <= n <= size for n in counts.values()))
        # the newest records stay: a town that lost one kept its first size-1
        for city, n in counts.items():
            if n < size:
                ids = {r['i'] for r in kept if r['c'] == city}
                self.assertNotIn(by_city[(city, 'TX')][-1]['i'], ids)

    def test_same_named_towns_in_two_states_have_their_own_floor(self):
        dallas_tx = self._compact('Dallas', 'TX', 200)
        floor = dp.EMBED_CITY_FLOOR
        dallas_ga = self._compact('Dallas', 'GA', floor)
        by_city = {('Dallas', 'TX'): list(dallas_tx), ('Dallas', 'GA'): list(dallas_ga)}
        kept = dp._embed_trim(dallas_tx + dallas_ga, by_city, 150)
        self.assertEqual(sum(1 for r in kept if r['s'] == 'GA'), floor)
        self.assertEqual(sum(1 for r in kept if r['s'] == 'TX'), 50)

    def test_a_city_is_sized_on_its_true_count_when_one_is_given(self):
        # The file holds 49 of New York's 28,000 restaurants and all 194 of a
        # new town's. Sized on the file's own counts both lose the same share;
        # sized on the true counts the town is cut first and the metro keeps
        # what it has.
        metro = self._compact('New York', 'NY', 49)
        town = self._compact('Novato', 'CA', 194)
        by_city = {('New York', 'NY'): list(metro), ('Novato', 'CA'): list(town)}
        final = metro + town
        plain = dp._embed_trim(final, by_city, 100)
        self.assertLess(sum(1 for r in plain if r['c'] == 'New York'), 35)
        sized = dp._embed_trim(final, by_city, 100, {('New York', 'NY'): 28000, ('Novato', 'CA'): 210})
        self.assertEqual(sum(1 for r in sized if r['c'] == 'New York'), 49)
        self.assertLessEqual(abs(sum(1 for r in sized if r['c'] == 'Novato') - 94), 2)
        # the town still keeps its newest
        kept_ids = {r['i'] for r in sized if r['c'] == 'Novato'}
        self.assertTrue(all(r['i'] in kept_ids for r in town[:90]))

    def test_two_full_cities_keep_the_same_share_of_their_true_size(self):
        big = self._compact('Houston', 'TX', 1000)      # 1,000 of 12,000
        mid = self._compact('Tulsa', 'OK', 1000)        # 1,000 of 2,000
        by_city = {('Houston', 'TX'): list(big), ('Tulsa', 'OK'): list(mid)}
        kept = dp._embed_trim(big + mid, by_city, 1300, {('Houston', 'TX'): 12000, ('Tulsa', 'OK'): 2000})
        houston = sum(1 for r in kept if r['c'] == 'Houston')
        tulsa = sum(1 for r in kept if r['c'] == 'Tulsa')
        self.assertLessEqual(abs(houston + tulsa - 700), 2)
        self.assertLessEqual(abs(houston - 6 * tulsa), 6)

    def test_a_count_smaller_than_the_file_holds_never_shrinks_a_city(self):
        # a stale count (the town grew since) must not cut it below its peers
        town = self._compact('Frisco', 'TX', 120)
        other = self._compact('Plano', 'TX', 120)
        by_city = {('Frisco', 'TX'): list(town), ('Plano', 'TX'): list(other)}
        kept = dp._embed_trim(town + other, by_city, 120, {('Frisco', 'TX'): 30})
        self.assertEqual(sum(1 for r in kept if r['c'] == 'Frisco'), 60)
        self.assertEqual(sum(1 for r in kept if r['c'] == 'Plano'), 60)

    def test_city_sizes_file(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, 'sizes.json')
            with open(path, 'w') as f:
                json.dump({'sizes': {'New York|NY': 28011, 'Winston-Salem|NC': 900, 'Bad|TX': 'x', '|TX': 4}}, f)
            self.assertEqual(dp.load_city_sizes(path), {('New York', 'NY'): 28011, ('Winston-Salem', 'NC'): 900})
            # a missing or broken file sizes nothing, it never stops a run
            self.assertEqual(dp.load_city_sizes(os.path.join(d, 'none.json')), {})
            with open(path, 'w') as f:
                f.write('not json')
            self.assertEqual(dp.load_city_sizes(path), {})

    def test_the_committed_city_sizes_know_the_metros(self):
        sizes = dp.load_city_sizes()
        self.assertGreater(len(sizes), 2000)
        self.assertGreater(sizes[('New York', 'NY')], 20000)
        self.assertGreater(sizes[('Chicago', 'IL')], 5000)

    def test_city_sizes_script_reads_the_index_and_record_files(self):
        import importlib.util, gzip
        spec = importlib.util.spec_from_file_location(
            'city_sizes', os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'scripts', 'city_sizes.py'))
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        self.assertEqual(mod.index_sizes({'cities': [
            {'city': 'Tulsa', 'state': 'OK', 'restaurant_count': 2222},
            {'city': '', 'state': 'OK', 'restaurant_count': 5},
            {'city': 'Ada', 'state': 'OK', 'restaurant_count': None}]}), {'Tulsa|OK': 2222})
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, 'r.json.gz')
            recs = [_rec('Tulsa', 'Oklahoma', 1, 'A'), _rec('Tulsa', 'Oklahoma', 2, 'A'), _rec('Tulsa', 'OK', 1, 'B')]
            recs[1]['address'] = recs[0]['address']     # the same place inspected twice
            with gzip.open(path, 'wt') as f:
                json.dump(recs, f)
            self.assertEqual(mod.record_sizes([path]), {'Tulsa|OK': 2})

    def test_write_data_js_keeps_the_floor_of_a_small_town_under_the_budget(self):
        old_budget, old_floor = dp.EMBED_BUDGET, dp.EMBED_CITY_FLOOR
        dp.EMBED_BUDGET = 40     # plus the floors: 20 (Dallas TX) + 5 (Dallas GA) = 65 records kept
        dp.EMBED_CITY_FLOOR = 20
        try:
            recs = [_rec('Dallas', 'TX', 1 + k % 12, f'Dallas {k}') for k in range(80)]
            recs += [_rec('Dallas', 'GA', 1 + k % 12, f'Dallas GA {k}') for k in range(5)]
            with tempfile.TemporaryDirectory() as d:
                out = os.path.join(d, 'data.js')
                dp.write_data_js(recs, out)
                data = json.loads(open(out).read().split('window.DATA = ', 1)[1].rstrip(';\n'))
            self.assertEqual(len(data), 65)
            self.assertEqual(sum(1 for r in data if r['s'] == 'GA'), 5)
            self.assertEqual(sum(1 for r in data if r['s'] == 'TX'), 60)
        finally:
            dp.EMBED_BUDGET, dp.EMBED_CITY_FLOOR = old_budget, old_floor


class D1LineCutTests(unittest.TestCase):
    def test_short_lists_keep_form_order_and_long_lists_keep_the_worst_tier(self):
        short = [['a', 'core', 'c1'], ['b', 'priority', 'p1'], ['c', 'core', 'c2']]
        self.assertEqual(dp._d1_violation_lines(short), short)
        n = dp.D1_VIOLATION_LINES
        long = [['x', 'core', f'c{k}'] for k in range(n + 5)] + [['y', 'priority', 'p1'], ['z', 'priority_foundation', 'pf1']]
        cut = dp._d1_violation_lines(long)
        self.assertEqual(len(cut), n)
        self.assertEqual(cut[0], ['y', 'priority', 'p1'])
        self.assertEqual(cut[1], ['z', 'priority_foundation', 'pf1'])
        self.assertEqual([v[2] for v in cut[2:]], [f'c{k}' for k in range(n - 2)])   # stable within a tier

    def test_a_long_note_is_stored_whole(self):
        note = 'Observed food employee ' + 'handling raw chicken then ready-to-eat lettuce without washing hands ' * 20
        self.assertGreater(len(note), 1000)
        [line] = dp._d1_violation_lines([['handwashing', 'priority', note]])
        self.assertEqual(line[2], note)

    def test_twenty_one_lines_all_stored(self):
        lines = [['general', 'core', f'Line {k}: wall behind fryer has grease build-up'] for k in range(21)]
        self.assertEqual(dp._d1_violation_lines(lines), lines)

    def test_a_huge_report_stays_under_the_statement_limit(self):
        import json
        lines = [['general', 'core', f'{k}: ' + 'x' * 5000] for k in range(dp.D1_VIOLATION_LINES + 20)]
        cut = dp._d1_violation_lines(lines)
        self.assertEqual(len(cut), dp.D1_VIOLATION_LINES)
        self.assertLess(len(json.dumps(cut, ensure_ascii=True)), 90_000)
        self.assertTrue(all(len(v[2]) >= dp.D1_LINE_FLOOR - 10 for v in cut))   # shortened, never dropped
        self.assertEqual(len(cut[0][2]), dp.D1_LINE_CHARS)

    def test_non_ascii_counts_at_its_escaped_size(self):
        import json
        lines = [['general', 'core', '°' * 4000] for _ in range(30)]
        cut = dp._d1_violation_lines(lines)
        self.assertLess(len(json.dumps(cut, ensure_ascii=True)), 90_000)

    def test_write_d1_sql_keeps_the_whole_line(self):
        import os
        import tempfile
        note = 'Observed mouse droppings under the dish machine and along the back wall; ' * 12
        insp = {'name': 'Long Note Cafe', 'address': '1 Main St', 'city': 'Austin', 'state': 'TX',
                'inspection_date': '2026-12-01', 'risk_score': 80, 'source': 'Test',
                'violations': [['pest_control', 'priority', note.strip()]]}
        with tempfile.TemporaryDirectory() as d:
            out = os.path.join(d, 'x.sql')
            dp.write_d1_sql([insp], out)
            sql = open(out).read()
        self.assertIn(note.strip().replace("'", "''")[-80:], sql)


class UnionRebuildTest(unittest.TestCase):
    """scripts/backfill/union_rebuild.py: what a CI backfill's trims dropped
    comes back, and the current record of a restaurant always wins."""

    def test_union_keeps_current_and_restores_dropped(self):
        import importlib.util
        import os
        path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                            'scripts', 'backfill', 'union_rebuild.py')
        spec = importlib.util.spec_from_file_location('union_rebuild', path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        before = [{'i': 'a', 'rs': 70}, {'i': 'b', 'rs': 90}]
        current = [{'i': 'a', 'rs': 95}, {'i': 'c', 'rs': 88}]
        union = mod.union_records(before, current)
        self.assertEqual([(r['i'], r['rs']) for r in union], [('a', 95), ('c', 88), ('b', 90)])


if __name__ == '__main__':
    unittest.main()
