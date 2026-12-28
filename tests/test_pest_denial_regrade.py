"""scripts/pest_denial_regrade.py: only a stored F that rests on a denied
live-pest word moves, only on whole text, and the undo puts it back. No
network."""
import gzip
import json
import os
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, 'scripts'))

import dinescores_pipeline as dp     # noqa: E402
import pest_denial_regrade as pdr    # noqa: E402

DENIED = 'Observed 2 dead cockroaches on a glue board. No live activity observed at the time of inspection.'
LIVE = 'Observed two live cockroaches under the prep sink and dead cockroaches on a glue board.'
DEAD = 'Observed a dead cockroach under the storage shelves'


def row(rid, lines, vg='F', rs=96, ws=95, reports=None):
    reports = reports or [lines]
    return {'id': rid, 'name': 'Place ' + rid, 'city': 'Napa', 'state': 'CA', 'source': 'Test County',
            'inspection_date': '2026-11-02', 'risk_score': rs, 'weighted_score': ws, 'vetted_grade': vg,
            'updated_at': '2026-11-03T00:00:00+00:00',
            'latest': [{'risk_score': rs, 'inspection_type': 'Routine',
                        'violations': json.dumps([['pest_control', 'core', t] for t in rep])} for rep in reports]}


class RegradeRowTests(unittest.TestCase):

    def one(self, r):
        return pdr.regrade_row(r, {})

    def test_the_old_rule_is_the_rule_this_change_replaced(self):
        self.assertFalse(pdr.old_minor(DENIED))
        self.assertTrue(dp.pest_finding_is_minor(DENIED))
        for line in (LIVE, DEAD, 'Observed ants by the sink', 'sewage backs up from the floor drain'):
            self.assertEqual(pdr.old_minor(line), dp.pest_finding_is_minor(line), line)

    def test_a_denied_live_word_moves_the_f_to_a_c(self):
        out = self.one(row('a', [DENIED, 'Floors dirty']))
        self.assertTrue(out['changed'])
        self.assertEqual((out['old_vg'], out['new_vg'], out['new_ws']), ('F', 'C', 95))
        # a blend in the C band is a C as well, never better
        self.assertEqual(self.one(row('b', [DENIED], rs=74, ws=72))['new_vg'], 'C')

    def test_a_real_live_finding_keeps_the_f(self):
        self.assertEqual(self.one(row('a', [LIVE]))['why'], 'still_an_f')
        # one live line beside a denied one: the day's worst reading wins
        self.assertEqual(self.one(row('b', [DENIED, LIVE]))['why'], 'still_an_f')
        self.assertEqual(self.one(row('c', [DENIED], reports=[[DENIED], [LIVE]]))['why'], 'still_an_f')

    def test_an_f_the_stored_text_does_not_explain_is_left(self):
        # the old rule already read this line as minor: the F came from somewhere else
        self.assertEqual(self.one(row('a', [DEAD]))['why'], 'stored_f_not_reproduced')
        self.assertEqual(self.one(row('b', ['Floors dirty']))['why'], 'stored_f_not_reproduced')
        self.assertEqual(self.one(dict(row('c', [DENIED]), latest=[]))['why'], 'no_stored_lines')

    def test_text_that_may_be_cut_is_left(self):
        twenty = [DENIED] + ['Floors dirty %d' % i for i in range(19)]
        self.assertEqual(self.one(row('a', twenty))['why'], 'text_may_be_cut')
        cut = ('Walls dirty. ' * 40)[:400]
        self.assertEqual(len(cut), 400)
        self.assertEqual(self.one(row('b', [DENIED, cut]))['why'], 'text_may_be_cut')
        # 21 lines, or a line longer than the old cut, were stored whole
        self.assertTrue(self.one(row('c', twenty + ['Ceiling dirty']))['changed'])
        self.assertTrue(self.one(row('d', [DENIED, 'Walls dirty. ' * 40]))['changed'])

    def test_only_an_f_on_the_words_is_a_candidate(self):
        self.assertTrue(pdr.text_f(row('a', [DENIED])))
        self.assertFalse(pdr.text_f(row('b', [DENIED], rs=65)))          # the newest visit is under 70
        self.assertFalse(pdr.text_f(row('c', [DENIED], ws=69)))          # the blend is
        self.assertFalse(pdr.text_f(row('d', [DENIED], vg='C')))
        self.assertFalse(pdr.text_f(row('e', [DENIED], rs=None)))


class SeedTests(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.export = os.path.join(self.tmp.name, 'export.jsonl.gz')
        rows = [row('aaaa', [DENIED]), row('bbbb', [LIVE]), row('cccc', [DENIED], vg='C'),
                row('dddd', [DENIED], rs=60), row("ee'ee", [DENIED], ws=83)]
        with gzip.open(self.export, 'wt', encoding='utf-8') as f:
            f.write(json.dumps({'exported_at': '2026-12-27T00:00:00Z', 'grades': True}) + '\n')
            for r in rows:
                f.write(json.dumps(r, separators=(',', ':')) + '\n')

    def run_main(self, *extra):
        out = os.path.join(self.tmp.name, 'out')
        seed = os.path.join(self.tmp.name, 'seed.sql.gz')
        with open(os.devnull, 'w') as devnull:
            stdout, sys.stdout = sys.stdout, devnull
            try:
                pdr.main(['--export', self.export, '--report-dir', out, '--seed', seed,
                          '--cache-dir', os.path.join(self.tmp.name, 'no-cache')] + list(extra))
            finally:
                sys.stdout = stdout
        return out, seed

    def test_seed_moves_only_the_denied_rows_and_is_guarded(self):
        out, seed = self.run_main()
        with gzip.open(seed, 'rt', encoding='utf-8') as f:
            sql = f.read()
        self.assertIn("'aaaa'", sql)
        self.assertIn("'ee''ee'", sql)
        for other in ('bbbb', 'cccc', 'dddd'):
            self.assertNotIn(other, sql)
        self.assertIn('restaurants.updated_at IS v.column3', sql)
        self.assertIn('restaurants.vetted_grade IS v.column5', sql)
        self.assertIn("('aaaa','2026-11-02','2026-11-03T00:00:00+00:00',95,'F',95,'C')", sql)
        self.assertIn('city_index', sql)                                  # map cells count letters
        with open(os.path.join(out, 'moved.csv'), encoding='utf-8') as f:
            moved = f.read().splitlines()
        self.assertEqual(len(moved), 3)
        self.assertIn('aaaa,Place aaaa,Napa,CA,Test County,2026-11-02,96,95,F,C', moved)

    def test_undo_is_the_same_rows_the_other_way_round(self):
        out, _ = self.run_main()
        with gzip.open(os.path.join(out, 'undo.sql.gz'), 'rt', encoding='utf-8') as f:
            undo = f.read()
        self.assertIn("('aaaa','2026-11-02','2026-11-03T00:00:00+00:00',95,'C',95,'F')", undo)
        self.assertNotIn('bbbb', undo)

    def test_data_js_record_of_the_same_inspection_takes_the_c(self):
        recs = [{'i': 'aaaa', 'd': '2026-11-02', 'rs': 96, 'ws': 95, 'vg': 'F'},
                {'i': "ee'ee", 'd': '2026-10-01', 'rs': 96, 'ws': 83, 'vg': 'F'},     # an older inspection
                {'i': 'bbbb', 'd': '2026-11-02', 'rs': 96, 'ws': 95, 'vg': 'F'}]
        path = os.path.join(self.tmp.name, 'data.js')
        with open(path, 'w', encoding='utf-8') as f:
            f.write('window.DATA = ' + json.dumps(recs) + ';\n')
        self.run_main('--data-js', path, '--write-data-js')
        with open(path, encoding='utf-8') as f:
            after = json.loads(f.read().split('window.DATA = ', 1)[1].rstrip(';\n'))
        self.assertEqual([(r['vg'], r.get('tc')) for r in after], [('C', 1), ('F', None), ('F', None)])


class RecoverCutTests(unittest.TestCase):
    """--recover-cut: a row with a line stored cut at 400 characters is read
    again when the judgment cache holds that line whole."""

    HEAD = ('Observed 2 dead cockroaches on a glue board under the prep sink. No live activity observed at the '
            'time of inspection. ')
    PAD = 'The facility is sprayed and monitored regularly by a licensed pest control company. ' * 5
    WHOLE = HEAD + PAD + 'Remove the traps.'
    LIVE_TAIL = HEAD + PAD + 'Two live cockroaches crawled out from behind the hot water heater.'
    # the denial itself lies past the cut
    LATE = 'Observed 2 dead cockroaches on a glue board under the prep sink. ' + PAD + 'No live activity observed.'

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.cache = os.path.join(self.tmp.name, 'cache')
        os.mkdir(self.cache)
        self.assertEqual(self.WHOLE[:400], self.LIVE_TAIL[:400])
        for t in (self.WHOLE, self.LIVE_TAIL, self.LATE):
            self.assertNotIn(len(t), pdr.OLD_READER_CAPS)
        self.assertNotIn('live', self.LATE[:400].lower())

    def cached(self, *texts, **dumps):
        with gzip.open(os.path.join(self.cache, 'jev_test.jsonl.gz'), 'wt', encoding='utf-8') as f:
            for i, t in enumerate(texts):
                f.write(json.dumps({'k': 'k%d' % i, 'm': 'jev', 'q': 'qs3', 't': t, 'a': {}}, **dumps) + '\n')

    def regrade(self, r, held='text_may_be_cut'):
        self.assertEqual(pdr.regrade_row(r, {})['why'], held)
        whole = pdr.with_whole_lines(r, pdr.recover_cut([r], self.cache))
        return pdr.regrade_row(whole, {}) if whole else None

    def test_a_line_the_cache_holds_whole_is_read_whole(self):
        self.cached(self.WHOLE, 'Floors dirty under the fryer')
        out = self.regrade(row('a', [self.WHOLE[:400], 'Floors dirty']))
        self.assertTrue(out['changed'])
        self.assertEqual((out['old_vg'], out['new_vg']), ('F', 'C'))
        # the guards are the stored row's own
        self.assertEqual((out['inspection_date'], out['updated_at']), ('2026-11-02', '2026-11-03T00:00:00+00:00'))

    def test_however_the_cache_file_was_written(self):
        line = '\u201cDead\u201d cockroaches (2) on a glue board. No live activity observed. ' + self.PAD
        for dumps in ({}, {'separators': (',', ':')}, {'ensure_ascii': False, 'separators': (',', ':')}):
            self.cached(line, **dumps)
            self.assertTrue(self.regrade(row('a', [line[:400]]))['changed'], dumps)

    def test_what_the_cut_was_hiding_keeps_the_f(self):
        self.cached(self.LIVE_TAIL)
        self.assertEqual(self.regrade(row('a', [self.LIVE_TAIL[:400]]))['why'], 'still_an_f')

    def test_a_denial_past_the_cut_explains_the_f(self):
        self.cached(self.LATE)
        out = self.regrade(row('a', [self.LATE[:400]]), held='stored_f_not_reproduced')
        self.assertTrue(out['changed'])

    def test_a_cached_text_at_an_old_reader_cap_is_still_cut(self):
        for cap in pdr.OLD_READER_CAPS:
            self.cached((self.WHOLE * 2)[:cap])
            self.assertIsNone(self.regrade(row('a', [self.WHOLE[:400]])), cap)
        # the capped copy beside the whole line: the whole line is the one read
        self.cached(self.WHOLE[:500], self.WHOLE)
        self.assertTrue(self.regrade(row('b', [self.WHOLE[:400]]))['changed'])

    def test_two_different_endings_recover_nothing(self):
        self.cached(self.WHOLE, self.LIVE_TAIL)
        self.assertIsNone(self.regrade(row('a', [self.WHOLE[:400]])))

    def test_every_cut_line_of_the_day_must_be_recovered(self):
        other = 'Walls dirty behind the cook line. ' * 20
        self.cached(self.WHOLE)
        self.assertIsNone(self.regrade(row('a', [self.WHOLE[:400], other[:400]])))
        self.cached(self.WHOLE, other)
        self.assertTrue(self.regrade(row('a', [self.WHOLE[:400], other[:400]]))['changed'])
        # twenty lines may be hiding a twenty-first: nothing recovers that
        twenty = [self.WHOLE[:400]] + ['Floors dirty %d' % i for i in range(19)]
        self.assertIsNone(self.regrade(row('b', twenty)))

    def test_main_moves_the_recovered_rows_and_names_them(self):
        self.cached(self.WHOLE, self.LATE)
        export = os.path.join(self.tmp.name, 'export.jsonl.gz')
        with gzip.open(export, 'wt', encoding='utf-8') as f:
            f.write(json.dumps({'exported_at': '2026-12-27T00:00:00Z', 'grades': True}) + '\n')
            for r in (row('aaaa', [self.WHOLE[:400]]), row('bbbb', [LIVE]), row('cccc', [self.LATE[:400]]),
                      row('dddd', [DEAD])):
                f.write(json.dumps(r, separators=(',', ':')) + '\n')
        out, seed = os.path.join(self.tmp.name, 'out'), os.path.join(self.tmp.name, 'seed.sql.gz')
        for extra, moved in (([], False), (['--recover-cut'], True)):
            with open(os.devnull, 'w') as devnull:
                stdout, sys.stdout = sys.stdout, devnull
                try:
                    pdr.main(['--export', export, '--report-dir', out, '--seed', seed, '--cache-dir', self.cache]
                             + extra)
                finally:
                    sys.stdout = stdout
            with gzip.open(seed, 'rt', encoding='utf-8') as f:
                sql = f.read()
            self.assertEqual(("'aaaa'" in sql, "'cccc'" in sql), (moved, moved))
            self.assertNotIn('bbbb', sql)
            self.assertNotIn('dddd', sql)
        with open(os.path.join(out, 'report.md'), encoding='utf-8') as f:
            report = f.read()
        self.assertIn('recovered whole from the judgment cache (2)', report)
        self.assertIn('- stored_f_not_reproduced: 1', report)             # dddd, as before


class CutReferenceTests(unittest.TestCase):
    """--cut-reference: the names scrub of 2026-12-27 rewrote stored lines
    that named someone, so a line cut at 400 characters is no longer 400
    long. An export taken before the scrub says which lines those are. The
    name here is made up."""

    PAD = 'The facility is sprayed and monitored regularly by a licensed pest control company. ' * 5
    NAMED = ('Observed 2 dead cockroaches on a glue board under the prep sink. PIC Maria stated the traps are '
             'checked weekly. No live activity observed at the time of inspection. ' + PAD)
    LIVE_TAIL = NAMED + 'Two live cockroaches crawled out from behind the hot water heater.'

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.addCleanup(pdr.KNOWN_CUT.clear)
        self.cut = self.NAMED[:400]
        self.scrubbed = dp.unname_people(self.cut)
        self.assertNotEqual(self.scrubbed, self.cut)
        self.assertNotEqual(len(self.scrubbed), 400)
        self.assertNotIn('Maria', self.scrubbed)

    def export(self, name, rows):
        path = os.path.join(self.tmp.name, name)
        with gzip.open(path, 'wt', encoding='utf-8') as f:
            f.write(json.dumps({'exported_at': '2026-12-27T00:00:00Z', 'grades': True}) + '\n')
            for r in rows:
                f.write(json.dumps(r, separators=(',', ':')) + '\n')
        return path

    def test_a_scrubbed_cut_line_is_still_cut(self):
        after = row('a', [self.scrubbed])
        # by its length alone the line reads as whole, and the row would move on text that may hide a finding
        self.assertTrue(pdr.regrade_row(after, {})['changed'])
        before = self.export('before.jsonl.gz', [row('a', [self.cut]), row('b', [DENIED])])
        reference = pdr.load_cut_reference(before)
        self.assertEqual(list(reference), [('a', '2026-11-02')])
        self.assertEqual(pdr.known_cut_lines([after, row('b', [DENIED])], reference), {self.scrubbed})
        pdr.KNOWN_CUT.update(pdr.known_cut_lines([after], reference))
        self.assertEqual(pdr.regrade_row(after, {})['why'], 'text_may_be_cut')
        self.assertEqual(pdr.cut_lines(after['latest']), [self.scrubbed])
        # a line the scrub did not touch is judged by its length, as before
        self.assertTrue(pdr.regrade_row(row('b', [DENIED]), {})['changed'])

    def test_however_the_scrub_rewrote_it_and_not_a_day_read_again(self):
        reference = {('a', '2026-11-02'): [[self.cut, 'Floors dirty']]}
        # scrubbed twice, or to something longer than 400 characters: still the cut line
        for now in (self.scrubbed.replace('PIC stated', 'Staff stated'), self.cut.replace('Maria', '[name] [name]')):
            self.assertEqual(pdr.known_cut_lines([row('a', [now, 'Floors dirty'])], reference), {now})
        # wherever it stands now (another report of the day was deleted, say)
        self.assertEqual(pdr.known_cut_lines([row('a', [self.scrubbed])], reference), {self.scrubbed})
        # the day read again: the whole line begins with the cut one
        whole = self.NAMED + 'Remove the traps.'
        self.assertEqual(pdr.known_cut_lines([row('a', [whole, 'Floors dirty', 'Walls dirty'])], reference), set())
        # another day, another place
        newer = dict(row('a', [self.scrubbed, 'Floors dirty']), inspection_date='2026-12-01')
        self.assertEqual(pdr.known_cut_lines([newer, row('b', [self.scrubbed, 'Floors dirty'])], reference), set())

    def test_the_cache_recovers_a_scrubbed_cut_line_from_the_scrubbed_whole_line(self):
        pdr.KNOWN_CUT.add(self.scrubbed)
        cache = os.path.join(self.tmp.name, 'cache')
        os.mkdir(cache)
        for whole, changed in ((self.NAMED + 'Remove the traps.', True), (self.LIVE_TAIL, False)):
            clean = dp.unname_people(whole)
            self.assertTrue(clean.startswith(self.scrubbed))
            with gzip.open(os.path.join(cache, 'jev_test.jsonl.gz'), 'wt', encoding='utf-8') as f:
                f.write(json.dumps({'k': 'k', 'm': 'jev', 'q': 'qs3', 't': clean, 'a': {}}) + '\n')
            r = row('a', [self.scrubbed])
            again = pdr.with_whole_lines(r, pdr.recover_cut([r], cache))
            self.assertEqual(pdr.regrade_row(again, {})['changed'], changed)

    def test_main_holds_the_row_the_reference_names(self):
        before = self.export('before.jsonl.gz', [row('aaaa', [self.cut])])
        after = self.export('after.jsonl.gz', [row('aaaa', [self.scrubbed]), row('bbbb', [DENIED])])
        out, seed = os.path.join(self.tmp.name, 'out'), os.path.join(self.tmp.name, 'seed.sql.gz')
        empty = os.path.join(self.tmp.name, 'cache')
        os.mkdir(empty)
        for extra, held in (([], False), (['--cut-reference', before], True)):
            pdr.KNOWN_CUT.clear()
            with open(os.devnull, 'w') as devnull:
                stdout, sys.stdout = sys.stdout, devnull
                try:
                    pdr.main(['--export', after, '--report-dir', out, '--seed', seed, '--cache-dir', empty,
                              '--recover-cut'] + extra)
                finally:
                    sys.stdout = stdout
            with gzip.open(seed, 'rt', encoding='utf-8') as f:
                sql = f.read()
            self.assertEqual("'aaaa'" in sql, not held)
            self.assertIn("'bbbb'", sql)


class WholeLinesTests(unittest.TestCase):
    """--whole-lines: a held place's lines read again from the department's
    own record stand in for the cut ones."""

    PAD = RecoverCutTests.PAD
    WHOLE = RecoverCutTests.WHOLE
    LIVE_TAIL = RecoverCutTests.LIVE_TAIL
    # exactly 400 characters and complete: not every line of 400 is cut
    EXACT = (RecoverCutTests.HEAD + PAD)[:383] + ' Remove the trap.'

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.addCleanup(pdr.KNOWN_CUT.clear)
        self.assertEqual(len(self.EXACT), 400)

    def lines(self, by_id):
        path = os.path.join(self.tmp.name, 'lines.json')
        with open(path, 'w', encoding='utf-8') as f:
            json.dump(by_id, f)
        return path

    def regrade(self, r, by_id):
        whole = pdr.whole_from_file([r], self.lines(by_id))
        again = pdr.with_whole_lines(r, whole)
        return pdr.regrade_row(again or r, {})

    def test_the_departments_line_replaces_the_cut_one(self):
        r = row('a', [self.WHOLE[:400], 'Floors dirty'])
        self.assertEqual(pdr.regrade_row(r, {})['why'], 'text_may_be_cut')
        self.assertTrue(self.regrade(r, {'a': ['Floors dirty', self.WHOLE]})['changed'])
        # what the cut was hiding keeps the F
        self.assertEqual(self.regrade(r, {'a': [self.LIVE_TAIL]})['why'], 'still_an_f')

    def test_only_the_places_own_lines_and_only_one_match(self):
        r = row('a', [self.WHOLE[:400]])
        self.assertEqual(self.regrade(r, {'b': [self.WHOLE]})['why'], 'text_may_be_cut')
        self.assertEqual(self.regrade(r, {'a': [self.WHOLE, self.LIVE_TAIL]})['why'], 'text_may_be_cut')
        self.assertEqual(self.regrade(r, {'a': ['Walls dirty']})['why'], 'text_may_be_cut')
        # every cut line of the day needs its whole line
        other = 'Walls dirty behind the cook line. ' * 20
        two = row('a', [self.WHOLE[:400], other[:400]])
        self.assertEqual(self.regrade(two, {'a': [self.WHOLE]})['why'], 'text_may_be_cut')
        self.assertTrue(self.regrade(two, {'a': [self.WHOLE, other]})['changed'])

    def test_a_line_of_exactly_400_characters_can_be_whole(self):
        r = row('a', [self.EXACT])
        self.assertEqual(pdr.regrade_row(r, {})['why'], 'text_may_be_cut')
        self.assertTrue(self.regrade(r, {'a': [self.EXACT, 'Floors dirty']})['changed'])
        # only at that place: the same 400 characters stored for another one are still held
        self.assertEqual(self.regrade(row('b', [self.EXACT]), {'a': [self.EXACT]})['why'], 'text_may_be_cut')

    def test_a_whole_line_at_todays_limit_may_be_cut_itself(self):
        long = self.WHOLE + ' Floors dirty.' * 400
        r = row('a', [self.WHOLE[:400]])
        at_limit = long[:dp.D1_LINE_CHARS - 1] + '.'
        self.assertEqual(self.regrade(r, {'a': [at_limit]})['why'], 'text_may_be_cut')
        self.assertTrue(self.regrade(r, {'a': [at_limit[:-1]]})['changed'])

    def test_names_come_out_and_a_scrubbed_stored_line_still_matches(self):
        named = CutReferenceTests.NAMED + 'Remove the traps.'      # a made-up name
        cut = named[:400]
        scrubbed = dp.unname_people(cut)
        pdr.KNOWN_CUT.add(scrubbed)
        for stored in (cut, scrubbed):
            r = row('a', [stored])
            whole = pdr.whole_from_file([r], self.lines({'a': [named]}))
            (full,) = whole.values()
            self.assertNotIn('Maria', full)
            self.assertTrue(pdr.regrade_row(pdr.with_whole_lines(r, whole), {})['changed'])

    def test_main_moves_them_and_names_them(self):
        export = os.path.join(self.tmp.name, 'export.jsonl.gz')
        with gzip.open(export, 'wt', encoding='utf-8') as f:
            f.write(json.dumps({'exported_at': '2026-12-27T00:00:00Z', 'grades': True}) + '\n')
            for r in (row('aaaa', [self.WHOLE[:400]]), row('bbbb', [self.WHOLE[:400]]), row('cccc', [self.EXACT])):
                f.write(json.dumps(r, separators=(',', ':')) + '\n')
        out, seed = os.path.join(self.tmp.name, 'out'), os.path.join(self.tmp.name, 'seed.sql.gz')
        empty = os.path.join(self.tmp.name, 'cache')
        os.mkdir(empty)
        with open(os.devnull, 'w') as devnull:
            stdout, sys.stdout = sys.stdout, devnull
            try:
                pdr.main(['--export', export, '--report-dir', out, '--seed', seed, '--cache-dir', empty,
                          '--whole-lines', self.lines({'aaaa': [self.WHOLE], 'cccc': [self.EXACT]})])
            finally:
                sys.stdout = stdout
        with gzip.open(seed, 'rt', encoding='utf-8') as f:
            sql = f.read()
        self.assertIn("'aaaa'", sql)
        self.assertIn("'cccc'", sql)
        self.assertNotIn("'bbbb'", sql)
        with open(os.path.join(out, 'report.md'), encoding='utf-8') as f:
            report = f.read()
        self.assertIn("read again from the department's own record (2)", report)
        self.assertIn('stored text may be cut (1)', report)
        self.assertIn('- bbbb ', report)


if __name__ == '__main__':
    unittest.main()
