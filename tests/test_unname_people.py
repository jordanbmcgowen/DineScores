#!/usr/bin/env python3
"""People's names come out of inspectors' findings (CLAUDE.md "People's
names"; dinescores_pipeline.py PEOPLE'S NAMES). Every name below is made up.

    python3 -m unittest tests.test_unname_people -v
"""
import gzip
import json
import os
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, REPO)
sys.path.insert(0, os.path.join(REPO, 'scripts'))

import dinescores_pipeline as dp  # noqa: E402
import jev_reader as jr           # noqa: E402

# (stored line, the line shipped)
TAKEN_OUT = [
    ('PIC Marisol stated the cooler was repaired yesterday.', 'PIC stated the cooler was repaired yesterday.'),
    ('Spoke with Marisol about handwashing.', 'Spoke with staff about handwashing.'),
    ('Marisol stated the dish machine is serviced weekly.', 'Staff stated the dish machine is serviced weekly.'),
    ('Food manager certificate for Daniel Okafor expired in May.',
     'Food manager certificate for staff expired in May.'),
    ('Owner, Teodoro, was informed of the correction.', 'Owner was informed of the correction.'),
    ('Inspection conducted by EHS Priya Ramaswamy.', 'Inspection conducted by EHS.'),
    ('Discussed date marking with manager Kwame Mensah.', 'Discussed date marking with manager.'),
    ('Ms. Okonkwo stated the sanitizer was mixed this morning.',
     'Staff stated the sanitizer was mixed this morning.'),
    ('Food handler cards missing for employees: Ana G, Rosa H and Lena P.',
     'Food handler cards missing for employees: [name], [name] and [name].'),
    ('Contact dkowalczyk@county.gov to schedule the follow-up.', 'Contact [email] to schedule the follow-up.'),
    ('PIC Mark stated the hood was cleaned.', 'PIC stated the hood was cleaned.'),
    ('Fire Chief Ana Lopez stated the hood system was tagged.', 'Fire Chief stated the hood system was tagged.'),
    # a list loses every name, the last one first
    ('Training not available for employees. Graciela, Ruth L, Teodoro hired over 60 days ago.',
     'Training not available for employees. Staff hired over 60 days ago.'),
    # a list longer than the passes, and its first entry after 'for'
    ('No proof of training for Graciela, Marisol, Teodoro, Lucinda, Rosalba, Herminia, Eustacia, '
     'Florinda, Clotilde, Benita, Okafor hired more than 60 days ago.',
     'No proof of training for staff hired more than 60 days ago.'),
    ('Training expired for Marisol Okafor, Teodoro K, and Lucinda Mensah.',
     'Training expired for [name], [name], and [name].'),
]

# firms, brands, places, equipment and words: never touched
KEPT = [
    'Garland Oven door gasket is torn.',
    'Bain Marie holding chili at 120F.',
    'Hobart dish machine not reaching 160F at the plate.',
    'Bradford White water heater leaking at the base.',
    'Lincoln Impinger conveyor oven needs cleaning.',
    'Jimmy Dean sausage stored on the floor of the walk-in.',
    'Moved to Santa Ana location; menu unchanged.',
    'Dr Pepper and Mrs Fields cookies stored under the hand sink.',
    'PIC Will discard the food and retrain staff.',
    'Spoke with the person in charge about the hot water.',
    'Received from Sysco on 12/20; invoices on file.',
    'Email foodsafety@county.gov with questions.',
    'Spoke with manager about date marking.',
    'No hot water at the hand sink. Corrected on site.',
    'Captain Morgan rum stored above the prep table.',
    'Spoke with the Fire Marshal about the exit sign.',
    'Reviewed by the Variance Committee in 2025.',
    '13: can of Wei Chuan pineapple stored on the floor.',
    '19: Pad Ka Prao meal contains undercooked egg.',
    'Observed Chicken, Rice, staff did not wash hands.',
]


class UnnameTests(unittest.TestCase):

    def test_names_come_out(self):
        for raw, want in TAKEN_OUT:
            with self.subTest(raw=raw):
                self.assertEqual(dp.unname_people(raw), want)

    def test_everything_else_stays(self):
        for raw in KEPT:
            with self.subTest(raw=raw):
                self.assertEqual(dp.unname_people(raw), raw)

    def test_twice_changes_nothing_more(self):
        for raw, _ in TAKEN_OUT:
            once = dp.unname_people(raw)
            self.assertEqual(dp.unname_people(once), once)

    def test_no_grade_moves(self):
        # the text rules that cap a grade read a line the same without its names
        lines = [
            'PIC Marisol stated she saw live roaches behind the fryer last week.',
            'Observed live cockroaches; spoke with Marisol about pest control.',
            'Sewage backup in the kitchen floor drain; owner Teodoro notified.',
            'Establishment closed by EHS Priya Ramaswamy for no hot water.',
        ] + [raw for raw, _ in TAKEN_OUT]
        for raw in lines:
            new = dp.unname_people(raw)
            with self.subTest(raw=raw):
                self.assertEqual(dp.regex_text_cap(new), dp.regex_text_cap(raw))
                self.assertEqual(dp.has_active_pest_or_sewage(new), dp.has_active_pest_or_sewage(raw))
                self.assertEqual(bool(dp.note_hazard_text(new)), bool(dp.note_hazard_text(raw)))

    def test_not_text(self):
        for v in (None, '', 42, 'no capitals here'):
            self.assertEqual(dp.unname_people(v), v)


class RecordTests(unittest.TestCase):

    def setUp(self):
        jr.TEXT_ALIASES.clear()

    def tearDown(self):
        jr.TEXT_ALIASES.clear()

    def test_records_and_jev_aliases(self):
        raw = 'PIC Marisol stated the cooler was repaired yesterday.'
        recs = [{'source': 'Test County', 'violations': [
            ('temperature', 'core', raw),
            ['general', 'note-core', 'No soap at the hand sink.'],
            {'description': 'Spoke with Marisol about handwashing.'},
        ], '_jev': {'summaries': [{'text': 'Repair', 'verbatim': raw}]}}]
        self.assertEqual(dp.unname_records(recs), 2)
        v = recs[0]['violations']
        self.assertEqual(v[0], ('temperature', 'core', 'PIC stated the cooler was repaired yesterday.'))
        self.assertIsInstance(v[0], tuple)
        self.assertEqual(v[1], ['general', 'note-core', 'No soap at the hand sink.'])
        self.assertEqual(v[2]['description'], 'Spoke with staff about handwashing.')
        self.assertEqual(recs[0]['_jev']['summaries'][0]['verbatim'], 'PIC stated the cooler was repaired yesterday.')
        self.assertEqual(jr.TEXT_ALIASES[jr.normalize_text(v[0][2])], jr.normalize_text(raw))

    def test_jev_keeps_an_answer_read_with_the_name(self):
        raw = 'PIC Marisol stated she saw live roaches behind the fryer last week.'
        new = dp.unname_people(raw)
        self.assertNotEqual(new, raw)
        client = jr.JevClient(api_key='sk-test', open_fn=lambda req, timeout: self.fail('no request'),
                              sleep_fn=lambda s: None)
        cache = jr.JudgmentCache(tempfile.mkdtemp())
        old_key = jr.judgment_key(jr.normalize_text(raw), jr.QUESTION_SET_VERSION, client.model)
        answers = {q: {'c': c, 'p': 0.9} for q, c in (('category', 'pest_control'), ('hazard', 'vermin_observed'),
                                                      ('summary', jr.SUMMARY_NO_MATCH))}
        cache._mem[old_key] = {'k': old_key, 'm': client.model, 'q': jr.QUESTION_SET_VERSION,
                               't': jr.normalize_text(raw), 'n': list(jr.QUESTIONS), 'a': answers}
        reader = jr.JevReader(mode='decide', client=client, cache=cache)
        reader._cache_loaded = True
        jr.alias_text(new, raw)
        res = reader.judge_texts([new])
        self.assertEqual(res[jr.normalize_text(new)]['hazard']['choice'], 'vermin_observed')
        self.assertEqual(reader.stats['lines_unnamed_alias'], 1)
        # stored again under the text without the name, and only that text
        path = reader.flush_cache('test')
        with gzip.open(path, 'rt', encoding='utf-8') as fh:
            stored = [json.loads(line) for line in fh if line.strip()]
        self.assertEqual([r['t'] for r in stored], [jr.normalize_text(new)])
        self.assertNotIn('Marisol', json.dumps(stored))

    def test_summaries_in_data_js_and_d1(self):
        items = [{'text': 'Spoke with Marisol', 'verbatim': 'Spoke with Marisol about handwashing.'}, 'x']
        self.assertEqual(dp.unname_summaries(items), 2)
        self.assertEqual(items[0]['verbatim'], 'Spoke with staff about handwashing.')


class StoredRowTests(unittest.TestCase):

    def test_seed_rows(self):
        import unname_d1
        import d1_apply
        raw = json.dumps([['temperature', 'core', "PIC Marisol stated the cooler's door was repaired; ok."],
                          ['general', 'core', 'No soap.']])
        new, n = unname_d1.unname_lines(raw, dp.unname_people)
        self.assertEqual(n, 1)
        self.assertEqual(new[0][2], "PIC stated the cooler's door was repaired; ok.")
        self.assertEqual(unname_d1.unname_lines(json.dumps([['a', 'b', 'No soap.']]), dp.unname_people), (None, 0))
        self.assertEqual(unname_d1.unname_lines('not json', dp.unname_people), (None, 0))
        sql = (f"UPDATE inspections SET violations = {unname_d1.sql_json(new)} "
               f"WHERE id = {unname_d1.sql_quote('a1')} AND length(violations) = {len(raw)};\n")
        self.assertNotIn('Marisol', sql)
        self.assertEqual(len(d1_apply.split_statements(sql)), 1)


if __name__ == '__main__':
    unittest.main()


class StrictNetTests(unittest.TestCase):
    """The strict net for sources whose inspectors write staff by a first
    name the Census lists lack (made-up names only)."""

    def setUp(self):
        jr.TEXT_ALIASES.clear()

    def tearDown(self):
        jr.TEXT_ALIASES.clear()

    def run_lines(self, source, lines, name='Test Diner', city='Wapakoneta'):
        recs = [{'source': source, 'name': name, 'city': city,
                 'violations': [('general', 'core', t) for t in lines]}]
        dp.unname_records(recs)
        return [v[2] for v in recs[0]['violations']]

    def test_first_names_the_lists_lack(self):
        out = self.run_lines(dp.AGZ_SOURCE, [
            'This was cleaned at the time of inspection by Zorvath. Corrected on site.',
            'Went through the process with Quillon which consists of reheating to 165.',
            'Zorvath and Quillon assisted the inspection.',
            'Inspector forwarded an e-mail from Zebadine at the State Department of Health.'])
        for t in out:
            self.assertNotRegex(t, r'Zorvath|Quillon|Zebadine')
        self.assertEqual(out[2], '[name] and [name] assisted the inspection.')

    def test_first_names_that_are_plain_words(self):
        # made-up sentences; 'flo' and 'peg' are in data/plain_words.txt
        out = self.run_lines(dp.AGZ_SOURCE, [
            'The shelf was cleaned by Flo at the time of inspection.',
            'Peg rail is loose. Wipe the flo valve.',
            'Water sample is due by April.'])
        self.assertEqual(out[0], 'The shelf was cleaned by [name] at the time of inspection.')
        self.assertEqual(out[1], 'Peg rail is loose. Wipe the flo valve.')
        self.assertEqual(out[2], 'Water sample is due by April.')
        out = self.run_lines(dp.AGZ_SOURCE, ['Grill at Chez Flo was cleaned.'], name='Chez Flo')
        self.assertEqual(out, ['Grill at Chez Flo was cleaned.'])

    def test_initials_signing_a_remark_go(self):
        out = self.run_lines(dp.BNE_SOURCE, ['No violations at time of inspection. QZ',
                                             'Discussed date marking with the GM. BCHD will follow up.'])
        self.assertEqual(out, ['No violations at time of inspection.',
                               'Discussed date marking with the GM. BCHD will follow up.'])

    def test_words_that_hold_a_first_name_stay(self):
        lines = ['Precooked Sloppy Joe and taco meat are out of date.',
                 "3717-1-03.2(C) Packaged food: Don't store raw eggs over milk.",
                 'Call the Allen County Department of Health after hours.',
                 'Observed food from a kitchen on 7310 S Anthony Blvd.',
                 'Grill Bain Marie holding sausage at 53F.',
                 'Taylor ham in the prep unit was stored on top of hotel pans.',
                 'Monteray Jack cheese at 59 F.',
                 'CCP inspection: Hoshizaki cooler at 45 F, Traulsen freezer dirty.']
        self.assertEqual(self.run_lines(dp.ALN_SOURCE, lines), lines)

    def test_own_name_stays(self):
        line = "Observed Zorvath's Grill sign over the hand sink."
        self.assertEqual(self.run_lines(dp.SSX_SOURCE, [line], name="Zorvath's Grill", city='Newton'), [line])

    def test_first_name_that_is_a_plain_word_before_a_marked_surname(self):
        # 'Mark' is an ordinary word, so only the surname was marked and the
        # first name stayed beside it (made-up people)
        out = self.run_lines(dp.GCNJ_SOURCE, [
            'The food manager certificate of Mark Zorvath expired in October.',
            'Will Zorvath treat the kitchen this week?',
            'Food from The Zorvath is temped on receipt.',
            'Mark the date on every container.'], city='Deptford')
        self.assertEqual(out[0], 'The food manager certificate of [name] expired in October.')
        self.assertEqual(out[1], 'Will [name] treat the kitchen this week?')
        self.assertEqual(out[2], 'Food from The [name] is temped on receipt.')
        self.assertEqual(out[3], 'Mark the date on every container.')

    def test_other_sources_untouched(self):
        line = 'This was cleaned at the time of inspection by Zorvath.'
        self.assertEqual(self.run_lines('Test County', [line]), [line])

    def test_jev_alias_for_a_changed_line(self):
        raw = 'Zorvath and Quillon assisted the inspection.'
        out = self.run_lines(next(iter(dp.YFS_SOURCES)), [raw])
        self.assertEqual(jr.TEXT_ALIASES[jr.normalize_text(out[0])], jr.normalize_text(raw))

    def test_sources_are_the_five_readers(self):
        self.assertTrue({dp.ALN_SOURCE, dp.BNE_SOURCE, dp.SSX_SOURCE} | dp.AGZ_SOURCES | dp.YFS_SOURCES
                        <= dp.STRICT_NAME_SOURCES)
        # never a first name on the plain list: it would let that name through
        dp._pn_load()
        self.assertFalse({'don', 'jack', 'joe', 'candy', 'wendy', 'taylor', 'mark'} & dp.STRICT_NAME_PLAIN)

    def test_a_surname_that_is_a_word_goes_with_the_first_name_before_it(self):
        # made-up people: 'Beach' and 'Baker' are plain words, so the net kept
        # them after it had marked the first name
        self.assertEqual(dp.strict_unname('The covering manager, Zzyra Beach, said the drain was blocked.'),
                         'The covering manager, [name], said the drain was blocked.')
        self.assertEqual(dp.strict_unname('Spoke with Zzyra Baker. Cooler at 45F.'),
                         'Spoke with [name]. Cooler at 45F.')
        # a street, a town or a firm keeps its last word
        self.assertEqual(dp.strict_unname('Sink at the Zzyra Street door had no soap.'),
                         'Sink at the [name] Street door had no soap.')
        self.assertEqual(dp.strict_unname('Bread from Zzyra Bakery was not labeled.'),
                         'Bread from [name] Bakery was not labeled.')
        # a word that is no surname stays
        self.assertEqual(dp.strict_unname('Observed Zzyra Thermometer reading 45F.'),
                         'Observed [name] Thermometer reading 45F.')
