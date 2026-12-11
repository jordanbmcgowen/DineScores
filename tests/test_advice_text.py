"""The department's standard advice after 'Corrective Actions:' is not a
finding (finding_text, 2026-12-10): it never sets the pests chip, the regex
summary or the pest / sewage text rule. What the inspector wrote after the
label (what was done, a dead mouse seen) still counts. The owner's example: a Mills WY donut
shop's dirty proofer shelves showed the red Pests tile because the advice
under them says "attract insects and rodents"."""
import json
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import dinescores_pipeline as dp   # noqa: E402
import jev_reader as jr            # noqa: E402

FIXTURE = os.path.join(os.path.dirname(__file__), 'fixtures', 'advice_lines.json')
CASES = json.load(open(FIXTURE, encoding='utf-8'))['cases']

# The Mills WY inspection of 2026-10-14 as D1 stores it (line 22 cut at 400
# characters by the old store, inside the advice).
MILLS = [
    '15: Eggs are being stored over ready to eat food in the prep unit. Corrected On Site (COS) '
    'Corrective Actions: Please store food in the following order, which is based on cooking '
    'temperatures: Cooked ready to eat food. Washed produce. Raw beef, pork, fish, and eggs. Raw '
    'ground meat. Raw poultry.',
    '22: Hamburger in the prep unit was 42.4F on the bottom and 46.0F on the top. This was because it '
    'was in a large bag and was over the tops of the pans. Hamburger in the walk-in was over 45F. '
    'Corrected On Site (COS) Corrective Actions: The hamburger was discarded. Do not put large bags in '
    'the unit and keep all food below the tops of the pans.',
    CASES[0]['text'],
    '55: The floor is damaged in front of the fryers. Corrective Actions: Please replace the tile.',
]


class FindingTextTests(unittest.TestCase):
    def test_cases(self):
        for c in CASES:
            with self.subTest(text=c['text'][:60]):
                self.assertEqual(dp.finding_text(c['text']), c['finding'])
                self.assertEqual('pests' in dp.detect_infractions(c['text']), c['pests_chip'])
                self.assertEqual(dp.has_active_pest_or_sewage(c['text']), c['text_f'])
                self.assertEqual(dp.regex_text_cap(c['text']), c['cap'])

    def test_unlabelled_line_unchanged(self):
        line = 'Observed gap under back door; seal to prevent entry of insects and rodents.'
        self.assertEqual(dp.finding_text(line), line)
        self.assertEqual(dp.findings_only(line), line)

    def test_joined_text(self):
        joined = '|||'.join(MILLS)
        self.assertNotIn('pests', dp.detect_infractions(joined))
        self.assertIn('equipment', dp.detect_infractions(joined))
        self.assertEqual(dp.findings_only(joined).count('|||'), 3)
        self.assertNotIn('insects', dp.findings_only(joined))

    def test_summary_reads_the_finding(self):
        sums = dp.summarize_violations(CASES[1]['text'])
        self.assertEqual(sums[0]['text'], 'Gaps/Openings (Risk of entry)')
        self.assertNotEqual(sums[0]['category'], 'Active Hazard')
        # the verbatim shown on tap keeps the whole line
        self.assertIn('Rodent proof', sums[0]['verbatim'])
        sink = dp.summarize_violations(CASES[2]['text'])[0]
        self.assertNotEqual(sink['text'], 'Sewage backup/issue')

    def test_minor_pest_reads_the_finding(self):
        line = ('38: Observed one dead cockroach on a glue board in dry storage. Corrective Actions: '
                'Clean up all evidence of live pest activity.')
        self.assertTrue(dp.pest_finding_is_minor(line))
        self.assertEqual(dp.regex_text_cap(line), 'C')

    def test_named_vermin_outside_advice(self):
        self.assertFalse(jr.names_vermin(CASES[1]['text']))
        self.assertTrue(jr.names_vermin(CASES[3]['text']))

    def test_jev_decide_chips(self):
        # Jev unsure on every question: the regex reads the line, advice left out
        judgment = {'hazard': {'choice': 'conditions_only', 'confidence': 0.59, 'probabilities': {}},
                    'summary': {'choice': 'Floors/Walls dirty or damaged', 'confidence': 0.5, 'probabilities': {}}}
        d = jr.decide(MILLS[2], judgment, use={'hazard', 'summary'})
        self.assertNotIn('pests', d['chips'])
        self.assertFalse(d['forces_f'])
        # a confident hazard still sets the chip from the hazard
        named = {'hazard': {'choice': 'vermin_observed', 'confidence': 0.95, 'probabilities': {}}}
        d = jr.decide(CASES[3]['text'], named, use={'hazard', 'summary'})
        self.assertIn('pests', d['chips'])
        self.assertTrue(d['forces_f'])
        # vermin named only in the advice: Jev's vermin answer is not enough
        d = jr.decide(CASES[1]['text'], named, use={'hazard', 'summary'})
        self.assertEqual(d['used']['hazard'], 'unnamed_vermin')
        self.assertFalse(d['forces_f'])

    def test_frontend_mirror(self):
        # node tests/test_grading.mjs runs the same fixture through the mirror
        with open(os.path.join(os.path.dirname(__file__), '..', 'src', 'grading.js'), encoding='utf-8') as f:
            js = f.read()
        for name in ('ADVICE_LABEL_RE', 'ADVICE_HAZARD_RE', 'ADVICE_RULE_RE', 'ADVICE_IMPERATIVE_RE',
                     'ADVICE_SEEN_RE'):
            self.assertIn(f'const {name} = /' + getattr(dp, name).pattern + '/i;', js)
        self.assertIn('const ADVICE_CONDITION_RE = /' + dp.ADVICE_CONDITION_RE.pattern + '/gi;', js)
        self.assertIn('const ADVICE_SENTENCE_SPLIT_RE = /' + dp.ADVICE_SENTENCE_SPLIT_RE.pattern + '/;', js)
        self.assertIn('export function findingText', js)

    def test_condition_is_not_a_sighting(self):
        line = ('OBSERVED SEVERAL ANTS IN AND AROUND THE SODA NOZZLE. Corrective Actions: REQUIRED CORRECTION: '
                'Their presence shall be eliminated by routinely inspecting the premises for evidence of pests, '
                'using methods, if pests are found, such as trapping devices.')
        self.assertEqual(dp.finding_text(line), 'OBSERVED SEVERAL ANTS IN AND AROUND THE SODA NOZZLE.')

    def test_plan_is_not_a_trapped_pest(self):
        # "possibly placing traps" in the inspector's plan made a live mouse read
        # as trapped (a C); the plan is advice, the mouse an F
        vito = next(c['text'] for c in CASES if 'red coke fridge' in c['text'])
        self.assertFalse(dp.pest_finding_is_minor(vito))
        self.assertEqual(dp.regex_text_cap(vito), 'F')

    def test_inspector_words_after_the_label_stay(self):
        for c in CASES:
            if 'dead mouse was observed' in c['text'] or 'Some mouse droppings' in c['text']:
                self.assertTrue(c['pests_chip'])
                self.assertIsNotNone(dp.regex_text_cap(c['text']))


if __name__ == '__main__':
    unittest.main()
