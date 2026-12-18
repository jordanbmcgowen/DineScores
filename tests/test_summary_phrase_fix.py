"""The finding summaries a phrase was read too widely for (2026-12-18).

Jev's summary options have one phrase for a missing record
('No pest control records') and one for openings ('Gaps/Openings (Risk of
entry)'), and it picked them for lines that are about something else: a
Dallas grease trap report (T Bar M Racquet Club's "52: 19-126.2(c) MISSING
GREASE REPORT" showed as "No pest control records"), a manager's
certificate, a torn cooler gasket, an open dumpster lid.
`summary_phrase_fix` names those lines for what they are, in code, so the
Jev cache and its question set stay as they are.
"""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import dinescores_pipeline as dp  # noqa: E402
import jev_reader as jr  # noqa: E402

PEST = dp.SUMMARY_PEST_RECORDS
GAPS = dp.SUMMARY_GAPS


def judged(summ, haz='none', cat='pest_control', conf=0.95):
    return {'category': {'choice': cat, 'confidence': conf, 'probabilities': {}},
            'hazard': {'choice': haz, 'confidence': conf, 'probabilities': {}},
            'summary': {'choice': summ, 'confidence': conf, 'probabilities': {}}}


class PhraseFixTests(unittest.TestCase):

    def test_other_records_are_not_pest_records(self):
        cases = {
            '52: 19-126.2(c) MISSING GREASE REPORT': 'No grease trap records',
            'Grease trap manifests not available on site': 'No grease trap records',
            'Observed no CFPM certificate on site': 'No certified food manager',
            'No certified food protection manager on duty': 'No certified food manager',
            'CFPMC is not available': 'No certified food manager',
            'PIC unable to provide a FH certificate.': 'No food handler cards',
            'No parasite destruction letter for salmon served raw': 'No parasite destruction records',
            'No written procedures for TPHC': 'No time-as-control records',
            'No employee health policy on site': 'No employee health policy',
            'No vomit and diarrhea clean-up procedure': 'No vomit/diarrhea cleanup plan',
            'Well water testing report not available upon request.': 'Required records missing',
        }
        for text, want in cases.items():
            with self.subTest(text=text):
                self.assertEqual(dp.summary_phrase_fix(PEST, text), want)

    def test_pest_records_stay(self):
        for text in (
            '38: Observed no pest control logs on site.',
            'No exterminator invoice available',
            'Facility does not have a valid contract with a licensed pest control company',
            '38: Observed no est control logs onsite at the time of inspection.',
            'Trap log not kept',
            'Controlling Pests (C): provide current IPM report',
        ):
            with self.subTest(text=text):
                self.assertIsNone(dp.summary_phrase_fix(PEST, text))

    def test_gaps_that_are_something_else(self):
        cases = {
            'Walk-in cooler door gasket torn': 'Door gaskets torn or dirty',
            'Reach-in freezer door seal damaged': 'Door gaskets torn or dirty',
            'Dumpster lid left open': 'Trash bins open or damaged',
            'Outdoor receptacle missing drain plug': 'Trash bins open or damaged',
            'Floor drain cover missing in kitchen': 'Floor drain cover missing or broken',
        }
        for text, want in cases.items():
            with self.subTest(text=text):
                self.assertEqual(dp.summary_phrase_fix(GAPS, text), want)

    def test_real_gaps_stay(self):
        for text in (
            'Observed a gap under the back door',
            '... 1/4 INCH GAP AT REAR EXIT DOOR SWEEP.',
            'Hole in the wall behind the fryer',
            'Rear door propped open allowing entry of pests',
            'Missing weather strip on the delivery door',
        ):
            with self.subTest(text=text):
                self.assertIsNone(dp.summary_phrase_fix(GAPS, text))

    def test_toilet_room_receptacle_is_not_trash(self):
        text = 'Toilet room - clean, receptacle, door self-closing'
        self.assertNotEqual(dp.summary_phrase_fix(GAPS, text), dp.SUMMARY_WASTE)

    def test_other_phrases_untouched(self):
        self.assertIsNone(dp.summary_phrase_fix('Live roaches found', 'grease report missing'))
        self.assertIsNone(dp.summary_phrase_fix(PEST, ''))

    def test_regex_path_uses_the_fix(self):
        self.assertEqual(dp._paraphrase_violation('Freezer door seal torn'),
                         'Door gaskets torn or dirty')
        items = dp.summarize_violations('Walk-in cooler door seal torn')
        self.assertEqual(items[0]['text'], 'Door gaskets torn or dirty')
        self.assertEqual((items[0]['severity'], items[0]['category']), ('INFO', 'Maintenance'))


class DecideTests(unittest.TestCase):

    def test_grease_report_read_as_pest_records(self):
        text = '52: 19-126.2(c) MISSING GREASE REPORT'
        d = jr.decide(text, judged(PEST), use={'hazard', 'summary'})
        self.assertEqual(d['summary'], 'No grease trap records')
        self.assertEqual(d['used']['summary'], 'phrase_guard')
        self.assertEqual((d['summary_severity'], d['summary_category']), ('INFO', 'Documentation'))
        self.assertIn('docs', d['chips'])
        self.assertNotIn('pests', d['chips'])
        self.assertFalse(d['forces_f'])

    def test_pest_records_answer_kept(self):
        text = '38: Observed no pest control logs on site.'
        d = jr.decide(text, judged(PEST), use={'hazard', 'summary'})
        self.assertEqual(d['summary'], PEST)
        self.assertEqual(d['used']['summary'], 'jev')

    def test_gasket_read_as_gap(self):
        text = 'Walk-in cooler door gasket torn'
        d = jr.decide(text, judged(GAPS, cat='equipment_maintenance'), use={'hazard', 'summary'})
        self.assertEqual(d['summary'], 'Door gaskets torn or dirty')
        self.assertEqual((d['summary_severity'], d['summary_category']), ('INFO', 'Maintenance'))

    def test_new_phrases_have_levels(self):
        for phrase in dp.SUMMARY_FIX_LEVELS:
            with self.subTest(phrase=phrase):
                self.assertIn(phrase, jr.SUMMARY_LEVEL_BY_PHRASE)
                self.assertEqual(jr.SUMMARY_LEVEL_BY_PHRASE[phrase], dp.SUMMARY_FIX_LEVELS[phrase])

    def test_jev_options_unchanged(self):
        # the new phrases live in code only: Jev is never offered them, so
        # the cache and the question set version stay valid
        for phrase in dp.SUMMARY_FIX_LEVELS:
            self.assertNotIn(phrase, jr.SUMMARY_PHRASES)

    def test_note_counts_a_guarded_phrase(self):
        d = jr.decide('Grease trap manifests not available', judged(PEST), use={'hazard', 'summary'})
        self.assertEqual(d['used']['summary'], 'phrase_guard')
        self.assertIsNotNone(jr.note_problem(d))


if __name__ == '__main__':
    unittest.main()
