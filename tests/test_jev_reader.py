#!/usr/bin/env python3
"""Unit tests for jev_reader.py. No network: every HTTP exchange goes through
a scripted fake opener. Run with:  python3 -m unittest tests.test_jev_reader -v
"""
import gzip
import inspect
import io
import json
import logging
import os
import socket
import sys
import tempfile
import unittest
import urllib.error
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import jev_reader as jr          # noqa: E402
import dinescores_pipeline as dp  # noqa: E402

SECRET = 'sk-test-SECRET-0123456789abcdef-DO-NOT-LEAK'

# A door gap the regex misreads ("observed ... vermin"): the standard example
# of an F that Jev removes. (Until 2026-11-03 it was the item-34 title "No
# Evidence of Insect contamination, rodent/other animals: There is a hole or
# gap ...", which the regex no longer reads as evidence: LISTED_PEST_TITLE_RE.)
GOLDEN_GAP = ('INSECTS, RODENTS, & ANIMALS NOT PRESENT: Observed a gap under the back door '
              'large enough for vermin to enter.')
GOLDEN_ROACH = ('INSECTS, RODENTS, & ANIMALS NOT PRESENT: Found live cockroaches in rear '
                'storage room around water heater')
GOLDEN_BACKFLOW = ('Anti-siphonage or back-flow prevention device not provided where required; '
                   'equipment or floor not properly drained; sewage disposal system in disrepair '
                   'or not functioning properly. Condensation or liquid waste improperly disposed of.')


class FakeResponse:
    def __init__(self, status, body, headers=None):
        self.status = status
        self._body = body if isinstance(body, bytes) else json.dumps(body).encode('utf-8')
        self.headers = headers or {}

    def read(self):
        return self._body

    def getcode(self):
        return self.status


def good_answers(n, cat='general_cleanliness', haz='none', summ=jr.SUMMARY_NO_MATCH, conf=0.9,
                 tokens_per_line=1500):
    answers = {}
    for i in range(n):
        for q, choice in (('category', cat), ('hazard', haz), ('summary', summ)):
            answers[f'{q}_{i}'] = {'type': 'choice', 'choice': choice, 'confidence': conf,
                                   'probabilities': {choice: conf, 'other': round(1 - conf, 3)}}
    return {'model': jr.JEV_MODEL, 'answers': answers,
            'usage': {'input_tokens': tokens_per_line * n, 'output_tokens': 12 * n}}


class ScriptedOpener:
    """open_fn replaying outcomes in order; records every request.
    Steps: ('ok', body) | ('http', status, body_bytes) | ('timeout',) |
           ('urlerror', reason) | ('ok_fn', callable(request_body_dict) -> body)."""

    def __init__(self, steps):
        self.steps = list(steps)
        self.requests = []

    def __call__(self, req, timeout):
        self.requests.append(req)
        if not self.steps:
            raise AssertionError('unexpected extra request')
        step = self.steps.pop(0)
        kind = step[0]
        if kind == 'ok':
            return FakeResponse(200, step[1])
        if kind == 'ok_fn':
            body = json.loads(req.data.decode('utf-8'))
            return FakeResponse(200, step[1](body))
        if kind == 'http':
            body = step[2] if isinstance(step[2], bytes) else json.dumps(step[2]).encode()
            raise urllib.error.HTTPError(req.full_url, step[1], 'error', {}, io.BytesIO(body))
        if kind == 'timeout':
            raise socket.timeout('timed out')
        if kind == 'urlerror':
            raise urllib.error.URLError(step[1])
        raise AssertionError(f'bad step {step}')


def make_reader(steps, mode='decide', cache_dir=None, **kw):
    opener = ScriptedOpener(steps)
    client = jr.JevClient(api_key=SECRET, open_fn=opener, sleep_fn=lambda s: None)
    cache = jr.JudgmentCache(cache_dir or tempfile.mkdtemp())
    reader = jr.JevReader(mode=mode, client=client, cache=cache, **kw)
    return reader, opener


class FallbackTests(unittest.TestCase):

    def test_timeout_falls_back_to_regex(self):
        reader, opener = make_reader([('timeout',)] * 10)
        res = reader.judge_texts([GOLDEN_ROACH])
        nt = jr.normalize_text(GOLDEN_ROACH)
        self.assertIsNone(res[nt])
        self.assertEqual(reader.stats['lines_fallback'], 1)
        self.assertIn('JevUnavailable', ''.join(reader.stats['fallback_reasons']))
        # retried MAX_RETRIES times then gave up
        self.assertEqual(len(opener.requests), jr.MAX_RETRIES + 1)
        d = jr.decide(GOLDEN_ROACH, res[nt])
        self.assertEqual(d['used'], {'category': 'regex', 'hazard': 'regex', 'summary': 'regex'})
        self.assertEqual(d['category'], dp.classify_violation(GOLDEN_ROACH)[0])
        self.assertEqual(d['forces_f'], dp.has_active_pest_or_sewage(GOLDEN_ROACH))
        self.assertEqual(d['summary'], dp._paraphrase_violation(GOLDEN_ROACH))
        self.assertEqual(d['chips'], dp.detect_infractions(GOLDEN_ROACH))

    def test_429_then_success(self):
        slept = []
        opener = ScriptedOpener([('http', 429, b'{"error":"rate limited"}'),
                                 ('ok', good_answers(1, cat='pest_control', haz='vermin_observed',
                                                     summ='Live roaches found'))])
        client = jr.JevClient(api_key=SECRET, open_fn=opener, sleep_fn=slept.append)
        reader = jr.JevReader(mode='decide', client=client, cache=jr.JudgmentCache(tempfile.mkdtemp()))
        res = reader.judge_texts([GOLDEN_ROACH])
        j = res[jr.normalize_text(GOLDEN_ROACH)]
        self.assertEqual(j['hazard']['choice'], 'vermin_observed')
        self.assertEqual(len(slept), 1)
        self.assertGreater(slept[0], 0)
        self.assertEqual(reader.stats['requests'], 1)
        self.assertEqual(reader.stats['lines_judged'], 1)
        self.assertEqual(reader.stats['lines_fallback'], 0)

    def test_529_exhausts_retries_then_falls_back(self):
        reader, opener = make_reader([('http', 529, b'overloaded')] * 10)
        res = reader.judge_texts(['Floor dirty under the fryer'])
        self.assertIsNone(list(res.values())[0])
        self.assertEqual(len(opener.requests), jr.MAX_RETRIES + 1)
        self.assertEqual(reader.stats['request_failures'], 1)

    def test_401_disables_jev_for_the_run(self):
        reader, opener = make_reader([('http', 401, b'{"error":"unauthorized"}')])
        res = reader.judge_texts([GOLDEN_GAP, GOLDEN_ROACH])
        self.assertTrue(all(v is None for v in res.values()))
        self.assertEqual(reader.stats['fallback_reasons'].get('auth error (401)'), 2)
        self.assertFalse(reader.active)
        # a second call makes no request at all
        res2 = reader.judge_texts(['Another line about cold holding at 50F'])
        self.assertTrue(all(v is None for v in res2.values()))
        self.assertEqual(len(opener.requests), 1)

    def test_malformed_json_falls_back(self):
        reader, opener = make_reader([('ok', b'this is not json')])
        res = reader.judge_texts([GOLDEN_GAP])
        self.assertIsNone(list(res.values())[0])
        self.assertIn('JevMalformed', ''.join(reader.stats['fallback_reasons']))

    def test_malformed_answer_falls_back_for_that_question_only(self):
        body = good_answers(1, cat='general_cleanliness', haz='conditions_only',
                            summ='Gaps/Openings (Risk of entry)')
        body['answers']['category_0']['choice'] = 'not_a_real_category'
        reader, opener = make_reader([('ok', body)])
        res = reader.judge_texts([GOLDEN_GAP])
        j = res[jr.normalize_text(GOLDEN_GAP)]
        self.assertNotIn('category', j)
        self.assertEqual(j['hazard']['choice'], 'conditions_only')
        d = jr.decide(GOLDEN_GAP, j)
        self.assertEqual(d['used']['category'], 'regex')
        self.assertEqual(d['used']['hazard'], 'jev')
        self.assertFalse(d['forces_f'])          # today's regex says F; Jev's conditions_only wins
        self.assertEqual(reader.stats['fallback_reasons'].get('malformed answer'), 1)

    def test_low_confidence_falls_back(self):
        body = good_answers(1, cat='maintenance', haz='conditions_only',
                            summ='Floors/Walls dirty or damaged', conf=0.2)
        reader, opener = make_reader([('ok', body)])
        res = reader.judge_texts([GOLDEN_GAP])
        d = jr.decide(GOLDEN_GAP, res[jr.normalize_text(GOLDEN_GAP)])
        self.assertEqual(d['used'], {'category': 'regex', 'hazard': 'regex', 'summary': 'regex'})
        self.assertEqual(d['category'], 'pest_control')         # regex
        self.assertTrue(d['forces_f'])                           # regex (title match) stands
        # at the floor, Jev decides in either direction
        body2 = good_answers(1, cat='maintenance', haz='conditions_only',
                             summ='Floors/Walls dirty or damaged', conf=jr.CONFIDENCE_FLOORS['hazard'])
        reader2, _ = make_reader([('ok', body2)])
        res2 = reader2.judge_texts([GOLDEN_GAP])
        d2 = jr.decide(GOLDEN_GAP, res2[jr.normalize_text(GOLDEN_GAP)])
        self.assertEqual(d2['used']['hazard'], 'jev')
        self.assertFalse(d2['forces_f'])

    def test_deadline_in_the_past_asks_nothing(self):
        reader, opener = make_reader([('ok', good_answers(1))], deadline=1.0)
        res = reader.judge_texts([GOLDEN_GAP])
        self.assertIsNone(list(res.values())[0])
        self.assertEqual(len(opener.requests), 0)
        self.assertIn('deadline reached', reader.stats['fallback_reasons'])

    def test_422_splits_the_batch(self):
        def answer_fn(body):
            n = len(body['state'])
            return good_answers(n)
        reader, opener = make_reader([('http', 422, b'{"detail":"too long"}'),
                                      ('ok_fn', answer_fn), ('ok_fn', answer_fn)])
        texts = [f'Observed line number {i} with grease on the floor' for i in range(4)]
        res = reader.judge_texts(texts)
        self.assertTrue(all(v is not None for v in res.values()))
        self.assertEqual(len(opener.requests), 3)
        self.assertEqual(reader.stats['lines_judged'], 4)

    def test_mode_off_makes_no_requests(self):
        reader, opener = make_reader([('ok', good_answers(1))], mode='off')
        self.assertEqual(reader.judge_texts([GOLDEN_GAP]), {})
        self.assertEqual(len(opener.requests), 0)
        # and decide with no judgment is exactly today's reading
        d = jr.decide(GOLDEN_GAP, None)
        self.assertEqual(d['regex']['category'], d['category'])
        self.assertEqual(jr.summarize_violations([GOLDEN_GAP, GOLDEN_ROACH], None),
                         dp.summarize_violations('|||'.join([GOLDEN_GAP, GOLDEN_ROACH])))
        self.assertEqual(jr.detect_infractions([GOLDEN_GAP, GOLDEN_ROACH], None),
                         dp.detect_infractions('|||'.join([GOLDEN_GAP, GOLDEN_ROACH])))


class VerifyAloneTests(unittest.TestCase):

    def test_pest_hazard_from_a_batch_is_reasked_alone_and_the_single_answer_wins(self):
        benign = 'Item 11B: Wiping cloths dirty, not stored properly in sanitizing solutions'
        batch_body = good_answers(2, haz='none')
        batch_body['answers']['hazard_1'] = {'type': 'choice', 'choice': 'vermin_observed', 'confidence': 1.0,
                                             'probabilities': {'vermin_observed': 1.0}}
        single_body = good_answers(1, haz='none', conf=0.9)

        def single_fn(body):
            self.assertEqual(list(body['state']), ['line_0'])
            self.assertEqual(body['state']['line_0'], benign)
            return single_body
        reader, opener = make_reader([('ok_fn', lambda body: batch_body), ('ok_fn', single_fn)])
        res = reader.judge_texts(['Floors soiled under the fryer', benign])
        self.assertEqual(len(opener.requests), 2)
        self.assertEqual(res[jr.normalize_text(benign)]['hazard']['choice'], 'none')
        self.assertEqual(reader.stats['hazard_verified_alone'], 1)
        self.assertEqual(reader.stats['hazard_changed_on_verify'], 1)
        path = reader.flush_cache('t')
        with gzip.open(path, 'rt') as f:
            recs = {json.loads(l)['t']: json.loads(l) for l in f}
        self.assertEqual(recs[benign]['a']['hazard']['c'], 'none')          # the cache holds the verified answer

    def test_none_on_a_text_naming_a_pest_is_reasked_alone(self):
        body = good_answers(2, haz='none')
        single = good_answers(1, haz='vermin_observed')
        reader, opener = make_reader([('ok', body), ('ok', single)])
        res = reader.judge_texts(['Floors soiled under the fryer', GOLDEN_ROACH])
        self.assertEqual(len(opener.requests), 2)
        self.assertEqual(res[jr.normalize_text(GOLDEN_ROACH)]['hazard']['choice'], 'vermin_observed')
        self.assertEqual(res[jr.normalize_text('Floors soiled under the fryer')]['hazard']['choice'], 'none')

    def test_single_line_requests_are_not_reverified(self):
        reader, opener = make_reader([('ok', good_answers(1, haz='vermin_observed'))], lines_per_request=1)
        reader.judge_texts([GOLDEN_ROACH])
        self.assertEqual(len(opener.requests), 1)
        self.assertEqual(reader.stats['hazard_verified_alone'], 0)

    def test_lines_per_request_is_a_cap_even_after_usage_is_measured(self):
        seen = []

        def fn(body):
            seen.append(len(body['state']))
            return good_answers(len(body['state']), tokens_per_line=10)   # tiny usage would allow huge batches
        reader, opener = make_reader([('ok_fn', fn)] * 6, lines_per_request=1)
        reader.judge_texts([f'Floor soiled in area {i}' for i in range(6)])
        self.assertEqual(seen, [1] * 6)
        reader2, _ = make_reader([('ok_fn', fn)] * 6, lines_per_request=2)
        seen.clear()
        reader2.judge_texts([f'Floor soiled in area {i}' for i in range(6)])
        self.assertEqual(seen, [2, 2, 2])

    def test_failed_verification_falls_back_for_that_line_only(self):
        body = good_answers(2, haz='none')
        body['answers']['hazard_1']['choice'] = 'sewage_observed'
        reader, opener = make_reader([('ok', body)] + [('http', 529, b'x')] * 10)
        res = reader.judge_texts(['Floors soiled under the fryer', GOLDEN_BACKFLOW])
        self.assertIsNotNone(res[jr.normalize_text('Floors soiled under the fryer')])
        self.assertIsNone(res[jr.normalize_text(GOLDEN_BACKFLOW)])
        self.assertIn('hazard verification failed', reader.stats['fallback_reasons'])
        self.assertEqual(reader.cache.pending, 1)                              # the unverified line is not cached


class CacheTests(unittest.TestCase):

    def test_cache_hit_makes_zero_requests(self):
        cache_dir = tempfile.mkdtemp()
        reader, opener = make_reader([('ok', good_answers(2, haz='conditions_only'))], cache_dir=cache_dir)
        res = reader.judge_texts([GOLDEN_GAP, '  ' + GOLDEN_BACKFLOW.replace(' ', '  ') + '\n'])
        self.assertEqual(len(opener.requests), 1)
        self.assertEqual(len(res), 2)
        path = reader.flush_cache('test')
        self.assertTrue(path and path.endswith('.jsonl.gz') and os.path.exists(path))
        self.assertIsNone(reader.flush_cache('test'))          # nothing new -> no file

        def boom(req, timeout):
            raise AssertionError('network must not be touched on a cache hit')
        client = jr.JevClient(api_key=SECRET, open_fn=boom)
        reader2 = jr.JevReader(mode='decide', client=client, cache=jr.JudgmentCache(cache_dir))
        res2 = reader2.judge_texts([GOLDEN_GAP, GOLDEN_BACKFLOW])
        self.assertEqual(reader2.stats['lines_cached'], 2)
        self.assertEqual(reader2.stats['requests'], 0)
        for nt, j in res2.items():
            self.assertEqual(j['hazard']['choice'], 'conditions_only')
            self.assertEqual(res[nt]['hazard']['choice'], j['hazard']['choice'])
        # a tool that needs a few lines loads those alone
        keys = [jr.judgment_key(nt) for nt in res]
        one = jr.JudgmentCache(cache_dir).load(only={keys[0]})
        self.assertEqual((len(one), one.get(keys[0]) is not None, one.get(keys[1])), (1, True, None))
        self.assertEqual(one.get(keys[0]), jr.JudgmentCache(cache_dir).load().get(keys[0]))

    def test_key_is_over_model_and_question_set(self):
        k1 = jr.judgment_key('a  b', 'qs1', 'jev-1.13.0')
        self.assertEqual(k1, jr.judgment_key(' a b ', 'qs1', 'jev-1.13.0'))   # normalized
        self.assertNotEqual(k1, jr.judgment_key('a b', 'qs2', 'jev-1.13.0'))  # version bump misses
        self.assertNotEqual(k1, jr.judgment_key('a b', 'qs1', 'jev-1.14.0'))  # model bump misses
        self.assertNotEqual(k1, jr.judgment_key('A b', 'qs1', 'jev-1.13.0'))  # case kept

    def test_cache_file_holds_only_this_runs_new_answers(self):
        cache_dir = tempfile.mkdtemp()
        reader, _ = make_reader([('ok', good_answers(1))], cache_dir=cache_dir)
        reader.judge_texts(['Line one about shelving dust'])
        reader.flush_cache('a')
        reader2, _ = make_reader([('ok', good_answers(1))], cache_dir=cache_dir)
        reader2.judge_texts(['Line one about shelving dust', 'Line two about shelving dust'])
        path = reader2.flush_cache('b')
        with gzip.open(path, 'rt') as f:
            recs = [json.loads(l) for l in f]
        self.assertEqual(len(recs), 1)
        self.assertEqual(recs[0]['t'], 'Line two about shelving dust')
        self.assertEqual(recs[0]['m'], jr.JEV_MODEL)
        self.assertEqual(recs[0]['q'], jr.QUESTION_SET_VERSION)
        self.assertEqual(len(os.listdir(cache_dir)), 2)


class SecrecyTests(unittest.TestCase):

    def test_key_never_appears_in_logs_or_exceptions(self):
        echo = json.dumps({'error': 'bad token', 'you_sent': f'Bearer {SECRET}'}).encode()
        steps = ([('http', 401, echo), ('http', 422, echo)]
                 + [('urlerror', f'proxy said {SECRET}')] * 4      # retried 3x, then JevUnavailable
                 + [('http', 503, echo)] * 4                         # retried 3x, then JevUnavailable
                 + [('http', 418, echo)])                            # unexpected status -> JevError
        opener = ScriptedOpener(steps)
        client = jr.JevClient(api_key=SECRET, open_fn=opener, sleep_fn=lambda s: None, max_retries=3)
        self.assertNotIn(SECRET, repr(client))
        state = {'line_0': 'x'}
        qs = jr.build_questions([0])
        with self.assertLogs('dinescores.jev', level='DEBUG') as cm:
            for expected in (jr.JevAuthError, jr.JevRequestError, jr.JevUnavailable, jr.JevUnavailable, jr.JevError):
                with self.assertRaises(expected) as ctx:
                    client.system_one(state, qs)
                self.assertNotIn(SECRET, str(ctx.exception))
                self.assertNotIn(SECRET, repr(ctx.exception))
            logging.getLogger('dinescores.jev').debug('done')
        self.assertNotIn(SECRET, '\n'.join(cm.output))
        # the header did carry it (sanity: we are testing scrubbing, not absence)
        self.assertEqual(opener.requests[0].get_header('Authorization'), f'Bearer {SECRET}')

    def test_reader_logs_never_carry_the_key_or_request_bodies(self):
        echo = f'{{"detail":"{SECRET}"}}'.encode()
        reader, opener = make_reader([('http', 401, echo)])
        with self.assertLogs('dinescores.jev', level='DEBUG') as cm:
            reader.judge_texts(['Observed mice droppings under the prep table'])
        out = '\n'.join(cm.output) + '\n'.join(reader.summary_lines())
        self.assertNotIn(SECRET, out)
        self.assertNotIn('Observed mice droppings', out)       # request bodies are never logged

    def test_state_holds_only_the_lines(self):
        captured = {}

        def answer_fn(body):
            captured.update(body)
            return good_answers(len(body['state']))
        reader, opener = make_reader([('ok_fn', answer_fn)])
        reader.judge_texts([GOLDEN_GAP, GOLDEN_ROACH])
        self.assertEqual(set(captured['state']), {'line_0', 'line_1'})
        self.assertEqual(sorted(captured['state'].values()), sorted([GOLDEN_GAP, GOLDEN_ROACH]))
        self.assertEqual(captured['model'], jr.JEV_MODEL)
        self.assertEqual(set(captured) , {'model', 'state', 'questions'})
        self.assertEqual(len(captured['questions']), 6)


class MarkerTests(unittest.TestCase):

    def test_explicit_markers(self):
        cases = {
            'Good Repair and Proper Adjustment-Equipment (C): Repair leak under the dish machine.': 'core',
            'Proper Date Marking and Disposition (Pf): Items not date marked.': 'priority_foundation',
            'Proper Cold Holding (P): Milk at 48F.': 'priority',
            '**P** Observed raw chicken stored over lettuce.': 'priority',
            '** PF ** Observed no test strips.': 'priority_foundation',
            'Food contact surfaces; Priority Foundation; cutting boards scored': 'priority_foundation',
            'Floors soiled; Core; clean floors': 'core',
            'Hot holding; Priority; chicken at 120F': 'priority',
        }
        for text, tier in cases.items():
            self.assertEqual(jr.parse_tier_marker(text), tier, text)

    def test_traps_are_not_markers(self):
        for text in ('3717-1-04.8(P) - Violation - Food contact surfaces not clean',
                     '4(P) - Equipment not cleaned at required frequency',
                     '3717-1-06.4(A) - Violation - 4(P) - floors',
                     'Food Protection (A)-(P): raw beef over produce',
                     'Non-Food Contact Surfaces (A)-(P): soiled shelving',
                     'Something (P) with no colon after it',
                     'Vermin present (p) see notes'):
            self.assertIsNone(jr.parse_tier_marker(text), text)

    def test_marker_sets_tier_but_source_tier_wins(self):
        text = 'Good Repair and Proper Adjustment-Equipment (C): Repair leak under the dish machine at the basement level bar.'
        d = jr.decide(text, None)
        self.assertEqual(d['severity'], 'core')
        self.assertEqual(d['tier_from'], 'marker')
        d2 = jr.decide(text, None, source_severity='priority_foundation')
        self.assertEqual(d2['severity'], 'priority_foundation')
        self.assertEqual(d2['tier_from'], 'source')
        # Cincinnati's paragraph letter must not override the category tier
        cin = '4(P) - Food contact surfaces of equipment not cleaned and sanitized at required frequency'
        d3 = jr.decide(cin, None)
        self.assertEqual(d3['tier_from'], 'category')
        self.assertEqual(d3['severity'], dp.SEVERITY_MAP[d3['category']])
        self.assertEqual(jr.classify_violation(cin), dp.classify_violation(cin))


class PolicyTests(unittest.TestCase):

    def judged(self, haz, cat='pest_control', summ=jr.SUMMARY_NO_MATCH, conf=0.95):
        return {'category': {'choice': cat, 'confidence': conf, 'probabilities': {}},
                'hazard': {'choice': haz, 'confidence': conf, 'probabilities': {}},
                'summary': {'choice': summ, 'confidence': conf, 'probabilities': {}}}

    def test_only_policy_hazards_force_an_f(self):
        text = 'INSECTS, RODENTS, & ANIMALS NOT PRESENT: Live roaches under the dish machine. Fruit flies in back area'
        self.assertTrue(jr.decide(text, self.judged('vermin_observed'))['forces_f'])
        self.assertTrue(jr.decide(text, self.judged('sewage_observed'))['forces_f'])
        self.assertFalse(jr.decide(text, self.judged('flies_or_gnats_observed'))['forces_f'])
        self.assertFalse(jr.decide(text, self.judged('conditions_only'))['forces_f'])
        self.assertFalse(jr.decide(text, self.judged('none'))['forces_f'])
        self.assertEqual(jr.F_FORCING_HAZARDS, {'vermin_observed', 'sewage_observed'})
        # pests without a named kind do not force an F by default; the alternative set does
        self.assertFalse(jr.decide(text, self.judged('pests_unspecified'))['forces_f'])
        self.assertTrue(jr.decide(text, self.judged('pests_unspecified'),
                                  forcing=jr.F_FORCING_HAZARDS_WITH_UNSPECIFIED)['forces_f'])
        self.assertTrue(jr.decide(text, self.judged('flies_or_gnats_observed'),
                                  forcing=jr.F_FORCING_HAZARDS_WITH_FLIES)['forces_f'])
        self.assertEqual(jr.decide(text, self.judged('pests_unspecified'))['chips'], ['pests'])
        self.assertEqual(jr.decide(text, self.judged('pests_unspecified'))['summary_severity'], 'CRITICAL')

    def test_a_vermin_f_needs_a_named_vermin(self):
        # Jev has read all of these as vermin_observed; none names a vermin, so
        # today's regex answers them (and the regex gives none of them an F).
        unnamed = [
            '38: 6-501.112 Observed dead cricket under 3 compartment sink area',
            'Floor, walls, ceilings: built,maintained, clean: FOUND SPIDER WEBS ON THE WALLS IN THE SMALL DRY STORAGE ROOM.',
            'Observed dead pill bugs along floors, observed live spiders as well as cob webs behind and inside unused sinks.',
            '28: 7-202.11 OBSERVED WD 30 NEAR MEAT SLICER',
            # the item title names rodents; the observation does not
            '24. No rodents, insects, birds, or animals (MIN): Observed several dead insects (grasshoppers) throughout '
            'the floors and inside traps under equipment.',
            # a generic pest list in a code title names no animal either
            '9: 1. Outer openings are not protected against the entrance of flies, insects, rodents and other pests '
            'OBSERVED DEAD CRICKET IN 4 YEAR OLD ROOM.',
            'Insects & rodents not present; no unauthorized animals 6-501.111; Core; Observed a live spider inside the '
            'cabinet under ice machine at drive thru. Keep the premises free of insects; rodents and other pests.',
            'Outer openings of a FOOD ESTABLISHMENT shall be protected against the entry of insects and rodents. '
            'Observed a spider by the back door.',
        ]
        for text in unnamed:
            d = jr.decide(text, self.judged('vermin_observed'))
            self.assertEqual(d['used']['hazard'], 'unnamed_vermin', text)
            self.assertEqual(d['forces_f'], dp.has_active_pest_or_sewage(text), text)
            self.assertFalse(d['forces_f'], text)
        named = [
            'No rodents, insects, birds, or animals: Rodent droppings observed in the boiler room in the basement.',
            '24. No rodents, insects, birds, or animals (MIN): Observed a dead American Cockroach at the sticky trap '
            'below the cooler. Eliminate the activity of cockroaches from the food facility.',
            '38: 6-501.111 OBSERVED LIVE RAOACH IN THE KITCHEN',                     # misspelled
            'The corner junction of walls behind the cookline have gaps that harboring cockoraches.',
            'Found holes around drain pipes in back area, observed rub markings on pipes in back prep area.',
            'One live nymph observed crawling on floor in front of the door into the back kitchen.',
            'Ant observed under coffee machine and around espresso area.',
            'Inside a bag of opened flour, observed 10+ live weevils crawling on the flour.',
            'Rodents and other pests observed in the kitchen.',                    # one list word: an observation
            'Observed rodents and insects in the dry storage room.',
        ]
        for text in named:
            d = jr.decide(text, self.judged('vermin_observed'))
            self.assertEqual(d['used']['hazard'], 'jev', text)
            self.assertTrue(d['forces_f'], text)
        # an unnamed line the regex itself fails keeps the regex F
        vague = 'No rodents, insects, birds, or animals: Observed Vermin: dead ones on the shelves around the sink.'
        self.assertEqual(jr.decide(vague, self.judged('vermin_observed'))['forces_f'],
                         dp.has_active_pest_or_sewage(vague))
        # the public phrase cannot say roaches when the line names none
        d = jr.decide(unnamed[0], self.judged('vermin_observed', summ='Live roaches found'))
        self.assertNotEqual(d['summary'], 'Live roaches found')
        self.assertEqual(d['used']['summary'], 'hazard_override')
        # other hazards are not affected by the rule
        self.assertFalse(jr.decide(unnamed[0], self.judged('conditions_only'))['forces_f'])
        self.assertTrue(jr.names_vermin('Evidence of mice or live mice present in facility food areas.'))
        self.assertFalse(jr.names_vermin('INSECTS, RODENTS, & ANIMALS NOT PRESENT'))

    def test_adding_an_f_needs_a_higher_bar_than_removing_one(self):
        odor = ('22: 114197, 114201 Sewage odor was observed near the 3 compartment ware washing area '
                'and also from the floor drain by a reach in freezer.')
        self.assertFalse(dp.has_active_pest_or_sewage(odor))
        j = self.judged('sewage_observed', cat='water_sewage', conf=0.68)
        d = jr.decide(odor, j)
        self.assertFalse(d['forces_f'])
        self.assertEqual(d['used']['hazard'], 'regex')
        j70 = self.judged('sewage_observed', cat='water_sewage', conf=jr.F_ADDING_HAZARD_FLOOR)
        self.assertTrue(jr.decide(odor, j70)['forces_f'])
        # removing a regex F still only needs the ordinary floor
        self.assertTrue(dp.has_active_pest_or_sewage(GOLDEN_GAP))
        d2 = jr.decide(GOLDEN_GAP, self.judged('conditions_only', conf=jr.CONFIDENCE_FLOORS['hazard']))
        self.assertEqual(d2['used']['hazard'], 'jev')
        self.assertFalse(d2['forces_f'])
        # and a confident answer that agrees with the regex F is unaffected
        self.assertTrue(jr.decide(GOLDEN_ROACH, self.judged('vermin_observed', conf=0.62))['forces_f'])

    def test_numbered_lines_use_their_own_judgment_for_the_summary(self):
        # Orange County and San Diego number every item; the judgment is cached
        # under the line as stored, and only the display drops the number.
        towel = ("7. Adequate handwashing facilities supplied & accessible (MIN): Observed the paper towel "
                 "dispenser at the men's restroom to be in disrepair. Replace/ repair the dispenser.")
        j = {jr.normalize_text(towel): self.judged('none', cat='personal_hygiene', summ='Hand sink blocked/dirty')}
        items = jr.summarize_violations([towel], j)
        self.assertEqual(items[0]['text'], 'Hand sink blocked/dirty')
        self.assertTrue(items[0]['verbatim'].startswith('Adequate handwashing'))
        # with no judgment the regex phrase is unchanged
        self.assertEqual(jr.summarize_violations([towel], {}), dp.summarize_violations(towel))

    def test_bare_form_titles_get_a_plain_phrase(self):
        none = self.judged('conditions_only', cat='general_cleanliness', summ=jr.SUMMARY_NO_MATCH)
        d = jr.decide('45. Floor, walls and ceilings - built, maintained, clean', none)
        self.assertEqual((d['summary'], d['used']['summary']), ('Floors/Walls dirty or damaged', 'form_title'))
        d = jr.decide('PROPER HOT AND COLD HOLDING TEMPERATURES', none)
        self.assertEqual(d['summary'], 'Food held at unsafe temperature')
        self.assertEqual(d['summary_severity'], 'WARNING')
        # Jev's own confident phrase wins over the table
        cold = self.judged('none', cat='temperature_control', summ='Food not kept cold enough')
        self.assertEqual(jr.decide('Proper hot & cold holding temperatures', cold)['summary'], 'Food not kept cold enough')
        # pest and sewage titles are not in the table; neither is a title with an observation
        self.assertIsNone(jr.form_title_phrase('Sewage & wastewater properly disposed'))
        self.assertIsNone(jr.form_title_phrase('23. No rodents, insects, birds or animals: Vermin'))
        self.assertIsNone(jr.form_title_phrase(
            'Floors Walls and Ceilings-Cleanability (C): No hood sticker on hood above fry unit'))
        self.assertIsNone(jr.form_title_phrase('Proper cold holding temperatures: milk at 48F in the reach-in'))
        for phrase in set(jr.FORM_TITLE_PHRASES.values()):
            self.assertNotIn(phrase, jr.HAZARD_REQUIRED_BY_PHRASE)
        # only on the Jev summary path: shadow or off keeps today's regex phrase
        title = '14. Food contact surfaces clean & sanitized'
        self.assertEqual(jr.decide(title, none, use=set())['used']['summary'], 'regex')
        items = jr.summarize_violations([title], {jr.normalize_text(title): none})
        self.assertEqual(items[0]['text'], 'Dirty food contact surfaces')

    def test_san_francisco_vermin_item_reads_as_an_unnamed_pest_citation(self):
        sf = ('Eliminate the infestation/activity of cockroaches/rodents/flies/vermin from the food facility by '
              'using only approved methods. Remove all evidence of the infestation and thoroughly clean and '
              'sanitize all affected surfaces.')
        j = self.judged('conditions_only', cat='pest_control', summ=jr.SUMMARY_NO_MATCH, conf=0.88)
        d = jr.decide(sf, j)
        self.assertEqual((d['hazard'], d['used']['hazard']), ('pests_unspecified', 'cited_item'))
        self.assertFalse(d['forces_f'])
        self.assertIn('pests', d['chips'])
        self.assertEqual((d['summary'], d['summary_severity']), ('Pests found', 'CRITICAL'))
        # an F only if the unnamed-pest policy is ever switched on
        self.assertTrue(jr.decide(sf, j, forcing=jr.F_FORCING_HAZARDS_WITH_UNSPECIFIED)['forces_f'])
        # the same boilerplate after an observation (Orange County) is still Jev's to read
        self.assertFalse(jr.cited_pest_item('24. No rodents, insects, birds, or animals (MIN): Observed flies. ' + sf))
        # shadow or off: today's regex decides
        self.assertEqual(jr.decide(sf, j, use=set())['used']['hazard'], 'regex')
        items = jr.summarize_violations([sf], {jr.normalize_text(sf): j})
        self.assertEqual((items[0]['text'], items[0]['severity']), ('Pests found', 'CRITICAL'))

    def test_bare_tfer_item_38_and_the_mckinney_placeholder_are_cited_pest_items(self):
        for text in ('38. Insects, rodents, and animals not present',                       # Harris County
                     'Insects, rodents, and animals not present',                           # Georgia (no note), Pima
                     'Pest control item cited on the inspection report; no observation recorded'):  # McKinney
            self.assertEqual(jr.cited_pest_item(text), 'pests_unspecified', text)
        # a title followed by an observation is a different line: whole-line matches only
        self.assertIsNone(jr.cited_pest_item('Insects, rodents, and animals not present: Observed dead roaches under the sink'))
        self.assertIsNone(jr.cited_pest_item('INSECTS, RODENTS, & ANIMALS NOT PRESENT - Comments: Observed mouse droppings'))

    def test_cited_pest_item_titles_keep_their_pest_flag_without_an_f(self):
        title_only = self.judged('conditions_only', cat='pest_control', summ=jr.SUMMARY_NO_MATCH)
        houston_b = ('6-501.111(B) The PREMISES shall be maintained free of insects, rodents, and other pests. '
                     'The presence of insects, rodents, and other pests shall be controlled to eliminate their '
                     'presence on the PREMISES by routinely inspecting the PREMISES for evidence of pests.')
        houston_city = ('Controlling pests, generally. The presence of insects, rodents, and other pests shall be '
                        'controlled to eliminate their presence within the physical facility and its contents and '
                        'on the contiguous land or property under the control of the permit holder by routinely '
                        'inspecting the premises for the evidence of pests.\\r\\n')
        delaware_dead = '6-501.112 Removing Dead or Trapped Birds, Insects, Rodents and other Pest'
        for text in ('NO RODENTS, INSECTS, BIRDS, OR ANIMALS',               # LA County
                     'NO INSECTS, RODENTS, BIRDS OR ANIMALS PRESENT',        # LA County
                     '23. No rodents, insects, birds or animals: Vermin',    # San Diego
                     '22. No rodents, insects, birds or animals',            # San Diego, older form
                     'No rodents, insects, birds, or animals',               # Santa Clara, bare
                     delaware_dead, houston_b, houston_city):
            d = jr.decide(text, title_only)
            self.assertEqual((d['hazard'], d['used']['hazard']), ('pests_unspecified', 'cited_item'), text)
            self.assertFalse(d['forces_f'], text)
            self.assertEqual(d['chips'], ['pests'], text)
            self.assertEqual((d['summary'], d['summary_severity']), ('Pests found', 'CRITICAL'), text)
        # the regex used to read "Dead ... Rodents" in Delaware's bare title as an F; a title is not an
        # observation, and the pipeline's DEAD_PEST_TITLE_RE now drops the dead-pest list before the
        # evidence match (a finding written after the title still forces one)
        self.assertFalse(jr.regex_reading(delaware_dead)['forces_f'])
        self.assertTrue(jr.regex_reading(delaware_dead + ' Observed dead roaches under the sink.')['forces_f'])
        # the phrase follows the citation even when Jev picked another one
        gaps = self.judged('conditions_only', cat='pest_control', summ='Gaps/Openings (Risk of entry)')
        self.assertEqual(jr.decide('6-501.111 Controlling Pests', gaps)['summary'], 'Pests found')

        nyc = ('Filth flies or food/refuse/sewage associated with (FRSA) flies or other nuisance pests in '
               'establishment\u2019s food and/or non-food areas. FRSA flies include house flies, blow flies, '
               'bottle flies, flesh flies, drain flies, Phorid flies and fruit flies.')
        d = jr.decide(nyc, self.judged('conditions_only', summ='Flies/Gnats present', conf=0.7))
        self.assertEqual((d['hazard'], d['used']['hazard']), ('flies_or_gnats_observed', 'cited_item'))
        self.assertFalse(d['forces_f'])
        self.assertEqual(d['chips'], ['pests'])
        self.assertEqual((d['summary'], d['summary_severity']), ('Flies/Gnats present', 'CRITICAL'))

        # a title followed by an observation, and items also cited for other reasons, stay with Jev
        roach = ('6.4(L) - Removing Dead or Trapped Pests The operator failed to remove dead pest(s) in a timely '
                 'manner. Observed several dead cockroaches within basement. They must be removed.')
        for text in ('No rodents, insects, birds, or animals: 5+ flies observed in the kitchen area.',
                     'INSECTS, RODENTS, & ANIMALS NOT PRESENT: OBSERVED 1/4 INCH GAP AT REAR EXIT DOOR SWEEP.',
                     '6-501.111(D) The PREMISES shall be maintained free of insects, rodents, and other pests. '
                     'The presence of insects, rodents, and other pests shall be controlled to eliminate their '
                     'presence on the PREMISES by eliminating harborage conditions.',
                     'Effective pest control measures. Animals restricted as required.',
                     'Insects, rodents, animals not present; entrance controlled', roach):
            self.assertIsNone(jr.cited_pest_item(text), text)
        d = jr.decide(roach, self.judged('vermin_observed'))
        self.assertEqual((d['used']['hazard'], d['forces_f']), ('jev', True))

    def test_points_and_cutoffs_are_untouched(self):
        # Jev output never reaches calc_risk_score: it gets (cat, sev, text) tuples
        vio = [jr.classify_violation(GOLDEN_GAP, {jr.normalize_text(GOLDEN_GAP): self.judged('conditions_only')}),
               jr.classify_violation('Milk at 48F in reach-in', {jr.normalize_text('Milk at 48F in reach-in'):
                                                                  self.judged('none', cat='temperature_control')})]
        score, pv, pfv, cv = dp.calc_risk_score(vio)
        self.assertEqual((score, pv, pfv, cv), (100 - 5 - 1, 1, 0, 1))
        self.assertEqual(dp.calculate_vetted_grade(94), 'A')
        self.assertEqual(dp.calculate_vetted_grade(69), 'F')

    def test_pest_or_sewage_phrase_needs_its_hazard(self):
        backflow = GOLDEN_BACKFLOW
        # Jev's own summary says sewage but its hazard (confident) says conditions_only -> truncation
        j = self.judged('conditions_only', cat='water_sewage', summ='Sewage backup/issue')
        d = jr.decide(backflow, j)
        self.assertEqual(d['summary'], backflow[:45] + '...')
        self.assertEqual(d['used']['summary'], 'hazard_override')
        # summary below floor -> regex fallback says "Sewage backup/issue" -> still overridden
        j2 = self.judged('conditions_only', cat='water_sewage', summ='Sewage backup/issue')
        j2['summary']['confidence'] = 0.1
        d2 = jr.decide(backflow, j2)
        self.assertNotEqual(d2['summary'], 'Sewage backup/issue')
        self.assertEqual(d2['used']['summary'], 'hazard_override')
        # hazard not confident -> no override, regex phrase stands
        j3 = dict(j2); j3['hazard'] = {'choice': 'conditions_only', 'confidence': 0.2, 'probabilities': {}}
        self.assertEqual(jr.decide(backflow, j3)['summary'], 'Sewage backup/issue')
        # matching hazard keeps the phrase
        j4 = self.judged('vermin_observed', summ='Live roaches found')
        self.assertEqual(jr.decide(GOLDEN_ROACH, j4)['summary'], 'Live roaches found')

    def test_summary_none_of_these_keeps_truncation(self):
        long_text = 'x' * 120
        d = jr.decide(long_text, self.judged('none', cat='unclassified'))
        self.assertEqual(d['summary'], long_text[:45] + '...')
        self.assertEqual(d['used']['summary'], 'jev')

    def test_summaries_and_chips_from_code_maps(self):
        j = {jr.normalize_text(GOLDEN_GAP): self.judged('conditions_only', summ='Gaps/Openings (Risk of entry)'),
             jr.normalize_text(GOLDEN_ROACH): self.judged('vermin_observed', summ='Live roaches found')}
        items = jr.summarize_violations([GOLDEN_GAP, GOLDEN_ROACH], j)
        self.assertEqual([s['text'] for s in items], ['Roaches found', 'Gaps/Openings (Risk of entry)'])
        self.assertEqual(items[0]['severity'], 'CRITICAL')
        self.assertEqual(items[1]['category'], 'Structural Risk')
        self.assertEqual(set(items[0]), {'text', 'verbatim', 'severity', 'category'})
        self.assertEqual(jr.detect_infractions([GOLDEN_GAP], j), ['equipment'])
        self.assertEqual(jr.detect_infractions([GOLDEN_ROACH], j), ['pests'])
        self.assertTrue(jr.has_active_pest_or_sewage([GOLDEN_GAP, GOLDEN_ROACH], j))
        self.assertFalse(jr.has_active_pest_or_sewage([GOLDEN_GAP], j))
        ware = 'WAREWASHING AND SANITIZING PROCEDURES'
        jw = {jr.normalize_text(ware): self.judged('none', cat='equipment_utensils')}
        self.assertEqual(jr.detect_infractions([ware], jw), ['equipment'])   # no hygiene chip


class PurityTests(unittest.TestCase):

    def test_scoring_makes_no_requests(self):
        def boom(*a, **k):
            raise AssertionError('network touched')
        saved = (urllib.request.urlopen, socket.create_connection, socket.socket.connect)
        urllib.request.urlopen = boom
        socket.create_connection = boom
        socket.socket.connect = boom
        try:
            score, pv, pfv, cv = dp.calc_risk_score([('pest_control', 'core', GOLDEN_ROACH),
                                                     ('temperature_control', 'priority', 'milk 48F')])
            self.assertEqual(score, 94)
            self.assertEqual(dp.calculate_vetted_grade(94, GOLDEN_ROACH), 'F')
            self.assertEqual(dp.calculate_vetted_grade(94, GOLDEN_GAP), 'F')   # today's title misfire
            self.assertEqual(dp.calculate_vetted_grade(94, 'floor dirty'), 'A')
            j = {'hazard': {'choice': 'conditions_only', 'confidence': 1.0, 'probabilities': {}}}
            self.assertFalse(jr.decide(GOLDEN_GAP, j)['forces_f'])
            jr.classify_violation(GOLDEN_GAP, {jr.normalize_text(GOLDEN_GAP): j})
            jr.summarize_violations([GOLDEN_GAP], {jr.normalize_text(GOLDEN_GAP): j})
        finally:
            urllib.request.urlopen, socket.create_connection, socket.socket.connect = saved

    def test_scoring_source_has_no_network_code(self):
        for fn in (dp.calc_risk_score, dp.calculate_vetted_grade, dp.has_active_pest_or_sewage,
                   jr.decide, jr.classify_violation, jr.summarize_violations, jr.detect_infractions,
                   jr.has_active_pest_or_sewage):
            src = inspect.getsource(fn)
            for token in ('urlopen', 'requests.', 'system_one', 'JevClient', 'socket'):
                self.assertNotIn(token, src, f'{fn.__name__} contains {token}')

    def test_question_set_is_versioned(self):
        # Any wording change to the questions must come with a QUESTION_SET_VERSION
        # bump (the cache key depends on it). Update BOTH values here when you bump.
        self.assertEqual(jr.QUESTION_SET_VERSION, jr.PINNED_QUESTION_SET_VERSION)
        self.assertEqual(jr.question_set_fingerprint(), jr.PINNED_QUESTION_SET_FINGERPRINT,
                         'the question wording changed: bump QUESTION_SET_VERSION and re-pin the fingerprint')
        self.assertEqual(jr.JEV_MODEL, 'jev-1.13.0')

    def test_options_match_the_pipeline(self):
        self.assertEqual(jr.category_options(), list(dp.VIOLATION_CATEGORIES) + ['unclassified'])
        self.assertEqual(len(jr.SUMMARY_PHRASES), 27)
        src = inspect.getsource(dp._paraphrase_violation_raw)
        for phrase in jr.SUMMARY_PHRASES:
            self.assertIn(f'return "{phrase}"', src, phrase)
        qs = jr.build_questions([3])
        self.assertEqual(set(qs), {'category_3', 'hazard_3', 'summary_3'})
        for q in qs.values():
            self.assertIn('`line_3`', q['instructions']['question'])
        self.assertEqual(set(qs['hazard_3']['criteria']), set(jr.HAZARD_OPTIONS))
        self.assertIn(jr.SUMMARY_NO_MATCH, qs['summary_3']['criteria'])


class ModeTests(unittest.TestCase):

    def test_mode_and_decide_parsing(self):
        self.assertEqual(jr.jev_mode({}), 'off')
        self.assertEqual(jr.jev_mode({'JEV_MODE': 'Shadow'}), 'shadow')
        self.assertEqual(jr.jev_mode({'JEV_MODE': 'bogus'}), 'off')
        self.assertEqual(jr.decide_questions({}), {'category', 'hazard', 'summary'})
        self.assertEqual(jr.decide_questions({'JEV_DECIDE': 'hazard, summary'}), {'hazard', 'summary'})
        self.assertEqual(jr.decide_questions({'JEV_DECIDE': 'hazard,bogus'}), {'hazard'})

    def test_from_env_without_key_is_inactive(self):
        reader = jr.JevReader.from_env({'JEV_MODE': 'decide', 'TYPESAFE_API_KEY': ''},
                                       cache_dir=tempfile.mkdtemp())
        self.assertFalse(reader.active)
        self.assertEqual(reader.judge_texts([GOLDEN_GAP]), {jr.normalize_text(GOLDEN_GAP): None})

    def test_shadow_use_set_keeps_regex_decisions(self):
        j = {'hazard': {'choice': 'conditions_only', 'confidence': 1.0, 'probabilities': {}}}
        d = jr.decide(GOLDEN_GAP, j, use=set())
        self.assertTrue(d['forces_f'])             # regex still decides
        self.assertEqual(d['jev']['hazard']['choice'], 'conditions_only')   # but the shadow answer is visible
        d2 = jr.decide(GOLDEN_GAP, j, use={'hazard'})
        self.assertFalse(d2['forces_f'])


def asked_answers(choices=None, conf=0.9):
    """A fake /systemone that answers exactly the questions in the request,
    and records which were asked. choices: {question: choice}."""
    choices = dict({'category': 'general_cleanliness', 'hazard': 'none',
                    'summary': jr.SUMMARY_NO_MATCH}, **(choices or {}))
    seen = []

    def fn(body):
        seen.append(sorted(body['questions']))
        answers = {}
        for name in body['questions']:
            q = name.split('_')[0]
            answers[name] = {'type': 'choice', 'choice': choices[q], 'confidence': conf,
                             'probabilities': {choices[q]: conf}}
        return {'model': jr.JEV_MODEL, 'answers': answers,
                'usage': {'input_tokens': 900 * len(body['questions']), 'output_tokens': 5}}
    return fn, seen


FLOOR = 'Floors soiled under the fryer and behind the cook line'


class CostTests(unittest.TestCase):
    """The questions a decide-mode run asks (2026-12-06): only the decided
    ones, and the hazard question only on a line that could be about pests
    or sewage. The wording, the cache key and the answers do not change."""

    def env_reader(self, steps, **env):
        opener = ScriptedOpener(steps)
        base = {'JEV_MODE': 'decide', 'JEV_DECIDE': 'hazard,summary', 'TYPESAFE_API_KEY': SECRET}
        base.update(env)
        reader = jr.JevReader.from_env(base, cache_dir=tempfile.mkdtemp())
        reader.client = jr.JevClient(api_key=SECRET, open_fn=opener, sleep_fn=lambda s: None)
        return reader, opener

    def test_decide_mode_asks_only_the_decided_questions(self):
        fn, seen = asked_answers({'hazard': 'conditions_only', 'summary': 'Gaps/Openings (Risk of entry)'})
        reader, _ = self.env_reader([('ok_fn', fn)])
        res = reader.judge_texts([GOLDEN_GAP])
        self.assertEqual(seen, [['hazard_0', 'summary_0']])
        j = res[jr.normalize_text(GOLDEN_GAP)]
        self.assertEqual(set(j), {'hazard', 'summary'})
        d = jr.decide(GOLDEN_GAP, j, use={'hazard', 'summary'})
        self.assertFalse(d['forces_f'])
        self.assertEqual(d['used']['category'], 'regex')

    def test_hazard_is_not_asked_of_a_line_with_no_pest_or_sewage_word(self):
        fn, seen = asked_answers({'hazard': 'conditions_only', 'summary': 'Floors/Walls dirty or damaged'})
        reader, _ = self.env_reader([('ok_fn', fn)])
        res = reader.judge_texts([FLOOR, GOLDEN_GAP])
        self.assertEqual(seen, [['hazard_1', 'summary_0', 'summary_1']])
        self.assertEqual(reader.stats['hazard_not_asked'], 1)
        self.assertEqual(reader.stats['questions_asked'], {'category': 0, 'hazard': 1, 'summary': 2})
        d = jr.decide(FLOOR, res[jr.normalize_text(FLOOR)], use={'hazard', 'summary'})
        self.assertEqual(d['used']['hazard'], 'not_asked')     # read as no hazard
        self.assertEqual(d['hazard'], 'none')
        self.assertFalse(d['forces_f'])
        self.assertEqual(d['summary'], 'Floors/Walls dirty or damaged')
        self.assertTrue(any('hazard not asked' in l for l in reader.summary_lines()))

    def test_the_gate_can_be_switched_off(self):
        fn, seen = asked_answers()
        reader, _ = self.env_reader([('ok_fn', fn)], JEV_HAZARD_GATE='off')
        reader.judge_texts([FLOOR])
        self.assertEqual(seen, [['hazard_0', 'summary_0']])

    def test_shadow_mode_still_asks_all_three(self):
        reader = jr.JevReader.from_env({'JEV_MODE': 'shadow', 'TYPESAFE_API_KEY': SECRET},
                                       cache_dir=tempfile.mkdtemp())
        self.assertEqual(reader.questions_for(FLOOR), ('category', 'hazard', 'summary'))

    def test_gate_reads_every_hazard_word(self):
        for text in (GOLDEN_GAP, GOLDEN_ROACH, GOLDEN_BACKFLOW, 'Fruit flies near the bar sink',
                     'Mouse droppings on the dry storage shelf', 'Floor drain backed up in the kitchen',
                     'Door sweep missing on rear exit', 'Raid can stored over prep table',
                     'Glue boards with dead insects behind the oven', 'Sewage odor at the floor sink',
                     'Ants on the window sill', 'Live cockroach under dish machine'):
            self.assertTrue(jr.hazard_question_applies(text), text)
        for text in (FLOOR, 'Cold holding: milk at 48F in the reach-in cooler',
                     'Employee without hair restraint', 'No sanitizer test strips'):
            self.assertFalse(jr.hazard_question_applies(text), text)
        # every word the hazard criteria build an answer on, and every word the
        # verification re-ask looks for, opens the gate
        for word in ('roach', 'rodent', 'mice', 'rats', 'droppings', 'infestation', 'maggots', 'larvae',
                     'vermin', 'flies', 'gnats', 'ants', 'sewage', 'sewer', 'septic', 'insects', 'pests',
                     'bugs', 'weevils', 'gnaw marks', 'burrows', 'nesting', 'harborage', 'bait', 'poison',
                     'glue boards', 'traps', 'fly strips', 'backflow', 'air gap', 'grey water', 'drain',
                     'toilet', 'gaps', 'holes', 'openings', 'screens', 'door sweeps', 'pesticide'):
            self.assertTrue(jr.hazard_question_applies(f'Observed {word} in the kitchen'), word)
            if jr.STRONG_HAZARD_WORD_RE.search(word):
                self.assertTrue(jr.HAZARD_GATE_RE.search(word))

    def test_a_cached_line_with_all_three_answers_is_not_asked_again(self):
        cache_dir = tempfile.mkdtemp()
        key = jr.judgment_key(GOLDEN_ROACH)
        legacy = {'k': key, 'm': jr.JEV_MODEL, 'q': jr.QUESTION_SET_VERSION, 't': GOLDEN_ROACH,
                  'a': {'category': {'c': 'pest_control', 'p': 0.9, 'pr': {}},
                        'hazard': {'c': 'vermin_observed', 'p': 0.95, 'pr': {}},
                        'summary': {'c': 'Live roaches found', 'p': 0.9, 'pr': {}}}}
        with gzip.open(os.path.join(cache_dir, 'jev_old.jsonl.gz'), 'wt') as f:
            f.write(json.dumps(legacy) + '\n')
        reader = jr.JevReader.from_env({'JEV_MODE': 'decide', 'JEV_DECIDE': 'hazard,summary',
                                        'TYPESAFE_API_KEY': SECRET}, cache_dir=cache_dir)
        reader.client = jr.JevClient(api_key=SECRET, open_fn=ScriptedOpener([]), sleep_fn=lambda s: None)
        res = reader.judge_texts([GOLDEN_ROACH])
        self.assertEqual(res[jr.normalize_text(GOLDEN_ROACH)]['hazard']['choice'], 'vermin_observed')
        self.assertEqual(reader.stats['lines_cached'], 1)

    def test_a_line_asked_without_hazard_is_asked_only_hazard_later(self):
        cache_dir = tempfile.mkdtemp()
        fn, seen = asked_answers({'summary': 'Floors/Walls dirty or damaged'})
        reader = jr.JevReader.from_env({'JEV_MODE': 'decide', 'JEV_DECIDE': 'hazard,summary',
                                        'TYPESAFE_API_KEY': SECRET}, cache_dir=cache_dir)
        reader.client = jr.JevClient(api_key=SECRET, open_fn=ScriptedOpener([('ok_fn', fn)]),
                                     sleep_fn=lambda s: None)
        reader.judge_texts([FLOOR])
        reader.flush_cache('first')
        # a later run with the gate off (or a wider gate) asks the hazard alone
        # and keeps the summary it already has
        fn2, seen2 = asked_answers({'hazard': 'none', 'summary': 'Plumbing leaks'})
        reader2 = jr.JevReader.from_env({'JEV_MODE': 'decide', 'JEV_DECIDE': 'hazard,summary',
                                         'TYPESAFE_API_KEY': SECRET, 'JEV_HAZARD_GATE': 'off'},
                                        cache_dir=cache_dir)
        reader2.client = jr.JevClient(api_key=SECRET, open_fn=ScriptedOpener([('ok_fn', fn2)]),
                                      sleep_fn=lambda s: None)
        res = reader2.judge_texts([FLOOR])
        self.assertEqual(seen2, [['hazard_0']])
        j = res[jr.normalize_text(FLOOR)]
        self.assertEqual((j['hazard']['choice'], j['summary']['choice']), ('none', 'Floors/Walls dirty or damaged'))
        path = reader2.flush_cache('second')
        with gzip.open(path, 'rt') as f:
            rec = json.loads(f.readline())
        self.assertEqual(rec['n'], ['hazard', 'summary'])
        self.assertEqual(set(rec['a']), {'hazard', 'summary'})
        # and a third run asks nothing
        reader3 = jr.JevReader.from_env({'JEV_MODE': 'decide', 'JEV_DECIDE': 'hazard,summary',
                                         'TYPESAFE_API_KEY': SECRET, 'JEV_HAZARD_GATE': 'off'},
                                        cache_dir=cache_dir)
        reader3.client = jr.JevClient(api_key=SECRET, open_fn=ScriptedOpener([]), sleep_fn=lambda s: None)
        reader3.judge_texts([FLOOR])
        self.assertEqual(reader3.stats['lines_cached'], 1)

    def test_a_malformed_answer_is_not_reasked_every_run(self):
        cache_dir = tempfile.mkdtemp()
        fn, _ = asked_answers({'hazard': 'not-an-option', 'summary': 'Live roaches found'})
        reader, _ = self.env_reader([('ok_fn', fn)])
        reader.cache = jr.JudgmentCache(cache_dir)
        reader.judge_texts(['Live cockroach under dish machine'])
        reader.flush_cache('t')
        reader2 = jr.JevReader.from_env({'JEV_MODE': 'decide', 'JEV_DECIDE': 'hazard,summary',
                                         'TYPESAFE_API_KEY': SECRET}, cache_dir=cache_dir)
        reader2.client = jr.JevClient(api_key=SECRET, open_fn=ScriptedOpener([]), sleep_fn=lambda s: None)
        reader2.judge_texts(['Live cockroach under dish machine'])
        self.assertEqual(reader2.stats['lines_cached'], 1)

    def test_verification_asks_the_same_questions_alone(self):
        fn, seen = asked_answers({'hazard': 'vermin_observed', 'summary': 'Live roaches found'})
        reader, _ = self.env_reader([('ok_fn', fn), ('ok_fn', fn)])
        reader.judge_texts([GOLDEN_ROACH, 'Mouse droppings on the dry storage shelf'])
        self.assertEqual(seen[0], ['hazard_0', 'hazard_1', 'summary_0', 'summary_1'])
        self.assertEqual(seen[1], ['hazard_0', 'summary_0'])      # no category on the re-ask either

    def test_wording_and_cache_key_are_unchanged(self):
        self.assertEqual(jr.question_set_fingerprint(), jr.PINNED_QUESTION_SET_FINGERPRINT)
        both = jr.build_questions([2])
        part = jr.build_questions([2], {2: ('summary', 'hazard')})
        self.assertEqual(set(part), {'hazard_2', 'summary_2'})
        self.assertEqual(part['hazard_2'], both['hazard_2'])
        self.assertEqual(part['summary_2'], both['summary_2'])


GAP = GOLDEN_GAP      # "...: Observed a gap under the back door large enough for vermin to enter.": the regex forces an F
ROACH = GOLDEN_ROACH
COLD = 'PROPER COLD HOLDING TEMPERATURES: OBSERVED MILK AT 48F IN THE REACH-IN COOLER.'
SHELVES = 'NON-FOOD/FOOD CONTACT SURFACES CLEAN: shelves inside prep cooler not clean, food debris noted.'

# text -> (category, hazard, summary) Jev answers used by the pass tests
ANSWERS = {
    GAP: ('pest_control', 'conditions_only', 'Gaps/Openings (Risk of entry)'),
    ROACH: ('pest_control', 'vermin_observed', 'Live roaches found'),
    COLD: ('temperature_control', 'none', 'Food not kept cold enough'),
    SHELVES: ('general_cleanliness', 'none', 'Dirty equipment surfaces'),
}


def answers_by_text(body):
    answers = {}
    for key, text in body['state'].items():
        i = key.split('_')[1]
        cat, haz, summ = ANSWERS.get(text, ('unclassified', 'none', jr.SUMMARY_NO_MATCH))
        for q, choice in (('category', cat), ('hazard', haz), ('summary', summ)):
            answers[f'{q}_{i}'] = {'type': 'choice', 'choice': choice, 'confidence': 0.95,
                                   'probabilities': {choice: 0.96}}
    return {'model': jr.JEV_MODEL, 'answers': answers,
            'usage': {'input_tokens': 1000 * len(body['state']), 'output_tokens': 10}}


def pass_reader(mode='decide', decide=None, cache_dir=None):
    opener = ScriptedOpener([('ok_fn', answers_by_text)] * 50)
    client = jr.JevClient(api_key=SECRET, open_fn=opener, sleep_fn=lambda s: None)
    reader = jr.JevReader(mode=mode, client=client, cache=jr.JudgmentCache(cache_dir or tempfile.mkdtemp()),
                          decide=decide)
    return reader, opener


def chicago_record():
    # today's regex: GAP -> pest_control/core but the title forces an F; COLD is
    # temperature_control/priority; SHELVES is food_handling/priority_foundation
    vio = [list(dp.classify_violation(GAP)), list(dp.classify_violation(COLD)), list(dp.classify_violation(SHELVES))]
    score = dp.calc_risk_score([tuple(v) for v in vio])[0]
    return {'name': 'Test', 'address': '1 Main', 'city': 'Chicago', 'state': 'IL', 'source': 'Chicago Open Data',
            'inspection_date': '2026-10-01', 'original_score': None, 'risk_score': score, 'violations': vio,
            'priority_violations': 1, 'priority_foundation_violations': 1, 'core_violations': 1, 'total_violations': 3}


class PipelinePassTests(unittest.TestCase):

    def test_hazard_and_summary_decide_without_touching_tiers_or_scores(self):
        rec = chicago_record()
        before = [list(v) for v in rec['violations']]
        score_before = rec['risk_score']
        reader, opener = pass_reader(decide={'hazard', 'summary'})
        stats = jr.apply_to_inspections([rec], reader)
        self.assertEqual(stats['decide'], ['hazard', 'summary'])
        self.assertEqual(rec['violations'], before)              # category stays shadow: no re-tiering
        self.assertEqual(rec['risk_score'], score_before)
        self.assertIs(rec['_jev']['forces_f'], False)             # the door gap no longer forces an F
        self.assertEqual([s['text'] for s in rec['_jev']['summaries']],
                         ['Food not kept cold enough', 'Gaps/Openings (Risk of entry)', 'Dirty equipment surfaces'])
        self.assertEqual(rec['_jev']['chips'], ['temp', 'equipment'])
        self.assertEqual(stats['decisions']['hazard'], {'jev': 3, 'regex': 0})
        self.assertEqual(stats['decisions']['category'], {'jev': 0, 'regex': 0})
        self.assertEqual(stats['f_vs_regex'], {'agree': 0, 'regex_only': 1, 'jev_only': 0})
        self.assertEqual(stats['rescored_records'], 0)

    def test_category_moves_points_only_where_the_source_computes_its_score(self):
        chi = chicago_record()
        boston = {'source': 'Boston Open Data', 'original_score': None, 'city': 'Boston',
                  'violations': [['maintenance', 'core', SHELVES]], 'risk_score': 99}
        dallas = {'source': 'Dallas Health Dept', 'original_score': 92, 'city': 'Dallas',
                  'violations': [list(dp.classify_violation(SHELVES))], 'risk_score': 92}
        reader, opener = pass_reader(decide={'category', 'hazard', 'summary'})
        stats = jr.apply_to_inspections([chi, boston, dallas], reader)
        # Chicago (computed, bounded): SHELVES food_handling/PF -> general_cleanliness, floored at PF
        shelves = [v for v in chi['violations'] if v[2] == SHELVES][0]
        self.assertEqual(shelves[:2], ['general_cleanliness', 'priority_foundation'])
        cold = [v for v in chi['violations'] if v[2] == COLD][0]
        self.assertEqual(cold[:2], ['temperature_control', 'priority'])
        gap = [v for v in chi['violations'] if v[2] == GAP][0]
        self.assertEqual(gap[:2], ['pest_control', 'core'])
        self.assertEqual(chi['risk_score'], 100 - 5 - 2 - 1)           # same points: PF floor held
        # Boston: tier stated by the source, never re-tiered even though Jev says general_cleanliness
        self.assertEqual(boston['violations'][0][:2], ['general_cleanliness', 'core'])
        self.assertEqual(boston['risk_score'], 99)
        # Dallas: official score untouched, category re-read for display
        self.assertEqual(dallas['violations'][0][0], 'general_cleanliness')
        self.assertEqual(dallas['risk_score'], 92)
        self.assertEqual(stats['decisions']['category']['jev'], 5)

    def test_computed_score_is_recomputed_when_tiers_move(self):
        rec = {'source': 'DataSF', 'original_score': None, 'city': 'San Francisco',
               'violations': [list(dp.classify_violation(SHELVES))], 'risk_score': 98}   # food_handling/PF = 98
        reader, _ = pass_reader(decide={'category'})
        stats = jr.apply_to_inspections([rec], reader)
        self.assertEqual(rec['violations'][0][:2], ['general_cleanliness', 'core'])
        self.assertEqual(rec['risk_score'], 99)
        self.assertEqual(stats['rescored_records'], 1)
        # a stored score that does not match its tiers (official after all) is left alone
        rec2 = {'source': 'DataSF', 'original_score': None, 'violations': [list(dp.classify_violation(SHELVES))],
                'risk_score': 73}
        jr.apply_to_inspections([rec2], pass_reader(decide={'category'})[0])
        self.assertEqual(rec2['risk_score'], 73)

    def test_shadow_mode_changes_nothing_but_reports(self):
        rec = chicago_record()
        before = json.dumps(rec, sort_keys=True)
        reader, opener = pass_reader(mode='shadow')
        stats = jr.apply_to_inspections([rec], reader)
        self.assertEqual(rec['_jev'], {'forces_f': None, 'chips': None, 'summaries': None})
        rec.pop('_jev')
        self.assertEqual(json.dumps(rec, sort_keys=True), before)
        self.assertEqual(stats['decide'], [])
        self.assertEqual(stats['f_vs_regex']['regex_only'], 1)      # what Jev would change, visible in shadow
        self.assertGreater(len(opener.requests), 0)                 # asked and cached

    def test_mode_off_or_no_judgments_leaves_records_as_read_by_the_regex(self):
        rec = chicago_record()
        reader, opener = pass_reader(mode='off')
        jr.apply_to_inspections([rec], reader)
        self.assertEqual(len(opener.requests), 0)
        self.assertEqual(rec['_jev'], {'forces_f': None, 'chips': None, 'summaries': None})
        joined = dp.build_violation_text(rec['violations'])
        self.assertTrue(dp._text_forces_f(joined, rec['_jev']))          # None -> today's regex decides (F)
        self.assertTrue(dp._text_forces_f(joined, None))
        self.assertFalse(dp._text_forces_f(joined, {'forces_f': False}))  # a Jev decision wins either way
        self.assertTrue(dp._text_forces_f('floor dirty', {'forces_f': True}))

    def test_a_cited_pest_item_is_read_by_the_code_when_jev_answers_nothing(self):
        # Montgomery County MD's line for its "Rodents and Insects" column, as it ships once the
        # county's marks are on it. The regex reads "evidence of rodents" as a sighting.
        bare = 'Evidence of rodents or insects observed'
        marked = [bare + tail for tail in ('. Corrected on site.', '. Repeat violation.',
                                           '. Corrected on site. Repeat violation.')]
        for text in [bare] + marked:
            self.assertTrue(dp.has_active_pest_or_sewage(text), text)
            d = jr.decide(text, None, use={'hazard', 'summary'})
            self.assertEqual((d['forces_f'], d['hazard'], d['used']['hazard']),
                             (False, 'pests_unspecified', 'cited_item'), text)
            self.assertEqual((d['summary'], d['summary_severity'], d['chips']), ('Pests found', 'CRITICAL', ['pests']))
        # the wording followed by an observation is still Jev's (or the regex's) to read
        self.assertIsNone(jr.cited_pest_item(bare + ' in the dry storage room'))
        # a run in which every request fails: no line of the record has an answer
        for text in marked:
            rec = {'source': 'Montgomery County Open Data', 'original_score': None, 'risk_score': 99,
                   'violations': [list(dp.classify_violation(bare)[:2]) + [text]]}
            reader, _ = make_reader([('http', 529, b'overloaded')] * 40, decide={'hazard', 'summary'})
            stats = jr.apply_to_inspections([rec], reader)
            self.assertEqual(stats['lines_with_judgment'], 0)
            self.assertIs(rec['_jev']['forces_f'], False, text)
            self.assertFalse(dp._text_forces_f(dp.build_violation_text(rec['violations']), rec['_jev']))
            self.assertEqual(rec['risk_score'], 99)
        # a line that is not a cited item, in the same kind of run, is still the regex's
        rec = {'source': 'Chicago Open Data', 'original_score': None, 'risk_score': 95,
               'violations': [['pest_control', 'core', ROACH]]}
        reader, _ = make_reader([('http', 529, b'overloaded')] * 40, decide={'hazard', 'summary'})
        jr.apply_to_inspections([rec], reader)
        self.assertEqual(rec['_jev'], {'forces_f': None, 'chips': None, 'summaries': None})
        # shadow and off modes decide nothing, a cited item included
        rec = {'source': 'Montgomery County Open Data', 'original_score': None, 'risk_score': 99,
               'violations': [['pest_control', 'core', marked[0]]]}
        jr.apply_to_inspections([rec], pass_reader(mode='shadow')[0])
        self.assertEqual(rec['_jev'], {'forces_f': None, 'chips': None, 'summaries': None})

    def test_a_bad_record_is_skipped_and_counted(self):
        good = chicago_record()
        bad = {'source': 'Chicago Open Data', 'violations': 5, 'risk_score': 99}      # not even iterable
        odd = {'source': 'Chicago Open Data', 'violations': [['x', 'core', ROACH]], 'risk_score': 'n/a'}
        reader, _ = pass_reader(decide={'category', 'hazard'})
        stats = jr.apply_to_inspections([bad, odd, good], reader)
        self.assertEqual(stats['record_errors'], 1)
        self.assertNotIn('_jev', bad)
        self.assertIs(odd['_jev']['forces_f'], True)                  # roach line still read; score left alone
        self.assertEqual(odd['risk_score'], 'n/a')
        self.assertIn('_jev', good)
        self.assertIs(good['_jev']['forces_f'], False)

    def test_policies(self):
        self.assertEqual(jr.score_policy('NYC Open Data', 23), 'computed')
        self.assertEqual(jr.score_policy('Boston Open Data'), 'source_tiers')
        self.assertEqual(jr.score_policy('LA County Open Data', 94), 'official')
        self.assertEqual(jr.score_policy('Dallas Health Dept', 90), 'official')
        self.assertEqual(jr.score_policy('Dallas Health Dept', None), 'computed')
        self.assertEqual(jr.score_policy('Frisco Health Dept', 12), 'official')      # the Texas form total
        self.assertEqual(jr.tier_policy('Fort Worth Health Dept'), 'fixed')
        self.assertEqual(jr.score_policy('Utah County Health Dept', 12), 'source_tiers')   # the 2017 form, 2026-12-10
        self.assertEqual(jr.score_policy('Yolo County Health Dept', None), 'computed')
        self.assertEqual(jr.score_policy('Richardson Health Dept', 95), 'official')
        self.assertEqual(jr.score_policy('Some New Source', None), 'official')
        self.assertEqual(jr.tier_policy('Wake County Open Data'), 'fixed')
        self.assertEqual(jr.tier_policy('NYC Open Data'), 'bounded')
        self.assertEqual(jr.tier_policy('Houston Health Dept'), 'free')
        # tiers the county states: never re-tiered, never re-scored
        for src in ('Douglas County Health Dept', 'Santa Clara County Open Data', 'San Diego County DEH',
                    'Orange County Health Care Agency', 'Georgia DPH', 'Harris County Public Health',
                    'Lubbock Environmental Health', 'Mesquite Environmental Health'):
            self.assertEqual(jr.tier_policy(src), 'fixed', src)
            self.assertEqual(jr.score_policy(src, None), 'official', src)
        # 2026-11 sources with no official score: computed from the tiers the
        # source states, so the score follows the stored tiers but Jev's
        # category never moves them.
        for src in ('Louisiana LDH', 'Maricopa County Environmental Services',
                    'Pima County Health Department'):
            self.assertEqual(jr.tier_policy(src), 'fixed', src)
            self.assertEqual(jr.score_policy(src, None), 'source_tiers', src)
        # McKinney: city-stated TX form points per item (never re-tiered) and
        # a risk_score that is the TX form score, 100 - the demerit total kept
        # in original_score (never re-scored, like Richardson's).
        self.assertEqual(jr.tier_policy('McKinney Health Inspections'), 'fixed')
        self.assertEqual(jr.score_policy('McKinney Health Inspections', 13), 'official')
        self.assertEqual(jr.score_policy('McKinney Health Inspections', None), 'official')
        # Lewisville and Denton publish an official 0-100 score and no lines.
        self.assertEqual(jr.score_policy('Lewisville Environmental Health', 93), 'official')
        self.assertEqual(jr.score_policy('Denton Open Data', 90), 'official')
        self.assertEqual(jr.bounded_tier('core', 'priority'), 'core')
        self.assertEqual(jr.bounded_tier('priority_foundation', 'core'), 'priority_foundation')
        self.assertEqual(jr.bounded_tier('priority', 'priority_foundation'), 'priority_foundation')


class PipelineOutputTests(unittest.TestCase):

    def test_apply_grades_uses_the_jev_result_and_strips_it(self):
        rec = {'d': '2026-10-01', 'rs': 94, 'h': [['2026-10-01', 94]], 'v': [list(dp.classify_violation(GAP))]}
        dp._apply_grades(dict(rec))
        plain = dict(rec)
        dp._apply_grades(plain)
        self.assertEqual(plain['vg'], 'F')                       # today: the title forces an F
        with_jev = dict(rec)
        with_jev['_jev'] = {'forces_f': False, 'chips': ['equipment'],
                            'summaries': [{'text': 'Gaps/Openings (Risk of entry)', 'verbatim': GAP,
                                           'severity': 'INFO', 'category': 'Structural Risk'}]}
        dp._apply_grades(with_jev)
        self.assertEqual(with_jev['vg'], 'A')
        self.assertEqual(with_jev['inf'], ['equipment'])
        self.assertEqual(with_jev['vs'][0]['text'], 'Gaps/Openings (Risk of entry)')
        # a low score still fails whatever Jev says about the text
        low = dict(rec, rs=60, h=[['2026-10-01', 60]], _jev={'forces_f': False, 'chips': [], 'summaries': []})
        dp._apply_grades(low)
        self.assertEqual(low['vg'], 'F')
        # and a Jev F forces the grade even on a clean score
        forced = dict(rec, _jev={'forces_f': True, 'chips': ['pests'], 'summaries': []})
        dp._apply_grades(forced)
        self.assertEqual(forced['vg'], 'F')

    def test_write_d1_sql_uses_the_jev_result(self):
        rec = chicago_record()
        rec['_jev'] = {'forces_f': False, 'chips': ['temp'],
                       'summaries': [{'text': 'Food not kept cold enough', 'verbatim': COLD,
                                      'severity': 'WARNING', 'category': 'Risk Factor'}]}
        out = os.path.join(tempfile.mkdtemp(), 'out.sql')
        dp.write_d1_sql([rec], out, include_schema=False)
        sql = open(out).read()
        self.assertIn("'A'", sql)
        self.assertIn('Food not kept cold enough', sql)
        self.assertIn('["temp"]', sql)
        rec.pop('_jev')
        dp.write_d1_sql([rec], out, include_schema=False)
        self.assertIn("'F'", open(out).read())                  # regex path: the title forces an F

    def test_run_jev_pass_never_raises(self):
        import argparse
        args = argparse.Namespace(jev_deadline_minutes=1, mode='weekly')
        rec = chicago_record()
        saved_env = dict(os.environ)
        saved_from_env = jr.JevReader.from_env
        try:
            os.environ['JEV_MODE'] = 'decide'
            os.environ['TYPESAFE_API_KEY'] = SECRET

            def boom(*a, **k):
                raise RuntimeError(f'exploded with {SECRET} inside')
            jr.JevReader.from_env = classmethod(lambda cls, *a, **k: boom())
            dp._run_jev_pass([rec], args)
            self.assertEqual(dp._JEV_STATS['status'], 'error')
            self.assertNotIn(SECRET, json.dumps(dp._JEV_STATS))
            self.assertNotIn('_jev', rec)
            # mode off: nothing happens at all
            os.environ['JEV_MODE'] = 'off'
            dp._JEV_STATS = None
            dp._run_jev_pass([rec], args)
            self.assertIsNone(dp._JEV_STATS)
        finally:
            jr.JevReader.from_env = saved_from_env
            os.environ.clear()
            os.environ.update(saved_env)
            dp._JEV_STATS = None

    def test_workflow_is_wired(self):
        wf = open(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                               '.github', 'workflows', 'refresh-data.yml')).read()
        self.assertIn('TYPESAFE_API_KEY: ${{ secrets.TYPESAFE_API_KEY }}', wf)
        self.assertIn('JEV_MODE: decide', wf)
        self.assertIn('JEV_DECIDE: hazard,summary', wf)
        self.assertIn('--jev-deadline-minutes "$JEV_MINUTES"', wf)
        self.assertIn("JEV_MINUTES: ${{ inputs.jev_minutes || '20' }}", wf)
        # The Jev cache is committed every run, even when D1 failed and
        # data.js is held back; data.js ships with the freshness file.
        self.assertIn('git add data/jev_judgments data/orange_county_inspections.jsonl', wf)
        self.assertIn('git add public/data.js data/source_freshness.json', wf)
        self.assertIn("data.get('jev')", wf)


if __name__ == '__main__':
    unittest.main()
