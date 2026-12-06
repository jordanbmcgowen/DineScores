#!/usr/bin/env python3
"""Ask TypeSafe's Jev the same cached violation lines two ways and compare.

Since 2026-12-06 a decide-mode run asks only the questions it decides
(hazard, summary) instead of all three. TypeSafe evaluates each question on
its own against the same state, so dropping the category question should
leave the other two answers as they were. This measures it on real lines:

  A   all three questions (what the cache holds)
  B   hazard and summary only (what a run asks now)
  A2  all three again: how much Jev moves between two identical requests

and reports, per question, how often the choice and the decision at the
confidence floor agree, A against B next to A against A2, plus the public
reading decide() makes from each (the F, the summary phrase, the chips) and
the input tokens each request cost. Nothing is written to the cache. Only the
violation lines are sent, as in a weekly run.

    TYPESAFE_API_KEY=... python3 scripts/jev_probe.py --lines 240

Costs about $0.0004 a line (two three-question asks and one two-question
ask). Run from `jev-probe.yml`, where the key is a secret.
"""
import argparse
import collections
import os
import random
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import jev_reader as jr  # noqa: E402

TWO = ('hazard', 'summary')
FIELDS = ('forces_f', 'summary', 'summary_severity', 'chips')


def pick_lines(cache, n, seed):
    """Half lines the hazard question is asked about, half not, at random
    from every cached line."""
    texts = sorted({r.get('t') for r in cache._mem.values() if r.get('t')})
    rng = random.Random(seed)
    rng.shuffle(texts)
    asked, other = [], []
    for t in texts:
        if len(asked) >= n // 2 and len(other) >= n - n // 2:
            break
        group = asked if jr.HAZARD_GATE_RE.search(t) else other
        if len(group) < (n // 2 if group is asked else n - n // 2):
            group.append(t)
    return asked + other


def ask(client, batch, questions_by_line):
    state = {f'line_{i}': t for i, t in enumerate(batch)}
    data = client.system_one(state, jr.build_questions(range(len(batch)), questions_by_line))
    out = []
    for i in range(len(batch)):
        j = {}
        for q in questions_by_line[i]:
            parsed = jr._parse_choice((data.get('answers') or {}).get(f'{q}_{i}'), jr._options_for(q))
            if parsed is not None:
                j[q] = parsed
        out.append(j)
    return out, int((data.get('usage') or {}).get('input_tokens') or 0)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split('\n')[0])
    ap.add_argument('--lines', type=int, default=240)
    ap.add_argument('--batch', type=int, default=jr.LINES_PER_REQUEST)
    ap.add_argument('--seed', type=int, default=20261206)
    args = ap.parse_args(argv)

    client = jr.JevClient(api_key=os.environ.get('TYPESAFE_API_KEY'))
    if not client.configured:
        print('TYPESAFE_API_KEY is not set')
        return 2
    cache = jr.JudgmentCache().load()
    lines = pick_lines(cache, args.lines, args.seed)
    print(f'{len(lines)} lines from {len(cache)} cached; batches of {args.batch}; model {client.model}')

    runs = {'A': [], 'B': [], 'A2': []}
    tokens = collections.Counter()
    failed = 0
    for start in range(0, len(lines), args.batch):
        batch = lines[start:start + args.batch]
        try:
            a, ta = ask(client, batch, {i: jr.QUESTIONS for i in range(len(batch))})
            b, tb = ask(client, batch, {i: TWO for i in range(len(batch))})
            a2, ta2 = ask(client, batch, {i: jr.QUESTIONS for i in range(len(batch))})
        except jr.JevError as e:
            failed += len(batch)
            print(f'  batch at {start} failed: {type(e).__name__}')
            continue
        tokens['A'] += ta
        tokens['B'] += tb
        tokens['A2'] += ta2
        for t, x, y, z in zip(batch, a, b, a2):
            runs['A'].append((t, x))
            runs['B'].append((t, y))
            runs['A2'].append((t, z))

    n = len(runs['A'])
    if not n:
        print('no batch came back')
        return 1
    agree = collections.Counter()
    examples = []
    for (t, a), (_, b), (_, a2) in zip(runs['A'], runs['B'], runs['A2']):
        rec = cache.get(jr.judgment_key(t))
        cached = jr.judgment_from_record(rec) if rec else {}
        for q in TWO:
            ca, cb, c2 = (a.get(q) or {}).get('choice'), (b.get(q) or {}).get('choice'), (a2.get(q) or {}).get('choice')
            agree[f'{q} choice A=B'] += ca == cb
            agree[f'{q} choice A=A2'] += ca == c2
            agree[f'{q} choice A=cache'] += ca == (cached.get(q) or {}).get('choice')
            da = jr.confident_answer(a, q)
            agree[f'{q} decision A=B'] += da == jr.confident_answer(b, q)
            agree[f'{q} decision A=A2'] += da == jr.confident_answer(a2, q)
            if ca != cb and len(examples) < 8:
                examples.append((q, ca, cb, c2, t[:110]))
        use = set(TWO)
        ra, rb, r2 = (jr.decide(t, j, use=use) for j in (a, b, a2))
        for f in FIELDS:
            agree[f'{f} A=B'] += ra[f] == rb[f]
            agree[f'{f} A=A2'] += ra[f] == r2[f]

    def pct(k):
        return f'{agree[k] / n:.1%}'
    out = [f'### Jev probe: {n} lines, {client.model}, question set {jr.QUESTION_SET_VERSION}', '',
           '| | A = B (category dropped) | A = A2 (same request twice) | A = cache |',
           '|---|---|---|---|']
    for q in TWO:
        out.append(f'| {q} choice | {pct(f"{q} choice A=B")} | {pct(f"{q} choice A=A2")} | {pct(f"{q} choice A=cache")} |')
        out.append(f'| {q} decision at the floor | {pct(f"{q} decision A=B")} | {pct(f"{q} decision A=A2")} | |')
    for f in FIELDS:
        out.append(f'| public {f} | {pct(f"{f} A=B")} | {pct(f"{f} A=A2")} | |')
    out += ['', f'Input tokens: A {tokens["A"]:,} ({tokens["A"] / n:,.0f} a line), '
                f'B {tokens["B"]:,} ({tokens["B"] / n:,.0f} a line): B is '
                f'{1 - tokens["B"] / max(1, tokens["A"]):.0%} cheaper. Lines in failed batches: {failed}.']
    if examples:
        out += ['', 'Choices that differ between A and B (question, A, B, A2, line):']
        out += [f'- {q}: {ca} / {cb} / {c2}: {t}' for q, ca, cb, c2, t in examples]
    report = '\n'.join(out)
    print(report)
    summary = os.environ.get('GITHUB_STEP_SUMMARY')
    if summary:
        with open(summary, 'a', encoding='utf-8') as f:
            f.write(report + '\n')
    return 0


if __name__ == '__main__':
    sys.exit(main())
