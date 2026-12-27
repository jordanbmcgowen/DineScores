#!/usr/bin/env python3
"""unname_jev_cache.py: Jev's answers under the text without people's names.

Since 2026-12-27 the pipeline takes people's names out of every finding
before Jev reads it, and D1's stored rows were cleaned the same way
(PEOPLE'S NAMES in dinescores_pipeline.py, scripts/unname_d1.py). Every
answer cached before then is keyed by the line as it was, with the name in,
so a script that looks a stored line up by its text (d1_reweight.py,
jev_regrade.py ...) would miss it and read it by today's regex instead, and
a regrade could move a grade. This writes one new cache file holding a copy
of every cached answer whose line changes, keyed and stored under the line
without the name (same model, question set and answers), so every lookup
finds the answer it found before. Nothing is asked of Jev.

Two lines that differ only in the name ('PIC Ana stated ...', 'PIC Ruth
stated ...') become one; the newest answer is kept, and the number of such
pairs whose answers differ is printed.

    python3 scripts/unname_jev_cache.py [--out data/jev_judgments/jev_<stamp>_unname.jsonl.gz]
"""
import argparse
import gzip
import json
import os
import sys
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, REPO)

import jev_reader as jr  # noqa: E402


def answers_of(rec):
    return {q: (a or {}).get('c') for q, a in (rec.get('a') or {}).items()}


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    ap.add_argument('--dir', default=jr.CACHE_DIR)
    ap.add_argument('--out', default=None)
    args = ap.parse_args(argv)
    import dinescores_pipeline as dp
    stamp = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    out = args.out or os.path.join(args.dir, f'jev_{stamp}_unname.jsonl.gz')
    copies = {}                     # new key -> record
    seen = changed = differ = 0
    differ_by = {}                  # question -> pairs answered differently
    for name in sorted(os.listdir(args.dir)):
        if not name.endswith('.jsonl.gz') or os.path.join(args.dir, name) == out:
            continue
        with gzip.open(os.path.join(args.dir, name), 'rt', encoding='utf-8') as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    rec = json.loads(line)
                except ValueError:
                    continue
                t = rec.get('t')
                if not isinstance(t, str) or not isinstance(rec.get('a'), dict) or not rec.get('m') or not rec.get('q'):
                    continue
                seen += 1
                new = jr.normalize_text(dp.unname_people(t))
                if new == t:
                    continue
                changed += 1
                key = jr.judgment_key(new, rec['q'], rec['m'])
                prior = copies.get(key)
                if prior is not None and prior.get('_from') != t and answers_of(prior) != answers_of(rec):
                    differ += 1
                    a, b = answers_of(prior), answers_of(rec)
                    for q in set(a) | set(b):
                        if a.get(q) != b.get(q):
                            differ_by[q] = differ_by.get(q, 0) + 1
                if prior is None or str(rec.get('ts') or '') >= str(prior.get('ts') or ''):
                    copies[key] = dict(rec, k=key, t=new, _from=t)
    with gzip.open(out, 'wt', encoding='utf-8') as fh:
        for rec in copies.values():
            rec = {k: v for k, v in rec.items() if k != '_from'}
            fh.write(json.dumps(rec, ensure_ascii=False, separators=(',', ':')) + '\n')
    print(f'{seen:,} cached answers read; {changed:,} lines change; {len(copies):,} written to '
          f'{os.path.relpath(out, REPO)}; {differ:,} lines that differ only in a name were answered differently '
          f'(the newest answer kept; by question: {differ_by})')


if __name__ == '__main__':
    main()
