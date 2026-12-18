#!/usr/bin/env python3
"""
summary_phrase_heal.py: rename the stored finding summaries that a phrase was
read too widely for (dinescores_pipeline.summary_phrase_fix, 2026-12-18).
Stdlib only.

    python3 scripts/summary_phrase_heal.py --export d1_export.jsonl.gz \\
        [--seed data/d1_seed_<date>_summary_phrases.sql.gz] \\
        [--data-js public/data.js --write-data-js]

--export comes from the export-d1 workflow (scripts/d1_export.py, no
`sources`: every restaurant's stored row).

The owner's example: T Bar M Racquet Club, Dallas, showed "No pest control
records" for "52: 19-126.2(c) MISSING GREASE REPORT". Each stored summary
item carries the line it was read from (`verbatim`), so an item whose phrase
is 'No pest control records' or 'Gaps/Openings (Risk of entry)' is read again
with the guard and renamed where the guard names it otherwise:
  - only the item's text changes, and its level where it had the old
    phrase's own level (a level a hazard set stays);
  - a verbatim stored cut (200 characters) is read whole from the Jev cache
    (--cache-dir: every cached line it starts); it is renamed only when every
    such line gets the same answer, else left alone;
  - two items that end up with one text keep the first, as
    summarize_violations does;
  - chips, scores and grades never move (every new phrase has the 'docs'
    chip the records phrase had, or none, as 'Gaps/Openings' had);
  - every UPDATE is guarded by id AND the exact stored summaries text, so a
    row the weekly rewrote since the export is skipped and loading the seed
    twice changes nothing more;
  - data.js records are renamed by the same rule from their own items.
"""
import argparse
import gzip
import json
import os
import re
import sys
from collections import Counter

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, REPO)

import dinescores_pipeline as dp   # noqa: E402
import jev_reader as jr            # noqa: E402

VERBATIM_CAP = 200
OLD_PHRASES = (dp.SUMMARY_PEST_RECORDS, dp.SUMMARY_GAPS)
PREFIX = 60
_ITEM_NO_RE = re.compile(r'^\d+\.\s*')


def _key(text):
    return jr.normalize_text(_ITEM_NO_RE.sub('', str(text or '')).strip())


def collect_cut(items, keys):
    """Add the cache prefix keys of the cut verbatims among `items`."""
    for item in items or []:
        if isinstance(item, dict) and item.get('text') in OLD_PHRASES \
                and len(str(item.get('verbatim') or '')) >= VERBATIM_CAP:
            keys.add(_key(item['verbatim'])[:PREFIX])


def load_fulls(cache_dir, keys):
    """{prefix key: set of whole cached lines} for the cut verbatims."""
    fulls = {}
    if not keys:
        return fulls
    for name in sorted(os.listdir(cache_dir)):
        if not name.endswith('.jsonl.gz'):
            continue
        with gzip.open(os.path.join(cache_dir, name), 'rt', encoding='utf-8') as f:
            for line in f:
                try:
                    t = json.loads(line).get('t') or ''
                except ValueError:
                    continue
                k = _key(t)
                if len(k) >= VERBATIM_CAP and k[:PREFIX] in keys:
                    fulls.setdefault(k[:PREFIX], set()).add(k)
    return fulls


def _fix_for(phrase, verbatim, fulls, stats):
    """(read, fixed): read False when a cut verbatim can't be read whole."""
    if len(verbatim) < VERBATIM_CAP:
        return True, dp.summary_phrase_fix(phrase, verbatim)
    v = _key(verbatim)
    found = [f for f in (fulls or {}).get(v[:PREFIX], ()) if f.startswith(v)]
    answers = {dp.summary_phrase_fix(phrase, f) for f in found}
    if len(answers) != 1:
        stats['cut_left_alone' if not found else 'cut_lines_disagree'] += 1
        return False, None
    stats['cut_read_whole'] += 1
    return True, answers.pop()


def heal_items(items, stats=None, fulls=None):
    """The renamed list, or None when nothing changes. Pure."""
    stats = Counter() if stats is None else stats
    if not isinstance(items, list):
        return None
    changed = False
    out, seen = [], set()
    for item in items:
        item = dict(item) if isinstance(item, dict) else item
        if isinstance(item, dict) and item.get('text') in OLD_PHRASES:
            verbatim = str(item.get('verbatim') or '')
            read, fixed = _fix_for(item['text'], verbatim, fulls, stats)
            if read:
                if fixed:
                    old_level = jr.SUMMARY_LEVEL_BY_PHRASE.get(item['text'])
                    if (item.get('severity'), item.get('category')) == old_level:
                        item['severity'], item['category'] = dp.SUMMARY_FIX_LEVELS[fixed]
                    stats[f"{item['text']} -> {fixed}"] += 1
                    item['text'] = dp.display_summary_text(fixed)
                    changed = True
        key = item.get('text') if isinstance(item, dict) else None
        if key is not None and key in seen:
            stats['duplicate_dropped'] += 1
            changed = True
            continue
        seen.add(key)
        out.append(item)
    return out if changed else None


def read_export(path):
    with gzip.open(path, 'rt', encoding='utf-8') as f:
        for line in f:
            line = line.strip()
            if line:
                yield json.loads(line)


def export_rows(path, stats):
    """[(id, stored summaries text, items)] for the rows holding an old phrase."""
    rows = []
    for row in read_export(path):
        raw = row.get('summaries')
        if not isinstance(raw, str) or not any(p in raw for p in OLD_PHRASES):
            continue
        try:
            items = json.loads(raw)
        except ValueError:
            stats['unreadable_summaries'] += 1
            continue
        rows.append((row['id'], raw, items))
    return rows


def heal_export(rows, stats, fulls=None):
    """[(id, old summaries text, new items)] for the rows that change."""
    changes = []
    for rid, raw, items in rows:
        new = heal_items(items, stats, fulls)
        if new is not None:
            changes.append((rid, raw, new))
    return changes


def seed_sql(changes):
    lines = []
    for rid, old_raw, new in changes:
        lines.append(f'UPDATE restaurants SET summaries = {dp._sql_json(new)} '
                     f'WHERE id = {dp._sql_quote(rid)} AND summaries = {dp._sql_quote(old_raw)};')
    return '\n'.join(lines) + ('\n' if lines else '')


def data_js_records(content):
    head, body = content.split('window.DATA = ', 1)
    return head, json.loads(body.rstrip(';\n'))


def heal_data_js(head, recs, stats, fulls=None):
    for rec in recs:
        new = heal_items(rec.get('vs'), stats, fulls)
        if new is not None:
            rec['vs'] = new
            stats['data_js_records'] += 1
    return head + 'window.DATA = ' + json.dumps(recs, separators=(',', ':'), default=str) + ';\n'


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split('\n')[1])
    ap.add_argument('--export')
    ap.add_argument('--seed')
    ap.add_argument('--data-js')
    ap.add_argument('--write-data-js', action='store_true')
    ap.add_argument('--cache-dir', default=os.path.join(REPO, 'data', 'jev_judgments'))
    args = ap.parse_args(argv)

    stats = Counter()
    rows = export_rows(args.export, stats) if args.export else []
    content = head = recs = None
    if args.data_js:
        with open(args.data_js, encoding='utf-8') as f:
            content = f.read()
        head, recs = data_js_records(content)
    keys = set()
    for _, _, items in rows:
        collect_cut(items, keys)
    for rec in recs or []:
        collect_cut(rec.get('vs'), keys)
    fulls = load_fulls(args.cache_dir, keys) if os.path.isdir(args.cache_dir) else {}
    print(f'{len(keys)} cut verbatims; {sum(len(v) for v in fulls.values())} whole cached lines', flush=True)

    if args.export:
        changes = heal_export(rows, stats, fulls)
        print(f'D1 rows that change: {len(changes)}', flush=True)
        for k, v in stats.most_common():
            print(f'  {k}: {v}', flush=True)
        if args.seed:
            with gzip.open(args.seed, 'wt', encoding='utf-8') as f:
                f.write('-- Finding summaries a phrase was read too widely for '
                        f'(summary_phrase_heal.py, 2026-12-18): {len(changes)} rows.\n')
                f.write('-- Guarded by id + the exact stored summaries; safe to load twice.\n')
                f.write(seed_sql(changes))
            print(f'wrote {args.seed}', flush=True)
    if args.data_js:
        stats = Counter()
        new_content = heal_data_js(head, recs, stats, fulls)
        print('data.js: ' + ', '.join(f'{k} {v}' for k, v in sorted(stats.items())), flush=True)
        print(f'data.js: {len(content.encode()):,} -> {len(new_content.encode()):,} bytes', flush=True)
        if len(new_content.encode()) > dp.DATA_JS_MAX_BYTES:
            raise SystemExit(f'data.js would be over {dp.DATA_JS_MAX_BYTES:,} bytes')
        if args.write_data_js:
            with open(args.data_js, 'w', encoding='utf-8') as f:
                f.write(new_content)
            print('data.js written', flush=True)
    return 0


if __name__ == '__main__':
    sys.exit(main())
