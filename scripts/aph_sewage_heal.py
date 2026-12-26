#!/usr/bin/env python3
"""
aph_sewage_heal.py: take Austin Public Health's standard "sewage" sentences
out of the stored Austin rows, and with them the F's they alone made.
Stdlib only.

    python3 scripts/aph_sewage_heal.py --export d1_export.jsonl.gz \\
        [--seed data/d1_seed_<date>_aph_sewage_sentences.sql.gz] \\
        [--data-js public/data.js --write-data-js]

--export comes from the export-d1 workflow with `sources` set to
'Austin-Travis County Health Dept' (every stored inspection of every place).

The department's library prints a sentence of its own before the inspector's
words. Two of section 5-402.13's name sewage and report none: "Observed
sewage that was not disposed through an approved facility" (under a leaking
sink trap) and "Observed sewage that was not conveyed to the point of
disposal" when an inspector cut the long sentence short. The portal reader
shipped them as printed until 2026-12-25, and Jev read them as sewage seen:
eleven Austin places held an F for a leak under a three-compartment sink.
The reader now words both on waste water (APH_REWORDS); this heals what is
stored:

  - every stored inspection line holding one of the two sentences is
    reworded, with the reader's own function (dp._aph_line), newest visit or
    not;
  - a restaurant whose row was built from such an inspection is read twice
    from the same lines and the same cached Jev answers, as stored and as
    reworded (a reworded line has no cached answer, so the regex reads it,
    as it would in a run Jev did not answer). The grade moves only when the
    stored reading reproduces the stored grade; the chips and summaries only
    when it reproduces them too (a stored summary that it does not is only
    reworded). What an inspector wrote about sewage after the sentence still
    reads as sewage, so such an F stays;
  - scores never move;
  - the restaurant UPDATEs are guarded by id + inspection_date + updated_at,
    as in jev_regrade.py, and the inspection UPDATEs replace only the two
    sentences, so a row a refresh rewrote since the export is skipped and
    loading the seed twice changes nothing more;
  - data.js records get the same values when they hold the same inspection
    and the same stored grade.
"""
import argparse
import gzip
import json
import os
import sys
from collections import Counter

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, REPO)
sys.path.insert(0, HERE)

import dinescores_pipeline as dp   # noqa: E402
import jev_reader as jr            # noqa: E402
import jev_regrade as jg           # noqa: E402

USE = jg.USE
SOURCE = 'Austin-Travis County Health Dept'
# The two sentences, as SQLite's replace() takes them out of a stored JSON
# string. Every line the reader's own rewording changes must come out the
# same this way, or the inspection gets its whole new JSON instead.
PHRASES = (
    ('sewage that was not conveyed to the point of disposal',
     'waste water that was not conveyed to the point of disposal'),
    ('sewage that was not disposed through an approved facility',
     'waste water that was not disposed through an approved facility'),
)
GUARD = 'sewage that was not'             # what an unhealed row still holds
IDS_PER_STATEMENT = 40


def _lines(insp):
    """The stored lines of one exported inspection, or None when unreadable."""
    try:
        vio = json.loads(insp.get('violations') or '[]')
    except ValueError:
        return None
    if not isinstance(vio, list) or not all(isinstance(v, list) and len(v) >= 3 for v in vio):
        return None
    return vio


def _reworded(lines):
    return [v[:2] + [dp._aph_line(str(v[2]))] + v[3:] if GUARD in str(v[2]).lower() else list(v)
            for v in lines]


def _sql_replaced(text):
    for old, new in PHRASES:
        text = text.replace(old, new)
    return text


def load_judgments(cache_dir, texts):
    """{normalized text: judgment} for `texts`, read from the cache files
    without holding the whole cache (five million answers) in memory."""
    wanted = {jr.judgment_key(jr.normalize_text(t)): jr.normalize_text(t) for t in texts if t}
    found = {}
    if not os.path.isdir(cache_dir):
        return found
    for name in sorted(os.listdir(cache_dir)):
        if not name.endswith('.jsonl.gz'):
            continue
        try:
            with gzip.open(os.path.join(cache_dir, name), 'rt', encoding='utf-8') as f:
                for line in f:
                    if line[6:70] not in wanted:          # {"k":"<64 hex>", ...
                        continue
                    try:
                        rec = json.loads(line)
                    except ValueError:
                        continue
                    if rec.get('k') in wanted and isinstance(rec.get('a'), dict):
                        found[wanted[rec['k']]] = rec     # a later file wins
        except (OSError, EOFError):
            continue
    return {t: j for t, j in ((t, jr.judgment_from_record(rec)) for t, rec in found.items()) if j}


def reading(source, insp, lines, judgments):
    """(text cap, chips, summaries) of one inspection's lines, as the weekly
    run's Jev pass and output path read them."""
    rec = {'source': source, 'original_score': insp.get('original_score'),
           'risk_score': insp.get('risk_score'), 'violations': [list(v) for v in lines]}
    stats = {'decisions': {q: {'jev': 0, 'regex': 0} for q in jr.QUESTIONS},
             'f_vs_regex': {'agree': 0, 'regex_only': 0, 'jev_only': 0},
             'retiered_lines': 0, 'rescored_records': 0}
    jr._apply_to_record(rec, rec['violations'], judgments, set(USE), stats, dp)
    jev = rec.get('_jev') or {}
    vio = [tuple(v[:3]) for v in lines]
    cap = dp._text_cap(dp.build_violation_text(vio), jev)
    cited = dp.build_violation_text(vio, notes=False)
    chips = jev['chips'] if jev.get('chips') is not None else dp.detect_infractions(cited)
    summaries = ([dict(s) for s in jev['summaries']] if jev.get('summaries') is not None
                 else dp.summarize_violations(cited))
    for s in summaries:
        s['verbatim'] = s['verbatim'][:200]
    return cap, list(chips), summaries


def plan(rows):
    """Per restaurant: the inspections to reword and the one its row was
    built from, when that is among them."""
    plans = []
    for row in rows:
        if (row.get('source') or '') != SOURCE:
            continue
        changed = []
        for insp in row.get('inspections') or []:
            lines = _lines(insp)
            if not lines:
                continue
            new = _reworded(lines)
            if new != lines:
                changed.append({'insp': insp, 'old': lines, 'new': new,
                                'sql_ok': all(_sql_replaced(str(o[2])) == n[2] for o, n in zip(lines, new))})
        if not changed:
            continue
        day = row.get('inspection_date')
        of_day = [i for i in row.get('inspections') or [] if i.get('inspection_date') == day]
        built = [c for c in changed if c['insp'].get('inspection_date') == day]
        if len(of_day) > 1:
            # the row holds the day's worst report: the one with its score
            built = [c for c in built if str(c['insp'].get('risk_score')) == str(row.get('risk_score'))]
            if len(built) != 1:
                built = []
        plans.append({'row': row, 'changed': changed, 'built': built[0] if built else None})
    return plans


def heal(plans, judgments):
    """The result for each planned restaurant (see the module notes)."""
    results = []
    for p in plans:
        row = p['row']
        out = {'id': row['id'], 'name': row.get('name'), 'inspection_date': row.get('inspection_date'),
               'updated_at': row.get('updated_at'), 'inspections': p['changed'], 'changed': False,
               'why': None, 'old_vg': row.get('vetted_grade'), 'new_vg': row.get('vetted_grade')}
        results.append(out)
        if not p['built']:
            out['why'] = 'row_built_from_another_visit'
            continue
        old_inf, old_sum = jg._json_or_empty(row.get('infractions')), jg._json_or_empty(row.get('summaries'))
        ws, rs, vg = row.get('weighted_score'), row.get('risk_score'), row.get('vetted_grade')
        if old_inf is None or old_sum is None or ws is None:
            out['why'] = 'unreadable_stored_row'
            continue
        insp = p['built']['insp']
        cap0, inf0, sum0 = reading(row.get('source') or '', insp, p['built']['old'], judgments)
        cap1, inf1, sum1 = reading(row.get('source') or '', insp, p['built']['new'], judgments)
        scored_f = jg.score_f(ws, rs)
        letter = dp.calculate_vetted_grade(ws or 0)
        grade_explained = dp.cap_grade(letter, 'F' if scored_f else cap0) == vg
        new_vg = dp.cap_grade(letter, 'F' if scored_f else cap1) if grade_explained else vg
        if inf0 == old_inf and sum0 == old_sum:
            new_inf, new_sum = inf1, sum1
        else:
            # not this reading's to rebuild: only the sentence is reworded
            out['why'] = 'chips_or_summaries_not_reproduced'
            new_inf = old_inf
            new_sum = [dict(s, verbatim=_sql_replaced(str(s.get('verbatim') or ''))) if isinstance(s, dict) else s
                       for s in old_sum]
        if not grade_explained:
            out['why'] = 'grade_not_explained_by_stored_text'
        out.update(new_vg=new_vg, old_cap=cap0, new_cap=cap1, old_inf=old_inf, new_inf=new_inf,
                   old_sum=old_sum, new_sum=new_sum,
                   changed=new_vg != vg or new_inf != old_inf or new_sum != old_sum)
    return results


def seed_sql(results):
    """(sql, inspections reworded, restaurant rows changed)."""
    parts, by_replace, whole = [], [], []
    for r in results:
        for c in r['inspections']:
            (by_replace if c['sql_ok'] else whole).append(c)
    expr = 'violations'
    for old, new in PHRASES:
        expr = f'replace({expr}, {dp._sql_quote(old)}, {dp._sql_quote(new)})'
    ids = [dp._sql_quote(c['insp']['id']) for c in by_replace]
    for i in range(0, len(ids), IDS_PER_STATEMENT):
        parts.append(f"UPDATE inspections SET violations = {expr} WHERE id IN ("
                     + ', '.join(ids[i:i + IDS_PER_STATEMENT]) + ');\n')
    for c in whole:
        stmt = (f"UPDATE inspections SET violations = {dp._sql_json(c['new'])} "
                f"WHERE id = {dp._sql_quote(c['insp']['id'])} AND instr(lower(violations), {dp._sql_quote(GUARD)}) > 0;\n")
        if len(stmt.encode('utf-8')) >= 100_000:
            raise RuntimeError('statement over the D1 100KB limit')
        parts.append(stmt)
    sql, rows = jg.seed_sql(results)
    return ''.join(parts) + sql, len(by_replace) + len(whole), rows


def heal_data_js(content, results):
    """(new content, stats): an embedded record holding the healed
    inspection takes the row's new grade, chips and summaries."""
    head, body = content.split('window.DATA = ', 1)
    recs = json.loads(body.rstrip(';\n'))
    by_id = {r['id']: r for r in results if r.get('changed')}
    stats = Counter()
    for rec in recs:
        r = by_id.get(rec.get('i'))
        if not r:
            continue
        if rec.get('d') != r['inspection_date']:
            stats['other_inspection'] += 1
            continue
        if r['new_vg'] != r['old_vg'] and rec.get('vg') == r['old_vg'] \
                and not jg.score_f(rec.get('ws'), rec.get('rs')):
            rec['vg'] = r['new_vg']
            if r.get('new_cap') == dp.TEXT_CAP_GRADE:
                rec['tc'] = 1
            else:
                rec.pop('tc', None)
            stats[f"grade {r['old_vg']}->{r['new_vg']}"] += 1
        if rec.get('inf') != r['new_inf']:
            rec['inf'] = list(r['new_inf'])
            stats['chips_changed'] += 1
        if 'vs' in rec and rec.get('vs') != r['new_sum']:
            rec['vs'] = [dict(s) for s in r['new_sum']]
            stats['summaries_changed'] += 1
    return head + 'window.DATA = ' + json.dumps(recs, separators=(',', ':'), default=str) + ';\n', stats


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    ap.add_argument('--export', required=True)
    ap.add_argument('--cache-dir', default=jr.CACHE_DIR)
    ap.add_argument('--seed', default=None, help='write the seed here (.sql.gz)')
    ap.add_argument('--data-js', default=None)
    ap.add_argument('--write-data-js', action='store_true')
    args = ap.parse_args(argv)

    header, rows = jg.load_export(args.export)
    plans = plan(rows)
    texts = [str(v[2]) for p in plans if p['built'] for v in p['built']['old'] + p['built']['new']]
    judgments = load_judgments(args.cache_dir, texts)
    results = heal(plans, judgments)
    moves = Counter(f"{r['old_vg']}->{r['new_vg']}" for r in results if r['new_vg'] != r['old_vg'])
    print(f"{len(rows)} restaurants in the export taken {header.get('exported_at')}")
    print(f"{sum(len(r['inspections']) for r in results)} inspections at {len(results)} places hold a sentence; "
          f"{sum(1 for p in plans if p['built'])} of those places were graded on one")
    print(f"{len(judgments)} of {len(set(texts))} lines have a cached answer")
    print('grades: ' + (', '.join(f'{k} {v}' for k, v in sorted(moves.items())) or 'none move'))
    print('left as stored: ' + (', '.join(f'{k} {v}' for k, v in sorted(
        Counter(r['why'] for r in results if r['why']).items())) or 'nothing'))
    for r in results:
        if r['new_vg'] != r['old_vg']:
            print(f"  {r['old_vg']} -> {r['new_vg']}  {r['name']} ({r['inspection_date']})")
    if args.seed:
        sql, n_insp, n_rows = seed_sql(results)
        with gzip.open(args.seed, 'wt', encoding='utf-8') as f:
            f.write(f"-- Austin's standard sewage sentences reworded: export {header.get('exported_at')}, "
                    f"{n_insp} inspections, {n_rows} restaurant rows.\n")
            f.write('-- Guarded; safe to load twice.\n')
            f.write(sql)
        print(f'wrote {n_insp} inspection and {n_rows} restaurant updates to {args.seed}')
    if args.data_js:
        with open(args.data_js, encoding='utf-8') as f:
            content = f.read()
        new_content, stats = heal_data_js(content, results)
        print('data.js: ' + (', '.join(f'{k} {v}' for k, v in sorted(stats.items())) or 'no record holds one'))
        if len(new_content.encode('utf-8')) > dp.DATA_JS_MAX_BYTES:
            raise SystemExit(f'data.js would be over {dp.DATA_JS_MAX_BYTES:,} bytes')
        if args.write_data_js:
            with open(args.data_js, 'w', encoding='utf-8') as f:
                f.write(new_content)
            print('data.js written')


if __name__ == '__main__':
    sys.exit(main())
