#!/usr/bin/env python3
"""The numbers behind a published food safety report, kept in one file.

/reports/food-safety-2026/ covers one calendar year: each kitchen's latest
full inspection from January 1 to December 31. Departments post late, so the
year is counted again every week, and the page carries the day it was last
updated. This script counts it from a full export and writes
data/reports/<edition>.json, which scripts/seo/build_seo.mjs turns into the
page and its CSV files. The weekly job (scripts/food_safety_insights.py)
keeps the live API and MCP answers current; this one borrows its counting, so
the two agree.

    python3 scripts/food_safety_report.py --edition food-safety-2026 \\
        --year 2026 --today 2027-01-08 grades.jsonl.gz

The export is export-d1.yml with `grades` and `until` = December 31 of the
year. A kitchen inspected again after New Year stays in the report with its
last visit of the year: that visit's findings, and the grade it had then
(`at_year_end`). Without --today the export's own day is used.

Naming a chain on a public page asks more of a number than the live tool
does. A chain is compared only with NAMED_MIN recent inspections, and a
difference is printed (`more` / `fewer`) only when all of these hold, against
every other kitchen AND against the other restaurant chains, inspected by the
same departments:

- it clears chance after allowing for the number of comparisons made
  (Bonferroni, 5% over the whole table), with the spread measured between
  departments, not between kitchens (one strict department is one opinion);
- it is at least a quarter more often (1.25) or a fifth less (0.8);
- that still holds with any one department left out.

Every chain with enough inspections is listed, whatever it shows.
"""
import argparse
import gzip
import json
import math
import os
import sys
import time
from collections import Counter, defaultdict
from datetime import date, timedelta
from multiprocessing import Pool
from statistics import NormalDist

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.dirname(HERE))

import food_safety_chains as fsc            # noqa: E402
import food_safety_insights as fi           # noqa: E402
import food_safety_problems as fsp          # noqa: E402

NAMED_MIN = 500            # recent inspections a chain needs to be named
MORE, FEWER = 1.25, 0.8    # the smallest differences worth printing
EXPECTED_MIN = 20          # expected findings under which a comparison is not made
SMOOTH = 20                # kitchens of the national rate mixed into a department's
PEERS_MIN = 20             # other kitchens a department needs to be a yardstick
WHY_NOT = ('institution', 'older', 'ungraded', 'followup')
CHECKS = ('low',) + fsp.AREAS
PLACE_WORDS = {'restaurant': 'Restaurant chains', 'coffee_dessert': 'Coffee, ice cream and dessert chains',
               'convenience': 'Convenience store chains', 'grocery': 'Grocery chains',
               'retail': 'Other retail chains', 'hotel': 'Hotel chains'}


def checks_of(place):
    """What a kitchen counts for: the areas its findings fall in, and 'low'
    when it is graded C or F."""
    keys = {a for a in fi.place_keys(place) if a in fsp.AREAS}
    return keys | ({'low'} if place['grade'] in 'CF' else set())


class Peers:
    """How often each department cites a set of kitchens, with one chain's own
    kitchens taken back out when it is the chain being compared."""

    def __init__(self, places):
        self.n, self.got = Counter(), defaultdict(Counter)
        for p in places:
            self.n[p['source']] += 1
            for k in checks_of(p):
                self.got[p['source']][k] += 1
        total = sum(self.n.values()) or 1
        self.base = {k: sum(c[k] for c in self.got.values()) / total for k in CHECKS}

    def expected(self, source, key, own_n, own_got):
        n, got = self.n[source] - own_n, self.got[source][key] - own_got
        return own_n * (got + SMOOTH * self.base[key]) / (n + SMOOTH)


def compare(cells):
    """cells: [(observed, expected)] a department. The ratio, its standard
    error between departments, and the least and most it becomes with any one
    department left out."""
    o, e = sum(c[0] for c in cells), sum(c[1] for c in cells)
    if e < EXPECTED_MIN:
        return None
    ratio, m = o / e, len(cells)
    se = math.sqrt(sum((x - ratio * y) ** 2 for x, y in cells) * m / max(1, m - 1)) / e
    se = max(se, math.sqrt(max(o, 1)) / e)
    without = [(o - x) / (e - y) for x, y in cells if e - y > 0] or [ratio]
    return {'cited': o, 'expected': e, 'ratio': ratio, 'z': (ratio - 1) / se, 'least': min(without), 'most': max(without)}


def verdict(tests, z):
    """'more', 'fewer' or None: what every comparison agrees on."""
    if all(t and t['z'] >= z and t['least'] >= MORE for t in tests):
        return 'more'
    if all(t and t['z'] <= -z and t['most'] <= FEWER for t in tests):
        return 'fewer'
    return None


def named_chains(places):
    kinds = {slug: kind for slug, (_, kind) in fsc.CHAINS.items()}
    group = defaultdict(list)
    for p in places:
        if p['chain'] and kinds[p['chain']] == 'restaurant':
            group[p['chain']].append(p)
    everyone, chains = Peers(places), Peers([p for g in group.values() for p in g])
    big = {slug: g for slug, g in group.items() if len(g) >= NAMED_MIN}
    z = NormalDist().inv_cdf(1 - 0.05 / (2 * len(big) * len(CHECKS))) if big else 0
    out = []
    for slug, g in sorted(big.items(), key=lambda t: fsc.CHAINS[t[0]][0].lower()):
        n, got = Counter(p['source'] for p in g), defaultdict(Counter)
        by_code = Counter(c for p in g for c in p['points'])
        for p in g:
            for k in checks_of(p):
                got[p['source']][k] += 1
        row = {'chain': slug, 'name': fsc.CHAINS[slug][0], 'inspections': len(g), 'departments': len(n), 'checks': {}}
        for k in CHECKS:
            tests = [compare([(got[s][k], peers.expected(s, k, m, got[s][k])) for s, m in n.items()])
                     for peers in (everyone, chains)]
            t = tests[0]
            if not t:
                continue
            row['checks'][k] = {'cited': t['cited'], 'share': round(t['cited'] / len(g), 4),
                                'expected': round(t['expected'] / len(g), 4), 'ratio': round(t['ratio'], 2),
                                'against_chains': tests[1] and round(tests[1]['ratio'], 2), 'says': verdict(tests, z)}
            if k != 'low':
                top = [c for c, _ in by_code.most_common() if fsp.PROBLEMS.get(c) == k][:2]
                row['checks'][k]['mostly'] = [[c, round(by_code[c] / len(g), 4)] for c in top]
        out.append(row)
    return {'z': round(z, 2), 'comparisons': len(big) * len(CHECKS), 'list': out}


def kinds_against_others(places):
    """Each kind of chain against the kitchens matched to no chain, under the
    same departments: the share graded C or F, and cited by area."""
    kinds = {slug: kind for slug, (_, kind) in fsc.CHAINS.items()}
    others = Peers([p for p in places if not p['chain']])
    n, got, expected = Counter(), defaultdict(Counter), defaultdict(Counter)
    for p in places:
        s = p['source']
        if not p['chain'] or others.n[s] < PEERS_MIN:
            continue
        kind = kinds[p['chain']]
        n[kind] += 1
        for k in checks_of(p):
            got[kind][k] += 1
        for k in CHECKS:
            expected[kind][k] += others.got[s][k] / others.n[s]
    return {'others': sum(others.n.values()),
            'list': [{'kind': kind, 'label': PLACE_WORDS[kind], 'inspections': m,
                      'checks': {k: {'share': round(got[kind][k] / m, 4), 'expected': round(expected[kind][k] / m, 4),
                                     'ratio': round(got[kind][k] / expected[kind][k], 2)} for k in CHECKS}}
                     for kind, m in n.most_common()]}


def why_not(rec, since):
    """Why a kitchen on file is not in the report ('' when it is), in the
    order fi.compact turns places away. The method section prints the counts."""
    from dinescores_pipeline import followup_type_class
    if rec.get('kind'):
        return 'institution'
    if str(rec.get('inspection_date') or '')[:10] < since:
        return 'older'
    if rec.get('vetted_grade') not in ('A', 'B', 'C', 'F'):
        return 'ungraded'
    latest = rec.get('latest') or []
    return 'followup' if latest and all(followup_type_class(x.get('inspection_type')) == 'f' for x in latest) else ''


def grade_then(rec, visits, judgments):
    """The letter a kitchen showed when `visits` (newest first) were all its
    visits, by the refresh's own rules: the blend with follow-ups held down
    (dp.history_grade), then the cap from the newest day's findings, which
    `latest` holds (scripts/d1_reweight.py)."""
    import d1_reweight as rw
    import followup_regrade as fr
    if not any(v[1] is not None for v in visits):
        return None
    entries = fr.flagged_history({**rec, 'visits': visits})
    _, letter, _ = rw.dp.history_grade(entries)
    if letter == 'F' or rw.dp._h_is_reopening(rw.dp.followup_effective(entries)[0]):
        return letter                          # nothing lower, or a reopening's own C
    return rw.dp.cap_grade(letter, rw.day_cap(rec, judgments)[0])


def _cached_judgments(recs):
    """The stored readings of these kitchens' findings (data/jev_judgments)."""
    import d1_reweight as rw
    need = {rw.jr.normalize_text(str(v[2])) for r in recs for x in r.get('latest') or [] for v in rw._report_lines(x) or []}
    cache = rw.jr.JudgmentCache(os.path.join(rw.REPO, 'data', 'jev_judgments')).load(
        only={rw.jr.judgment_key(t) for t in need}) if need else {}
    got = {t: cache.get(rw.jr.judgment_key(t)) for t in need}
    return {t: j for t, j in ((t, rw.jr.judgment_from_record(c)) for t, c in got.items() if c) if j}


def at_year_end(rec, end, judgments):
    """A kitchen inspected again after `end`, as it stood on that day."""
    visits = [v for v in rec['visits'] if v[0] <= end]
    day = max((v[0] for v in visits), default='')
    scores = [v[1] for v in visits if v[0] == day and v[1] is not None]
    return {**rec, 'inspection_date': day, 'risk_score': min(scores, default=None),
            'vetted_grade': grade_then(rec, visits, judgments)}


def read_year(paths, kinds, end, later):
    """The kitchens whose latest visit is in or before the year. One that was
    inspected again since goes on `later`, for `at_year_end`."""
    until = None
    for line in fi.read_files(paths, kinds):
        rec = json.loads(line) if isinstance(line, str) else line
        if 'id' not in rec:
            until = rec.get('until')
        elif str(rec.get('inspection_date') or '')[:10] <= end:
            yield rec
        elif until != end:
            raise SystemExit(f"{rec['id']} was inspected after {end}: export with grades and until={end}")
        else:
            later.append(rec)


def _keep_judgments(judgments):
    global JUDGMENTS
    JUDGMENTS = judgments


def _read_later(args):
    recs, since, end = args
    return _read(([at_year_end(r, end, JUDGMENTS) for r in recs], since))


def _read(args):
    lines, since = args
    recs = [r for r in (json.loads(x) if isinstance(x, str) else x for x in lines) if 'id' in r]
    return fi._compact_json((recs, since)), Counter(why_not(r, since) for r in recs)


def report(places, year, today, why=None):
    since, end = f'{year}-01-01', min(today, date(year, 12, 31))
    silent = fi.silent_sources(places)
    kept = [p for p in places if p['source'] not in silent and since <= p['day'] <= end.isoformat()]
    by_state = defaultdict(list)
    for p in kept:
        if p['state']:
            by_state[p['state']].append(p)
    states = {st: fi.overview(g) for st, g in by_state.items() if len(g) >= fi.MIN_AREA}
    top3 = Counter(r['problem'] for o in states.values() for r in o['problems'][:3])
    first = Counter(o['problems'][0]['problem'] for o in states.values() if o['problems'])
    us = fi.overview(kept, top3)
    n = len(kept)
    risk = {c for c in fi.CODES if c in RISK}
    recent = [p for p in kept if p['day'] >= (end - timedelta(days=90)).isoformat()]
    quarter = fi.overview(recent)
    us['serious_any'] = sum(1 for p in kept if any(p['serious'].values()))
    us['risk_factor_any'] = sum(1 for p in kept if risk & set(p['points']))
    us['rodents_or_roaches'] = sum(1 for p in kept if {'rodents', 'roaches'} & set(p['points']))
    us['findings'] = sum(p['lines'] for p in kept)
    us['unsorted'] = sum(p['count'].get(fsp.OTHER, 0) for p in kept)
    return {
        'as_of': today.isoformat(), 'year': year, 'kitchens': n,
        'left_out': {'departments': len(silent), 'kitchens': sum(p['source'] in silent for p in places)},
        'on_file': {'kitchens': sum((why or {}).values()), **{k: (why or {}).get(k, 0) for k in WHY_NOT}},
        'us': us,
        'last_90_days': {'kitchens': len(recent), 'top': [r['problem'] for r in quarter['problems'][:3]],
                         'holding_temps': next(r['share'] for r in quarter['problems'] if r['problem'] == 'holding_temps')},
        'state_first': dict(first.most_common()),
        'states': [{'state': st, 'kitchens': o['places'], 'departments': o['departments'],
                    'top': [[r['problem'], r['share']] for r in o['problems'][:3]]} for st, o in sorted(states.items())],
        'kinds': kinds_against_others(kept),
        'chains': named_chains(kept),
    }


def risk_codes():
    """The problems functions/_lib/insight_problems.js marks as CDC risk
    factors: the last argument of each P(...) entry."""
    import re
    with open(os.path.join(HERE, '..', 'functions', '_lib', 'insight_problems.js'), encoding='utf-8') as f:
        text = f.read()
    return {m[1] for m in re.finditer(r"^  (\w+): P\((.*?)\),$", text, re.M | re.S) if m[2].rstrip().endswith('true')}


RISK = risk_codes()


def main():
    ap = argparse.ArgumentParser(description=__doc__.split('\n')[0])
    ap.add_argument('files', nargs='+', help='d1_export.py --grades files')
    ap.add_argument('--kinds', help='a d1_export.py --places file, for an older export without the kind column')
    ap.add_argument('--edition', required=True)
    ap.add_argument('--year', type=int, required=True)
    ap.add_argument('--today', help='YYYY-MM-DD, the day the export was made (default: read from it)')
    ap.add_argument('--jobs', type=int, default=os.cpu_count() or 2)
    a = ap.parse_args()
    with gzip.open(a.files[0], 'rt', encoding='utf-8') as f:
        today = date.fromisoformat(a.today or json.loads(f.readline())['exported_at'][:10])
    since, end, kinds = f'{a.year}-01-01', f'{a.year}-12-31', {}
    if a.kinds:
        with gzip.open(a.kinds, 'rt', encoding='utf-8') as f:
            kinds = {r['id']: r['kind'] for r in map(json.loads, f) if r.get('kind')}
    t0, places, why, later = time.time(), [], Counter(), []
    with Pool(a.jobs) as pool:
        for got, turned_away in pool.imap_unordered(_read, ((c, since) for c in fi._chunks(read_year(a.files, kinds, end, later)))):
            places += got
            why += turned_away
    if later:
        print(f'{len(later)} kitchens inspected again after {end}', flush=True)
        with Pool(a.jobs, _keep_judgments, (_cached_judgments(later),)) as pool:
            for got, turned_away in pool.imap_unordered(_read_later, ((c, since, end) for c in fi._chunks(later, 500))):
                places += got
                why += turned_away
    places.sort(key=lambda p: p['id'])
    out = report(places, a.year, today, why)
    path = os.path.join(HERE, '..', 'data', 'reports', f'{a.edition}.json')
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, 'w', encoding='utf-8') as f:
        json.dump({'edition': a.edition, **out}, f, ensure_ascii=False, indent=1)
        f.write('\n')
    print(f"{out['kitchens']} kitchens, {len(out['chains']['list'])} chains named ({time.time() - t0:.0f}s): {path}")


if __name__ == '__main__':
    main()
