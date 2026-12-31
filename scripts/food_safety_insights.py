#!/usr/bin/env python3
"""Food safety insights: what inspectors cite most, where, and at which chains.

The public API and the MCP server answer one-restaurant questions from the
live tables. A broad one ("what is the biggest opportunity to improve food
safety in America over the last 90 days", "which restaurants have the biggest
problem with maintenance", "what should McDonald's fix first") needs every
kitchen's findings at once, which must never be read inside a request (D1
answers one query at a time). So this job reads them once a week, sorts each
cited line into a plain problem type (scripts/food_safety_problems.py), matches
places to chains by name (scripts/food_safety_chains.py) and writes the answers
into one small table the API reads by primary key:

    insights(scope, key, body, run)     PRIMARY KEY (scope, key)

    meta      'meta'                    how it was counted, as of when
    overview  'us|90', 'tx|365', 'tx/dallas|365'
    worst     '<area or problem>|us|90'        the places cited most for it
    chains    '<all, area or problem>|90'      every chain against its peers
    chain     '<slug>|365'              one chain's report

    CLOUDFLARE_API_TOKEN=... CLOUDFLARE_ACCOUNT_ID=... \\
        python3 scripts/food_safety_insights.py --sql insights.sql
    python3 scripts/food_safety_insights.py --from export.jsonl ... --sql x.sql

How it counts:

- One vote a kitchen: each place's latest inspection, when it falls in the
  window (90 or 365 days). A place whose latest visit is a follow-up is left
  out: a follow-up looks at a few items only.
- Restaurants and stores. Places tagged as schools, child care, hospitals and
  care homes are left out.
- Departments that publish scores and no findings are left out whole (they
  would read as spotless); `silent_sources` finds them from the data.
- Points are the ones the grade uses: priority 5, priority foundation 2,
  core 1, at most POINTS_CAP a problem at one place, so a department that
  writes one problem on ten lines counts about as much as its neighbor.
- A chain is compared with what the same departments cite at everyone else:
  the expected count is the sum, over the chain's places, of the share of that
  department's kitchens cited for the problem. Departments differ far more
  than chains do, so a raw share would only say where a chain has stores.

This never touches a grade. Read-only on every table but its own.
"""
import argparse
import gzip
import json
import math
import os
import re
import sys
import time
from collections import Counter, defaultdict
from datetime import date, timedelta
from functools import lru_cache
from multiprocessing import Pool

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.dirname(HERE))

import food_safety_problems as fsp          # noqa: E402
import food_safety_chains as fsc            # noqa: E402

WINDOWS = (90, 365)
TIER_POINTS = {'priority': 5, 'priority_foundation': 2, 'core': 1}
POINTS_CAP = 10            # a problem's points at one place
SMOOTH = 40                # places of the national rate mixed into a department's
MIN_AREA = 100             # recent places a state or city needs for its own overview
MIN_CHAIN = 40             # recent places a chain needs to be ranked
MIN_CHAIN_STATE = 10
MIN_EXPECTED = 5
WORST_US, WORST_STATE, WORST_CITY = 25, 15, 8
WORST_PER_SOURCE = 3       # of the nationwide list, so one strict department does not fill it
WORST_PER_CHAIN = 3
UNITS_MAX = 40             # C and F places listed in a chain's report
CITY_PROBLEMS = 12         # problems a city's overview keeps
QUOTE_MAX = 160
BODY_MAX = 90_000          # a D1 statement may be 100 KB

CODES = tuple(fsp.PROBLEMS)
AREA_OF = fsp.PROBLEMS
KEYS = fsp.AREAS + CODES

INSIGHTS_SQL = """
SELECT r.id, r.name, r.city, r.state, r.source, r.inspection_date, r.risk_score,
       r.vetted_grade, r.kind, i.inspection_type AS insp_type, i.violations AS insp_violations
FROM (SELECT id, name, city, state, source, inspection_date, risk_score, vetted_grade, kind
        FROM restaurants WHERE id > ?1 ORDER BY id LIMIT ?2) AS r
LEFT JOIN inspections AS i ON i.restaurant_id = r.id AND i.inspection_date = r.inspection_date
ORDER BY r.id
"""

# 2,395 Macomb County MI names carry the page's own introduction (2026-12-29).
_NAME_JUNK = re.compile(r'^Macomb County Health Department\b.*?reference number\.?\s*', re.I | re.S)


def clean_name(name):
    return ' '.join(_NAME_JUNK.sub('', str(name or '')).split())


def tier_points(tier):
    """Points of one stored line's tier; 0 for a line that never counted."""
    t = str(tier or '')
    if t in ('note', 'note-on-cited'):
        return 0
    return TIER_POINTS.get(t[5:] if t.startswith('note-') else t, 0)


@lru_cache(maxsize=200_000)
def _sorted_line(text):
    from dinescores_pipeline import finding_text
    t = finding_text(text)
    code = fsp.problem_of(t)
    return code, (fsp.holding_side(t) if code == 'holding_temps' else None)


def compact(rec, since):
    """One place as the aggregator reads it, or None when it does not count.
    rec: id, name, city, state, source, inspection_date, risk_score,
    vetted_grade, kind, latest [{inspection_type, violations}]."""
    from dinescores_pipeline import followup_type_class
    day = str(rec.get('inspection_date') or '')[:10]
    if day < since or rec.get('kind') or rec.get('vetted_grade') not in ('A', 'B', 'C', 'F'):
        return None
    latest = rec.get('latest') or []
    if latest and all(followup_type_class(x.get('inspection_type')) == 'f' for x in latest):
        return None
    points, serious, count, quotes, sides, seen = Counter(), Counter(), Counter(), {}, Counter(), set()
    lines = 0
    for visit in latest:
        try:
            cited = json.loads(visit.get('violations') or '[]') or []
        except ValueError:
            continue
        for v in cited:
            if not isinstance(v, list) or len(v) < 3:
                continue
            p, text = tier_points(v[1]), str(v[2] or '')
            if not p or text in seen:      # two reports of a day repeat lines
                continue
            seen.add(text)
            lines += 1
            code, side = _sorted_line(text)
            points[code] += p
            count[code] += 1
            serious[code] += p == 5
            if side:
                sides[side] += 1
            quotes.setdefault(code, []).append((p, text))
    for code in points:
        points[code] = min(points[code], POINTS_CAP)
    return {
        'id': rec['id'], 'name': clean_name(rec.get('name')), 'city': rec.get('city') or '',
        'state': (rec.get('state') or '').upper(), 'source': rec.get('source') or '', 'day': day,
        'grade': rec['vetted_grade'], 'score': rec.get('risk_score') or 0,
        'chain': fsc.chain_of(clean_name(rec.get('name'))),
        'points': dict(points), 'serious': dict(serious), 'count': dict(count), 'lines': lines,
        'sides': dict(sides), 'quotes': quotes,
    }


def silent_sources(places):
    """The departments that publish no findings: of their places scored under
    100, fewer than half have one line on file (or no place has any)."""
    under, told, any_ = Counter(), Counter(), Counter()
    for p in places:
        any_[p['source']] += p['lines'] > 0
        if p['score'] < 100:
            under[p['source']] += 1
            told[p['source']] += p['lines'] > 0
    return {s for s in {p['source'] for p in places}
            if not any_[s] or (under[s] >= 5 and told[s] < under[s] / 2)}


def _r(x, n=3):
    return None if x is None else round(x, n)


def overview(places, top3_of=None, most=None):
    """What a set of places was cited for, problem by problem."""
    n = len(places)
    grades = Counter(p['grade'] for p in places)
    low = [p for p in places if p['grade'] in 'CF']
    cited, low_cited, a_cited, pts, serious = Counter(), Counter(), Counter(), Counter(), Counter()
    sides, area_cited, area_pts = Counter(), Counter(), Counter()
    na = grades['A']
    for p in places:
        areas = set()
        for code, v in p['points'].items():
            pts[code] += v
            cited[code] += 1
            serious[code] += p['serious'].get(code, 0) > 0
            if p['grade'] in 'CF':
                low_cited[code] += 1
            elif p['grade'] == 'A':
                a_cited[code] += 1
            if code in AREA_OF:
                areas.add(AREA_OF[code])
                area_pts[AREA_OF[code]] += v
        for a in areas:
            area_cited[a] += 1
        sides['cold'] += 'cold' in p['sides']
        sides['hot'] += 'hot' in p['sides']
    total = sum(pts.values()) or 1
    problems = []
    for code in sorted(CODES, key=lambda c: -pts[c])[:most]:
        if not cited[code]:
            continue
        row = {'problem': code, 'cited': cited[code], 'share': _r(cited[code] / n),
               'points': pts[code], 'points_share': _r(pts[code] / total), 'serious': serious[code],
               'low_share': _r(low_cited[code] / len(low)) if low else None,
               'a_share': _r(a_cited[code] / na) if na else None}
        if code == 'holding_temps':
            row['cold'], row['hot'] = sides['cold'], sides['hot']
        if top3_of:
            row['states_top3'] = top3_of.get(code, 0)
        problems.append(row)
    return {
        'places': n, 'departments': len({p['source'] for p in places}),
        'from': min(p['day'] for p in places), 'to': max(p['day'] for p in places),
        'grades': {g: grades[g] for g in 'ABCF'},
        'none_cited': sum(1 for p in places if not p['points']),
        'areas': [{'area': a, 'cited': area_cited[a], 'share': _r(area_cited[a] / n),
                   'points_share': _r(area_pts[a] / total)}
                  for a in sorted(fsp.AREAS, key=lambda a: -area_pts[a])],
        'problems': problems,
    }


def _codes_of(key):
    return [c for c in CODES if AREA_OF[c] == key] if key in fsp.AREAS else [key]


# what stands in front of the inspector's words: an item number, a code cite
_LEAD = re.compile(r'^(?:\d{1,2}[A-Z]?\s*[:.]\s+)?(?:[\d-]+\.[\d.]+(?:\([A-Za-z0-9]+\))*(?:-\([A-Z]\))?\s+)?'
                   r'(?:VIOLATION OF SECTION\s+\S+\s+)?(?=\S*[A-Za-z])')


def _short(text):
    t = _LEAD.sub('', ' '.join(text.split()))
    return t if len(t) <= QUOTE_MAX else t[:QUOTE_MAX].rsplit(' ', 1)[0].rstrip(' ,;:-') + '...'


def worst(places, key, top, per_source=None, quoted=3):
    """The places whose latest inspection cited `key` (an area or a problem)
    hardest: points, then number of findings, then the newest."""
    codes = _codes_of(key)
    scored = []
    for p in places:
        pts = sum(p['points'].get(c, 0) for c in codes)
        if pts:
            scored.append((pts, sum(p['count'].get(c, 0) for c in codes), p['day'], p['id'], p))
    scored.sort(key=lambda t: t[:4], reverse=True)
    out, by_source, by_chain = [], Counter(), Counter()
    for pts, n, day, _, p in scored:
        if per_source and by_source[p['source']] >= per_source:
            continue
        if p['chain'] and by_chain[p['chain']] >= WORST_PER_CHAIN:
            continue
        by_source[p['source']] += 1
        by_chain[p['chain']] += 1
        quotes = sorted((q for c in codes for q in p['quotes'].get(c, [])), key=lambda q: -q[0])
        out.append({'id': p['id'], 'day': day, 'points': pts, 'findings': n,
                    'problems': [c for c in codes if c in p['points']],
                    'found': [_short(q[1]) for q in quotes[:quoted]]})
        if len(out) >= top:
            break
    return {'cited_places': len(scored), 'places': len(places), 'list': out}


class Rates:
    """What each department cites at its kitchens: the share cited for each
    problem and area, and the points, smoothed toward the country's."""

    def __init__(self, places):
        self.n = Counter(p['source'] for p in places)
        self.cited, self.pts = defaultdict(Counter), defaultdict(Counter)
        self.low = Counter()
        for p in places:
            s = p['source']
            self.low[s] += p['grade'] in 'CF'
            for k in place_keys(p):
                self.cited[s][k] += 1
            for c, v in p['points'].items():
                self.pts[s][c] += v
        total = len(places) or 1
        self.g_cited = {k: sum(c[k] for c in self.cited.values()) / total for k in KEYS}
        self.g_pts = {k: sum(c[k] for c in self.pts.values()) / total for k in CODES}
        self.g_low = sum(self.low.values()) / total

    def _s(self, got, n, base):
        return (got + SMOOTH * base) / (n + SMOOTH)

    def expected(self, counts):
        """(cited per key, points per problem, C and F places) that places
        spread as `counts` {source: places} would have at their departments'
        usual rates."""
        cited, pts, low = Counter(), Counter(), 0.0
        for s, m in counts.items():
            n = self.n[s]
            for k in KEYS:
                cited[k] += m * self._s(self.cited[s][k], n, self.g_cited[k])
            for c in CODES:
                pts[c] += m * self._s(self.pts[s][c], n, self.g_pts[c])
            low += m * self._s(self.low[s], n, self.g_low)
        return cited, pts, low


def place_keys(p):
    keys = {c for c in p['points'] if c in AREA_OF}
    return keys | {AREA_OF[c] for c in keys}


def bounds(observed, expected):
    """(ratio, low, high): how many times the expected count, and the range
    chance alone could explain (about 90%)."""
    if expected <= 0:
        return None, None, None
    spread = 1.645 * math.sqrt(max(observed, 1))
    return observed / expected, max(0.0, observed - spread) / expected, (observed + spread) / expected


def chain_tables(places, rates, window):
    """({slug: report}, {key: ranking}) for the chains on file."""
    by_chain = defaultdict(list)
    for p in places:
        if p['chain']:
            by_chain[p['chain']].append(p)
    reports, rank = {}, defaultdict(list)
    for slug, group in by_chain.items():
        n = len(group)
        if n < MIN_CHAIN:
            continue
        name, kind = fsc.CHAINS[slug]
        ex_cited, ex_pts, ex_low = rates.expected(Counter(p['source'] for p in group))
        got = Counter(k for p in group for k in place_keys(p))
        pts, serious = Counter(), Counter()
        for p in group:
            for c, v in p['points'].items():
                pts[c] += v
                serious[c] += p['serious'].get(c, 0) > 0
        total, ex_total = sum(pts[c] for c in CODES) or 1, sum(ex_pts.values())
        low = [p for p in group if p['grade'] in 'CF']
        ratio, lo, hi = bounds(len(low), ex_low)

        def versus(k):
            x, a, b = bounds(got[k], ex_cited[k])
            return {'cited': got[k], 'share': _r(got[k] / n), 'peer_share': _r(ex_cited[k] / n),
                    'ratio': _r(x, 2), 'low': _r(a, 2), 'high': _r(b, 2)}

        problems = [{'problem': c, **versus(c), 'points_share': _r(pts[c] / total),
                     'extra_points': round(pts[c] - ex_pts[c]), 'serious': serious[c]}
                    for c in sorted(CODES, key=lambda c: -pts[c]) if got[c]]
        states = []
        by_state = defaultdict(list)
        for p in group:
            by_state[p['state']].append(p)
        for st, g in by_state.items():
            if len(g) < MIN_CHAIN_STATE:
                continue
            _, e_pts, e_low = rates.expected(Counter(p['source'] for p in g))
            st_pts = Counter()
            for p in g:
                st_pts.update({c: v for c, v in p['points'].items() if c in AREA_OF})
            states.append({'state': st, 'places': len(g), 'low': sum(p['grade'] in 'CF' for p in g),
                           'expected_low': _r(e_low, 1),
                           'points_ratio': _r(sum(st_pts.values()) / (sum(e_pts.values()) or 1), 2),
                           'top': [c for c, _ in st_pts.most_common(2)]})
        states.sort(key=lambda s: (-s['points_ratio'], -s['places']))
        low.sort(key=lambda p: (p['grade'] != 'F', -sum(p['points'].values()), p['id']))
        reports[slug] = {
            'chain': slug, 'name': name, 'kind': kind, 'places': n,
            'states': len(by_state), 'departments': len({p['source'] for p in group}),
            'from': min(p['day'] for p in group), 'to': max(p['day'] for p in group),
            'grades': {g: sum(p['grade'] == g for p in group) for g in 'ABCF'},
            'none_cited': sum(1 for p in group if not p['points']),
            'low': {'places': len(low), 'share': _r(len(low) / n), 'peer_share': _r(ex_low / n),
                    'ratio': _r(ratio, 2), 'low': _r(lo, 2), 'high': _r(hi, 2)},
            'points_ratio': _r(total / (ex_total or 1), 2),
            'areas': [{'area': a, **versus(a)} for a in fsp.AREAS],
            'problems': problems, 'by_state': states[:40],
            'units': [{'id': p['id'], 'day': p['day'],
                       'top': [c for c, _ in Counter({c: v for c, v in p['points'].items()
                                                     if c in AREA_OF}).most_common(3)]}
                      for p in low[:UNITS_MAX]],
        }
        base = {'chain': slug, 'name': name, 'kind': kind, 'places': n}
        if ex_low >= MIN_EXPECTED:
            rank['all'].append({**base, 'low_places': len(low), 'share': _r(len(low) / n),
                                'peer_share': _r(ex_low / n), 'ratio': _r(ratio, 2),
                                'low': _r(lo, 2), 'high': _r(hi, 2), 'cited': len(low),
                                'points_ratio': _r(total / (ex_total or 1), 2)})
        for k in KEYS:
            if ex_cited[k] >= MIN_EXPECTED:
                rank[k].append({**base, **versus(k)})
    for k in rank:
        rank[k].sort(key=lambda r: (-r['low'], -r['ratio'], r['chain']))
    return reports, rank


def city_key(state, city):
    return f"{state.lower()}/{' '.join(city.lower().split())}"


def build(places, today):
    """Every row of the table: {(scope, key): body}."""
    rows = {}
    silent = silent_sources(places)
    kept = [p for p in places if p['source'] not in silent]
    meta = {'as_of': today.isoformat(), 'windows': list(WINDOWS), 'silent_departments': sorted(silent),
            'silent_places': len(places) - len(kept), 'chains': {}, 'counts': {}}
    for w in WINDOWS:
        since = (today - timedelta(days=w)).isoformat()
        inside = [p for p in kept if p['day'] >= since]
        if not inside:
            continue
        areas = defaultdict(list)
        for p in inside:
            if p['state']:
                areas[p['state'].lower()].append(p)
                if p['city']:
                    areas[city_key(p['state'], p['city'])].append(p)
        areas = {k: v for k, v in areas.items() if len(v) >= MIN_AREA}
        states = {k: overview(v) for k, v in areas.items() if '/' not in k}
        top3 = Counter(r['problem'] for o in states.values() for r in o['problems'][:3])
        us = overview(inside, top3)
        us['states'] = len(states)
        us['state_top'] = {k.upper(): [r['problem'] for r in o['problems'][:3]] for k, o in sorted(states.items())}
        other = sum(p['count'].get(fsp.OTHER, 0) for p in inside)
        lines = sum(p['lines'] for p in inside)
        us['findings'], us['unsorted'] = lines, other
        rows['overview', f'us|{w}'] = us
        for k, v in areas.items():
            rows['overview', f'{k}|{w}'] = states.get(k) or overview(v, most=CITY_PROBLEMS)
        for key in KEYS:
            rows['worst', f'{key}|us|{w}'] = worst(inside, key, WORST_US, WORST_PER_SOURCE)
        for k, v in areas.items():
            # The lists are most of the table's size: one problem's list by
            # state for the year alone, and a city's by area, without quotes.
            city = '/' in k
            if city and w != max(WINDOWS):
                continue
            for key in (KEYS if not city and w == max(WINDOWS) else fsp.AREAS):
                got = worst(v, key, WORST_CITY if city else WORST_STATE, quoted=0 if city else 2 if key in fsp.AREAS else 1)
                if got['list']:
                    rows['worst', f'{key}|{k}|{w}'] = got
        reports, rank = chain_tables(inside, Rates(inside), w)
        for slug, rep in reports.items():
            rows['chain', f'{slug}|{w}'] = rep
            meta['chains'].setdefault(slug, [rep['name'], rep['kind'], {}])[2][str(w)] = rep['places']
        for k, lst in rank.items():
            rows['chains', f'{k}|{w}'] = {'list': lst}
        meta['counts'][str(w)] = {'places': len(inside), 'findings': lines, 'unsorted': other,
                                  'departments': us['departments'], 'states': len({p['state'] for p in inside}),
                                  'chains': len(reports)}
    rows['meta', 'meta'] = meta
    return rows


# ---------------------------------------------------------------- in and out

def write_sql(rows, path, run):
    """One upsert a row, then the rows of earlier runs go: every statement can
    run twice, and a reader never sees an empty table."""
    q = lambda s: "'" + str(s).replace("'", "''") + "'"
    big = 0
    with open(path, 'w', encoding='utf-8') as f:
        f.write('CREATE TABLE IF NOT EXISTS insights (scope TEXT NOT NULL, key TEXT NOT NULL, '
                'body TEXT NOT NULL, run TEXT NOT NULL, PRIMARY KEY (scope, key)) WITHOUT ROWID;\n')
        for (scope, key), body in sorted(rows.items()):
            text = json.dumps(body, ensure_ascii=False, separators=(',', ':'))
            if len(text.encode()) > BODY_MAX:
                raise SystemExit(f'{scope} {key} is {len(text.encode())} bytes, over {BODY_MAX}')
            big = max(big, len(text.encode()))
            f.write(f'INSERT INTO insights (scope, key, body, run) VALUES ({q(scope)}, {q(key)}, {q(text)}, {q(run)}) '
                    'ON CONFLICT(scope, key) DO UPDATE SET body = excluded.body, run = excluded.run;\n')
        f.write(f'DELETE FROM insights WHERE run <> {q(run)};\n')
    return big


def _compact_json(args):
    lines, since = args
    out = []
    for line in lines:
        rec = json.loads(line) if isinstance(line, str) else line
        if 'id' in rec:
            p = compact(rec, since)
            if p:
                out.append(p)
    return out


def _chunks(items, size=4000):
    buf = []
    for x in items:
        buf.append(x)
        if len(buf) >= size:
            yield buf
            buf = []
    if buf:
        yield buf


def read_d1(page_size=1000, pause=0.25):
    """The live rows, page by page by primary key (never a scan in one
    query), with a pause between so visitors' reads are not queued behind."""
    import d1_export
    token = os.environ.get('CLOUDFLARE_API_TOKEN', '')
    account = os.environ.get('CLOUDFLARE_ACCOUNT_ID', '')
    if not token or not account:
        raise SystemExit('CLOUDFLARE_API_TOKEN and CLOUDFLARE_ACCOUNT_ID are required')
    url = d1_export.API.format(account=account, database=d1_export.database_id())
    last, seen, t0 = '', 0, time.time()
    while True:
        rows = d1_export.query(url, token, INSIGHTS_SQL, [last, page_size])
        if not rows:
            return
        grouped = {}
        for row in rows:
            rec = grouped.setdefault(row['id'], {**row, 'latest': []})
            rec['latest'].append({'inspection_type': row.get('insp_type'), 'violations': row.get('insp_violations')})
        yield from grouped.values()
        seen += len(grouped)
        last = max(grouped)
        if seen % 100000 < page_size:
            print(f'  {seen} places ({time.time() - t0:.0f}s)', flush=True)
        if len(grouped) < page_size:
            return
        time.sleep(pause)


def read_files(paths, kinds):
    for path in paths:
        op = gzip.open if path.endswith('.gz') else open
        with op(path, 'rt', encoding='utf-8') as f:
            for line in f:
                if kinds:
                    rec = json.loads(line)
                    if 'id' in rec:
                        rec['kind'] = kinds.get(rec['id'])
                        yield rec
                else:
                    yield line


def main():
    ap = argparse.ArgumentParser(description=__doc__.split('\n')[0])
    ap.add_argument('--from', dest='files', nargs='+', help='d1_export.py --grades files instead of the live database')
    ap.add_argument('--kinds', help='a d1_export.py --places file, for the kind the --grades export lacks')
    ap.add_argument('--sql', required=True)
    ap.add_argument('--today', help='YYYY-MM-DD (default: today, UTC)')
    ap.add_argument('--summary', help='append a markdown summary to this file')
    ap.add_argument('--jobs', type=int, default=os.cpu_count() or 2)
    a = ap.parse_args()
    today = date.fromisoformat(a.today) if a.today else date.fromisoformat(time.strftime('%Y-%m-%d', time.gmtime()))
    since = (today - timedelta(days=max(WINDOWS))).isoformat()
    kinds = {}
    if a.kinds:
        with gzip.open(a.kinds, 'rt', encoding='utf-8') as f:
            kinds = {r['id']: r['kind'] for r in map(json.loads, f) if r.get('kind')}
    t0 = time.time()
    source = read_files(a.files, kinds) if a.files else read_d1()
    places = []
    with Pool(a.jobs) as pool:
        for got in pool.imap_unordered(_compact_json, ((c, since) for c in _chunks(source))):
            places += got
    # a date after today is a typing error at the department
    places = sorted((p for p in places if p['day'] <= today.isoformat()), key=lambda p: p['id'])
    if len(places) < 1000 and not a.files:
        raise SystemExit(f'only {len(places)} places read; keeping the stored insights')
    print(f'{len(places)} places inspected since {since} ({time.time() - t0:.0f}s)', flush=True)
    rows = build(places, today)
    big = write_sql(rows, a.sql, time.strftime('%Y%m%dT%H%M%SZ', time.gmtime()))
    scopes = Counter(s for s, _ in rows)
    size = os.path.getsize(a.sql)
    c = rows['meta', 'meta']['counts']
    lines = [f'Food safety insights as of {today}: {sum(scopes.values())} rows, {size / 1e6:.1f} MB, '
             f'largest {big / 1000:.0f} KB ({time.time() - t0:.0f}s)', '', '| window | places | findings | unsorted | departments | chains |',
             '|---|---|---|---|---|---|']
    lines += [f"| {w} days | {v['places']} | {v['findings']} | {v['unsorted']} | {v['departments']} | {v['chains']} |" for w, v in c.items()]
    lines += ['', ', '.join(f'{k} {v}' for k, v in scopes.items()), '',
              f"Departments that publish no findings, left out: {len(rows['meta', 'meta']['silent_departments'])}"]
    print('\n'.join(lines))
    if a.summary:
        with open(a.summary, 'a', encoding='utf-8') as f:
            f.write('\n'.join(lines) + '\n')


if __name__ == '__main__':
    main()
