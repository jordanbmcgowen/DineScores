#!/usr/bin/env python3
"""
sacramento_not_kitchen.py: take Sacramento County's stormwater and pool
reports out of the stored kitchen inspections, give a kitchen visit back the
result of its own report, and re-grade the places they touched. Stdlib only.

    classify --layer layer.json --portal probe.json [probe.json ...] \\
        [--out data/sacramento_not_kitchen.json]
    read     --export sac_export.jsonl.gz --out out/before.jsonl.gz
    plan     --before out/before.jsonl.gz --out-dir out [--tell-followers] [--summary FILE]
    data-js  --before out/before.jsonl.gz --data-js public/data.js
    undo     --before out/before.jsonl.gz --out undo.sql

The county's open layer (Food_Inspections/FeatureServer/1) lists every report
filed at a facility that holds a food permit, under the food permit: the
placard food inspections (PASS, CONDITIONAL PASS, CLOSED), and beside them the
separate Stormwater Inspection Report at a restaurant and the pool and spa
inspections at a gym, hotel or care home (IN COMPLIANCE, MINOR / CRITICAL
VIOLATIONS, a permit's SUSPENSION / REINSTATEMENT). The old layer reader
(`fetch_sacramento`, label 'Sacramento County Open Data') stored one visit a
facility and day with a score made up from the result word (100 / 85 / 60 /
70): a day with only those reports became a kitchen inspection, and a day with
both kinds took the result of whichever came first. The portal reader that
replaced it (label 'Sacramento County Health Dept') took a day's result from
all its reports, so a stormwater ROUTINE made the same day's food FOLLOW-UP a
graded routine visit. Checked on the reports themselves through the relay
(2026-12-27): "Stormwater - Food Facility", "Recreational Health".

The words alone do not tell them apart: a satellite food facility (a church
food closet, a school's test kitchen, an arena's stands) has no placard and
its food reports carry the same words. The layer's report id is the county
portal's inspection id, and the portal's day search lists the food (FOOD
PROTECTION) and pool (RECREATIONAL HEALTH) reports, never a stormwater
report. So a facility and day with no placard report counts as having no
kitchen report when the portal lists one of its reports as a pool's and none
as food, or, the portal listing none as food, when the facility is of a kind
that gets a placard and every report of the day is a routine or follow-up
with other words and no food violation named (`classify`).

`classify` builds that table from the layer and the portal's ids (probe runs
with mhd_row_ids); it is committed as data/sacramento_not_kitchen.json:
  not_kitchen   {"<facility>_<day>": [results]}  no kitchen report that day
  placard       {"<facility>_<day>": [type, result]}  the day's kitchen
                report, where the day also has another report
  own           {"<report id>": [type, result]}  a food report whose day's
                other reports led it in the portal reader

What a load changes (both Sacramento labels):
  - a stored layer row ('sac_<facility>_<day>') of a not_kitchen day goes;
  - a stored layer row of a placard day that carries another report's result
    takes its kitchen report's type, result and the layer reader's score for
    it (PASS 100, CONDITIONAL PASS 70, CLOSED 40);
  - a portal row whose stored type and result came from another report takes
    its own report's (a FOLLOW-UP stays one: the sitewide follow-up rule then
    keeps it from lifting the grade);
  - a place whose every stored inspection goes is deleted (guarded);
  - a place whose row stood on a changed day is rebuilt from its newest
    remaining day; a stored F that a removed visit's score may explain (an F
    over a blend under 70 with a newest visit of 70 or more) is read again
    from the newest day's text (scripts/d1_reweight.py `decide_cap`) and
    lifted to the blend when that text forces nothing; then every touched
    place is re-weighted with the refresh's own statements;
  - recent_lows rows of removed visits go and inspection_count is recounted.
Every statement is guarded on the row as it was read, so a row a refresh or a
history load rewrote since is left alone and loading twice changes nothing
more. `plan` saves the rows first (before.jsonl.gz, the undo copy), applies
the file twice to a SQLite copy and reports every letter that moves and every
follow on a place whose letter moves. With --tell-followers off (the default)
a follow that had nothing waiting takes the new letter without an e-mail.

Tests: python3 -m unittest tests.test_sacramento_not_kitchen
"""
import argparse
import gzip
import json
import os
import re
import sqlite3
import sys
from collections import Counter, defaultdict
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, REPO)
sys.path.insert(0, HERE)

import dinescores_pipeline as dp   # noqa: E402

TABLE = os.path.join(REPO, 'data', 'sacramento_not_kitchen.json')
LAYER_SOURCE = 'Sacramento County Open Data'
PORTAL_SOURCE = 'Sacramento County Health Dept'
SOURCES = (LAYER_SOURCE, PORTAL_SOURCE)
PLACARD = dp.SACP_PLACARD_RESULTS
# the layer reader's score for a kitchen visit's placard result
PLACARD_SCORE = {r: dp.SACRAMENTO_RESULT_RISK[r] for r in PLACARD}
IDS_PER_STATEMENT = 300
READ_IDS = 60
FOOD_PROGRAM_RE = re.compile(r'food', re.I)
QUIET_TABLE = 'sacp_quiet_follows'


def _day_of(ms):
    if isinstance(ms, (int, float)):
        return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime('%Y-%m-%d')
    return str(ms or '')[:10]


def _upper(text):
    return ' '.join(str(text or '').split()).upper()


def _title(text):
    """A layer word as the readers store it ('Conditional Pass', 'Follow-Up')."""
    return '-'.join(w[:1].upper() + w[1:] for w in str(text or '').title().split('-'))


# ─── CLASSIFY: the layer against the portal's food list ─────────────────────

# The facility kinds that get a placard: a report there with none of the
# placard words is the county's stormwater or pool report. Satellite food
# facilities, school meal programs, mobile food, farm stands, farmers' markets,
# veterans' halls and restricted food services file food reports with no
# placard, and are never judged by their words.
PLACARD_KINDS_RE = re.compile(
    r'^(RESTAURANT|RESTAURANT WITH BAR|BAR|FOOD PREP ESTAB|SEASONAL RESTAURANT|RETAIL MARKET\b.*|'
    r'BAKERY\b.*|COMMISSARY|LICENSED HEALTH CARE FACILITY)$')
# report types a stormwater or pool visit is filed under (a complaint, a
# permit or opening visit and an attempt are left alone)
OTHER_REPORT_TYPES = frozenset({'ROUTINE', 'FOLLOW-UP'})
# results that are no report's findings at all
NOT_A_RESULT_RE = re.compile(r'NOT APPLICABLE|NOT APPROVED|BUSINESS PLAN')


def classify(layer_rows, portal_rows, portal_days=()):
    """The table (see the module notes) from the layer's rows (ArcGIS
    attribute dicts with Description and Violation_Description) and the
    portal's [id, date, purpose, program, permit] rows.

    A facility and day with no placard report is not the kitchen's when the
    portal lists one of its reports as a pool inspection (RECREATIONAL
    HEALTH) or a stormwater one (STORM WATER) and none as food, or when the portal lists none as food and
    every report of it is a ROUTINE or FOLLOW-UP with words that are not a
    placard's (not NOT APPLICABLE), names no food violation, and the facility
    is of a kind that gets a placard (PLACARD_KINDS_RE). The portal's day
    search does not list every report of older days (42% of 2024's placard
    reports), so the absence of a report from it proves nothing; measured on
    the reports it does list (2024-01 to 2025-06), 3 in 400 restaurant
    reports the rule takes out were food reports."""
    program = {}
    for r in portal_rows:
        if r:
            program[_upper(r[0])] = _upper(r[3] if len(r) > 3 else 'FOOD PROTECTION')
    food = {k for k, v in program.items() if FOOD_PROGRAM_RE.search(v)}
    # pool and spa reports, and the rare stormwater report the day search lists
    pools = {k for k, v in program.items() if 'RECREATIONAL' in v or 'STORM' in v}
    days = defaultdict(list)
    kinds = {}
    for a in layer_rows:
        fid = str(a.get('Facility_ID') or '').strip()
        day = _day_of(a.get('Inspection_Date'))
        if not fid or not day:
            continue
        kinds[fid] = _upper(a.get('Description'))
        days[(fid, day)].append((dp._sacp_report_key(a.get('Inspection_Report')),
                                 _upper(a.get('Inspection_Type')), _upper(a.get('Inspection_Result')),
                                 bool(str(a.get('Violation_Description') or '').strip())))
    table = {'not_kitchen': {}, 'placard': {}, 'own': {}}
    stats = Counter()
    for (fid, day), reps in sorted(days.items()):
        placard = [r for r in reps if r[2] in PLACARD]
        others = [r for r in reps if r[2] not in PLACARD]
        if placard:
            stats['days with a placard report'] += 1
            if others:
                lead = max(placard, key=lambda r: (dp._sacp_visit_rank(r[1:3]), r[1:3]))
                table['placard'][f'{fid}_{day}'] = [lead[1], lead[2]]
                stats['  and another report'] += 1
        elif any(r[0] in food for r in reps):
            stats['no placard: a report on the portal food list (kept)'] += 1
        elif any(r[0] in pools for r in reps):
            table['not_kitchen'][f'{fid}_{day}'] = sorted({r[2] for r in reps}) + ['pool or stormwater (portal)']
            stats['no placard: a pool or stormwater report on the portal list'] += 1
        elif not PLACARD_KINDS_RE.match(kinds.get(fid, '')):
            stats['no placard: a facility kind with no placard (kept)'] += 1
        elif not all(r[1] in OTHER_REPORT_TYPES for r in reps):
            stats['no placard: a complaint, permit or attempted visit (kept)'] += 1
        elif any(NOT_A_RESULT_RE.search(r[2]) or not r[2] for r in reps):
            stats['no placard: a report with no result (kept)'] += 1
        elif any(r[3] for r in reps):
            stats['no placard: a report that names a food violation (kept)'] += 1
        else:
            table['not_kitchen'][f'{fid}_{day}'] = sorted({r[2] for r in reps})
            stats['no placard: stormwater or pool at a placard facility'] += 1
        # a food report the portal reader gave another report's type or result:
        # the day's lead over every report was not this one
        mine = [r for r in reps if r[0] in food]
        if len(reps) > 1 and mine:
            lead = max((r[1:3] for r in reps), key=lambda v: (dp._sacp_visit_rank(v), v))
            for r in mine:
                if r[1:3] != lead:
                    table['own'][r[0]] = [r[1], r[2]]
                    stats['food reports led by another report of their day'] += 1
    stats['portal food ids'] = len(food)
    stats['portal pool ids'] = len(pools)
    return table, stats


def load_portal(paths):
    """(rows, days) of probe outputs (mhd_probe.json: a list of slugs' results
    or one) with row_ids."""
    rows, days = [], set()
    for path in paths:
        with open(path, encoding='utf-8') as f:
            data = json.load(f)
        for res in data if isinstance(data, list) else [data]:
            rows += res.get('row_ids') or []
            days |= {d for d, n in (res.get('days') or {}).items() if n is not None}
    return rows, days


def cmd_classify(args):
    with open(args.layer, encoding='utf-8') as f:
        layer = json.load(f)
    if isinstance(layer, dict):
        layer = [x.get('attributes') or x for x in layer.get('features') or []]
    rows, days = load_portal(args.portal)
    table, stats = classify(layer, rows, days)
    table = {'about': 'Sacramento County: layer reports that are not a kitchen inspection '
                      '(scripts/sacramento_not_kitchen.py)',
             'made_at': datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'),
             'portal_days': [min(days), max(days)] if days else None,
             'stats': dict(stats), **table}
    with open(args.out, 'w', encoding='utf-8') as f:
        f.write('{\n')
        head = [k for k in table if not isinstance(table[k], dict) or k == 'stats']
        for k in head:
            f.write(f'  {json.dumps(k)}: {json.dumps(table[k], ensure_ascii=False)},\n')
        parts = ['not_kitchen', 'placard', 'own']
        for n, k in enumerate(parts):
            f.write(f'  {json.dumps(k)}: {{\n')
            items = sorted(table[k].items())
            for i, (key, val) in enumerate(items):
                f.write(f'    {json.dumps(key)}: {json.dumps(val)}' + (',' if i < len(items) - 1 else '') + '\n')
            f.write('  }' + (',' if n < len(parts) - 1 else '') + '\n')
        f.write('}\n')
    for k, v in stats.items():
        print(f'{k}: {v:,}')
    print(f'wrote {args.out}')


def load_table(path=TABLE):
    with open(path, encoding='utf-8') as f:
        return json.load(f)


# ─── WHAT A STORED INSPECTION BECOMES ────────────────────────────────────────

def verdict(insp, table):
    """('remove', None), ('fix', {type, result, score}), ('own', {type,
    result}) or (None, None) for one stored inspection of either label."""
    sid = str(insp.get('source_id') or '')
    result = _upper(insp.get('results'))
    if sid.startswith('sac_'):
        key = sid[4:]
        if key in table['not_kitchen'] and result not in PLACARD:
            return 'remove', None
        lead = table['placard'].get(key)
        if lead and result not in PLACARD:
            return 'fix', {'type': lead[0], 'result': lead[1], 'score': PLACARD_SCORE[lead[1]]}
        return None, None
    own = table['own'].get(sid.upper())
    # only where the stored words are another report's and its own carry a
    # placard (a NOT APPLICABLE routine keeps what it has)
    if own and own[1] in PLACARD and result not in PLACARD:
        return 'own', {'type': own[0], 'result': own[1]}
    return None, None


def changed_inspection(insp, kind, to):
    """The stored inspection as the load leaves it."""
    out = dict(insp)
    if kind == 'fix':
        out.update(inspection_type=to['type'], results=_title(to['result']), risk_score=to['score'])
    elif kind == 'own':
        out.update(inspection_type=_title(to['type']), results=_title(to['result']))
    return out


# ─── READ: the affected rows as they are (the undo copy) ────────────────────

def affected_ids(export_path, table):
    ids = set()
    with gzip.open(export_path, 'rt', encoding='utf-8') as f:
        header = json.loads(f.readline())
        if not header.get('history'):
            raise SystemExit('this needs the per-source history export (d1_export.py --sources)')
        for line in f:
            if not line.strip():
                continue
            row = json.loads(line)
            if row.get('source') in SOURCES and any(verdict(i, table)[0] for i in row.get('inspections') or ()):
                ids.add(row['id'])
    return header, ids


def read_rows(ids, run):
    """{'row', 'inspections', 'follows'} of each id, read by primary key and
    the inspections' restaurant index; a follow is its status and the letter
    last told, nothing that names a person."""
    ids = sorted(ids)
    for i in range(0, len(ids), READ_IDS):
        chunk = ids[i:i + READ_IDS]
        marks = ','.join(f'?{n + 1}' for n in range(len(chunk)))
        recs = {r['id']: {'row': dict(r), 'inspections': [], 'follows': []}
                for r in run(f'SELECT * FROM restaurants WHERE id IN ({marks})', chunk)}
        for x in run('SELECT * FROM inspections INDEXED BY idx_inspections_restaurant '
                     f'WHERE restaurant_id IN ({marks})', chunk):
            if x['restaurant_id'] in recs:
                recs[x['restaurant_id']]['inspections'].append(dict(x))
        for x in run('SELECT id, restaurant_id, status, last_grade FROM alert_follows '
                     f'WHERE restaurant_id IN ({marks})', chunk):
            if x['restaurant_id'] in recs:
                recs[x['restaurant_id']]['follows'].append(
                    {'id': x['id'], 'status': x['status'], 'last_grade': x['last_grade']})
        yield from (recs[k] for k in sorted(recs))


def cmd_read(args):
    import d1_export as de
    token, account = os.environ.get('CLOUDFLARE_API_TOKEN', ''), os.environ.get('CLOUDFLARE_ACCOUNT_ID', '')
    if not token or not account:
        raise SystemExit('CLOUDFLARE_API_TOKEN and CLOUDFLARE_ACCOUNT_ID are required')
    url = de.API.format(account=account, database=de.database_id())
    header, ids = affected_ids(args.export, load_table(args.table))
    os.makedirs(os.path.dirname(os.path.abspath(args.out)), exist_ok=True)
    n = 0
    with gzip.open(args.out, 'wt', encoding='utf-8') as f:
        f.write(json.dumps({'read_at': datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'),
                            'export': header.get('exported_at')}) + '\n')
        for rec in read_rows(ids, lambda sql, params: de.query(url, token, sql, params)):
            f.write(json.dumps(rec, ensure_ascii=False, separators=(',', ':')) + '\n')
            n += 1
    print(f'{n:,} of {len(ids):,} restaurants saved to {args.out}')


def read_before(path):
    with gzip.open(path, 'rt', encoding='utf-8') as f:
        header = json.loads(f.readline())
        recs = [json.loads(line) for line in f if line.strip()]
    return header, recs


# ─── PLAN ────────────────────────────────────────────────────────────────────

def _newest_first(insps):
    return sorted(insps, key=lambda i: (i.get('inspection_date') or '', i.get('id') or ''), reverse=True)


def plan(recs, table, judgments=None):
    """{'delete', 'mixed', 'stats'}: what each affected place becomes."""
    import unscored_null_cleanup as un
    import d1_reweight as rw
    judgments = judgments or {}
    out = {'delete': [], 'mixed': [], 'stats': Counter(), 'kinds': Counter()}
    for rec in recs:
        row = rec['row']
        if row.get('source') not in SOURCES:
            continue
        insps = _newest_first(rec['inspections'])
        verdicts = [verdict(i, table) for i in insps]
        if not any(v[0] for v in verdicts):
            continue
        for i, (kind, to) in zip(insps, verdicts):
            if kind:
                out['stats'][f'inspections: {kind}'] += 1
                out['kinds'][(kind, _upper(i.get('inspection_type')), _upper(i.get('results')),
                              (to or {}).get('result', ''))] += 1
        remove = [i for i, v in zip(insps, verdicts) if v[0] == 'remove']
        if len(remove) == len(insps):
            out['delete'].append({'rec': rec, 'remove': remove})
            out['stats']['restaurants deleted (no kitchen visit stored)'] += 1
            continue
        change = [(i, k, to) for i, (k, to) in zip(insps, verdicts) if k in ('fix', 'own')]
        kept = [changed_inspection(i, k, to) if k in ('fix', 'own') else i
                for i, (k, to) in zip(insps, verdicts) if k != 'remove']
        touched_days = {i.get('inspection_date') for i in remove} | {i.get('inspection_date') for i, _, _ in change}
        item = {'rec': rec, 'remove': remove, 'change': change, 'kept': kept, 'rebuild': None, 'lift': False}
        scored = [i for i in kept if i.get('risk_score') is not None]
        if scored and (row.get('inspection_date') in touched_days
                       or row.get('inspection_date') != scored[0].get('inspection_date')):
            item['rebuild'] = un.rebuild(row, scored, judgments)
            out['stats']['rows rebuilt from their newest remaining day'] += 1
        elif row.get('vetted_grade') == 'F' and (row.get('weighted_score') or 0) < 70 \
                and (row.get('risk_score') or 0) >= 70:
            # an F the blend may have made: read the newest day's text again
            newest = scored[0].get('inspection_date') if scored else None
            probe = dict(row, latest=[i for i in scored if i.get('inspection_date') == newest])
            cap, how = rw.decide_cap(probe, row.get('risk_score'), judgments)
            if cap != 'F':
                item['lift'] = True
                out['stats']['blend F read again: no text F'] += 1
            else:
                out['stats'][f'blend F read again: text F kept ({how})'] += 1
        out['mixed'].append(item)
        out['stats']['restaurants kept, re-weighted'] += 1
    return out


def _chunks(items, n=IDS_PER_STATEMENT):
    for i in range(0, len(items), n):
        yield items[i:i + n]


def _not_placard_sql(col='results'):
    return f"UPPER(COALESCE({col}, '')) NOT IN ({','.join(dp._sql_quote(r) for r in sorted(PLACARD))})"


def seed_statements(p, now_iso, tell_followers=False):
    q = dp._sql_quote
    parts = []
    gone = [i for item in p['delete'] + p['mixed'] for i in item['remove']]
    mixed_ids = sorted(item['rec']['row']['id'] for item in p['mixed'])
    all_ids = sorted({item['rec']['row']['id'] for item in p['delete'] + p['mixed']})
    if not tell_followers:
        # a follow with nothing waiting, before any letter moves: told nothing
        parts.append(f"CREATE TABLE IF NOT EXISTS {QUIET_TABLE} (id TEXT PRIMARY KEY);\n")
        for chunk in _chunks(all_ids):
            lst = ','.join(q(i) for i in chunk)
            parts.append(f"INSERT OR IGNORE INTO {QUIET_TABLE} (id) SELECT f.id FROM alert_follows f "
                         f"JOIN restaurants r ON r.id = f.restaurant_id WHERE f.restaurant_id IN ({lst}) "
                         "AND f.last_grade IS r.vetted_grade;\n")
    for chunk in _chunks(sorted(i['id'] for i in gone)):
        parts.append(f"DELETE FROM recent_lows WHERE inspection_id IN ({','.join(q(i) for i in chunk)});\n")
    # a place with no kitchen visit: every stored inspection is one of these
    for item in p['delete']:
        rid = item['rec']['row']['id']
        sids = ','.join(q(i.get('source_id')) for i in item['remove'])
        parts.append(
            f"DELETE FROM restaurants WHERE id = {q(rid)} AND source IN ({','.join(q(s) for s in SOURCES)}) "
            f"AND NOT EXISTS (SELECT 1 FROM inspections WHERE inspections.restaurant_id = restaurants.id "
            f"AND (source_id IS NULL OR source_id NOT IN ({sids}) OR NOT {_not_placard_sql()}));\n")
        parts.append(f"DELETE FROM inspections WHERE restaurant_id = {q(rid)} "
                     "AND NOT EXISTS (SELECT 1 FROM restaurants WHERE restaurants.id = inspections.restaurant_id);\n")
    removes = [i for item in p['mixed'] for i in item['remove']]
    for chunk in _chunks(removes):
        ids = ','.join(q(i['id']) for i in chunk)
        parts.append(f"DELETE FROM inspections WHERE id IN ({ids}) AND source_id LIKE 'sac\\_%' ESCAPE '\\' "
                     f"AND {_not_placard_sql()};\n")
    for item in p['mixed']:
        for i, kind, to in item['change']:
            new = changed_inspection(i, kind, to)
            guard = (f"id = {q(i['id'])} AND source_id IS {q(i.get('source_id'))} "
                     f"AND inspection_type IS {q(i.get('inspection_type'))} AND results IS {q(i.get('results'))}")
            parts.append(f"UPDATE inspections SET inspection_type = {q(new['inspection_type'])}, "
                         f"results = {q(new['results'])}, risk_score = {q(new.get('risk_score'))} WHERE {guard};\n")
    for item in p['mixed']:
        row, nb = item['rec']['row'], item['rebuild']
        guard = (f"id = {q(row['id'])} AND inspection_date IS {q(row.get('inspection_date'))} "
                 f"AND updated_at IS {q(row.get('updated_at'))}")
        if nb:
            parts.append(
                "UPDATE restaurants SET "
                f"inspection_date = {q(nb['inspection_date'])}, original_score = {q(nb['original_score'])}, "
                f"risk_score = {q(nb['risk_score'])}, weighted_score = {q(nb['weighted_score'])}, "
                f"vetted_grade = {q(nb['vetted_grade'])}, infractions = {dp._sql_json(nb['infractions'])}, "
                f"summaries = {dp._sql_json(nb['summaries'])}, "
                f"source_url = COALESCE((SELECT source_url FROM inspections WHERE id = {q(nb['inspection_id'])}), "
                f"source_url), updated_at = {q(now_iso)} WHERE {guard};\n")
        elif item['lift']:
            # the re-weight below keeps a stored F; this one was the blend's
            parts.append(f"UPDATE restaurants SET vetted_grade = 'C', updated_at = {q(now_iso)} "
                         f"WHERE {guard} AND vetted_grade = 'F' AND weighted_score IS {q(row.get('weighted_score'))};\n")
    for chunk in _chunks(mixed_ids):
        lst = ','.join(q(i) for i in chunk)
        count = "(SELECT COUNT(*) FROM inspections WHERE inspections.restaurant_id = restaurants.id)"
        parts.append(f"UPDATE restaurants SET inspection_count = {count} WHERE id IN ({lst}) "
                     f"AND inspection_count IS NOT {count};\n")
    parts += dp._d1_reweight_sql(mixed_ids, {}, now_iso, file_wrote_rows=False)
    if not tell_followers:
        for chunk in _chunks(mixed_ids):
            lst = ','.join(q(i) for i in chunk)
            parts.append("UPDATE alert_follows SET last_grade = r.vetted_grade, last_date = r.inspection_date "
                         "FROM restaurants r WHERE r.id = alert_follows.restaurant_id "
                         f"AND alert_follows.restaurant_id IN ({lst}) "
                         f"AND alert_follows.id IN (SELECT id FROM {QUIET_TABLE}) "
                         "AND alert_follows.last_grade IS NOT r.vetted_grade;\n")
        parts.append(f"DELETE FROM {QUIET_TABLE};\n")
    for stmt in parts:
        if len(stmt.encode('utf-8')) >= 100_000:
            raise RuntimeError('statement over the D1 100KB limit')
    return parts


# ─── CHECK: the file on a SQLite copy of the saved rows ─────────────────────

def build_sqlite(recs, path):
    if os.path.exists(path):
        os.remove(path)
    db = sqlite3.connect(path)
    db.executescript(
        "CREATE TABLE restaurants (id TEXT PRIMARY KEY, name TEXT, city TEXT, state TEXT, source TEXT, "
        "inspection_date TEXT, original_score INTEGER, risk_score INTEGER, weighted_score INTEGER, "
        "vetted_grade TEXT, infractions TEXT, summaries TEXT, source_url TEXT, inspection_count INTEGER, "
        "updated_at TEXT);"
        "CREATE TABLE inspections (id TEXT PRIMARY KEY, restaurant_id TEXT, inspection_date TEXT, "
        "risk_score INTEGER, original_score INTEGER, inspection_type TEXT, results TEXT, violations TEXT, "
        "source_id TEXT, source_url TEXT);"
        "CREATE TABLE recent_lows (inspection_id TEXT PRIMARY KEY, restaurant_id TEXT, city TEXT, "
        "state TEXT, inspection_date TEXT, added_at TEXT);"
        "CREATE TABLE alert_follows (id TEXT PRIMARY KEY, restaurant_id TEXT, status TEXT, last_grade TEXT, "
        "last_date TEXT);")
    for rec in recs:
        row = rec['row']
        db.execute('INSERT INTO restaurants VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
                   tuple(row.get(k) for k in ('id', 'name', 'city', 'state', 'source', 'inspection_date',
                                              'original_score', 'risk_score', 'weighted_score', 'vetted_grade',
                                              'infractions', 'summaries', 'source_url', 'inspection_count',
                                              'updated_at')))
        for i in rec['inspections']:
            v = i.get('violations')
            db.execute('INSERT INTO inspections VALUES (?,?,?,?,?,?,?,?,?,?)',
                       (i['id'], row['id'], i.get('inspection_date'), i.get('risk_score'), i.get('original_score'),
                        i.get('inspection_type'), i.get('results'),
                        v if isinstance(v, str) or v is None else json.dumps(v), i.get('source_id'),
                        i.get('source_url')))
        for n, fo in enumerate(rec.get('follows') or ()):
            db.execute('INSERT INTO alert_follows VALUES (?,?,?,?,?)',
                       (str(fo.get('id') or f"{row['id']}-{n}"), row['id'], fo.get('status'),
                        fo.get('last_grade'), None))
    db.execute('CREATE INDEX idx_inspections_restaurant ON inspections(restaurant_id, inspection_date)')
    db.commit()
    return db


def _snapshot(db):
    return {t: set(db.execute(f'SELECT * FROM {t}')) for t in ('inspections', 'recent_lows', 'alert_follows')} | {
        'restaurants': set(db.execute('SELECT id, inspection_date, risk_score, weighted_score, vetted_grade, '
                                      'inspection_count FROM restaurants'))}


def check(recs, statements, out_dir):
    os.makedirs(out_dir, exist_ok=True)
    db = build_sqlite(recs, os.path.join(out_dir, 'check.sqlite'))
    before = {r[0]: r[1:] for r in db.execute('SELECT id, source, vetted_grade, name, city FROM restaurants')}
    told = {r[0]: (r[1], r[2], r[3]) for r in db.execute('SELECT id, restaurant_id, status, last_grade FROM alert_follows')}
    for stmt in statements:
        db.execute(stmt)
    db.commit()
    after = {r[0]: r[1] for r in db.execute('SELECT id, vetted_grade FROM restaurants')}
    told_after = {r[0]: r[1] for r in db.execute('SELECT id, last_grade FROM alert_follows')}
    first = _snapshot(db)
    for stmt in statements:
        db.execute(stmt)
    db.commit()
    again = _snapshot(db)
    # rows a second load changes (updated_at aside: a re-weighted row is stamped)
    second = sum(len(first[t] ^ again[t]) for t in first)
    db.close()
    moves, rows, deleted = Counter(), [], []
    for rid, (src, vg0, name, city) in before.items():
        if rid not in after:
            deleted.append((rid, src, vg0, name, city))
        elif after[rid] != vg0:
            moves[(vg0, after[rid])] += 1
            rows.append((rid, src, name, city, vg0, after[rid]))
    follows = Counter()
    for fid, (rid, status, last) in told.items():
        moved = rid not in after or after[rid] != before[rid][1]
        if not moved:
            continue
        follows['follows on places whose letter moves or that go'] += 1
        if status == 'active':
            follows['  active'] += 1
            if last == before[rid][1] and rid in after:
                follows['  active, nothing waiting before'] += 1
                if told_after.get(fid) != after.get(rid):
                    follows['  e-mailed the new letter by the next alert run'] += 1
    return {'moves': moves, 'rows': rows, 'deleted': deleted, 'second': second, 'follows': follows}


def report(p, res, header, tell_followers):
    lines = ['# Sacramento: stormwater and pool reports out of the kitchen inspections', '',
             f"Rows read {header.get('read_at')} (export {header.get('export')}). "
             f"Followers {'are e-mailed as usual' if tell_followers else 'are not e-mailed for these letters'}.", '']
    for k, v in sorted(p['stats'].items()):
        lines.append(f'- {k}: {v:,}')
    lines += ['', 'What changes, by stored type and result:', '',
              '| Change | Stored type | Stored result | Becomes | Rows |', '| --- | --- | --- | --- | --- |']
    for (kind, t, r, to), n in p['kinds'].most_common():
        lines.append(f'| {kind} | {t} | {r} | {to or "removed"} | {n:,} |')
    lines += ['', f"Letters that move on places that stay: {sum(res['moves'].values()):,}", '']
    for (a, b), n in res['moves'].most_common():
        lines.append(f'- {a} to {b}: {n:,}')
    lines += ['', f"Places deleted (no kitchen visit stored): {len(res['deleted']):,}", '']
    for rid, src, vg, name, city in sorted(res['deleted'], key=lambda r: (r[4] or '', r[3] or '')):
        lines.append(f'- {name}, {city}: {vg} ({rid})')
    lines += ['', 'Follows:', '']
    for k, v in res['follows'].items():
        lines.append(f'- {k}: {v:,}')
    if not res['follows']:
        lines.append('- none of these places is followed')
    lines += ['', f"Rows a second load changes: {res['second']}", '']
    return '\n'.join(lines) + '\n'


def judged_plan(recs, table, cache_dir):
    """plan() with Jev's cached judgments of the saved rows' lines (the text
    caps read as the weekly run reads them)."""
    import unscored_null_cleanup as un
    judgments = un.load_judgments([{'inspections': r['inspections']} for r in recs], cache_dir) \
        if cache_dir else {}
    return plan(recs, table, judgments)


def cmd_plan(args):
    header, recs = read_before(args.before)
    table = load_table(args.table)
    p = judged_plan(recs, table, args.cache_dir)
    now_iso = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
    statements = seed_statements(p, now_iso, args.tell_followers)
    os.makedirs(args.out_dir, exist_ok=True)
    res = check(recs, statements, args.out_dir)
    text = report(p, res, header, args.tell_followers)
    with open(os.path.join(args.out_dir, 'report.md'), 'w', encoding='utf-8') as f:
        f.write(text)
    with open(os.path.join(args.out_dir, 'letters.csv'), 'w', encoding='utf-8') as f:
        f.write('id,source,name,city,before,after\n')
        for r in sorted(res['rows'], key=lambda r: (r[3] or '', r[2] or '')):
            f.write(','.join('"' + str(x or '').replace('"', '""') + '"' for x in r) + '\n')
    with open(os.path.join(args.out_dir, 'seed.sql'), 'w', encoding='utf-8') as f:
        f.write(f"-- Sacramento stormwater and pool reports out of the kitchen inspections "
                f"(scripts/sacramento_not_kitchen.py); rows read {header.get('read_at')}.\n"
                "-- Guarded: safe to load twice.\n")
        for stmt in statements:
            f.write(stmt)
    if args.summary:
        with open(args.summary, 'a', encoding='utf-8') as f:
            f.write(text)
    print(text)
    if res['second']:
        raise SystemExit(f"a second load changes {res['second']} rows: not idempotent, stopping")


# ─── data.js ────────────────────────────────────────────────────────────────

def clean_data_js(records, p):
    """Records of deleted places leave; a kept place's record loses the removed
    days, takes a fixed day's score and flags a follow-up day; rebuilt from its
    newest remaining day when it stood on a changed one. The caller writes
    them through write_data_js, which re-grades every record."""
    gone = {item['rec']['row']['id'] for item in p['delete']}
    mixed = {item['rec']['row']['id']: item for item in p['mixed']}
    stats = Counter()
    out = []
    for rec in records:
        rid = rec.get('i')
        if rid in gone:
            stats['records removed'] += 1
            continue
        item = mixed.get(rid)
        if not item:
            out.append(rec)
            continue
        days = defaultdict(list)
        for i in item['kept']:
            if i.get('risk_score') is not None:
                days[i.get('inspection_date')].append(i)
        touched = {i.get('inspection_date') for i in item['remove']} | {i.get('inspection_date') for i, _, _ in item['change']}
        h = []
        for e in rec.get('h') or []:
            if not e or e[0] not in touched or dp._h_is_reopening(e):
                h.append(e)
                continue
            reps = days.get(e[0])
            if not reps:
                continue
            entry = [e[0], min(r['risk_score'] for r in reps)]
            if all(dp.followup_type_class(r.get('inspection_type')) == 'f' for r in reps):
                entry.append(dp.FOLLOWUP_FLAG)
            h.append(entry)
        nb = item['rebuild']
        if nb and rec.get('d') != nb['inspection_date']:
            rec['d'], rec['rs'], rec['os'] = nb['inspection_date'], nb['risk_score'], nb['original_score']
            rec['inf'] = list(nb['infractions'])
            if 'vs' in rec or nb['summaries']:
                rec['vs'] = [dict(s) for s in nb['summaries']]
            stats['records rebuilt'] += 1
        elif nb:
            rec['rs'] = nb['risk_score']
        if nb:
            # a kept record's letter is the text cap write_data_js keeps (an F
            # stays an F, 'tc' a C): the rebuilt day's, not the removed one's
            rec['vg'] = nb['vetted_grade']
            if nb.get('text_cap') == 'C':
                rec['tc'] = 1
            else:
                rec.pop('tc', None)
        elif item['lift'] and rec.get('vg') == 'F':
            rec['vg'] = 'C'
        if not h or h[0][0] != rec.get('d'):
            h = [[rec.get('d'), rec.get('rs')]] + [e for e in h if e and e[0] != rec.get('d')]
        rec['h'] = h
        rec['ic'] = len({i.get('inspection_date') for i in item['kept']}) or 1
        stats['records changed'] += 1
        out.append(rec)
    return out, stats


def cmd_data_js(args):
    import d1_fill_history as fh
    _header, recs = read_before(args.before)
    p = judged_plan(recs, load_table(args.table), args.cache_dir)
    records = dp._load_existing_data_js(args.data_js)
    before = {r['i']: r.get('vg') for r in records}
    new, stats = clean_data_js(records, p)
    print('data.js: ' + (', '.join(f'{k} {v}' for k, v in sorted(stats.items())) or 'nothing to change'))
    if stats:
        written = fh.write_through_pipeline(new, args.data_js)
        moved = Counter((before.get(r['i']), r.get('vg')) for r in written
                        if r['i'] in before and before[r['i']] != r.get('vg'))
        print(f'data.js written: {len(written):,} records; letters moved {dict(moved.most_common())}')


# ─── UNDO ────────────────────────────────────────────────────────────────────

def undo_statements(recs, now_iso):
    """Every saved row and inspection back as it was read; the places are
    graded again from them."""
    q = dp._sql_quote
    out = []

    def insert(table, rows):
        cols = sorted({k for r in rows for k in r})
        for batch in dp._d1_row_batches(['(' + ','.join(q(r.get(k)) for k in cols) + ')' for r in rows]):
            out.append(f"INSERT OR REPLACE INTO {table} ({','.join(cols)}) VALUES\n" + ',\n'.join(batch) + ';\n')
    insert('restaurants', [r['row'] for r in recs])
    insert('inspections', [x for r in recs for x in r['inspections']])
    ids = sorted(r['row']['id'] for r in recs)
    out += dp._d1_reweight_sql(ids, {}, now_iso, file_wrote_rows=False)
    return out


def cmd_undo(args):
    _header, recs = read_before(args.before)
    statements = undo_statements(recs, datetime.now(timezone.utc).replace(microsecond=0).isoformat())
    with open(args.out, 'w', encoding='utf-8') as f:
        f.write(''.join(statements))
    print(f'{len(recs):,} restaurants restored in {args.out}')


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    sub = ap.add_subparsers(dest='cmd', required=True)
    c = sub.add_parser('classify')
    c.add_argument('--layer', required=True)
    c.add_argument('--portal', required=True, nargs='+')
    c.add_argument('--out', default=TABLE)
    r = sub.add_parser('read')
    r.add_argument('--export', required=True)
    r.add_argument('--out', required=True)
    r.add_argument('--table', default=TABLE)
    pl = sub.add_parser('plan')
    pl.add_argument('--before', required=True)
    pl.add_argument('--out-dir', required=True)
    pl.add_argument('--table', default=TABLE)
    pl.add_argument('--cache-dir', default=os.path.join(REPO, 'data', 'jev_judgments'),
                    help="Jev's judgment cache, for the text caps")
    pl.add_argument('--tell-followers', action='store_true')
    pl.add_argument('--summary', default=None)
    d = sub.add_parser('data-js')
    d.add_argument('--before', required=True)
    d.add_argument('--data-js', required=True)
    d.add_argument('--table', default=TABLE)
    d.add_argument('--cache-dir', default=os.path.join(REPO, 'data', 'jev_judgments'))
    u = sub.add_parser('undo')
    u.add_argument('--before', required=True)
    u.add_argument('--out', required=True)
    args = ap.parse_args(argv)
    return {'classify': cmd_classify, 'read': cmd_read, 'plan': cmd_plan, 'data-js': cmd_data_js,
            'undo': cmd_undo}[args.cmd](args) or 0


if __name__ == '__main__':
    sys.exit(main())
