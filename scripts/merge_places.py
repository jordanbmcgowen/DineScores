#!/usr/bin/env python3
"""
merge_places.py: fold the records of one restaurant whose department typed it
two ways, and link the records of a restaurant whose name changed. Jordan's
decision of 2026-12-25 ("Merge respellings, label renames"); the rule and its
measurements are in scripts/duplicate_places.py. Stdlib only.

    # 1. every restaurant's place and inspection days (export-d1.yml, `places`)
    python3 scripts/d1_export.py --places --out places.jsonl.gz
    # 2. the full rows, inspections and follow-ups of the places to merge:
    #    what the merge is planned from, and the copy it can be undone with
    python3 scripts/merge_places.py read --places places.jsonl.gz --out before.jsonl.gz
    # 3. offline: the SQL, the alias file and a report, tried on a local copy
    python3 scripts/merge_places.py plan --places places.jsonl.gz --before before.jsonl.gz --out-dir out
    # 4. the repository's files, on main's tip
    python3 scripts/merge_places.py files --plan out/plan.json
    # and back again
    python3 scripts/merge_places.py undo --before before.jsonl.gz --plan out/plan.json --out undo.sql

.github/workflows/merge-duplicates.yml runs 1 to 4 every week: a department
that respells an address files the next visit under a new id, 300 to 500
times a month.

What a merge does, per group of records that are one place (`respelled`):
  - One record is kept: the one an earlier merge kept, else the one with the
    newest inspection. The others' ids go into data/place_aliases.json, which
    `make_restaurant_id` reads, so the next visit under either spelling
    reaches the kept record.
  - Every inspection moves to it, under the id write_d1_sql would give it
    there, so reading the visit again updates it. A report stored under both
    spellings (the same source_id, or the same day, score, type and findings)
    is kept once, as it was read last.
  - The kept row shows the newest inspection (the worst report of its day),
    takes a pin, ZIP or kind it lacks, and is graded again from the joined
    visits by the refresh's own SQL (`_d1_reweight_sql`).
  - Follow-ups, recent low visits and grade alerts move with it, and the old
    page answers 301 (restaurant_redirects).
A `renamed` pair is never merged: both ids go into place_links, and the page
says so (functions/_lib/place_links.js).

A department that moved to another feed (duplicate_places.SUCCESSORS:
Austin's open dataset to its portal) had a record of each for a place the two
feeds spell differently. A `refiled` pair (close names at one address, one
record from each feed, a day in common) is folded like a respelled one once
the saved rows show one visit read from both (`same_visit`: the same day,
and the same score where both feeds carry the department's). The new feed's
record is kept, and the old feed's copy of a visit the new one also stored
goes, as write_d1_sql's 'supersedes' does under one id.

A letter that moves because records were joined is not news: a follow that
had nothing waiting to be sent takes the new letter without an e-mail
(`merge_quiet_follows`). `plan` counts them in its report.

Every statement is set based and guarded, so the file can be applied twice
and a visit that came in after the export moves too. `plan` applies the file
twice to a local SQLite copy first and stops when an inspection would be lost
or a record left over.

Tests: python3 -m unittest tests.test_merge_places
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
import duplicate_places as du      # noqa: E402

ALIASES = os.path.join(REPO, 'data', 'place_aliases.json')
PINS = os.path.join(REPO, 'data', 'storefront_pins.json')
DATA_JS = os.path.join(REPO, 'public', 'data.js')
ABOUT = ('Restaurant records folded into another because the department typed the same name and address '
         'another way: the folded id, then the id it went into (dinescores_pipeline.make_restaurant_id). '
         'Written by scripts/merge_places.py; never edit an id by hand.')
READ_IDS = 60                 # ids a D1 query (100 bound parameters at most)
SQL_IDS = 200                 # ids a statement
MAX_STATEMENT = 95_000        # D1 refuses a statement over 100 KB
GRADE_ORDER = {'A': 0, 'B': 1, 'C': 2, 'F': 3}
q = dp._sql_quote

LINKS_SCHEMA_SQL = """\
CREATE TABLE IF NOT EXISTS place_links (
  restaurant_id TEXT NOT NULL,
  other_id TEXT NOT NULL,
  first_day TEXT,
  other_first_day TEXT,
  updated_at TEXT,
  PRIMARY KEY (restaurant_id, other_id)
);
"""
# As functions/_lib/alerts.js makes it; a database without alerts gets an
# empty table rather than a failed file.
FOLLOWS_SCHEMA_SQL = """\
CREATE TABLE IF NOT EXISTS alert_follows (
  id TEXT PRIMARY KEY,
  address_id TEXT NOT NULL,
  restaurant_id TEXT NOT NULL,
  status TEXT NOT NULL,
  created_at TEXT NOT NULL,
  last_grade TEXT,
  last_date TEXT,
  notified_at TEXT,
  UNIQUE (address_id, restaurant_id)
);
"""
# A follow whose letter moves only because records were joined: noted before
# anything changes, quieted after the re-weight, emptied at the end. A table,
# not a TEMP one: d1_apply sends statements in separate requests.
QUIET_SCHEMA_SQL = "CREATE TABLE IF NOT EXISTS merge_quiet_follows (id TEXT PRIMARY KEY);\n"


# ─── WHAT TO MERGE ───────────────────────────────────────────────────────────

def _rank(r):
    """Newest inspection first; of one day the worst report (the row a day's
    grade comes from: _same_day_rank)."""
    score = r.get('risk_score')
    return (r.get('inspection_date') or '', r.get('vetted_grade') == 'F', -(100 if score is None else score), r['id'])


def retired(source):
    """Whether records of this source come from a feed another replaced."""
    return source in du.SUCCESSORS


def choose(group, aliases):
    """(kept record, the others, the record whose row it shows). A record of
    the feed that is read now is kept over one of the feed it replaced."""
    targets = set(aliases.values())
    live = [r for r in group if r['id'] not in aliases] or group
    keep = max(live, key=lambda r: (not retired(r.get('source')), r['id'] in targets, _rank(r)))
    return keep, [r for r in group if r['id'] != keep['id']], max(group, key=_rank)


def _score(x):
    try:
        return round(float(x.get('original_score')))
    except (TypeError, ValueError):
        return None


def superseding(x, source, theirs):
    """The id of the new feed's report that replaces `x`, a stored visit of a
    record from the replaced feed `source`, or None. theirs: {day: [(id,
    score)]} of the new feed's records in the group."""
    _, prefix, same_score = du.SUCCESSORS[source]
    if not str(x.get('source_id') or '').startswith(prefix):
        return None
    for other, score in sorted(theirs.get(x.get('inspection_date') or '', ())):
        if not same_score or (score is not None and score == _score(x)):
            return other
    return None


def new_reports(records, prefixes):
    """{day: [(id, score)]} of the reports the new feed wrote: a record of
    the new feed still holds the old feed's rows of days not read again
    (source_id under a replaced feed's prefix), and those replace nothing."""
    theirs = defaultdict(list)
    for r in records:
        for x in r['inspections']:
            if not str(x.get('source_id') or '').startswith(tuple(prefixes)):
                theirs[x.get('inspection_date') or ''].append((x['id'], _score(x)))
    return theirs


def _facilities(rec, prefix):
    """The old feed's own keys for the place ('atx_<facility>_<day>')."""
    return {str(x.get('source_id'))[len(prefix):].rsplit('_', 1)[0] for x in rec['inspections']
            if str(x.get('source_id') or '').startswith(prefix)}


def same_visit(old, new):
    """Whether two saved records (an old feed's, its successor's) share a
    visit the new feed's report would replace. Never when each holds rows of
    another of the old feed's facilities: two permits the old feed kept apart
    (a high school and its student store, inspected the same day)."""
    source = old['row']['source']
    prefix = du.SUCCESSORS[source][1]
    mine, others = _facilities(old, prefix), _facilities(new, prefix)
    if mine and others and not mine & others:
        return False
    theirs = new_reports([new], [prefix])
    return any(superseding(x, source, theirs) for x in old['inspections'])


# Refiled pairs (one visit published in a replaced feed and its successor,
# names that differ by more than spelling) wait for Jordan's answer on the
# 2026-12-27 card: his 2026-12-25 pick merges respellings only. Respelled
# pairs across the two feeds fold under that rule meanwhile. Turn on once he
# says so (scripts and tests both read this).
FOLD_REFILED = False


def find_merges(places, aliases, recs=None):
    """[(keeper id, [folded ids])] of the respelled and refiled records. A
    refiled pair needs the saved rows (`recs`) to agree that it is one visit;
    without them (choosing what to read) every refiled pair is a candidate.
    Refiled pairs fold only while FOLD_REFILED is on."""
    def one_place(rel, a, b):
        if rel == 'respelled':
            return True
        if rel != 'refiled' or not FOLD_REFILED:
            return False
        if recs is None:
            return True
        old, new = du.cross_feed(a, b)
        return old['id'] in recs and new['id'] in recs and same_visit(recs[old['id']], recs[new['id']])
    out = []
    for group in du.groups([p for p in du.pairs(places) if one_place(*p)]):
        keep, others, _ = choose(group, aliases)
        out.append((keep['id'], sorted(r['id'] for r in others)))
    return sorted(out)


def find_links(places, merges):
    """[(a, b, a's first day, b's first day)] of the renamed pairs, once the
    merges are made."""
    into = {old: new for new, olds in merges for old in olds}
    involved = set(into) | set(into.values())
    by_id = {r['id']: r for r in places if r['id'] in involved}
    joined = {}
    for old, new in into.items():
        k = joined.setdefault(new, dict(by_id[new], days=list(by_id[new]['days'])))
        k['days'] = sorted(set(k['days']) | set(by_id[old]['days']), reverse=True)
    rows = [joined.get(r['id'], r) for r in places if r['id'] not in into]
    return sorted((a['id'], b['id'], min(a['days'], default=None), min(b['days'], default=None))
                  for rel, a, b in du.pairs(rows) if rel == 'renamed')


def shown_name(name):
    """A garbled name put right for show: "Bento Caf\xe3\x89" is Bento Caf\xe9
    (the accented letter was a capital the title case could not see)."""
    return re.sub(r'(?<=[a-z\xdf-\xff])([\xc0-\xde])', lambda m: m.group(1).lower(), du.ungarble(name or ''))


def garbled(places):
    """([(id, stored name, right name)], {the id its right name hashes to:
    id}) of the names stored with UTF-8 read as Latin-1: the next visit is
    filed under the right name and must reach the same record."""
    names, aliases, stored = [], {}, {r['id'] for r in places}
    for r in places:
        name = r.get('name') or ''
        right = shown_name(name)
        if right == name:
            continue
        names.append((r['id'], name, right))
        if not du.GARBLE_RE.search(name):
            continue
        place = (r.get('address') or '', r.get('city') or '')
        if dp.make_restaurant_id(name, *place) == r['id']:
            new = dp.make_restaurant_id(right, *place)
            if new not in stored:
                aliases[new] = r['id']
    return names, aliases


def next_aliases(aliases, merges):
    """The alias map after these merges: an id folded before into a record
    that is folded now follows it, and a kept id is never folded itself."""
    into = {old: new for new, olds in merges for old in olds}
    out = {old: into.get(new, new) for old, new in aliases.items()}
    out.update(into)
    for new, _ in merges:
        out.pop(new, None)
    return {k: v for k, v in sorted(out.items()) if k != v}


# ─── READING ─────────────────────────────────────────────────────────────────

def read_jsonl(path):
    with gzip.open(path, 'rt', encoding='utf-8') as f:
        for line in f:
            if line.strip():
                yield json.loads(line)


def load_aliases(path=ALIASES):
    try:
        with open(path, encoding='utf-8') as f:
            return dict(json.load(f).get('aliases') or {})
    except FileNotFoundError:
        return {}


def read_affected(ids, run):
    """The full stored rows of `ids`: {'row', 'inspections', 'followups'}.
    run(sql, params) -> rows; every read is by primary key or index."""
    ids = sorted(ids)
    for i in range(0, len(ids), READ_IDS):
        chunk = ids[i:i + READ_IDS]
        marks = ','.join(f'?{n + 1}' for n in range(len(chunk)))
        recs = {r['id']: {'row': dict(r), 'inspections': [], 'followups': []}
                for r in run(f'SELECT * FROM restaurants WHERE id IN ({marks})', chunk)}
        for x in run('SELECT * FROM inspections INDEXED BY idx_inspections_restaurant '
                     f'WHERE restaurant_id IN ({marks})', chunk):
            recs.get(x['restaurant_id'], {'inspections': []})['inspections'].append(dict(x))
        for x in run(f'SELECT * FROM inspection_followups WHERE restaurant_id IN ({marks})', chunk):
            recs.get(x['restaurant_id'], {'followups': []})['followups'].append(dict(x))
        # who follows them, for the report: the letter last told and nothing
        # that names a person (the e-mail is in alert_addresses, never read)
        for x in run(f'SELECT restaurant_id, status, last_grade FROM alert_follows WHERE restaurant_id IN ({marks})',
                     chunk):
            if x['restaurant_id'] in recs:
                recs[x['restaurant_id']].setdefault('follows', []).append(
                    {'status': x['status'], 'last_grade': x['last_grade']})
        yield from (recs[k] for k in sorted(recs))


# ─── ONE GROUP ───────────────────────────────────────────────────────────────

def _day_id(insp_id, rid, day):
    return insp_id == dp.make_inspection_id(rid, day or '')


def plan_group(keep_id, old_ids, recs):
    """What moves for one group: {'drop': [(id, id of the same report)],
    'rename': [(id, new id)], 'followups': [...], 'cap', 'date'}."""
    keep = recs[keep_id]
    members = [keep] + [recs[i] for i in old_ids if i in recs]
    drop, rename, superseded = [], [], set()
    seen, same_text, day_ids, texts, written = {}, {}, set(), {}, {}
    # the new feed's reports, which replace the old feed's copy of a visit
    olds = [o['row']['source'] for o in members if retired(o['row']['source'])]
    theirs = new_reports([m for m in members if m['row']['source'] in {du.department(o) for o in olds}],
                         [du.SUCCESSORS[o][1] for o in olds])
    for m in members:
        rid = m['row']['id']
        for x in sorted(m['inspections'], key=lambda i: str(i['id'])):
            day = x.get('inspection_date') or ''
            other = superseding(x, m['row']['source'], theirs) if retired(m['row']['source']) and theirs else None
            if other:
                drop.append((x['id'], other))
                superseded.add(x['id'])
                continue
            ident = dp._d1_report_identity(keep_id, dict(x, inspection_date=day))[0]
            text = x.get('violations') or '[]'
            content = (day, x.get('risk_score'), x.get('original_score'),
                       str(x.get('inspection_type') or '').lower(), x.get('results') or '', text)
            twin = seen.get(ident) if str(x['id']).split('_')[-1] != 'reopen' else None
            if twin is None and m is not keep and text not in ('[]', ''):
                twin = same_text.get(content)
            if twin is not None and m is not keep:
                # one report read twice: the reading of the record written last
                # stands (Houston's reports gain findings between readings)
                if content != texts[twin] and (m['row'].get('updated_at') or '') > written[twin]:
                    drop.append((twin, x['id']))
                else:
                    drop.append((x['id'], twin))
                    continue
            seen[ident] = x['id']
            texts[x['id']], written[x['id']] = content, m['row'].get('updated_at') or ''
            same_text.setdefault(content, x['id'])
            if _day_id(x['id'], rid, day):
                if m is not keep and day in day_ids:
                    rename.append((x['id'], ident))       # the kept record has a day-only id of its own
                day_ids.add(day)
    follow = []
    for m in members[1:]:
        for x in m['followups']:
            row = dp._d1_followup_row(keep_id, {'source_url': x['source_url'], 'inspection_date': x['inspection_date'],
                                                'followup_status': x['status']})
            if row:
                follow.append((x['id'], row))
    # a row that shows a reading not kept must not be the one the place shows
    owner = {x['id']: (m['row'], x) for m in members for x in m['inspections']}
    gone, stale = {a for a, _ in drop}, []
    for a, b in drop:
        row, x = owner[a]
        shown = (row.get('inspection_date'), row.get('risk_score'))
        if (x.get('inspection_date'), x.get('risk_score')) == shown \
                and (x.get('risk_score') != owner[b][1].get('risk_score') or a in superseded) \
                and not any(i['id'] not in gone and (i.get('inspection_date'), i.get('risk_score')) == shown
                            for i in owner_visits(members, row['id'])):
            stale.append((row['id'], *shown, owner[b][0]['id']))
    hidden = {s[0] for s in stale}
    best = max((m['row'] for m in members if m['row']['id'] not in hidden), key=_rank, default=max(
        (m['row'] for m in members), key=_rank))
    return {'keep': keep_id, 'old': [i for i in old_ids if i in recs], 'best': best['id'],
            'date': best.get('inspection_date'), 'drop': drop, 'rename': rename, 'followups': follow, 'stale': stale,
            'superseded': len(superseded)}


def owner_visits(members, rid):
    return next(m['inspections'] for m in members if m['row']['id'] == rid)


def text_caps(groups, recs, judgments_dir=None):
    """{kept id: 'F' | 'C'} where the shown row's letter came from its text."""
    import d1_reweight as rw
    rows = {}
    for g in groups:
        b = recs[g['best']]
        rows[g['keep']] = dict(b['row'], latest=[x for x in b['inspections']
                                                 if x.get('inspection_date') == b['row'].get('inspection_date')])
    judgments = rw.load_judgments(list(rows.values()), judgments_dir) if judgments_dir else {}
    caps = {}
    for rid, row in rows.items():
        cap, _ = rw.decide_cap(row, row.get('risk_score'), judgments)
        if cap:
            caps[rid] = cap
    return caps


# ─── SQL ─────────────────────────────────────────────────────────────────────

def _chunks(items, n=SQL_IDS):
    for i in range(0, len(items), n):
        yield items[i:i + n]


def _values(rows):
    return ',\n'.join('(' + ','.join(q(v) for v in r) + ')' for r in rows)


def _ids(ids):
    return ','.join(q(i) for i in ids)


# The columns of a restaurant's row that describe its latest inspection.
ROW_COLS = ('name', 'address', 'city', 'state', 'zip', 'metro', 'inspection_date', 'original_score', 'risk_score',
            'weighted_score', 'vetted_grade', 'infractions', 'summaries', 'source', 'source_url')
WORSE = ("(l.inspection_date > restaurants.inspection_date OR (l.inspection_date = restaurants.inspection_date "
         "AND ((l.vetted_grade = 'F') > (restaurants.vetted_grade = 'F') OR ((l.vetted_grade = 'F') = "
         "(restaurants.vetted_grade = 'F') AND COALESCE(l.risk_score,100) < COALESCE(restaurants.risk_score,100)))))")
OLD = 'SELECT old_id FROM restaurant_redirects WHERE old_id IN ({ids})'


def merge_sql(groups, caps, now_iso):
    """The statements of the merges, in order. Everything after the first
    reads the pairs from restaurant_redirects."""
    out = [dp.D1_REDIRECTS_SCHEMA_SQL, dp.D1_FOLLOWUP_SCHEMA_SQL, dp.D1_RECENT_LOWS_SCHEMA_SQL,
           FOLLOWS_SCHEMA_SQL, QUIET_SCHEMA_SQL]
    pairs = [(old, g['keep']) for g in groups for old in g['old']]
    keeps = [g['keep'] for g in groups]
    olds = [p[0] for p in pairs]
    # the follows with nothing waiting to be sent, before any letter moves
    for c in _chunks(keeps + olds):
        out.append("INSERT OR IGNORE INTO merge_quiet_follows (id) SELECT f.id FROM alert_follows f "
                   f"JOIN restaurants r ON r.id = f.restaurant_id WHERE f.restaurant_id IN ({_ids(c)}) "
                   "AND f.last_grade IS r.vetted_grade;\n")
    for c in _chunks(pairs):
        out.append("INSERT INTO restaurant_redirects (old_id, new_id, reason, created_at) "
                   f"SELECT v.column1, v.column2, 'respelled', {q(now_iso)} FROM (VALUES\n{_values(c)}\n) AS v "
                   "WHERE EXISTS (SELECT 1 FROM restaurants WHERE id = v.column1) "
                   "AND EXISTS (SELECT 1 FROM restaurants WHERE id = v.column2) "
                   "ON CONFLICT(old_id) DO UPDATE SET new_id = excluded.new_id, reason = excluded.reason;\n")
    for c in _chunks(keeps):
        out.append(f"DELETE FROM restaurant_redirects WHERE old_id IN ({_ids(c)});\n")
    for c in _chunks(olds):                       # an earlier merge into a record folded now
        out.append("UPDATE restaurant_redirects SET new_id = (SELECT x.new_id FROM restaurant_redirects x "
                   f"WHERE x.old_id = restaurant_redirects.new_id) WHERE new_id IN ({OLD.format(ids=_ids(c))});\n")
    # a row showing a reading that is not kept steps back (once: the other
    # record is gone after the first load)
    for c in _chunks([s for g in groups for s in g['stale']]):
        out.append("UPDATE restaurants SET inspection_date = '' FROM (VALUES\n" + _values(c)
                   + "\n) AS v WHERE restaurants.id = v.column1 AND restaurants.inspection_date = v.column2 "
                   "AND restaurants.risk_score = v.column3 "
                   "AND EXISTS (SELECT 1 FROM restaurants o WHERE o.id = v.column4 AND o.inspection_date = v.column2);\n")
    # a report stored under both spellings, once
    for c in _chunks([d for g in groups for d in g['drop']]):
        out.append("DELETE FROM inspections WHERE id IN (SELECT v.column1 FROM (VALUES\n" + _values(c)
                   + "\n) AS v WHERE EXISTS (SELECT 1 FROM inspections k WHERE k.id = v.column2));\n")
    for c in _chunks([d for g in groups for d in g['rename']]):
        out.append("UPDATE OR IGNORE inspections SET id = v.column2 FROM (VALUES\n" + _values(c)
                   + "\n) AS v WHERE inspections.id = v.column1;\n")
    moved = ("SET {col} = x.new_id || substr({t}.{col}, 17), restaurant_id = x.new_id FROM restaurant_redirects x "
             "WHERE x.old_id = {t}.restaurant_id AND {t}.restaurant_id IN ({ids}) "
             "AND substr({t}.{col}, 1, 16) = {t}.restaurant_id;\n")
    rest = ("UPDATE {t} SET restaurant_id = x.new_id FROM restaurant_redirects x "
            "WHERE x.old_id = {t}.restaurant_id AND {t}.restaurant_id IN ({ids}) "
            "AND substr({t}.{col}, 1, 16) != {t}.restaurant_id;\n")
    twin = ("DELETE FROM {t} WHERE restaurant_id IN ({ids}) AND EXISTS (SELECT 1 FROM restaurant_redirects x "
            "JOIN {t} k ON k.{col} = x.new_id || substr({t}.{col}, 17) WHERE x.old_id = {t}.restaurant_id);\n")
    for t, col in (('recent_lows', 'inspection_id'), ('inspections', 'id')):
        for c in _chunks(olds):
            ids = OLD.format(ids=_ids(c))
            out += [f"UPDATE OR IGNORE {t} " + moved.format(t=t, col=col, ids=ids),
                    rest.format(t=t, col=col, ids=ids), twin.format(t=t, col=col, ids=ids)]
    follow = [f for g in groups for f in g['followups']]
    for c in _chunks(follow, 40):
        out.append("INSERT OR IGNORE INTO inspection_followups (id,restaurant_id,inspection_date,status,source_url) "
                   "VALUES\n" + ',\n'.join(row for _, row in c) + ';\n')
        out.append(f"DELETE FROM inspection_followups WHERE id IN ({_ids([i for i, _ in c])});\n")
    for c in _chunks(olds):
        out.append("UPDATE inspection_followups SET restaurant_id = x.new_id FROM restaurant_redirects x "
                   "WHERE x.old_id = inspection_followups.restaurant_id "
                   f"AND inspection_followups.restaurant_id IN ({OLD.format(ids=_ids(c))});\n")
    # the kept row shows the newest inspection, and takes what it lacks
    donor = "FROM restaurant_redirects x JOIN restaurants l ON l.id = x.old_id WHERE x.new_id = restaurants.id"
    order = "ORDER BY l.inspection_date DESC, (l.vetted_grade = 'F') DESC, COALESCE(l.risk_score,100), l.id DESC LIMIT 1"
    for c in _chunks(keeps):
        out.append(f"UPDATE restaurants SET ({', '.join(ROW_COLS)}) = (SELECT {', '.join('l.' + k for k in ROW_COLS)} "
                   f"{donor} {order}) WHERE id IN ({_ids(c)}) AND EXISTS (SELECT 1 {donor} AND {WORSE});\n")
        out.append(f"UPDATE restaurants SET (lat, lng) = (SELECT l.lat, l.lng {donor} AND l.lat IS NOT NULL {order}) "
                   f"WHERE id IN ({_ids(c)}) AND lat IS NULL AND EXISTS (SELECT 1 {donor} AND l.lat IS NOT NULL);\n")
        out.append(f"UPDATE restaurants SET zip = (SELECT l.zip {donor} AND COALESCE(l.zip,'') != '' {order}) "
                   f"WHERE id IN ({_ids(c)}) AND COALESCE(zip,'') = '' "
                   f"AND EXISTS (SELECT 1 {donor} AND COALESCE(l.zip,'') != '');\n")
        out.append(f"UPDATE restaurants SET kind = (SELECT l.kind {donor} AND l.kind IS NOT NULL {order}) "
                   f"WHERE id IN ({_ids(c)}) AND kind IS NULL AND EXISTS (SELECT 1 {donor} AND l.kind IS NOT NULL);\n")
    for c in _chunks(olds):
        out.append(f"DELETE FROM restaurants WHERE id IN ({OLD.format(ids=_ids(c))}) "
                   "AND NOT EXISTS (SELECT 1 FROM inspections i WHERE i.restaurant_id = restaurants.id) "
                   "AND EXISTS (SELECT 1 FROM restaurant_redirects x JOIN restaurants k ON k.id = x.new_id "
                   "WHERE x.old_id = restaurants.id);\n")
    # a followed place that was folded, now or before: the follow moves
    out.append("UPDATE OR IGNORE alert_follows SET restaurant_id = (SELECT x.new_id FROM restaurant_redirects x "
               "WHERE x.old_id = alert_follows.restaurant_id) "
               "WHERE restaurant_id IN (SELECT old_id FROM restaurant_redirects) "
               "AND restaurant_id NOT IN (SELECT id FROM restaurants WHERE id = alert_follows.restaurant_id);\n")
    out.append("DELETE FROM alert_follows WHERE restaurant_id IN (SELECT old_id FROM restaurant_redirects) "
               "AND restaurant_id NOT IN (SELECT id FROM restaurants WHERE id = alert_follows.restaurant_id);\n")
    # the row the caps were read for is stamped, which is how the re-weight
    # tells it from one a refresh wrote since
    for c in _chunks([(g['keep'], g['date']) for g in groups]):
        out.append(f"UPDATE restaurants SET updated_at = {q(now_iso)} FROM (VALUES\n{_values(c)}\n) AS v "
                   "WHERE restaurants.id = v.column1 AND restaurants.inspection_date IS v.column2;\n")
    out += dp._d1_reweight_sql(keeps, caps, now_iso)
    for c in _chunks(keeps):
        out.append("UPDATE restaurants SET inspection_count = (SELECT COUNT(*) FROM inspections "
                   f"WHERE inspections.restaurant_id = restaurants.id) WHERE id IN ({_ids(c)});\n")
    out += dp._d1_recent_lows_sql(keeps, now_iso)
    # a letter that moved with the merge is told to no one
    for c in _chunks(keeps):
        out.append("UPDATE alert_follows SET last_grade = r.vetted_grade, last_date = r.inspection_date "
                   "FROM restaurants r WHERE r.id = alert_follows.restaurant_id "
                   f"AND alert_follows.restaurant_id IN ({_ids(c)}) "
                   "AND alert_follows.id IN (SELECT id FROM merge_quiet_follows) "
                   "AND alert_follows.last_grade IS NOT r.vetted_grade;\n")
    out.append("DELETE FROM merge_quiet_follows;\n")
    return out


def names_sql(names):
    return ["UPDATE restaurants SET name = v.column3 FROM (VALUES\n" + _values(c)
            + "\n) AS v WHERE restaurants.id = v.column1 AND restaurants.name = v.column2;\n" for c in _chunks(names)]


def links_sql(links, now_iso):
    """place_links rebuilt: both directions of each renamed pair."""
    rows = [(a, b, fa, fb, now_iso) for a, b, fa, fb in links] + [(b, a, fb, fa, now_iso) for a, b, fa, fb in links]
    out = [LINKS_SCHEMA_SQL]
    for c in _chunks(sorted(rows)):
        out.append("INSERT INTO place_links (restaurant_id, other_id, first_day, other_first_day, updated_at) VALUES\n"
                   + _values(c) + "\nON CONFLICT(restaurant_id, other_id) DO UPDATE SET first_day = excluded.first_day, "
                   "other_first_day = excluded.other_first_day, updated_at = excluded.updated_at;\n")
    out.append(f"DELETE FROM place_links WHERE updated_at != {q(now_iso)};\n")
    return out


def check_sizes(statements):
    for s in statements:
        if len(s.encode('utf-8')) > MAX_STATEMENT and s != dp.D1_CITY_INDEX_SQL:
            raise SystemExit(f'a statement of {len(s):,} bytes is over the limit: {s[:80]!r}')


# ─── THE LOCAL COPY ──────────────────────────────────────────────────────────

def local_copy(recs):
    db = sqlite3.connect(':memory:')
    db.row_factory = sqlite3.Row
    db.executescript(dp.D1_SCHEMA_SQL)
    db.executescript(dp.D1_FOLLOWUP_SCHEMA_SQL + dp.D1_REDIRECTS_SCHEMA_SQL + dp.D1_RECENT_LOWS_SCHEMA_SQL)
    for table, rows in (('restaurants', [r['row'] for r in recs.values()]),
                        ('inspections', [x for r in recs.values() for x in r['inspections']]),
                        ('inspection_followups', [x for r in recs.values() for x in r['followups']])):
        have = {c[1] for c in db.execute(f'PRAGMA table_info({table})')}
        for x in rows:
            for k in x:
                if k not in have:
                    db.execute(f'ALTER TABLE {table} ADD COLUMN {k}')
                    have.add(k)
            db.execute(f"INSERT INTO {table} ({','.join(x)}) VALUES ({','.join('?' * len(x))})", list(x.values()))
    return db


def embedded_record(row, visits):
    """What data.js says about a place, from its row and its (day, score,
    type) visits."""
    days, classes = {}, defaultdict(list)
    for day, score, kind in visits:
        if not day or score is None:
            continue
        e = [day, score, dp.REOPENING_FLAG] if kind == dp.REOPENING_TYPE else [day, score]
        key = dp._h_sort_key(e)
        if key not in days or score < days[key][1]:
            days[key] = e
        if len(e) == 2:
            classes[day].append(dp.followup_type_class(kind))
    h = sorted(days.values(), key=dp._h_sort_key, reverse=True)[:dp.MAX_HISTORY]
    if h and h[0][0] == row['inspection_date'] and len(h[0]) == 2 and row['risk_score'] is not None:
        h[0][1] = row['risk_score']
    out = {'n': row['name'], 'a': row['address'], 'c': row['city'], 's': row['state'], 'z': row['zip'],
           'lt': row['lat'], 'ln': row['lng'], 'd': row['inspection_date'], 'os': row['original_score'],
           'rs': row['risk_score'], 'ws': row['weighted_score'], 'vg': row['vetted_grade'],
           'inf': json.loads(row['infractions'] or '[]'), 'vs': json.loads(row['summaries'] or '[]'),
           'ic': row['inspection_count'], 'src': row['source'] or '', 'url': row['source_url'] or '',
           'h': dp.mark_followups(h, {d: dp._day_type_class(c) for d, c in classes.items()}, row['source'] or '')}
    if row['vetted_grade'] == 'C' and (row['weighted_score'] or 0) >= 80:
        out['tc'] = 1                       # the minor pest cap (_apply_grades)
    if row['kind']:
        out['k'] = row['kind']
    return out


def rehearse(groups, recs, statements):
    """Apply the merges twice to a local copy; (changes, problems)."""
    db = local_copy(recs)
    n_insp = db.execute('SELECT COUNT(*) FROM inspections').fetchone()[0]
    dropped = sum(len(g['drop']) for g in groups)
    db.executescript(''.join(statements))
    snap = lambda: [db.execute(f'SELECT * FROM {t} ORDER BY 1, 2').fetchall()    # noqa: E731
                    for t in ('restaurants', 'inspections', 'inspection_followups', 'restaurant_redirects')]
    first = [[tuple(r) for r in t] for t in snap()]
    db.executescript(''.join(statements))
    problems = []
    if first != [[tuple(r) for r in t] for t in snap()]:
        problems.append('a second load changes something')
    after = {r['id']: r for r in db.execute('SELECT * FROM restaurants')}
    left = [o for g in groups for o in g['old'] if o in after]
    if left:
        problems.append(f'{len(left)} folded records are still there')
    now = db.execute('SELECT COUNT(*) FROM inspections').fetchone()[0]
    if now != n_insp - dropped:
        problems.append(f'{n_insp} inspections less {dropped} stored twice should leave {n_insp - dropped}, not {now}')
    lost = db.execute('SELECT COUNT(*) FROM inspections WHERE restaurant_id NOT IN (SELECT id FROM restaurants)').fetchone()[0]
    if lost:
        problems.append(f'{lost} inspections belong to no restaurant')
    changes = []
    for g in groups:
        k = after.get(g['keep'])
        if not k:
            problems.append(f"{g['keep']} is gone")
            continue
        newest = db.execute('SELECT MAX(inspection_date) FROM inspections WHERE restaurant_id = ? '
                            'AND risk_score IS NOT NULL', (g['keep'],)).fetchone()[0]
        visits = db.execute('SELECT inspection_date, risk_score, inspection_type FROM inspections '
                            'WHERE restaurant_id = ?', (g['keep'],)).fetchall()
        changes_note = ''
        if newest and k['inspection_date'] != newest:
            changes_note = 'row is not its newest inspection'
        elif newest and k['risk_score'] not in {v[1] for v in visits if v[0] == newest}:
            changes_note = "row's score is not one of its day's"
        shown = recs[g['best']]['row']
        changes.append({'keep': g['keep'], 'old': g['old'], 'name': k['name'], 'address': k['address'],
                        'city': k['city'], 'state': k['state'], 'source': k['source'],
                        'was': [[recs[i]['row']['vetted_grade'], recs[i]['row']['weighted_score'],
                                 recs[i]['row']['inspection_date']] for i in [g['keep']] + g['old']],
                        'shown_was': [shown['vetted_grade'], shown['weighted_score']],
                        'now': [k['vetted_grade'], k['weighted_score'], k['inspection_date']],
                        'inspections': k['inspection_count'], 'note': changes_note,
                        'embed': embedded_record(k, [tuple(v) for v in visits])})
    return changes, problems


def report_md(plan, changes):
    letters = Counter((c['shown_was'][0], c['now'][0]) for c in changes)
    moved = {k: v for k, v in letters.items() if k[0] != k[1]}
    stale = Counter()
    for c in changes:
        for g, _, day in c['was']:
            if (day or '') < (c['now'][2] or '') and g != c['now'][0]:
                stale['better' if GRADE_ORDER.get(g, 0) < GRADE_ORDER.get(c['now'][0], 0) else 'worse'] += 1
    by_source = Counter(c['source'] for c in changes for _ in c['old'])
    feeds = plan.get('feeds') or {}
    follows = plan.get('follows') or {}
    out = ['## One restaurant, one record', '',
           f"- {len(changes):,} restaurants stored more than once: {sum(len(c['old']) for c in changes):,} records folded",
           f"- {plan['dropped']:,} reports stored under both spellings kept once",
           f"- across a feed that replaced another: {feeds.get('folded', 0):,} records folded, "
           f"{feeds.get('superseded', 0):,} old-feed copies of a visit the new feed also stored removed",
           f"- followed: {follows.get('follows', 0):,} follows on these records; {follows.get('quieted', 0):,} "
           "would have been e-mailed a letter that moved with the merge, and are told nothing",
           f"- current letter changes with the joined history: {sum(moved.values()):,} ("
           + (', '.join(f'{a} to {b} {n}' for (a, b), n in sorted(moved.items(), key=lambda kv: -kv[1])) or 'none') + ')',
           f"- out-of-date copies removed: {stale['worse']:,} showed a worse letter than today's, "
           f"{stale['better']:,} a better one",
           f"- {len(plan['links']):,} pairs of records whose name changed are linked, not merged",
           f"- {len(plan['names']):,} garbled names put right",
           '', '| source | records folded |', '|---|---|']
    out += [f'| {s} | {n:,} |' for s, n in by_source.most_common(25)]
    return '\n'.join(out) + '\n'


# ─── UNDO ────────────────────────────────────────────────────────────────────

def undo_sql(plan, recs, now_iso):
    """Every folded record back as it was saved: its row, inspections and
    follow-ups; the kept record gives them up and is graded again."""
    out = []
    olds, keeps = [], []
    for g in plan['groups']:
        keeps.append(g['keep'])
        olds += g['old']
        named = dict(map(tuple, g['rename']))
        gone = [g['keep'] + named.get(x['id'], x['id'])[16:] for i in g['old'] for x in recs[i]['inspections']
                if x['id'] not in {d[0] for d in g['drop']}]
        own = {x['id'] for x in recs[g['keep']]['inspections']}
        for c in _chunks([i for i in gone if i not in own]):
            out.append(f"DELETE FROM inspections WHERE restaurant_id = {q(g['keep'])} AND id IN ({_ids(c)});\n")

    def insert(table, rows):
        cols = sorted({k for r in rows for k in r})
        for batch in dp._d1_row_batches(['(' + ','.join(q(r.get(k)) for k in cols) + ')' for r in rows]):
            out.append(f"INSERT OR REPLACE INTO {table} ({','.join(cols)}) VALUES\n" + ',\n'.join(batch) + ';\n')
    back = [recs[i] for i in olds] + [recs[i] for i in keeps]
    insert('restaurants', [r['row'] for r in back])
    insert('inspections', [x for r in back for x in r['inspections']])
    insert('inspection_followups', [x for r in back for x in r['followups']])
    for c in _chunks(olds):
        out.append(f"DELETE FROM restaurant_redirects WHERE old_id IN ({_ids(c)}) AND reason = 'respelled';\n")
    out += dp._d1_reweight_sql(keeps, {}, now_iso, file_wrote_rows=False)
    for c in _chunks(keeps + olds):
        out.append("UPDATE restaurants SET inspection_count = (SELECT COUNT(*) FROM inspections "
                   f"WHERE inspections.restaurant_id = restaurants.id) WHERE id IN ({_ids(c)});\n")
    out.append(dp.D1_CITY_INDEX_SQL)
    return out


# ─── COMMANDS ────────────────────────────────────────────────────────────────

def cmd_read(args):
    import d1_export as de
    token, account = os.environ.get('CLOUDFLARE_API_TOKEN', ''), os.environ.get('CLOUDFLARE_ACCOUNT_ID', '')
    if not token or not account:
        raise SystemExit('CLOUDFLARE_API_TOKEN and CLOUDFLARE_ACCOUNT_ID are required')
    url = de.API.format(account=account, database=de.database_id())
    merges = find_merges([r for r in read_jsonl(args.places) if 'id' in r], load_aliases(args.aliases))
    ids = {i for new, olds in merges for i in [new] + olds}
    n = 0
    with gzip.open(args.out, 'wt', encoding='utf-8') as f:
        for rec in read_affected(ids, lambda sql, params: de.query(url, token, sql, params)):
            f.write(json.dumps(rec, ensure_ascii=False, separators=(',', ':')) + '\n')
            n += 1
    print(f'{n:,} of {len(ids):,} records of {len(merges):,} restaurants saved to {args.out}')


def build_plan(places, recs, aliases, now_iso, judgments_dir=None):
    merges = find_merges(places, aliases, recs)
    # planned from the saved copy: a group with a record that is not in it
    # (it came in since) waits for the next run
    merges = [(new, olds) for new, olds in merges if new in recs and all(o in recs for o in olds)]
    groups = [plan_group(new, olds, recs) for new, olds in merges]
    caps = text_caps(groups, recs, judgments_dir)
    names, right = garbled(places)
    into = {old: g['keep'] for g in groups for old in g['old']}
    return {'made_at': now_iso, 'groups': groups, 'caps': caps, 'links': find_links(places, merges),
            # a folded record's garbled name may be the one the kept row shows
            'names': [n for n in names if n[0] not in into]
            + [(into[i], a, b) for i, a, b in names if i in into],
            'right_names': {new: into.get(i, i) for new, i in right.items()},
            'dropped': sum(len(g['drop']) for g in groups),
            'feeds': {'folded': sum(1 for g in groups for o in g['old'] if retired(recs[o]['row']['source'])
                                    and not retired(recs[g['keep']]['row']['source'])),
                      'superseded': sum(g.get('superseded', 0) for g in groups)}}


def follow_counts(groups, recs, changes):
    """{'follows', 'quieted'}: follows of the records merged, and how many
    had nothing waiting and would have been e-mailed the letter the merge
    gives (merge_sql quiets them)."""
    now = {c['keep']: c['now'][0] for c in changes}
    out = Counter()
    for g in groups:
        for i in [g['keep']] + g['old']:
            for f in recs[i].get('follows') or ():
                out['follows'] += 1
                if f.get('status') == 'active' and f.get('last_grade') in GRADE_ORDER \
                        and f.get('last_grade') == recs[i]['row'].get('vetted_grade') \
                        and now.get(g['keep']) in GRADE_ORDER and now[g['keep']] != f['last_grade']:
                    out['quieted'] += 1
    return dict(out)


def cmd_plan(args):
    places = [r for r in read_jsonl(args.places) if 'id' in r]
    recs = {r['row']['id']: r for r in read_jsonl(args.before)}
    aliases = load_aliases(args.aliases)
    now_iso = datetime.now(timezone.utc).isoformat()
    plan = build_plan(places, recs, aliases, now_iso, args.jev_cache)
    merged = merge_sql(plan['groups'], plan['caps'], now_iso) if plan['groups'] else []
    check_sizes(merged)
    used = {i: recs[i] for g in plan['groups'] for i in [g['keep']] + g['old']}
    changes, problems = rehearse(plan['groups'], used, merged) if merged else ([], [])
    links = names_sql(plan['names']) + links_sql(plan['links'], now_iso)
    check_sizes(links)
    plan['embed'] = {c['keep']: c.pop('embed') for c in changes}
    plan['follows'] = follow_counts(plan['groups'], recs, changes)
    os.makedirs(args.out_dir, exist_ok=True)
    with open(os.path.join(args.out_dir, 'merge.sql'), 'w', encoding='utf-8') as f:
        f.write(''.join(merged + links + ([dp.D1_CITY_INDEX_SQL] if merged else [])))
    with open(os.path.join(args.out_dir, 'plan.json'), 'w', encoding='utf-8') as f:
        json.dump(plan, f)
    with gzip.open(os.path.join(args.out_dir, 'changes.jsonl.gz'), 'wt', encoding='utf-8') as f:
        f.writelines(json.dumps(c, ensure_ascii=False) + '\n' for c in changes)
    text = report_md(plan, changes)
    print(text)
    for path in filter(None, (args.summary, os.path.join(args.out_dir, 'report.md'))):
        with open(path, 'a', encoding='utf-8') as f:
            f.write(text)
    folded = sum(len(g['old']) for g in plan['groups'])
    if problems:
        raise SystemExit('the rehearsal failed: ' + '; '.join(problems[:10]))
    if args.max_merges and folded > args.max_merges:
        raise SystemExit(f'{folded:,} records to fold is over the limit of {args.max_merges:,} for one run: look at '
                         'the report, then run it by hand with a higher max_merges')
    return 0


def write_aliases(path, aliases):
    lines = ',\n'.join(f'{json.dumps(k)}:{json.dumps(v)}' for k, v in sorted(aliases.items()))
    with open(path, 'w', encoding='utf-8') as f:
        f.write('{"about":' + json.dumps(ABOUT) + ',\n"aliases":{\n' + lines + '\n}}\n')


def patch_pins(text, aliases):
    """data/storefront_pins.json with a folded place's point on the record it
    went into, or the next refresh stacks it again. (text, moved)."""
    pins = json.loads(text)
    n = 0
    for old in [k for k in pins if k in aliases]:
        pins.setdefault(aliases[old], pins.pop(old))
        n += 1
    body = ',\n'.join(f'{json.dumps(k)}:[{v[0]:.6f},{v[1]:.6f}]' for k, v in sorted(pins.items()))
    return ('{\n' + body + '\n}\n' if n else text), n


DETAIL_KEYS = ('vs', 'url', 'src')        # only the newest records carry these (write_data_js)


def patch_embedded(records, into, embed):
    """data.js records of the merged places brought to what D1 now holds:
    a folded copy goes, the place shows its newest visit and its joined
    history. into: {folded id: kept id}. (records, places changed)."""
    out, at, n = [], {}, 0
    for rec in records:
        rid = into.get(rec.get('i'), rec.get('i'))
        want = embed.get(rid)
        if want is None:
            out.append(rec)
            continue
        if rid in at:
            continue
        if (rec.get('d') or '') > (want['d'] or ''):      # inspected again since the plan
            new = dict(rec, i=rid)
        else:
            tags = {k: rec[k] for k in ('ro', 'fx') if str(rec.get(k) or '') >= str(want['d'] or '')}
            new = {k: v for k, v in {**rec, **want, **tags, 'i': rid}.items()
                   if (k not in DETAIL_KEYS or k in rec) and (k not in ('ro', 'fx') or k in tags)
                   and (k != 'tc' or 'tc' in want)}
        n += new != rec
        at[rid] = True
        out.append(new)
    return out, n


def cmd_files(args):
    with open(args.plan, encoding='utf-8') as f:
        plan = json.load(f)
    into = {old: g['keep'] for g in plan['groups'] for old in g['old']}
    # main's own file, moved on by this run's merges
    aliases = next_aliases({**load_aliases(args.aliases), **plan['right_names']},
                           [(g['keep'], g['old']) for g in plan['groups']])
    write_aliases(args.aliases, aliases)
    with open(args.pins, encoding='utf-8') as f:
        text = f.read()
    text, pins = patch_pins(text, into)
    if pins:
        with open(args.pins, 'w', encoding='utf-8') as f:
            f.write(text)
    with open(args.data_js, encoding='utf-8') as f:
        content = f.read()
    head, body = content.split('window.DATA = ', 1)
    records, changed = patch_embedded(json.loads(body.rstrip().rstrip(';')), into, plan.get('embed') or {})
    records, folded = dp.fold_aliased_records(records, aliases)
    if changed or folded:
        text = head + 'window.DATA = ' + json.dumps(records, separators=(',', ':'), default=str) + ';\n'
        if len(text) > dp.DATA_JS_MAX_BYTES:            # fuller histories: trim as a refresh does
            import d1_fill_history as fh
            records = fh.write_through_pipeline(records, args.data_js)
        else:
            with open(args.data_js, 'w', encoding='utf-8') as f:
                f.write(text)
    print(f'{len(aliases):,} aliases, {pins} storefront pins moved, {changed} embedded places brought up to date')


def cmd_undo(args):
    with open(args.plan, encoding='utf-8') as f:
        plan = json.load(f)
    recs = {r['row']['id']: r for r in read_jsonl(args.before)}
    if args.keep_ids:
        want = set(re.split(r'[,\s]+', args.keep_ids.strip()))
        plan['groups'] = [g for g in plan['groups'] if want & {g['keep'], *g['old']}]
    statements = undo_sql(plan, recs, datetime.now(timezone.utc).isoformat())
    with open(args.out, 'w', encoding='utf-8') as f:
        f.write(''.join(statements))
    olds = {o for g in plan['groups'] for o in g['old']}
    write_aliases(args.aliases, {k: v for k, v in load_aliases(args.aliases).items() if k not in olds})
    print(f"{len(olds):,} records restored in {args.out}; their aliases are gone from {args.aliases}")


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    sub = ap.add_subparsers(dest='cmd', required=True)
    r = sub.add_parser('read')
    r.add_argument('--places', required=True)
    r.add_argument('--out', required=True)
    r.set_defaults(func=cmd_read)
    p = sub.add_parser('plan')
    p.add_argument('--places', required=True)
    p.add_argument('--before', required=True)
    p.add_argument('--out-dir', required=True)
    p.add_argument('--summary', default='')
    p.add_argument('--max-merges', type=int, default=0)
    p.add_argument('--jev-cache', default=os.path.join(REPO, 'data', 'jev_judgments'))
    p.set_defaults(func=cmd_plan)
    f = sub.add_parser('files')
    f.add_argument('--plan', required=True)
    f.add_argument('--pins', default=PINS)
    f.add_argument('--data-js', default=DATA_JS)
    f.set_defaults(func=cmd_files)
    u = sub.add_parser('undo')
    u.add_argument('--before', required=True)
    u.add_argument('--plan', required=True)
    u.add_argument('--out', required=True)
    u.add_argument('--keep-ids', default='', help='only the merges that hold one of these ids')
    u.set_defaults(func=cmd_undo)
    for x in (r, p, f, u):
        x.add_argument('--aliases', default=ALIASES)
    args = ap.parse_args(argv)
    return args.func(args)


if __name__ == '__main__':
    sys.exit(main())
