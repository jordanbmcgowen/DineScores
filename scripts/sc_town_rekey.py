#!/usr/bin/env python3
"""
sc_town_rekey.py: file South Carolina's places under their towns. Stdlib only.

Why: the state's facility layer leaves CITY blank on about four permits in
ten, and until 2026-12-12 fetch_sc filed those places under the city 'South
Carolina': 9,250 stored places on no town's page and in no town's search,
all in one 9,000-place "city". Every one of them has a ZIP.
data/sc_zip_towns.json names each South Carolina ZIP's town and fetch_sc
uses it now (dp._sc_town); this script moves the places already stored.

A restaurant's id hashes its name, address and city, so a new city is a new
id. Per place the seed renames the stored row (id and city), moves its
inspections to the new id, and points the old id at the new one
(restaurant_redirects, so the old page answers 301). Where the place is
ALSO stored under its town already (319 on 2026-12-12: two thirds are a
place with two permits, a restaurant and its bar, one filed with the town
and one without; the rest a permit the state named the town on at one
time and not at another), the two are one place, as two permits of one
name and address are everywhere else: the row with the newer inspection
stays, the other's inspections join it, and its weighted score is
recomputed from the joined history under nyc_dedupe.py's rule (only when
the stored one equals its own history's; a grade worse than its score's, a
text F or a cap, stays). Where both hold a report of the same day (the two
permits inspected together), the second keeps a row of its own under the
id write_d1_sql gives a day's second report, so nothing is lost and a
later re-read adds no copy. South Carolina ships no ungraded follow-up
events, so inspection_followups is not touched.

    # 1. the ZIP -> town table (GeoNames' US postal code file, US.txt)
    python3 scripts/sc_town_rekey.py table --geonames US.txt
    # 2. read the site: the 'South Carolina' places, each town's places and
    #    both histories of every pair that is one place
    python3 scripts/sc_town_rekey.py read --work /tmp/sc
    # 3. the seed, and the same move in the id-keyed files
    python3 scripts/sc_town_rekey.py apply --work /tmp/sc \\
        --seed data/d1_seed_<date>_sc_towns.sql.gz --write

Every statement is guarded on what it expects to find, so the seed is safe
to load twice. Run steps 2 and 3 again if 'South Carolina' ever fills up
again (a refresh that started on the old fetcher, a ZIP the table lacks).
"""
import argparse
import datetime
import gzip
import json
import os
import re
import sys
import time
import urllib.parse
import urllib.request
from collections import Counter, defaultdict

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, REPO)

import dinescores_pipeline as dp   # noqa: E402

SITE = 'https://dinescores.com'
USER_AGENT = 'DineScores/1.0 (+https://dinescores.com)'
NO_TOWN = dp.SC_NO_TOWN
LITE_CAP = 30000                 # /api/restaurants?fields=lite answers at most this many
GRADE_ORDER = {'A': 0, 'B': 1, 'C': 2, 'F': 3}
VOTES_MIN = 3                    # named facilities a ZIP needs before the layer names its town
VOTES_AGAINST_GEONAMES = 5       # ... and when GeoNames names another town the layer also knows
SHARE_MIN = 0.5

TABLE_ABOUT = (
    "South Carolina ZIP -> town, for the food permits the state's facility layer lists with no "
    "CITY (fetch_sc, dp._sc_town). Built by scripts/sc_town_rekey.py table: a ZIP takes the town "
    "most of the layer's own named facilities in it carry (3 or more of them and at least half; 5 "
    "or more when GeoNames names another town the layer knows), spelled the way the layer most "
    "often spells it, title-cased like every named CITY; any other ZIP takes its GeoNames place "
    "name. Postal code place names: GeoNames (https://www.geonames.org/), CC BY 4.0.")


# ── the ZIP -> town table ────────────────────────────────────────────────────
_TOWN_WORDS = {'st': 'saint', 'mt': 'mount', 'ft': 'fort', 'is': 'island', 'isl': 'island',
               'n': 'north', 's': 'south', 'e': 'east', 'w': 'west'}


def town_key(name):
    """One key for a town's spellings: 'MT. PLEASANT', 'Mount Pleasant' and
    'Mt Pleasant' are one town, 'N CHARLESTON' is North Charleston."""
    words = re.sub(r'[^a-z ]', '', re.sub(r'[-/]', ' ', (name or '').lower().replace("'", ''))).split()
    return ''.join(_TOWN_WORDS.get(w, w) for w in words)


def geonames_sc(path):
    """{ZIP: place name} for South Carolina from GeoNames' US.txt."""
    out = {}
    with open(path, encoding='utf-8') as f:
        for line in f:
            p = line.rstrip('\n').split('\t')
            if len(p) > 4 and p[0] == 'US' and p[4] == 'SC' and re.fullmatch(r'\d{5}', p[1]):
                out[p[1]] = p[2]
    return out


def build_table(facilities, geonames):
    """({ZIP: town}, {ZIP: 'department' | 'geonames'}) from the facility
    layer's attribute rows and GeoNames' {ZIP: place}."""
    votes, spelling = defaultdict(Counter), defaultdict(Counter)
    for a in facilities:
        city = (a.get('CITY') or '').strip()
        key = town_key(city)
        if not key:
            continue
        spelling[key][city.title()] += 1
        z = str(a.get('ZIPCODE') or '').strip()[:5]
        if z in geonames:
            votes[z][key] += 1
    towns, how = {}, {}
    for z in sorted(geonames):
        geo_key = town_key(geonames[z])
        pick, by = geo_key, 'geonames'
        if votes.get(z):
            key, n = votes[z].most_common(1)[0]
            if n >= VOTES_MIN and n / sum(votes[z].values()) >= SHARE_MIN and (
                    key == geo_key or n >= VOTES_AGAINST_GEONAMES or geo_key not in spelling):
                pick, by = key, 'department'
        towns[z] = spelling[pick].most_common(1)[0][0] if pick in spelling else geonames[z].title()
        how[z] = by
    return towns, how


# ── the plan ─────────────────────────────────────────────────────────────────
def _hist(rows):
    """[[date, score], ...] newest first, a day once at its lowest score."""
    by_date = {}
    for r in rows or []:
        d, s = r.get('date') or '', r.get('rs')
        if d and (d not in by_date or (s or 0) < (by_date[d] or 0)):
            by_date[d] = s
    return [[d, by_date[d]] for d in sorted(by_date, reverse=True)]


def _worse(a, b):
    return a if GRADE_ORDER.get(a, 0) >= GRADE_ORDER.get(b, 0) else b


def _regrade(keeper, own, other):
    """nyc_dedupe.py's rule for a keeper that gains another record's history."""
    old_hist, new_hist = _hist(own), _hist((own or []) + (other or []))
    ws, vg = keeper.get('ws'), keeper.get('vg')
    if not old_hist or ws != dp._weighted_from_history(old_hist) or old_hist[:3] == new_hist[:3]:
        return None
    new_ws = dp._weighted_from_history(new_hist)
    new_vg = dp.calculate_vetted_grade(new_ws)
    if vg and vg != dp.calculate_vetted_grade(ws or 0):
        new_vg = _worse(new_vg, vg)                    # a text F or a cap stays
    if dp.calculate_vetted_grade(keeper.get('rs') or 0) == 'F':
        new_vg = 'F'
    if (new_ws, new_vg) == (ws, vg):
        return None
    return {'weighted_score': new_ws, 'vetted_grade': new_vg, 'inspection_date': keeper.get('d'),
            'was_weighted_score': ws, 'was_vetted_grade': vg}


_GID_RE = re.compile(r'/inspection/([0-9a-f-]{36})\.pdf', re.I)


def report_gid(url):
    """The state's report id in an inspection's official record link."""
    m = _GID_RE.search(url or '')
    return m.group(1).lower() if m else ''


def same_day_reports(old, new, old_hist, new_hist):
    """Reports of the 'South Carolina' record whose row id would land on a
    row the town's record already holds: two permits of one place inspected
    on one day (a restaurant and its bar), each stored under its place's
    day. [(the old record's row, the town record's row)], another report."""
    held = {h['id'][len(new):]: h for h in new_hist or [] if h.get('id', '').startswith(new)}
    out = []
    for h in old_hist or []:
        other = held.get(h.get('id', '')[len(old):])
        if other and h.get('id', '').startswith(old) and (h.get('url') or '') != (other.get('url') or ''):
            out.append((h, other))
    return out


def plan(site_rows, towns, town_rows=None, histories=None, permits=None):
    """The moves, old id first. site_rows: the site's compact records filed
    under 'South Carolina'. towns: {ZIP: town}. town_rows: {town: the site's
    records of that town}, to find a place stored twice. histories: {id: its
    /history rows} for both records of such a pair. permits: {report id: the
    permit it was filed under}, for a pair's reports of one day."""
    existing = {r['i']: r for rows in (town_rows or {}).values() for r in rows}
    histories, permits = histories or {}, permits or {}
    moves, stats, taken = [], Counter(), set()
    for r in sorted(site_rows, key=lambda r: r.get('i') or ''):
        old = r.get('i')
        if r.get('c') != NO_TOWN or r.get('s') != 'SC':
            stats['not filed under South Carolina, SC (left alone)'] += 1
            continue
        if dp.make_restaurant_id(r.get('n') or '', r.get('a') or '', NO_TOWN) != old:
            stats['id does not reproduce (left alone)'] += 1
            continue
        town = towns.get(str(r.get('z') or '').strip()[:5])
        if not town:
            stats['no town for the ZIP (left alone)'] += 1
            continue
        new = dp.make_restaurant_id(r['n'], r['a'], town)
        if new in taken:
            stats['two places on one new id (left alone)'] += 1
            continue
        taken.add(new)
        move = {'old': old, 'new': new, 'town': town, 'row': r, 'twin': existing.get(new),
                'keep': 'old', 'regrade': None, 'same_day': []}
        twin = move['twin']
        if twin:
            keep_old = (r.get('d') or '') > (twin.get('d') or '')
            move['keep'] = 'old' if keep_old else 'new'
            keeper, other = (r, twin) if keep_old else (twin, r)
            move['regrade'] = _regrade(keeper, histories.get(keeper['i']), histories.get(other['i']))
            stats['already stored under the town too (joined)'] += 1
            stats[f"  the {'South Carolina' if keep_old else 'town'} row is newer"] += 1
            if move['regrade']:
                stats[f"  grade {move['regrade']['was_vetted_grade']} -> "
                      f"{move['regrade']['vetted_grade']}"] += 1
            for h, _ in same_day_reports(old, new, histories.get(old), histories.get(new)):
                # The town's record keeps the day's own row id; the other
                # permit's report takes the id write_d1_sql gives a second
                # report of a day, so a later re-read finds it and adds no copy.
                permit, day = permits.get(report_gid(h.get('url'))), h.get('date') or ''
                to = dp._d1_report_identity(new, {
                    'inspection_date': day, 'source_id': f'sc_{permit}_{day}',
                    'inspection_type': h.get('type') or ''})[0] if permit and day else None
                move['same_day'].append({'from': h['id'], 'to': to})
                stats['  a second report of a day kept under its own id' if to else
                      '  a same-day row with no report of its own (left out)'] += 1
        stats['places moved to their town'] += 1
        moves.append(move)
    return moves, stats


# ── the seed ─────────────────────────────────────────────────────────────────
def _q(v):
    return dp._sql_quote(v) if v is not None else 'NULL'


def seed_sql(moves):
    """Guarded SQL for the moves; loading it twice changes nothing more."""
    parts = [dp.D1_REDIRECTS_SCHEMA_SQL.strip()]
    filed = f"city = {_q(NO_TOWN)} AND state = 'SC'"
    for m in moves:
        old, new = _q(m['old']), _q(m['new'])
        alive = f"EXISTS (SELECT 1 FROM restaurants WHERE id = {new})"
        if m['twin']:
            # One place stored twice: the row with the newer inspection stays.
            parts.append(
                f"DELETE FROM restaurants WHERE id = {new} AND COALESCE(inspection_date, '') < "
                f"COALESCE((SELECT inspection_date FROM restaurants WHERE id = {old} AND {filed}), '');")
        parts.append(f"UPDATE restaurants SET id = {new}, city = {_q(m['town'])} "
                     f"WHERE id = {old} AND {filed} AND NOT {alive};")
        parts.append(f"DELETE FROM restaurants WHERE id = {old} AND {filed} AND {alive};")
        for sd in m.get('same_day') or []:
            if sd['to']:
                parts.append(f"UPDATE OR IGNORE inspections SET id = {_q(sd['to'])}, restaurant_id = {new} "
                             f"WHERE id = {_q(sd['from'])} AND restaurant_id = {old} AND {alive};")
        parts.append(f"UPDATE OR IGNORE inspections SET id = {new} || substr(id, {len(m['old']) + 1}), "
                     f"restaurant_id = {new} WHERE restaurant_id = {old} AND {alive};")
        parts.append(f"DELETE FROM inspections WHERE restaurant_id = {old} AND {alive};")
        parts.append(dp.d1_redirect_sql(m['old'], m['new'], 'sc_town'))
        g = m['regrade']
        if g:
            parts.append(
                f"UPDATE restaurants SET weighted_score = {_q(g['weighted_score'])}, "
                f"vetted_grade = {_q(g['vetted_grade'])} WHERE id = {new} "
                f"AND inspection_date IS {_q(g['inspection_date'])} "
                f"AND weighted_score IS {_q(g['was_weighted_score'])} "
                f"AND vetted_grade IS {_q(g['was_vetted_grade'])};")
    joined = [m['new'] for m in moves if m['twin']]
    for k in range(0, len(joined), dp.D1_RECOUNT_IDS):
        ids = ','.join(_q(x) for x in joined[k:k + dp.D1_RECOUNT_IDS])
        parts.append("UPDATE restaurants SET inspection_count = (SELECT COUNT(*) FROM inspections "
                     f"WHERE inspections.restaurant_id = restaurants.id) WHERE id IN ({ids});")
    parts.append(dp.D1_CITY_INDEX_SQL.strip())
    return '\n'.join(parts) + '\n'


# ── the id-keyed files ───────────────────────────────────────────────────────
def patch_data_js(content, moves):
    """The same move in data.js: an embedded place takes its new id and town;
    one embedded under both ids keeps the record with the newer inspection."""
    head, body = content.split('window.DATA = ', 1)
    recs = json.loads(body.rstrip().rstrip(';'))
    by_old = {m['old']: m for m in moves}
    at = {rec.get('i'): k for k, rec in enumerate(recs)}
    stats, drop = Counter(), set()
    for k, rec in enumerate(recs):
        m = by_old.get(rec.get('i'))
        if not m:
            continue
        j = at.get(m['new'])
        if j is not None:
            twin = recs[j]
            keep, gone = (rec, j) if (rec.get('d') or '') > (twin.get('d') or '') else (twin, k)
            other = recs[gone]
            h = {}
            for e in (keep.get('h') or []) + (other.get('h') or []):
                if e[0] not in h or (len(e) == 2 and len(h[e[0]]) == 2 and e[1] < h[e[0]][1]):
                    h[e[0]] = e                        # a day once, at its lowest score
            if h:
                keep['h'] = [h[d] for d in sorted(h, reverse=True)]
            if keep.get('ic') or other.get('ic'):
                keep['ic'] = max(keep.get('ic') or 0, other.get('ic') or 0, len(h))
            drop.add(gone)
            stats['records joined'] += 1
        else:
            keep = rec
            stats['records moved'] += 1
        keep['i'], keep['c'] = m['new'], m['town']
        g = m['regrade']
        if g and (keep.get('d'), keep.get('ws'), keep.get('vg')) == (
                g['inspection_date'], g['was_weighted_score'], g['was_vetted_grade']):
            keep['ws'], keep['vg'] = g['weighted_score'], g['vetted_grade']
    out = [rec for k, rec in enumerate(recs) if k not in drop]
    return head + 'window.DATA = ' + json.dumps(out, separators=(',', ':'), default=str) + ';\n', stats


def patch_pins(pins, moves):
    """data/storefront_pins.json is keyed by restaurant id: a moved place's
    storefront point follows it, or the next refresh stacks it again."""
    n = 0
    for m in moves:
        if m['old'] in pins:
            point = pins.pop(m['old'])
            pins.setdefault(m['new'], point)
            n += 1
    return n


def patch_sizes(doc, moves, town_rows):
    """data/city_sizes.json: the moved places leave 'South Carolina' and
    count in their towns (a town the index does not list yet is added once
    it holds 25 places, the index's own line)."""
    sizes = doc.get('sizes') or {}
    gained = Counter(m['town'] for m in moves if not m['twin'])
    left = (sizes.get(f'{NO_TOWN}|SC') or 0) - len(moves)
    if left > 0:
        sizes[f'{NO_TOWN}|SC'] = left
    else:
        sizes.pop(f'{NO_TOWN}|SC', None)
    for town, n in gained.items():
        key = f'{town}|SC'
        if key in sizes:
            sizes[key] += n
        elif len(town_rows.get(town) or []) + n >= 25:
            sizes[key] = len(town_rows.get(town) or []) + n
    if isinstance(doc.get('total'), int):
        doc['total'] -= sum(1 for m in moves if m['twin'])
    doc['sizes'] = sizes
    return sum(gained.values())


# ── reading the site ─────────────────────────────────────────────────────────
def read_permits(moves, histories):
    """{report id: permit} for the reports two records of a pair hold on one
    day, from the state's inspection layer (the site does not serve it)."""
    gids = sorted({report_gid(h.get('url')) for m in moves if m['twin']
                   for h, _ in same_day_reports(m['old'], m['new'], histories.get(m['old']),
                                                histories.get(m['new']))} - {''})
    permits = {}
    for k in range(0, len(gids), 50):
        ids = ','.join("'" + g + "'" for g in gids[k:k + 50])
        for row in dp._arcgis_query_all(f'{dp.SC_BASE}/4', where=f'AuditResultGlobalID IN ({ids})',
                                        out_fields='PERMIT_ID,AuditResultGlobalID'):
            a = row.get('attributes') or {}
            gid = str(a.get('AuditResultGlobalID') or '').strip().strip('{}').lower()
            if gid and a.get('PERMIT_ID'):
                permits[gid] = str(a['PERMIT_ID']).strip()
    return permits


def _get(url, tries=4):
    for attempt in range(1, tries + 1):
        try:
            req = urllib.request.Request(url, headers={'User-Agent': USER_AGENT,
                                                       'Accept': 'application/json'})
            with urllib.request.urlopen(req, timeout=120) as resp:
                return json.loads(resp.read().decode('utf-8'))
        except Exception as e:                               # noqa: BLE001
            if attempt == tries:
                raise RuntimeError(f'{url}: {e}') from e
            time.sleep(5 * attempt)


def _city_url(city, stamp):
    return (f'{SITE}/api/restaurants?' + urllib.parse.urlencode(
        {'city': city, 'state': 'SC', 'fields': 'lite', 'limit': LITE_CAP, 'qa': stamp}))


def read_site(work, towns, delay=0.25):
    """Save what the plan needs under `work`, read from the site's own API
    (a cache-busting query on every request, never a whole-table read)."""
    stamp = datetime.datetime.now(datetime.timezone.utc).strftime('sc%Y%m%d%H%M%S')
    site = _get(_city_url(NO_TOWN, stamp))
    if len(site) >= LITE_CAP:
        raise RuntimeError(f"the '{NO_TOWN}' list is cut at {LITE_CAP} rows")
    print(f"{len(site)} places filed under '{NO_TOWN}'")
    targets = sorted({towns[z] for z in (str(r.get('z') or '')[:5] for r in site) if z in towns})
    town_rows = {}
    for k, town in enumerate(targets, 1):
        rows = _get(_city_url(town, stamp))
        if len(rows) >= LITE_CAP:
            raise RuntimeError(f"{town}'s list is cut at {LITE_CAP} rows")
        town_rows[town] = rows
        if k % 50 == 0:
            print(f'  {k} of {len(targets)} towns read')
        time.sleep(delay)
    moves, _ = plan(site, towns, town_rows)
    histories = {}
    for m in moves:
        if m['twin']:
            for rid in (m['old'], m['new']):
                histories[rid] = _get(f'{SITE}/api/restaurants/{rid}/history?qa={stamp}')
                time.sleep(delay)
    permits = read_permits(moves, histories)
    os.makedirs(work, exist_ok=True)
    for name, obj in (('site.json', site), ('towns.json', town_rows), ('histories.json', histories),
                      ('permits.json', permits)):
        with open(os.path.join(work, name), 'w', encoding='utf-8') as f:
            json.dump(obj, f)
    print(f'{len(targets)} towns and {len(histories)} histories read; saved under {work} ({stamp})')
    return stamp


def _load(work, name):
    with open(os.path.join(work, name), encoding='utf-8') as f:
        return json.load(f)


# ── commands ─────────────────────────────────────────────────────────────────
def cmd_table(args):
    geonames = geonames_sc(args.geonames)
    if args.facilities:
        with open(args.facilities, encoding='utf-8') as f:
            facilities = json.load(f)
    else:
        facilities = [r.get('attributes') or {} for r in dp._arcgis_query_all(
            f'{dp.SC_BASE}/0', out_fields='CITY,ZIPCODE', page_size=2000)]
    towns, how = build_table(facilities, geonames)
    by = Counter(how.values())
    doc = {'_about': TABLE_ABOUT, 'built': datetime.date.today().isoformat(),
           'facilities_read': len(facilities), 'named_by_the_department': by['department'],
           'named_by_geonames': by['geonames'], 'towns': towns}
    with open(args.out, 'w', encoding='utf-8') as f:
        json.dump(doc, f, indent=0, sort_keys=False)
        f.write('\n')
    print(f"{len(towns)} ZIPs: {by['department']} named by the department's own facilities, "
          f"{by['geonames']} by GeoNames; wrote {args.out}")


def cmd_read(args):
    if args.permits_only:                              # the site as already read
        towns = dp._sc_zip_towns()
        histories = _load(args.work, 'histories.json')
        moves, _ = plan(_load(args.work, 'site.json'), towns, _load(args.work, 'towns.json'), histories)
        permits = read_permits(moves, histories)
        with open(os.path.join(args.work, 'permits.json'), 'w', encoding='utf-8') as f:
            json.dump(permits, f)
        print(f'{len(permits)} permits read')
        return
    read_site(args.work, dp._sc_zip_towns())


def cmd_apply(args):
    towns = dp._sc_zip_towns()
    site, town_rows = _load(args.work, 'site.json'), _load(args.work, 'towns.json')
    permits = _load(args.work, 'permits.json') if os.path.exists(
        os.path.join(args.work, 'permits.json')) else {}
    moves, stats = plan(site, towns, town_rows, _load(args.work, 'histories.json'), permits)
    print(f"{len(site)} places filed under '{NO_TOWN}'")
    for k, v in stats.items():
        if not k.startswith('  '):
            print(f'  {k}: {v}')
            if k.startswith('already stored'):
                for sub, n in sorted(stats.items()):
                    if sub.startswith('  '):
                        print(f'  {sub}: {n}')
    if args.seed:
        joined = sum(1 for m in moves if m['twin'])
        with gzip.open(args.seed, 'wt', encoding='utf-8') as f:
            f.write(f"-- South Carolina: {len(moves)} places filed under the city '{NO_TOWN}' move to "
                    f"their towns (the ZIP's, data/sc_zip_towns.json); {joined} were stored under the "
                    "town too and are joined.\n")
            f.write('-- Old ids redirect to the new ones. Guarded statement by statement; safe to load twice.\n')
            f.write(seed_sql(moves))
        print(f'wrote {args.seed}')
    if args.data_js:
        with open(args.data_js, encoding='utf-8') as f:
            content = f.read()
        new, s = patch_data_js(content, moves)
        print('data.js: ' + (', '.join(f'{k} {v}' for k, v in sorted(s.items())) or 'nothing to move')
              + f'; {len(content.encode()):,} -> {len(new.encode()):,} bytes')
        if len(new.encode('utf-8')) > dp.DATA_JS_MAX_BYTES:
            raise SystemExit('data.js would pass the size cap; nothing written')
        if args.write:
            with open(args.data_js, 'w', encoding='utf-8') as f:
                f.write(new)
    if args.pins:
        with open(args.pins, encoding='utf-8') as f:
            pins = json.load(f)
        n = patch_pins(pins, moves)
        print(f'storefront pins: {n} follow their place')
        if args.write and n:
            # scripts/storefront_pins.py's own format: a restaurant a line, sorted
            lines = [f'{json.dumps(k)}:[{v[0]:.6f},{v[1]:.6f}]' for k, v in sorted(pins.items())]
            with open(args.pins, 'w', encoding='utf-8') as f:
                f.write('{\n' + ',\n'.join(lines) + '\n}\n')
    if args.sizes:
        with open(args.sizes, encoding='utf-8') as f:
            doc = json.load(f)
        n = patch_sizes(doc, moves, town_rows)
        print(f'city sizes: {n} places counted in their towns')
        if args.write:
            # scripts/city_sizes.py's own format: largest city first
            doc['sizes'] = dict(sorted(doc['sizes'].items(), key=lambda kv: (-kv[1], kv[0])))
            with open(args.sizes, 'w', encoding='utf-8') as f:
                json.dump(doc, f, indent=0, separators=(',', ':'))
                f.write('\n')


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    sub = ap.add_subparsers(dest='cmd', required=True)
    t = sub.add_parser('table', help='build data/sc_zip_towns.json')
    t.add_argument('--geonames', required=True, help="GeoNames' US postal code file (US.txt)")
    t.add_argument('--facilities', help='the facility layer as a JSON list of attribute rows '
                                        '(default: read the live layer)')
    t.add_argument('--out', default=dp.SC_ZIP_TOWNS_PATH)
    t.set_defaults(func=cmd_table)
    r = sub.add_parser('read', help="read the site's South Carolina places into a work folder")
    r.add_argument('--work', required=True)
    r.add_argument('--permits-only', action='store_true',
                   help='keep the work folder and read only the same-day reports\' permits')
    r.set_defaults(func=cmd_read)
    a = sub.add_parser('apply', help='write the seed and patch the id-keyed files')
    a.add_argument('--work', required=True)
    a.add_argument('--seed')
    a.add_argument('--data-js', default=os.path.join(REPO, 'public', 'data.js'))
    a.add_argument('--pins', default=dp.STOREFRONT_PINS_PATH)
    a.add_argument('--sizes', default=os.path.join(REPO, 'data', 'city_sizes.json'))
    a.add_argument('--write', action='store_true', help='write the patched files (default: a dry run)')
    a.set_defaults(func=cmd_apply)
    args = ap.parse_args(argv)
    return args.func(args)


if __name__ == '__main__':
    sys.exit(main())
