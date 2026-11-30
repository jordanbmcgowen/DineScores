#!/usr/bin/env python3
"""geocode_backlog_d1.py: map pins for every stored restaurant that has none.

    CLOUDFLARE_API_TOKEN=... CLOUDFLARE_ACCOUNT_ID=... \\
        python3 scripts/geocode_backlog_d1.py --sql /tmp/pins.sql \\
            [--data-js public/data.js] [--misses data/geocode_misses.json] \\
            [--osm-minutes 300] [--summary FILE]

    python3 scripts/geocode_backlog_d1.py --from-sqlite seed.db ...   # offline test

The weekly refresh geocodes what it fetches (Census batch, then at most 150
OpenStreetMap lookups a run), so every backfill and every week the Census
service was slow left places without coordinates for good: nothing ever
looked at them again. This reads them back from D1 (`lat IS NULL`, on the
(lat, lng) index), and for each one:

1. the Census Bureau batch geocoder, both benchmarks, in small chunks with
   a few requests in flight (2,000-row calls hung for 30+ minutes on
   2026-11-25 and 2026-11-29; 250-row calls answer in seconds);
2. OpenStreetMap for the rest until --osm-minutes: Nominatim's structured
   search (street + ZIP + state; street level or better, answer in the same
   ZIP3), one request a second, and for its misses Photon on its own lane
   (a house with the record's house number in the record's ZIP only).

A pin ships only when it is inside the record's state (`coords_plausible`)
and within --max-km (40) of the median of its town's other pins (embedded
data.js records plus this run's finds, at least 3 of them). Output is
coordinates only: one guarded `UPDATE ... AND lat IS NULL` per restaurant
(a pin the weekly set meanwhile is never moved; applying twice changes
nothing) and the same fill for embedded data.js records with none. Nothing
else on a row moves.

Places neither geocoder could place are remembered in --misses (id -> date
tried) and asked again only after --retry-days (60), so a weekly run spends
OpenStreetMap's one request a second on new places, not on the same
festival stands every week. Stdlib only.
"""
import argparse
import csv
import gzip
import io
import json
import os
import re
import sqlite3
import statistics
import sys
import queue
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, REPO)
sys.path.insert(0, HERE)
import dinescores_pipeline as dp          # noqa: E402
from d1_export import API, database_id, query   # noqa: E402

CENSUS_URL = 'https://geocoding.geo.census.gov/geocoder/locations/addressbatch'
CENSUS_BENCHMARKS = ('Public_AR_Current', 'Public_AR_Census2020')
CENSUS_CHUNK = 250
CENSUS_WORKERS = 4

UNPINNED_SQL = ("SELECT id, name, address, city, state, zip, source FROM restaurants "
                "WHERE lat IS NULL AND id > ?1 ORDER BY id LIMIT ?2")

# Not a street address: a festival, fair or lot named in the address field.
# The geocoders are still asked (OpenStreetMap knows some fairgrounds), but a
# miss here is expected, and the report counts them apart.
NO_STREET_RE = re.compile(r'^\D*$')


def load_unpinned_d1(page_size=5000):
    token = os.environ.get('CLOUDFLARE_API_TOKEN', '')
    account = os.environ.get('CLOUDFLARE_ACCOUNT_ID', '')
    if not token or not account:
        raise SystemExit('CLOUDFLARE_API_TOKEN and CLOUDFLARE_ACCOUNT_ID are required')
    url = API.format(account=account, database=database_id())
    out, last = [], ''
    while True:
        rows = query(url, token, UNPINNED_SQL, [last, page_size])
        out += rows
        if len(rows) < page_size:
            return out
        last = rows[-1]['id']


def load_unpinned_sqlite(path):
    db = sqlite3.connect(path)
    db.row_factory = sqlite3.Row
    return [dict(r) for r in db.execute(UNPINNED_SQL.replace('?1', "''").replace('?2', '-1'))]


def _match_address(addr):
    # the pipeline's own clean-up: suite / unit tokens confuse the matcher
    cleaned = re.sub(r'\s+(?:ste|suite|unit|bldg|building|fl|floor|rm|#)\.?\s*[\w&-]*\s*$',
                     '', addr or '', flags=re.I)
    cleaned = re.sub(r'\s+#\s*\w+', '', cleaned)
    return re.sub(r'\s{2,}', ' ', cleaned).strip()


def _census_call(rows, benchmark, tries=3, timeout=180):
    buf = io.StringIO()
    w = csv.writer(buf)
    for idx, r in rows:
        w.writerow([idx, _match_address(r.get('address')), r.get('city') or '',
                    dp.state_code(r.get('state') or ''), (r.get('zip') or '').split('-')[0][:5]])
    boundary = uuid.uuid4().hex
    body = (f'--{boundary}\r\nContent-Disposition: form-data; name="benchmark"\r\n\r\n{benchmark}\r\n'
            f'--{boundary}\r\nContent-Disposition: form-data; name="addressFile"; filename="a.csv"\r\n'
            f'Content-Type: text/csv\r\n\r\n{buf.getvalue()}\r\n--{boundary}--\r\n').encode('utf-8')
    for attempt in range(tries):
        req = urllib.request.Request(CENSUS_URL, data=body, method='POST', headers={
            'Content-Type': f'multipart/form-data; boundary={boundary}',
            'User-Agent': dp.NOMINATIM_USER_AGENT})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                text = resp.read().decode('utf-8', 'replace')
            found = {}
            for row in csv.reader(io.StringIO(text)):
                if len(row) >= 6 and row[2] == 'Match' and ',' in row[5]:
                    try:
                        lon, lat = (float(x) for x in row[5].split(','))
                    except ValueError:
                        continue
                    # the matched address ends "..., ST, 12345": same state only
                    parts = [p.strip() for p in row[4].split(',')]
                    found[int(row[0])] = (lat, lon, parts[-2] if len(parts) >= 2 else '')
            return found
        except (urllib.error.URLError, TimeoutError, OSError) as e:
            print(f'  census {benchmark} chunk failed (try {attempt + 1}): {type(e).__name__}', flush=True)
            time.sleep(5 * (attempt + 1))
    return None


def census_pass(todo, found, stats):
    """Fill found[i] = (lat, lng, how) for the indexes of todo the Census places."""
    for benchmark in CENSUS_BENCHMARKS:
        left = [(i, r) for i, r in enumerate(todo) if i not in found and r.get('address')]
        chunks = [left[k:k + CENSUS_CHUNK] for k in range(0, len(left), CENSUS_CHUNK)]
        t0 = time.time()
        with ThreadPoolExecutor(CENSUS_WORKERS) as pool:
            for n, (chunk, res) in enumerate(zip(chunks, pool.map(lambda c: _census_call(c, benchmark), chunks))):
                if res is None:
                    stats['census_chunks_failed'] += 1
                    continue
                for idx, (lat, lng, st) in res.items():
                    if st and st != dp.state_code(todo[idx].get('state') or ''):
                        stats['census_other_state'] += 1
                        continue
                    found[idx] = (lat, lng, 'census')
                if n % 20 == 19:
                    print(f'  census {benchmark}: {n + 1}/{len(chunks)} chunks, {len(found)} placed '
                          f'({time.time() - t0:.0f}s)', flush=True)
        print(f'census {benchmark}: {len(found)} placed so far', flush=True)


NOMINATIM_URL = 'https://nominatim.openstreetmap.org/search'
PHOTON_URL = 'https://photon.komoot.io/api/'
LEADING_NUMBER_RE = re.compile(r'^\s*(\d+)[A-Za-z]?\b')


def _get_json(url, params, timeout=20):
    req = urllib.request.Request(url + '?' + urllib.parse.urlencode(params),
                                 headers={'User-Agent': dp.NOMINATIM_USER_AGENT})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode('utf-8'))
    except (urllib.error.URLError, TimeoutError, OSError, ValueError):
        return None


def _zip5(r):
    z = re.sub(r'\D', '', (r.get('zip') or '').split('-')[0])
    return z[:5] if len(z) >= 5 else ''


def nominatim_one(r):
    """Structured search (street + ZIP + state), street level or better. The
    weekly's free-text "address, city, state" misses places filed under a
    postal town that is not the municipality (Hope Mills for Fayetteville,
    Chester for West Chester); the ZIP finds them. The answer's own ZIP must
    share its first three digits with the record's."""
    zip5 = _zip5(r)
    params = {'street': _match_address(r.get('address')), 'state': dp.state_code(r.get('state') or ''),
              'country': 'us', 'format': 'json', 'limit': 1, 'addressdetails': 1}
    if zip5:
        params['postalcode'] = zip5
    else:
        params['city'] = r.get('city') or ''
    res = _get_json(NOMINATIM_URL, params)
    if not res:
        return None
    top = res[0]
    try:
        rank = int(top.get('place_rank') or 30)
        lat, lng = float(top['lat']), float(top['lon'])
    except (TypeError, ValueError, KeyError):
        return None
    if rank < dp.NOMINATIM_MIN_PLACE_RANK:
        return None
    got = re.sub(r'\D', '', ((top.get('address') or {}).get('postcode') or ''))[:5]
    if zip5 and got and got[:3] != zip5[:3]:
        return None
    return lat, lng


def photon_one(r):
    """Photon (komoot's OpenStreetMap search) is fuzzier than Nominatim, so a
    hit counts only when it is a house with the record's own house number in
    the record's ZIP."""
    m = LEADING_NUMBER_RE.match(r.get('address') or '')
    zip5 = _zip5(r)
    if not m or not zip5:
        return None
    q = f"{_match_address(r.get('address'))}, {r.get('city') or ''}, {dp.state_code(r.get('state') or '')} {zip5}"
    res = _get_json(PHOTON_URL, {'q': q, 'limit': 1, 'lang': 'en'})
    feats = (res or {}).get('features') or []
    if not feats:
        return None
    props = feats[0].get('properties') or {}
    if (props.get('countrycode') or '').upper() != 'US' or props.get('type') != 'house':
        return None
    if (props.get('housenumber') or '').strip().lower() != m.group(1).lower():
        return None
    if (props.get('postcode') or '')[:5] != zip5:
        return None
    lng, lat = feats[0]['geometry']['coordinates'][:2]
    return float(lat), float(lng)


def osm_pass(todo, found, minutes, stats):
    """Nominatim first, one request a second; each miss goes to Photon, one
    request a second on its own lane. Stops at the deadline; whatever was not
    reached is not remembered as a miss and goes first next run."""
    deadline = time.time() + minutes * 60
    left = [i for i, r in enumerate(todo) if i not in found and r.get('address')]
    photon_q = queue.Queue()
    lock = threading.Lock()

    def photon_lane():
        while True:
            i = photon_q.get()
            if i is None:
                return
            if time.time() > deadline:
                with lock:
                    stats['photon_not_reached'] += 1
                continue
            t = time.time()
            hit = photon_one(todo[i])
            with lock:
                stats['photon_asked'] += 1
                if hit:
                    found[i] = (hit[0], hit[1], 'photon')
                else:
                    tried_osm.add(i)
            time.sleep(max(0.0, 1.0 - (time.time() - t)))

    tried_osm = set()
    lane = threading.Thread(target=photon_lane, daemon=True)
    lane.start()
    for n, i in enumerate(left):
        if time.time() > deadline:
            stats['nominatim_not_reached'] = len(left) - n
            break
        t = time.time()
        hit = nominatim_one(todo[i])
        with lock:
            stats['nominatim_asked'] += 1
            if hit:
                found[i] = (hit[0], hit[1], 'osm')
        if not hit:
            photon_q.put(i)
        if n % 500 == 499:
            print(f'  osm: {n + 1}/{len(left)} asked, {len(found)} placed', flush=True)
        time.sleep(max(0.0, 1.05 - (time.time() - t)))
    photon_q.put(None)
    lane.join()
    return tried_osm


def town_centres(points, min_reference=3):
    """{(city, state): (median lat, median lng)} over towns with enough pins."""
    by = defaultdict(list)
    for town, lat, lng in points:
        by[town].append((lat, lng))
    return {t: (statistics.median(p[0] for p in v), statistics.median(p[1] for p in v))
            for t, v in by.items() if len(v) >= min_reference}


def embedded_points(data_js):
    with open(data_js, encoding='utf-8') as f:
        recs = json.loads(f.read().split('window.DATA = ', 1)[1].rstrip(';\n'))
    return [((r.get('c'), dp.state_code(r.get('s') or '')), float(r['lt']), float(r['ln']))
            for r in recs if r.get('lt') and r.get('ln')]


def choose(todo, found, reference, max_km, stats):
    """{id: (lat, lng)} for the finds that sit in their state and their town."""
    from backfill.pins_seed import _km
    town = lambda r: (r.get('city'), dp.state_code(r.get('state') or ''))   # noqa: E731
    new_points = [(town(todo[i]), lat, lng) for i, (lat, lng, _) in found.items()]
    centres = town_centres(reference + new_points)
    pins, far = {}, []
    for i, (lat, lng, how) in found.items():
        r = todo[i]
        if not dp.coords_plausible(lat, lng, dp.state_code(r.get('state') or '')):
            stats['left_out_outside_state'] += 1
            continue
        c = centres.get(town(r))
        if c is not None and _km((lat, lng), c) > max_km:
            stats['left_out_far_from_town'] += 1
            far.append(f"{r['name']} | {r['address']}, {r['city']} {r.get('state')}: "
                       f"{_km((lat, lng), c):.0f} km ({how})")
            continue
        stats[f'pinned_{how}'] += 1
        pins[r['id']] = (lat, lng)
    return pins, far


def update_sql(pins):
    return ''.join(
        f"UPDATE restaurants SET lat={lat:.6f}, lng={lng:.6f} WHERE id={dp._sql_quote(rid)} AND lat IS NULL;\n"
        for rid, (lat, lng) in sorted(pins.items()))


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    ap.add_argument('--from-sqlite', help='read unpinned rows from a local SQLite file instead of D1')
    ap.add_argument('--sql', required=True, help='where to write the guarded UPDATEs')
    ap.add_argument('--pins-out', help='optional gzipped JSON of {id: [lat, lng]}')
    ap.add_argument('--data-js', default=os.path.join(REPO, 'public', 'data.js'))
    ap.add_argument('--write-data-js', action='store_true')
    ap.add_argument('--misses', help='JSON file of {id: date tried} for places neither geocoder placed')
    ap.add_argument('--retry-days', type=int, default=60)
    ap.add_argument('--osm-minutes', type=float, default=0,
                    help='OpenStreetMap budget (Nominatim, then Photon for its misses)')
    ap.add_argument('--max-km', type=float, default=40.0)
    ap.add_argument('--limit', type=int, default=0, help='test: only the first N unpinned places')
    ap.add_argument('--summary')
    args = ap.parse_args(argv)
    t0 = time.time()
    stats = Counter()

    rows = load_unpinned_sqlite(args.from_sqlite) if args.from_sqlite else load_unpinned_d1()
    stats['unpinned_in_database'] = len(rows)
    by_source = Counter(r.get('source') or '?' for r in rows)
    misses = {}
    if args.misses and os.path.exists(args.misses):
        with open(args.misses, encoding='utf-8') as f:
            misses = json.load(f)
    cutoff = (date.today() - timedelta(days=args.retry_days)).isoformat()
    todo = [r for r in rows if misses.get(r['id'], '') < cutoff]
    stats['skipped_recent_miss'] = len(rows) - len(todo)
    if args.limit:
        todo = todo[:args.limit]
    stats['asked'] = len(todo)
    print(f'{len(rows)} unpinned restaurants, asking about {len(todo)}', flush=True)

    found = {}
    census_pass(todo, found, stats)
    tried_osm = set()
    if args.osm_minutes > 0:
        tried_osm = osm_pass(todo, found, args.osm_minutes, stats)

    reference = embedded_points(args.data_js) if os.path.exists(args.data_js) else []
    pins, far = choose(todo, found, reference, args.max_km, stats)
    stats['pinned'] = len(pins)

    with open(args.sql, 'w', encoding='utf-8') as f:
        f.write(f'-- Map pins for {len(pins)} restaurants (coordinates only; guarded by lat IS NULL).\n')
        f.write(update_sql(pins))
    if args.pins_out:
        with gzip.open(args.pins_out, 'wt', encoding='utf-8') as f:
            json.dump({k: [round(a, 6), round(b, 6)] for k, (a, b) in pins.items()}, f)

    # remember the misses that went through every geocoder (not the ones
    # the OpenStreetMap budget never reached: those go first next run)
    today = date.today().isoformat()
    no_street = Counter()
    for i, r in enumerate(todo):
        if r['id'] in pins:
            misses.pop(r['id'], None)
        elif i in found or i in tried_osm or not r.get('address'):
            misses[r['id']] = today
            if NO_STREET_RE.match(r.get('address') or ''):
                no_street[r.get('source') or '?'] += 1
    stats['no_house_number_unplaced'] = sum(no_street.values())
    if args.misses:
        with open(args.misses, 'w', encoding='utf-8') as f:
            json.dump(dict(sorted(misses.items())), f, separators=(',', ':'))
            f.write('\n')

    if args.write_data_js and os.path.exists(args.data_js):
        from backfill.pins_seed import fill_data_js
        with open(args.data_js, encoding='utf-8') as f:
            content = f.read()
        # As many as fit under the size cap; the rest stay in D1.
        new_content, filled = fill_data_js(content, pins, max_bytes=dp.DATA_JS_MAX_BYTES)
        stats['embedded_records_filled'] = filled
        stats['embedded_records_left_for_the_size_cap'] = fill_data_js(content, pins)[1] - filled
        if len(new_content.encode('utf-8')) > dp.DATA_JS_MAX_BYTES:
            raise SystemExit(f'data.js would be over {dp.DATA_JS_MAX_BYTES:,} bytes')
        with open(args.data_js, 'w', encoding='utf-8') as f:
            f.write(new_content)

    placed_by_source = Counter(todo[i].get('source') or '?' for i in found if todo[i]['id'] in pins)
    lines = [f'## Map pins: {len(pins)} of {len(todo)} asked ({time.time() - t0:.0f}s)', '',
             '| check | count |', '|---|---|'] + [f'| {k} | {v} |' for k, v in sorted(stats.items())]
    lines += ['', '| source | unpinned | pinned now |', '|---|---|---|']
    lines += [f'| {s} | {n} | {placed_by_source.get(s, 0)} |' for s, n in by_source.most_common()]
    if far:
        lines += ['', f'Left out, too far from their town ({len(far)}, first 30):', '']
        lines += [f'- {x}' for x in far[:30]]
    print('\n'.join(lines))
    if args.summary:
        with open(args.summary, 'a', encoding='utf-8') as f:
            f.write('\n'.join(lines) + '\n')


if __name__ == '__main__':
    sys.exit(main())
