#!/usr/bin/env python3
"""storefront_pins.py: move restaurants that share one geocoded point to their storefronts.

    CLOUDFLARE_API_TOKEN=... CLOUDFLARE_ACCOUNT_ID=... \\
        python3 scripts/storefront_pins.py --pins data/storefront_pins.json \\
            --tried data/storefront_tried.json --sql out/storefronts.sql \\
            [--minutes 240] [--report out/matches.csv] [--summary FILE]

    python3 scripts/storefront_pins.py --from-json restaurants.json ...   # offline / a sample

The geocoders place an address, not a storefront: every shop in a shopping
centre files under the centre's one street address ("6025 Royal Ln Ste 250",
"Ste 101", ...), so the Census and OpenStreetMap answer the same point for
all of them, and the map showed ten Preston Royal restaurants as one donut
on Royal Lane (2026-12-04). The suite number is not geocodable anywhere for
free.

OpenStreetMap does know the storefronts in most shopping centres: its
mappers place each shop as its own point with its name. This script finds
every point that two or more stored restaurants share (a "stack"), asks
OpenStreetMap's Overpass API for the named shops and amenities around it
(one query per 0.02-degree cell, about 2 km), and moves a restaurant to the
OpenStreetMap place whose name is its own:

* the place must be within MAX_MOVE_M (350 m) of the stack, so a pin never
  leaves its shopping centre;
* the names must agree (`name_score`): the same letters once case,
  punctuation, accents, store numbers and company suffixes are gone
  ("Eatzi'S" / "Eatzi's", "Mcdonalds" / "McDonald's"), or one name's words
  are the start of the other's ("Botolino Gelato" / "Botolino Gelato
  Artigianale", "Neuhaus" / "Neuhaus Cafe"), or a name of two words or more
  is all in the other, first word first ("TJ's Seafood" / "Tj'S Fresh
  Seafood Market & Grill"), or a near spelling of a long name ("Bobbie'S
  Airway Grll"). A name made only of generic words ("Sushi",
  "Coffee Shop") never matches by its words alone;
* two equally good places more than 40 m apart (two Starbucks in one
  centre) match neither, unless exactly one carries the restaurant's house
  number;
* nothing is guessed for a restaurant OpenStreetMap does not name: it stays
  where it is, and the stack it leaves behind is honest about that.

Output: data/storefront_pins.json (restaurant id -> [lat, lng], one line
each; the pipeline applies it to every record it ships, so the weekly
refresh's geocoding cannot put a moved restaurant back on the stack), the
SQL that moves the stored rows (guarded on the old point, so a row the
weekly moved meanwhile is left alone) and, with --data-js, the same move in
the embedded records. Cells asked are remembered in --tried and asked again
after --retry-days (90), when OpenStreetMap has grown. Stdlib only.
Map data (c) OpenStreetMap contributors, ODbL.
"""
import argparse
import csv
import difflib
import json
import math
import os
import re
import sys
import time
import threading
import unicodedata
import urllib.error
import urllib.parse
import urllib.request
from collections import defaultdict
from datetime import date, timedelta

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, REPO)
sys.path.insert(0, HERE)

OVERPASS_URLS = (
    'https://overpass-api.de/api/interpreter',
    'https://overpass.private.coffee/api/interpreter',
    'https://maps.mail.ru/osm/tools/overpass/api/interpreter',
    'https://overpass.kumi.systems/api/interpreter',
)
WORKERS = 3              # one query at a time per worker, each worker its own server first
# Only places that sell food: a casino, hotel or arena named like the
# restaurants inside it ("Bellagio Service Bar 3") is not their storefront.
FOOD_AMENITIES = 'restaurant|cafe|fast_food|bar|pub|ice_cream|food_court|biergarten'
FOOD_SHOPS = ('supermarket|convenience|bakery|deli|butcher|confectionery|coffee|tea|'
              'greengrocer|seafood|pastry|beverages|wine|alcohol|chocolate|cheese|'
              'frozen_food|health_food|ice_cream|spices|nuts|food')
CELL_DEG = 0.02          # one Overpass query per cell holding a stack
CELL_MARGIN_DEG = 0.004  # ~400 m beyond the cell, so a stack near its edge sees its centre
MAX_MOVE_M = 350.0       # a pin never moves farther than this from its stack
TIE_SPREAD_M = 40.0      # equally good places farther apart than this are ambiguous
MIN_SCORE = 0.86
QUERY_PAUSE = 1.0        # seconds between Overpass queries (usage policy)

ALL_SQL = ("SELECT id, name, address, city, state, lat, lng FROM restaurants "
           "WHERE id > ?1 ORDER BY id LIMIT ?2")

# Words that say what a place is, not which place: a name of only these
# ("Sushi", "Coffee Shop", "The Grill") never matches by its words alone.
GENERIC_WORDS = frozenset('''
    the a an and of at on in
    restaurant restaurants cafe coffee shop house kitchen grill grille bar pub
    tavern deli market bakery pizza pizzeria sushi taqueria tacos taco bbq
    diner bistro cantina express food foods store snack snacks juice tea
    cocktails lounge club eatery buffet place spot co company
    grocery supermarket mart station center centre
'''.split())
# Dropped from a name before comparing: company suffixes and the like.
DROP_WORDS = frozenset('inc llc ltd corp corporation dba the co company'.split())
STORE_NUMBER_RE = re.compile(r'(?:#|\bno\.?\s*|\bstore\s+|\bunit\s+)\s*\d+[a-z]?\b|\b\d{2,}\b')
HOUSE_NUMBER_RE = re.compile(r'^\s*(\d+)')


def _ascii(s):
    return unicodedata.normalize('NFKD', s or '').encode('ascii', 'ignore').decode('ascii')


def name_words(name):
    """Lowercase words of a name, without punctuation, store numbers or suffixes."""
    s = _ascii(name).lower()
    s = s.replace('&', ' and ').replace('+', ' and ')
    s = re.sub(r"['’`]", '', s)          # "eatzi's" -> "eatzis"
    s = STORE_NUMBER_RE.sub(' ', s)
    words = re.findall(r'[a-z0-9]+', s)
    return [w for w in words if w not in DROP_WORDS]


def _distinctive(words):
    return [w for w in words if w not in GENERIC_WORDS]


def name_score(a, b):
    """How surely two names name the same place, 0..1 (see the module notes)."""
    wa, wb = name_words(a), name_words(b)
    if not wa or not wb:
        return 0.0
    ca, cb = ''.join(wa), ''.join(wb)
    if ca == cb:
        return 1.0 if len(ca) >= 3 else 0.0
    short, long_ = (wa, wb) if len(wa) <= len(wb) else (wb, wa)
    cs = ''.join(short)
    # one name's words start the other's: "pressed" / "pressed juicery"
    if long_[:len(short)] == short and _distinctive(short) and len(cs) >= 4:
        return 0.93
    # the same with the words run together: "la la land" / "lalaland tx ..."
    cl = ''.join(long_)
    if cl.startswith(cs) and len(cs) >= 6 and _distinctive(short):
        return 0.9
    # every word of a two-word-or-longer name, the first word first:
    # "tjs seafood" / "tjs fresh seafood market and grill"
    if (len(short) >= 2 and short[0] == long_[0] and set(short) <= set(long_)
            and _distinctive(short) and len(cs) >= 6):
        return 0.88
    # a near spelling of a long name: "bobbies airway grll"
    if min(len(ca), len(cb)) >= 8 and _distinctive(wa) and _distinctive(wb):
        r = difflib.SequenceMatcher(None, ca, cb).ratio()
        if r >= 0.9:
            return round(0.86 + (r - 0.9), 3)
    return 0.0


def distance_m(lat1, lng1, lat2, lng2):
    p = math.pi / 180
    x = (lng2 - lng1) * p * math.cos((lat1 + lat2) / 2 * p)
    y = (lat2 - lat1) * p
    return 6371000.0 * math.hypot(x, y)


def house_number(address):
    m = HOUSE_NUMBER_RE.match(address or '')
    return m.group(1) if m else ''


def match_stack(point, restaurants, pois):
    """{restaurant id: (lat, lng, poi name, score)} for the restaurants of one stack."""
    lat0, lng0 = point
    near = [p for p in pois if distance_m(lat0, lng0, p['lat'], p['lng']) <= MAX_MOVE_M]
    out = {}
    for r in restaurants:
        scored = [(name_score(r['name'], p['name']), p) for p in near]
        scored = [(s, p) for s, p in scored if s >= MIN_SCORE]
        if not scored:
            continue
        best = max(s for s, _ in scored)
        top = [p for s, p in scored if s == best]
        if len(top) > 1:
            spread = max(distance_m(a['lat'], a['lng'], b['lat'], b['lng'])
                         for a in top for b in top)
            if spread > TIE_SPREAD_M:
                hn = house_number(r.get('address'))
                same = [p for p in top if hn and p.get('housenumber', '').startswith(hn)]
                if len(same) != 1:
                    continue
                top = same
        # the closest of the equally good ones (all within TIE_SPREAD_M)
        p = min(top, key=lambda p: distance_m(lat0, lng0, p['lat'], p['lng']))
        out[r['id']] = (round(p['lat'], 6), round(p['lng'], 6), p['name'], best)
    # Several restaurants of one stack on the same place: that place is the
    # building or venue they share, not a storefront; moving them restacks them.
    per_point = defaultdict(int)
    for lat, lng, _, _ in out.values():
        per_point[(lat, lng)] += 1
    return {rid: v for rid, v in out.items() if per_point[(v[0], v[1])] == 1}


def find_stacks(restaurants, done=()):
    """{(lat, lng): [restaurants]} for points two or more restaurants share."""
    by_point = defaultdict(list)
    for r in restaurants:
        if r.get('lat') is None or r.get('lng') is None:
            continue
        by_point[(round(float(r['lat']), 6), round(float(r['lng']), 6))].append(r)
    return {pt: [r for r in rs if r['id'] not in done]
            for pt, rs in by_point.items()
            if len(rs) >= 2 and any(r['id'] not in done for r in rs)}


def cell_of(lat, lng):
    return f'{math.floor(lat / CELL_DEG)}:{math.floor(lng / CELL_DEG)}'


def near_first(todo, cells, near):
    """Put the cells with a stack within km of 'lat,lng,km' first, nearest
    first; the rest keep their order."""
    lat, lng, km = (float(x) for x in near.split(','))
    dist = {c: min(distance_m(lat, lng, *pt) for pt in cells[c]) for c in todo}
    close = sorted((c for c in todo if dist[c] <= km * 1000), key=dist.get)
    return close + [c for c in todo if dist[c] > km * 1000]


def cell_bbox(cell, points=None):
    """The cell plus a margin, or, given the cell's stack points, only the box
    around them that a match can reach (MAX_MOVE_M): a lone stack asks about
    ~700 m, not the whole 2 km cell."""
    if points:
        m = MAX_MOVE_M / 111000.0
        lat_m = max(abs(p[0]) for p in points)
        ml = m / max(0.2, math.cos(math.radians(lat_m)))
        return (min(p[0] for p in points) - m, min(p[1] for p in points) - ml,
                max(p[0] for p in points) + m, max(p[1] for p in points) + ml)
    i, j = (int(x) for x in cell.split(':'))
    return (i * CELL_DEG - CELL_MARGIN_DEG, j * CELL_DEG - CELL_MARGIN_DEG,
            (i + 1) * CELL_DEG + CELL_MARGIN_DEG, (j + 1) * CELL_DEG + CELL_MARGIN_DEG)


def overpass_query(bbox):
    s, w, n, e = bbox
    b = f'{s:.5f},{w:.5f},{n:.5f},{e:.5f}'
    return (f'[out:json][timeout:60];('
            f'nwr["name"]["amenity"~"^({FOOD_AMENITIES})$"]({b});'
            f'nwr["name"]["shop"~"^({FOOD_SHOPS})$"]({b});'
            f'nwr["name"]["cuisine"]({b});'
            f');out center tags;')


def parse_overpass(payload):
    pois = []
    for el in payload.get('elements', []):
        tags = el.get('tags') or {}
        lat = el.get('lat', (el.get('center') or {}).get('lat'))
        lng = el.get('lon', (el.get('center') or {}).get('lon'))
        if lat is None or lng is None or not tags.get('name'):
            continue
        names = {tags['name']} | {tags[k] for k in ('brand', 'alt_name', 'official_name') if tags.get(k)}
        for nm in names:
            pois.append({'name': nm, 'lat': float(lat), 'lng': float(lng),
                         'housenumber': tags.get('addr:housenumber', '')})
    return pois


def fetch_cell(cell, user_agent, tries=4, points=None, first=0):
    body = urllib.parse.urlencode({'data': overpass_query(cell_bbox(cell, points))}).encode()
    for attempt in range(tries):
        url = OVERPASS_URLS[(first + attempt) % len(OVERPASS_URLS)]
        req = urllib.request.Request(url, data=body, method='POST',
                                     headers={'User-Agent': user_agent})
        try:
            with urllib.request.urlopen(req, timeout=150) as resp:
                text = resp.read().decode('utf-8', 'replace')
            if not text.lstrip().startswith('{'):
                raise ValueError('not JSON (server busy)')
            payload = json.loads(text)
            if payload.get('remark', '').lower().startswith('runtime error'):
                raise ValueError(payload['remark'][:120])
            return parse_overpass(payload)
        except (urllib.error.URLError, TimeoutError, OSError, ValueError) as e:
            print(f'  overpass {cell} try {attempt + 1}: {type(e).__name__}: {str(e)[:120]}', flush=True)
            time.sleep(5 * (attempt + 1))
    return None


def load_d1(page_size=5000):
    from d1_export import API, database_id, query
    token = os.environ.get('CLOUDFLARE_API_TOKEN', '')
    account = os.environ.get('CLOUDFLARE_ACCOUNT_ID', '')
    if not token or not account:
        raise SystemExit('CLOUDFLARE_API_TOKEN and CLOUDFLARE_ACCOUNT_ID are required')
    url = API.format(account=account, database=database_id())
    out, last = [], ''
    while True:
        rows = query(url, token, ALL_SQL, [last, page_size])
        out += rows
        if len(rows) < page_size:
            return out
        last = rows[-1]['id']


def read_pins(path):
    try:
        with open(path, encoding='utf-8') as f:
            return {k: tuple(v) for k, v in json.load(f).items()}
    except FileNotFoundError:
        return {}


def write_pins(path, pins):
    """One restaurant a line, sorted, so a run's commit diff is just its moves."""
    lines = [f'{json.dumps(k)}:[{v[0]:.6f},{v[1]:.6f}]' for k, v in sorted(pins.items())]
    with open(path, 'w', encoding='utf-8') as f:
        f.write('{\n' + ',\n'.join(lines) + '\n}\n')


def seed_sql(moves):
    """Guarded on the old point: a row the weekly moved meanwhile is left alone."""
    import dinescores_pipeline as dp
    return ''.join(
        f'UPDATE restaurants SET lat={lat:.6f}, lng={lng:.6f} WHERE id={dp._sql_quote(rid)} '
        f'AND abs(lat - {olat:.7f}) < 0.000002 AND abs(lng - {olng:.7f}) < 0.000002;\n'
        for rid, (lat, lng, olat, olng) in sorted(moves.items()))


def move_data_js(content, pins, max_bytes=None):
    """(new content, records moved): embedded records take their storefront pin."""
    head, body = content.split('window.DATA = ', 1)
    recs = json.loads(body.rstrip(';\n'))
    moved = 0
    for rec in recs:
        hit = pins.get(rec.get('i'))
        if hit and rec.get('lt') is not None and (rec['lt'], rec['ln']) != (hit[0], hit[1]):
            rec['lt'], rec['ln'] = hit[0], hit[1]
            moved += 1
    new = head + 'window.DATA = ' + json.dumps(recs, separators=(',', ':'), default=str) + ';\n'
    if max_bytes is not None and len(new.encode('utf-8')) > max_bytes:
        raise SystemExit('data.js would be over the size cap')
    return new, moved


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split('\n')[0])
    ap.add_argument('--from-json', help='restaurants (id, name, address, lat, lng) instead of D1')
    ap.add_argument('--pins', default=os.path.join(REPO, 'data', 'storefront_pins.json'))
    ap.add_argument('--tried', default=os.path.join(REPO, 'data', 'storefront_tried.json'))
    ap.add_argument('--retry-days', type=int, default=90)
    ap.add_argument('--minutes', type=float, default=240)
    ap.add_argument('--sql', help='write the guarded UPDATEs here')
    ap.add_argument('--data-js', help='move the embedded records in this data.js too')
    ap.add_argument('--report', help='CSV of every move, for review')
    ap.add_argument('--summary', help='append a Markdown summary here')
    ap.add_argument('--near', help="'lat,lng,km': ask the cells within km of this point first")
    args = ap.parse_args(argv)

    import dinescores_pipeline as dp
    agent = os.environ.get('NOMINATIM_USER_AGENT') or dp.NOMINATIM_USER_AGENT
    if args.from_json:
        with open(args.from_json, encoding='utf-8') as f:
            restaurants = json.load(f)
    else:
        restaurants = load_d1()
    pins = read_pins(args.pins)
    try:
        with open(args.tried, encoding='utf-8') as f:
            tried = json.load(f)
    except FileNotFoundError:
        tried = {}

    stacks = find_stacks(restaurants, done=set(pins))
    cells = defaultdict(list)
    for pt in stacks:
        cells[cell_of(*pt)].append(pt)
    cutoff = (date.today() - timedelta(days=args.retry_days)).isoformat()
    todo = sorted((c for c in cells if tried.get(c, '') < cutoff),
                  key=lambda c: -sum(len(stacks[pt]) for pt in cells[c]))
    if args.near:
        todo = near_first(todo, cells, args.near)
    print(f'{len(restaurants)} restaurants, {len(stacks)} stacks '
          f'({sum(len(v) for v in stacks.values())} restaurants) in {len(cells)} cells, '
          f'{len(todo)} cells to ask', flush=True)

    deadline = time.time() + args.minutes * 60
    moves, report = {}, []
    counts = {'asked': 0, 'failed': 0}
    lock = threading.Lock()
    queue = list(todo)

    def worker(n):
        while True:
            with lock:
                if not queue or time.time() > deadline:
                    return
                cell = queue.pop(0)
            pois = fetch_cell(cell, agent, points=cells[cell], first=n)
            with lock:
                counts['asked'] += 1
                if pois is None:
                    counts['failed'] += 1
                    # '!date' (sorts before any date) is asked again next run; a
                    # cell that fails twice in a row waits out the retry period
                    # like an answered one, so a few heavy cells cannot eat
                    # every run.
                    once = tried.get(cell, '').startswith('!')
                    tried[cell] = ('' if once else '!') + date.today().isoformat()
                    continue
                tried[cell] = date.today().isoformat()
                for pt in cells[cell]:
                    rs = stacks[pt]
                    for rid, (lat, lng, poi, score) in match_stack(pt, rs, pois).items():
                        r = next(x for x in rs if x['id'] == rid)
                        if not dp.coords_plausible(lat, lng, r.get('state')):
                            continue
                        moves[rid] = (lat, lng, pt[0], pt[1])
                        pins[rid] = (lat, lng)
                        report.append([rid, r['name'], r.get('address', ''), r.get('city', ''),
                                       poi, score, round(distance_m(pt[0], pt[1], lat, lng))])
                if counts['asked'] % 200 == 0:
                    print(f"  {counts['asked']} cells asked, {len(moves)} moves", flush=True)
            time.sleep(QUERY_PAUSE)

    threads = [threading.Thread(target=worker, args=(n,)) for n in range(WORKERS)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    asked, failed = counts['asked'], counts['failed']

    write_pins(args.pins, pins)
    with open(args.tried, 'w', encoding='utf-8') as f:
        json.dump(dict(sorted(tried.items())), f, separators=(',\n', ':'))
        f.write('\n')
    if args.sql:
        with open(args.sql, 'w', encoding='utf-8') as f:
            f.write(seed_sql(moves))
    if args.report:
        with open(args.report, 'w', newline='', encoding='utf-8') as f:
            w = csv.writer(f)
            w.writerow(['id', 'name', 'address', 'city', 'osm_name', 'score', 'moved_m'])
            w.writerows(report)
    moved_js = 0
    if args.data_js:
        content = open(args.data_js, encoding='utf-8').read()
        new, moved_js = move_data_js(content, pins, max_bytes=dp.DATA_JS_MAX_BYTES)
        if moved_js:
            open(args.data_js, 'w', encoding='utf-8').write(new)
    in_stacks = sum(len(rs) for pt, rs in stacks.items()
                    if tried.get(cell_of(*pt), '!').startswith(date.today().isoformat()))
    msg = (f'Asked OpenStreetMap about {asked} of {len(todo)} cells ({failed} failed). '
           f'Moved {len(moves)} of {in_stacks} stacked restaurants in the cells read '
           f'to their storefronts; {moved_js} embedded records moved. '
           f'{len(pins)} storefront pins in all.')
    print(msg)
    if args.summary:
        with open(args.summary, 'a', encoding='utf-8') as f:
            f.write(f'### Storefront pins\n\n{msg}\n')


if __name__ == '__main__':
    main()
