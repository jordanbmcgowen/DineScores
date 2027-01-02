#!/usr/bin/env python3
"""One spelling per town: data/city_aliases.json and the seed that renames stored rows.

Agencies type a town many ways. On 2026-12-12 St. Petersburg FL was four
cities on the site ('St. Petersburg' 828 places, 'St Petersburg' 147, 'Saint
Petersburg' 57, 'St.Petersburg' 6), Mount Pleasant SC three, Winston-Salem NC
two: 376 towns in all. The search box offered each spelling as a city of its
own and a pick showed only that spelling's places.

The table maps every minor spelling to the one its town is shown under.
`canonical_city` in the pipeline applies it on output only (data.js `c`, D1
`restaurants.city`): a restaurant's id still hashes the city as its source
typed it, so no id moves and nothing needs a redirect.

    python3 scripts/city_spellings.py table            # what would be folded (dry run)
    python3 scripts/city_spellings.py table --write    # data/city_aliases.json
    python3 scripts/city_spellings.py seed --write     # the D1 seed and city_sizes.json

`table` reads public/data.js (every city keeps at least its floor of records
there) and the site's own city index (/api/cities, the database's counts for
cities with 25+ pinned places). Spellings are one town when they are the same
letters once case, punctuation and spacing are dropped and Saint / St, Mount /
Mt, Fort / Ft, a leading North / N (South, East, West) and a trailing Beach /
Bch (Heights, Springs, Township, Junction) are read alike, inside one state.
The town keeps its most common tidy spelling (the fuller of two that differ
only in punctuation: 'Winston-Salem', 'St. Cloud'); one the table already
uses is never changed, so a town's name and its page address stay put from
run to run. Edit the table by hand to show a town another way.
Two spellings whose pins sit more than 30 km apart are left alone and printed.
Spellings that join or split words ('Lake View' / 'Lakeview', 'Mc Clure' /
'Mcclure') are nearly always one town and now and then two, so they are
folded only when both have pins within 15 km; with no pin on either side the
pair is printed and left for a person to add by hand (twelve folds the rule
leaves alone were checked and are in the table since 2026-12-12). What the
table already holds is kept.

Run `table --write` and `seed --write` again when new spellings pile up: the
table only knows the spellings seen so far. A seed loads twice safely.
"""
import argparse
import collections
import datetime
import gzip
import json
import math
import os
import re
import statistics
import sys
import time
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

DEFAULT_INDEX_URL = 'https://dinescores.com/api/cities'
DEFAULT_DATA_JS = os.path.join(ROOT, 'public', 'data.js')
DEFAULT_TABLE = os.path.join(ROOT, 'data', 'city_aliases.json')
DEFAULT_SIZES = os.path.join(ROOT, 'data', 'city_sizes.json')
USER_AGENT = 'DineScores/1.0 (+https://dinescores.com)'
MAX_KM = 30              # two spellings further apart than this are not folded
MAX_KM_JOINED = 15       # ... and this for 'Lake View' / 'Lakeview', which can be two towns
MIN_INDEX_CITIES = 1000  # a shorter index answer is not the whole index

# Words read alike wherever they stand, at the start of a name, and after it.
SAME_WORDS = {'saint': 'st', 'mount': 'mt', 'fort': 'ft'}
SAME_LEADING = {'north': 'n', 'south': 's', 'east': 'e', 'west': 'w'}
SAME_TRAILING = {'beach': 'bch', 'heights': 'hts', 'springs': 'spgs',
                 'township': 'twp', 'junction': 'jct'}

# Folds whose letters differ under the rule above, each checked by hand; the
# table keeps them like any other entry. New York's state file shortens town
# names its own way (2026-12-28): 'No.' and 'So.' for North and South, 'Gr.',
# 'Cr.', 'Val.', 'Lk.' for Grove, Creek, Valley, Lake, 'Ger. Flats' for the
# Town of German Flatts, 'E. Chester' for Eastchester, and 'N. Hempstead V'
# (once typed with a run of spaces before the V) is North Hempstead with the
# file's village mark. Widening the word lists instead folds towns elsewhere
# ('Lake View' and 'Lakeview' AL are two places).
HAND_FOLDS = {
    'NY': {
        'Blooming Gr.': 'Blooming Grove',
        'E. Chester': 'Eastchester',
        'French Cr.': 'French Creek',
        'Ger. Flats': 'German Flatts',
        'Little Val.': 'Little Valley',
        'Lk. Pleasant': 'Lake Pleasant',
        'N. Hempstead                 V': 'North Hempstead',
        'N. Hempstead V': 'North Hempstead',
        'No. Castle': 'North Castle',
        'No. Dansville': 'North Dansville',
        'No. Elba': 'North Elba',
        'No. Greenbush': 'North Greenbush',
        'No. Harmony': 'North Harmony',
        'No. Hudson': 'North Hudson',
        'No. Norwich': 'North Norwich',
        'No. Salem': 'North Salem',
        'No. Tonawanda': 'North Tonawanda',
        'So. Bristol': 'South Bristol',
        'So. Valley': 'South Valley',
    },
}


ABOUT = ("One spelling per town. Keys are the spellings sources type, values the "
         "spelling the town is shown under (dinescores_pipeline.canonical_city). "
         "Built by scripts/city_spellings.py; ids are not affected.")


def _words(city):
    s = str(city or '').lower().replace('\xa0', ' ')
    s = re.sub(r'\.(?=[a-z])', ' ', s)      # 'St.Petersburg', 'N.Lauderdale'
    s = re.sub(r"[.'`‘’]", '', s)
    words = re.sub(r'[^a-z0-9 ]', ' ', s).split()
    out = []
    for i, w in enumerate(words):
        if w in SAME_WORDS:
            w = SAME_WORDS[w]
        elif i == 0 and len(words) > 1 and w in SAME_LEADING:
            w = SAME_LEADING[w]
        elif i > 0 and w in SAME_TRAILING:
            w = SAME_TRAILING[w]
        out.append(w)
    return out


def town_key(city):
    """What two spellings of one town have in common."""
    return ''.join(_words(city))


def same_words(a, b):
    """Two spellings made of the same words: case, punctuation and St / Saint
    aside. town_key also joins 'Lake View' and 'Lakeview' ('Winston Salem',
    'Winstonsalem'), which are one town typed two ways nearly always and two
    towns now and then (Alabama has both a Lake View and a Lakeview), so that
    fold is made only where the pins show one place."""
    return _words(a) == _words(b)


def tidy(city):
    """A spelling without its typing slips: stray spaces, a comma left at the
    end, no space after 'St.'."""
    s = re.sub(r'\s+', ' ', str(city or '').replace('\xa0', ' ')).strip()
    s = re.sub(r'[\s,;]+$', '', s)
    return re.sub(r'\b(St|Mt|Ft)\.(?=[A-Za-z])', r'\1. ', s, flags=re.I)


def page_slug(city):
    """The city page's address for a spelling (slugify in functions/_lib/seo.js)."""
    s = str(city or '').lower().replace('&', ' and ')
    s = re.sub(r"['\u2019]", '', s)
    return re.sub(r'[^a-z0-9]+', '-', s).strip('-')


def _fuller(city):
    """Hyphens, and full stops after St / Mt / Ft ('Twp.' is no fuller than 'Twp')."""
    return city.count('-') + len(re.findall(r'\b(?:St|Mt|Ft)\.', city))


def _km(a, b):
    la1, lo1, la2, lo2 = (math.radians(v) for v in (a[0], a[1], b[0], b[1]))
    h = math.sin((la2 - la1) / 2) ** 2 + math.cos(la1) * math.cos(la2) * math.sin((lo2 - lo1) / 2) ** 2
    return 12742 * math.asin(math.sqrt(h))


def read_data_js(path):
    with open(path, encoding='utf-8') as f:
        raw = f.read()
    return json.loads(raw[raw.index('['):raw.rindex(']') + 1])


def spellings(records, index_rows):
    """{(state, city): {'n': places, 'pin': median pin or None}} from the
    embedded records and the city index (whose count is the database's)."""
    pins = collections.defaultdict(list)
    out = {}
    for r in records:
        st, city = str(r.get('s') or ''), str(r.get('c') or '')
        if not city or not re.fullmatch(r'[A-Z]{2}', st):
            continue
        out.setdefault((st, city), {'n': 0, 'pin': None})['n'] += 1
        if r.get('lt') and r.get('ln'):
            pins[(st, city)].append((r['lt'], r['ln']))
    for row in index_rows or []:
        st, city, n = str(row.get('state') or ''), str(row.get('city') or ''), row.get('restaurant_count')
        if city and re.fullmatch(r'[A-Z]{2}', st) and isinstance(n, int):
            out.setdefault((st, city), {'n': 0, 'pin': None})['n'] = n
    for key, pts in pins.items():
        out[key]['pin'] = (statistics.median(p[0] for p in pts), statistics.median(p[1] for p in pts))
    return out


def build_aliases(seen, existing=None):
    """({state: {spelling: shown as}}, [spellings left alone]) for the
    spellings in `seen`, on top of the table there already is."""
    table = {st: dict(m) for st, m in (existing or {}).items()}
    groups = collections.defaultdict(dict)
    for (st, city), info in seen.items():
        groups[(st, town_key(city))][city] = info
    for st, m in table.items():
        # A town the table already names keeps that name, even when every
        # stored row has been renamed and only the name itself is left.
        for shown in set(m.values()):
            groups[(st, town_key(shown))].setdefault(shown, {'n': 0, 'pin': None})
    apart = []
    for (st, key), group in sorted(groups.items()):
        if not key:
            continue
        kept = {shown for shown in table.get(st, {}).values() if shown in group}
        if kept:
            shown = max(kept, key=lambda c: (group[c]['n'], c))
        else:
            sizes = collections.Counter()
            for city, info in group.items():
                if tidy(city) == city:
                    sizes[city] += info['n']
            if not sizes:               # every spelling has a slip: show it without
                for city, info in group.items():
                    sizes[tidy(city)] += info['n']
            shown = max(sizes, key=lambda c: (sizes[c], c))
            # Spellings that differ only in punctuation share a page address,
            # so the fuller one costs nothing: 'Winston-Salem', 'St. Cloud'.
            alike = [c for c in sizes if page_slug(c) == page_slug(shown)]
            shown = max(alike, key=lambda c: (_fuller(c), sizes[c], c))
        home = (group.get(shown) or {}).get('pin')
        for city, info in group.items():
            if city == shown or table.get(st, {}).get(city) == shown:
                continue
            km = _km(home, info['pin']) if home and info['pin'] else None
            joined = not same_words(city, shown)
            if km is not None and km > (MAX_KM_JOINED if joined else MAX_KM):
                apart.append((st, city, shown, info['n'], round(km)))
                continue
            if joined and km is None:       # no pins to tell one town from two
                apart.append((st, city, shown, info['n'], None))
                continue
            table.setdefault(st, {})[city] = shown
    return _settled(table), apart


def _settled(table):
    """No chains (A to B to C) and no spelling shown as itself."""
    out = {}
    for st, m in table.items():
        done = {}
        for city in m:
            shown, hops = m[city], 0
            while shown in m and m[shown] != shown and hops < 10:
                shown, hops = m[shown], hops + 1
            if shown != city:
                done[city] = shown
        if done:
            out[st] = dict(sorted(done.items()))
    return dict(sorted(out.items()))


def seed_sql(table):
    """One UPDATE a spelling, on the city index; then the city index, state
    index and map cells are rebuilt. Loading it twice changes nothing more."""
    import dinescores_pipeline as dp
    parts = []
    for st, m in sorted(table.items()):
        for city, shown in sorted(m.items()):
            parts.append(f"UPDATE restaurants SET city = {dp._sql_quote(shown)} "
                         f"WHERE city = {dp._sql_quote(city)} AND state = {dp._sql_quote(st)};")
    parts.append(dp.D1_CITY_INDEX_SQL.strip())
    return '\n'.join(parts) + '\n'


def fold_sizes(doc, table):
    """data/city_sizes.json: a folded spelling's places count for its town."""
    sizes = doc.get('sizes') or {}
    moved = 0
    for st, m in table.items():
        for city, shown in m.items():
            n = sizes.pop(f'{city}|{st}', None)
            if n:
                sizes[f'{shown}|{st}'] = sizes.get(f'{shown}|{st}', 0) + n
                moved += n
    doc['sizes'] = dict(sorted(sizes.items(), key=lambda kv: (-kv[1], kv[0])))
    return moved


def load_table(path):
    try:
        with open(path, encoding='utf-8') as f:
            return json.load(f).get('aliases') or {}
    except FileNotFoundError:
        return {}


def _index_rows(source):
    if not re.match(r'https?://', source):
        with open(source, encoding='utf-8') as f:
            payload = json.load(f)
    else:
        sep = '&' if '?' in source else '?'
        req = urllib.request.Request(f'{source}{sep}v={int(time.time())}', headers={'User-Agent': USER_AGENT})
        with urllib.request.urlopen(req, timeout=60) as resp:
            payload = json.load(resp)
    rows = payload.get('cities') or []
    if len(rows) < MIN_INDEX_CITIES:
        sys.exit(f'only {len(rows)} cities in the index (expected {MIN_INDEX_CITIES}+): stopped')
    return rows


def cmd_table(args):
    seen = spellings(read_data_js(args.data_js), _index_rows(args.index))
    existing = load_table(args.table)
    table, apart = build_aliases(seen, existing)
    had = sum(len(m) for m in existing.values())
    now = sum(len(m) for m in table.values())
    towns = {(st, shown) for st, m in table.items() for shown in m.values()}
    places = sum(seen.get((st, city), {'n': 0})['n'] for st, m in table.items() for city in m)
    print(f'{now} spellings of {len(towns)} towns fold into one each ({now - had} new); '
          f'about {places} places sit under a folded spelling (index count, else the embedded sample)')
    by_state = collections.Counter()
    for st, m in table.items():
        by_state[st] = sum(seen.get((st, city), {'n': 0})['n'] for city in m)
    print('by state:', ', '.join(f'{st} {len(table[st])} / {n}' for st, n in by_state.most_common()))
    rows = sorted(((seen.get((st, city), {'n': 0})['n'], st, city, shown)
                   for st, m in table.items() for city, shown in m.items()), reverse=True)
    for n, st, city, shown in rows[:args.show]:
        print(f'  {st}  {city!r} ({n}) is shown as {shown!r} ({seen.get((st, shown), {"n": 0})["n"]})')
    for st, city, shown, n, km in apart:
        if km is None:
            print(f'  left alone: {st} {city!r} ({n}) and {shown!r} have no pins to compare '
                  '(add it to the table by hand if they are one town)')
        else:
            print(f'  left alone: {st} {city!r} ({n}) is {km} km from {shown!r}')
    if args.write:
        doc = {'updated': datetime.date.today().isoformat(), 'about': ABOUT, 'aliases': table}
        with open(args.table, 'w', encoding='utf-8') as f:
            json.dump(doc, f, indent=1, ensure_ascii=False, sort_keys=False)
            f.write('\n')
        print('wrote', args.table)


def cmd_seed(args):
    table = load_table(args.table)
    if not table:
        sys.exit(f'{args.table} has no aliases: run `table --write` first')
    sql = seed_sql(table)
    n = sum(len(m) for m in table.values())
    print(f'{n} UPDATE statements, {len(sql)} bytes of SQL')
    with open(args.sizes, encoding='utf-8') as f:
        doc = json.load(f)
    moved = fold_sizes(doc, table)
    print(f'city_sizes.json: {moved} places counted under their town')
    if args.write:
        with gzip.open(args.seed, 'wt', encoding='utf-8') as f:
            f.write(sql)
        with open(args.sizes, 'w', encoding='utf-8') as f:
            # scripts/city_sizes.py's own format: largest city first
            json.dump(doc, f, indent=0, separators=(',', ':'))
            f.write('\n')
        print('wrote', args.seed, 'and', args.sizes)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split('\n')[0])
    sub = ap.add_subparsers(dest='cmd', required=True)
    t = sub.add_parser('table', help='build data/city_aliases.json')
    t.add_argument('--data-js', default=DEFAULT_DATA_JS)
    t.add_argument('--index', default=DEFAULT_INDEX_URL, help='/api/cities URL, or a saved answer')
    t.add_argument('--table', default=DEFAULT_TABLE)
    t.add_argument('--show', type=int, default=40)
    t.add_argument('--write', action='store_true')
    t.set_defaults(fn=cmd_table)
    s = sub.add_parser('seed', help='write the D1 seed and fold city_sizes.json')
    s.add_argument('--table', default=DEFAULT_TABLE)
    s.add_argument('--sizes', default=DEFAULT_SIZES)
    s.add_argument('--seed', default=os.path.join(
        ROOT, 'data', f'd1_seed_{datetime.date.today().isoformat()}_city_spellings.sql.gz'))
    s.add_argument('--write', action='store_true')
    s.set_defaults(fn=cmd_seed)
    args = ap.parse_args(argv)
    args.fn(args)


if __name__ == '__main__':
    main()
