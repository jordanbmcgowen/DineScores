#!/usr/bin/env bash
# rebuild_data_js.sh <jev-read record files...>
#
# The one data.js rebuild at the end of an expansion: public/data.js becomes
# origin/main's file plus every absorbed record file, trimmed once. Each
# absorb trims every city again, so a chunk-by-chunk file squeezes the
# established cities once per chunk; and a branch that lived across a refresh
# has to start from main's new file anyway.
#
# Pass the record files the absorbs wrote AFTER Jev read them (they carry the
# decided reading, so nothing is asked again). Refresh the city sizes first:
#
#   python3 scripts/city_sizes.py --add-records <the same files>
#   scripts/backfill/rebuild_data_js.sh <the same files>
#
# Every city's share is sized on data/city_sizes.json. NEW_CITY_SHARE (say
# 0.03) keeps only that share of each city in the record files, at least the
# floor (EMBED_CITY_FLOOR): use it while the established metros hold far less than their share
# (compare a metro's count in the file with its size), or the new cities take
# what the metros cannot fill yet.
# BASE_DATA_JS=<file> starts from that file instead of origin/main's (main's
# file with the map pins job's coordinates filled in, say).
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
[ "$#" -ge 1 ] || { echo "usage: $0 <records.json.gz>..."; exit 2; }
WORK=$(mktemp -d); trap 'rm -rf "$WORK"' EXIT
git fetch -q origin main
if [ -n "${BASE_DATA_JS:-}" ]; then
  # main's file with something applied first (the map pins job's coordinates
  # when its own fill did not fit under the size cap): the trim below makes room
  cp "$BASE_DATA_JS" "$WORK/main.data.js"
  echo "base is $BASE_DATA_JS: $(stat -c %s "$WORK/main.data.js") bytes"
else
  git show origin/main:public/data.js > "$WORK/main.data.js"
  echo "main is $(git rev-parse --short origin/main): $(stat -c %s "$WORK/main.data.js") bytes"
fi
FILES=("$@")
if [ -n "${NEW_CITY_SHARE:-}" ]; then
  python3 - "$NEW_CITY_SHARE" "$WORK/capped.json.gz" "$@" <<'PY'
import collections, gzip, json, math, sys
sys.path.insert(0, '.')
import dinescores_pipeline as dp
share, out, paths = float(sys.argv[1]), sys.argv[2], sys.argv[3:]
sizes = dp.load_city_sizes()
by_city = collections.defaultdict(dict)
for path in paths:
    with (gzip.open(path, 'rt') if path.endswith('.gz') else open(path)) as f:
        for rec in json.load(f):
            key = (rec['city'], dp.state_code(rec['state']))
            rid = dp.make_restaurant_id(rec['name'], rec['address'], rec['city'])
            by_city[key].setdefault(rid, []).append(rec)
kept, places, total = [], 0, 0
for key, rests in by_city.items():
    total += len(rests)
    allow = max(dp.EMBED_CITY_FLOOR, math.ceil(share * max(len(rests), sizes.get(key, 0))))
    newest = sorted(rests, key=lambda rid: max(r['inspection_date'] for r in rests[rid]), reverse=True)
    for rid in newest[:allow]:
        kept.extend(rests[rid])
        places += 1
with gzip.open(out, 'wt') as f:
    json.dump(kept, f)
print(f'{places} of {total} places enter the file ({len(by_city)} cities at a share of {share})')
PY
  FILES=("$WORK/capped.json.gz")
fi
OUT=public/.rebuild.data.js; rm -f "$OUT"
JEV_MODE=decide JEV_DECIDE=hazard,summary python3 dinescores_pipeline.py --mode full \
  --input-records "${FILES[@]}" --output "$WORK/out.json" --output-data-js "$OUT" \
  --merge-existing-data-js "$WORK/main.data.js" --jev-deadline-minutes "${JEV_BUDGET_MINUTES:-30}" \
  > "$WORK/rebuild.log" 2>&1 || { tail -n 20 "$WORK/rebuild.log"; exit 1; }
grep -E "Loaded .* records|lines:|Merge:|Embed budget|data.js over|Written|without coordinates|city sizes" "$WORK/rebuild.log" | cut -c24- | cut -c1-240
SZ=$(stat -c %s "$OUT")
[ "$SZ" -le 24000000 ] || { echo "over the cap: $SZ bytes; nothing changed"; rm -f "$OUT"; exit 1; }
mv -f "$OUT" public/data.js
echo "public/data.js: $SZ bytes"
