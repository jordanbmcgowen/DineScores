/**
 * GET /api/restaurants — query the D1 restaurants table.
 *
 * Query params (at least one of city/metro/bbox/q required):
 *   city=Dallas                 restaurants in a city (indexed)
 *   state=TX                    with city=: that city in that state only
 *                               (Arlington TX, not Arlington VA)
 *   metro=DFW                   restaurants in a metro area
 *   bbox=west,south,east,north  restaurants inside a map viewport (at most
 *                               BBOX_MAX_WIDTH x BBOX_MAX_HEIGHT degrees)
 *   q=chipotle                  name search: any part of the name when
 *                               city/metro/bbox narrows it, else names that
 *                               start with it ("the " before it too), read
 *                               from idx_restaurants_name_nocase
 *   grade=F                     filter by vetted grade (beside one of the
 *                               above; alone it would read the whole table)
 *   fields=lite                 omit violation summaries (bulk transfers —
 *                               whole-city loads; higher row limit applies)
 *   limit=2000                  max rows (default 2000, also for a value that
 *                               is not a positive number; cap 5000 full,
 *                               30000 lite for a city or metro, 5000 for a
 *                               box, 100 for a name search)
 *
 * Returns compact records with the same field names as data.js.
 *
 * Every shape here must be cheap for D1, which answers one query at a time
 * (docs/traffic-spike-runbook.md). The whole-database `cursor=` sync is gone
 * (410: it was 185 MB a visit and the site stopped using it on 2026-11-28),
 * and a grade alone, a box bigger than the map ever asks for or a nationwide
 * name search that can't use the name index answer 400 instead of scanning
 * the table.
 */
import {
  jsonResponse, dbUnavailable, toCompactRecord, toLiteRecord, LITE_COLUMNS,
  edgeCached, readDb,
} from './_utils.js';
import { attachReopened } from '../_lib/followups.js';

const MAX_LIMIT_FULL = 5000;
const MAX_LIMIT_LITE = 30000;
const MAX_LIMIT_BBOX = 5000;
const MAX_LIMIT_SEARCH = 100;
// The map asks for a box only from zoom 9 (fetchBboxFromApi, snapped by
// areaGrid.js), padded 18% a side: about 4 x 2 degrees on a laptop, 7 x 4 on
// a 4K screen. The client crops its box to 10 x 6 before snapping it out by
// at most a 0.8-degree cell a side (src/areaGrid.js), inside these. Until
// 2026-12-22 a box could be 36 x 24 degrees, half the country: one request
// read and sorted several hundred thousand rows on every cache miss
// (security scan).
export const BBOX_MAX_WIDTH = 12;
export const BBOX_MAX_HEIGHT = 8;
// Followups change once a week: one grouped read per isolate per 15 minutes.
const FOLLOWUPS_CACHE_MS = 15 * 60 * 1000;

// A name search with no city, metro or box used to be `name LIKE '%q%'` over
// every restaurant: 784k rows and about a second for each search box query
// (402M rows on 2026-12-10, 40% of D1's reads). With no area it now matches
// names that START with the query, or with "the " and the query, read as two
// ranges of idx_restaurants_name_nocase
// (data/d1_seed_2026-12-11_name_nocase.sql.gz); the search box's own 30-mile
// box query still matches any part of the name. Until the index exists the
// old scan answers.
const LIKE_ESCAPE = s => s.replace(/[\\%_]/g, c => `\\${c}`);
// D1 refuses a LIKE pattern over 50 bytes ("LIKE or GLOB pattern too
// complex"): a search of 50+ letters answered 503 (2026-12-22). The text is
// cut to fit; the shorter pattern still matches the longer.
const LIKE_MAX_BYTES = 48;
const utf8Length = v => new TextEncoder().encode(v).length;
export function fitLike(raw, wrap) {
  let v = String(raw);
  while (v && utf8Length(wrap(LIKE_ESCAPE(v))) > LIKE_MAX_BYTES) v = v.slice(0, -1);
  return v;
}
// NOCASE folds ASCII letters only, so only those are lowered.
const asciiLower = s => s.replace(/[A-Z]/g, c => c.toLowerCase());

/**
 * The ranges of a nationwide name-prefix search, each a WHERE clause and its
 * binds, or null when the query cannot be read that way (its last character
 * cannot be raised). A range is [prefix, prefix with its last character
 * raised) under NOCASE, and its LIKE keeps a range that reaches past the
 * prefix exact. The ranges are read as a UNION: SQLite's OR-of-ranges plan
 * is off under INDEXED BY, which then scans the whole index.
 */
export function namePrefixRanges(q) {
  const base = fitLike(asciiLower(String(q || '').replace(/^\s+/, '')), e => `the ${e}%`);
  if (base.length < 2) return null;
  const prefixes = [base];
  if (!base.startsWith('the ')) prefixes.push(`the ${base}`);
  const ranges = [];
  for (const p of prefixes) {
    const last = p.charCodeAt(p.length - 1);
    if (last >= 0xd800) return null; // surrogates and the top of the BMP
    const upper = p.slice(0, -1) + String.fromCharCode(last + 1);
    ranges.push({
      where: "name >= ? COLLATE NOCASE AND name < ? COLLATE NOCASE AND name LIKE ? ESCAPE '\\'",
      binds: [p, upper, `${LIKE_ESCAPE(p)}%`],
    });
  }
  return ranges;
}

// The parameters handleGet reads; the cache key keeps these alone.
export const CACHE_PARAMS = ['bbox', 'city', 'cursor', 'fields', 'grade', 'limit', 'metro', 'q', 'state'];
export const onRequestGet = context => edgeCached(context, handleGet, { params: CACHE_PARAMS });

export async function handleGet({ request, env }) {
  if (!env.DB) return dbUnavailable();
  const db = readDb(env);

  const url = new URL(request.url);
  const city = url.searchParams.get('city');
  const state = url.searchParams.get('state');
  const metro = url.searchParams.get('metro');
  const bbox = url.searchParams.get('bbox');
  const q = url.searchParams.get('q');
  const grade = url.searchParams.get('grade');
  const lite = url.searchParams.get('fields') === 'lite';

  // The whole-database sync the map used until 2026-11-28 (keyset pages of
  // 30,000). Nothing on the site asks for it, and anyone else paging the
  // whole table would hold D1 for everyone.
  if (url.searchParams.has('cursor')) {
    return jsonResponse(
      { error: 'cursor_removed', hint: 'load by city=, metro= or bbox=' },
      { status: 410, maxAge: 0 }
    );
  }

  let maxLimit = lite ? MAX_LIMIT_LITE : MAX_LIMIT_FULL;
  if (!city && !metro) maxLimit = Math.min(maxLimit, bbox ? MAX_LIMIT_BBOX : MAX_LIMIT_SEARCH);
  if (q && !city && !metro) maxLimit = Math.min(maxLimit, MAX_LIMIT_SEARCH);
  // A positive whole number, else the default: SQLite reads a negative
  // LIMIT as no limit at all, and `limit=-1` once lifted every cap here
  // (security scan, 2026-12-22).
  const asked = parseInt(url.searchParams.get('limit') || '', 10);
  const limit = Math.min(Number.isFinite(asked) && asked > 0 ? asked : 2000, maxLimit);

  const where = [];
  const binds = [];

  if (city) {
    where.push('city = ?');
    binds.push(city);
    // Only beside a city: a state alone would scan the table
    if (state) {
      where.push('state = ?');
      binds.push(state);
    }
  }
  if (metro) {
    where.push('metro = ?');
    binds.push(metro);
  }
  if (bbox) {
    const parts = bbox.split(',').map(Number);
    if (parts.length !== 4 || parts.some(n => !Number.isFinite(n))) {
      return jsonResponse({ error: 'invalid_bbox' }, { status: 400, maxAge: 0 });
    }
    const [west, south, east, north] = parts;
    if (south > north || west > east) {
      return jsonResponse({ error: 'invalid_bbox' }, { status: 400, maxAge: 0 });
    }
    if (east - west > BBOX_MAX_WIDTH || north - south > BBOX_MAX_HEIGHT) {
      return jsonResponse(
        { error: 'bbox_too_large', hint: `at most ${BBOX_MAX_WIDTH} x ${BBOX_MAX_HEIGHT} degrees` },
        { status: 400, maxAge: 0 }
      );
    }
    where.push('lat BETWEEN ? AND ? AND lng BETWEEN ? AND ?');
    binds.push(south, north, west, east);
  }
  let prefix = null;
  if (q) {
    if (q.length < 2) {
      return jsonResponse({ error: 'query_too_short' }, { status: 400, maxAge: 0 });
    }
    if (where.length === 0) {
      prefix = namePrefixRanges(q);
      // Nationwide and not readable from the name index (a leading space, an
      // emoji): the only other plan is a scan of every restaurant.
      if (!prefix) {
        return jsonResponse(
          { error: 'query_unsupported', hint: 'add city=, metro= or bbox=' },
          { status: 400, maxAge: 0 }
        );
      }
    } else {
      where.push('name LIKE ?');
      binds.push(`%${fitLike(q, e => `%${e}%`)}%`);
    }
  }
  if (where.length === 0 && !prefix) {
    return jsonResponse(
      { error: 'missing_filter', hint: 'pass city=, metro=, bbox=, or q=' },
      { status: 400, maxAge: 0 }
    );
  }
  if (grade) {
    where.push('vetted_grade = ?');
    binds.push(grade);
  }

  const columns = lite ? LITE_COLUMNS : '*';
  const select = (from, clauses) => `SELECT ${columns} FROM ${from} WHERE ${clauses.join(' AND ')}`;
  const ORDER = ' ORDER BY inspection_date DESC LIMIT ?';

  let results;
  if (prefix) {
    try {
      const sql = prefix
        .map(r => select('restaurants INDEXED BY idx_restaurants_name_nocase', [...where, r.where]))
        .join(' UNION ') + ORDER;
      ({ results } = await db.prepare(sql)
        .bind(...prefix.flatMap(r => [...binds, ...r.binds]), limit).all());
    } catch (error) {
      // No such index (a database restored from before 2026-12-11): the old
      // scan, any part of the name. Any other error (D1 busy) is not retried
      // as a scan: it would make the overload worse.
      if (!/no such index/i.test(String(error && error.message || error))) throw error;
      ({ results } = await db.prepare(select('restaurants', [...where, 'name LIKE ?']) + ORDER)
        .bind(...binds, `%${fitLike(q, e => `%${e}%`)}%`, limit).all());
    }
  } else {
    ({ results } = await db.prepare(select('restaurants', where) + ORDER).bind(...binds, limit).all());
  }
  const records = results.map(lite ? toLiteRecord : toCompactRecord);
  return jsonResponse(await attachReopened(db, records, { cacheMs: FOLLOWUPS_CACHE_MS }));
}
