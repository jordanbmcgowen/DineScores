/**
 * GET /api/restaurants — query the D1 restaurants table.
 *
 * Query params (at least one of city/metro/bbox/q/cursor required):
 *   city=Dallas                 restaurants in a city (indexed)
 *   state=TX                    with city=: that city in that state only
 *                               (Arlington TX, not Arlington VA)
 *   metro=DFW                   restaurants in a metro area
 *   bbox=west,south,east,north  restaurants inside a map viewport
 *   q=chipotle                  name search: any part of the name when
 *                               city/metro/bbox narrows it, else names that
 *                               start with it ("the " before it too), read
 *                               from idx_restaurants_name_nocase
 *   grade=F                     filter by vetted grade
 *   fields=lite                 omit violation summaries (bulk transfers —
 *                               whole-city loads; higher row limit applies)
 *   cursor=<id>                 full-database sync page (lite only): keyset
 *                               pagination ordered by id; pass '' for the
 *                               first page, then the last id of each page.
 *                               Deterministic URLs, so the CDN caches the
 *                               whole chain between weekly refreshes.
 *   limit=2000                  max rows (default 2000; cap 5000 full,
 *                               30000 lite)
 *
 * Returns compact records with the same field names as data.js.
 */
import {
  jsonResponse, dbUnavailable, toCompactRecord, toLiteRecord, LITE_COLUMNS,
  edgeCached,
} from './_utils.js';
import { attachReopened } from '../_lib/followups.js';

const MAX_LIMIT_FULL = 5000;
const MAX_LIMIT_LITE = 30000;

// A name search with no city, metro or box used to be `name LIKE '%q%'` over
// every restaurant: 784k rows and about a second for each search box query
// (402M rows on 2026-12-10, 40% of D1's reads). With no area it now matches
// names that START with the query, or with "the " and the query, read as two
// ranges of idx_restaurants_name_nocase
// (data/d1_seed_2026-12-11_name_nocase.sql.gz); the search box's own 30-mile
// box query still matches any part of the name. Until the index exists the
// old scan answers.
const LIKE_ESCAPE = s => s.replace(/[\\%_]/g, c => `\\${c}`);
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
  const base = asciiLower(String(q || '').replace(/^\s+/, ''));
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

export const onRequestGet = context => edgeCached(context, handleGet);

export async function handleGet({ request, env }) {
  if (!env.DB) return dbUnavailable();

  const url = new URL(request.url);
  const city = url.searchParams.get('city');
  const state = url.searchParams.get('state');
  const metro = url.searchParams.get('metro');
  const bbox = url.searchParams.get('bbox');
  const q = url.searchParams.get('q');
  const grade = url.searchParams.get('grade');
  const cursor = url.searchParams.get('cursor'); // null = absent, '' = first page
  const lite = url.searchParams.get('fields') === 'lite';
  const maxLimit = lite ? MAX_LIMIT_LITE : MAX_LIMIT_FULL;
  const limit = Math.min(
    parseInt(url.searchParams.get('limit') || '2000', 10) || 2000,
    maxLimit
  );

  // Full-database sync: lite-only keyset pagination over the id primary key
  // (stable order, no OFFSET scans). Used by the client to converge the map
  // to the complete dataset right after first paint.
  if (cursor !== null) {
    if (!lite) {
      return jsonResponse(
        { error: 'cursor_requires_lite', hint: 'pass fields=lite' },
        { status: 400, maxAge: 0 }
      );
    }
    const { results } = await env.DB.prepare(
      `SELECT ${LITE_COLUMNS} FROM restaurants WHERE id > ? ORDER BY id LIMIT ?`
    ).bind(cursor, limit).all();
    return jsonResponse(results.map(toLiteRecord));
  }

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
    if (parts.length !== 4 || parts.some(Number.isNaN)) {
      return jsonResponse({ error: 'invalid_bbox' }, { status: 400, maxAge: 0 });
    }
    const [west, south, east, north] = parts;
    where.push('lat BETWEEN ? AND ? AND lng BETWEEN ? AND ?');
    binds.push(south, north, west, east);
  }
  let prefix = null;
  if (q) {
    if (q.length < 2) {
      return jsonResponse({ error: 'query_too_short' }, { status: 400, maxAge: 0 });
    }
    if (where.length === 0) prefix = namePrefixRanges(q);
    if (!prefix) {
      where.push('name LIKE ?');
      binds.push(`%${q}%`);
    }
  }
  if (grade) {
    where.push('vetted_grade = ?');
    binds.push(grade);
  }
  if (where.length === 0 && !prefix) {
    return jsonResponse(
      { error: 'missing_filter', hint: 'pass city=, metro=, bbox=, or q=' },
      { status: 400, maxAge: 0 }
    );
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
      ({ results } = await env.DB.prepare(sql)
        .bind(...prefix.flatMap(r => [...binds, ...r.binds]), limit).all());
    } catch {
      // No such index yet: the old scan, any part of the name.
      ({ results } = await env.DB.prepare(select('restaurants', [...where, 'name LIKE ?']) + ORDER)
        .bind(...binds, `%${q}%`, limit).all());
    }
  } else {
    ({ results } = await env.DB.prepare(select('restaurants', where) + ORDER).bind(...binds, limit).all());
  }
  return jsonResponse(await attachReopened(env.DB, results.map(lite ? toLiteRecord : toCompactRecord)));
}
