/**
 * GET /api/cities — database total plus a city index (counts, grade
 * breakdown, bounding box per city). Returns { total, cities }; `total`
 * counts EVERY restaurant, including coordless rows and cities too small
 * for the index.
 *
 * Reads the precomputed `city_index` / `city_index_meta` tables, which every
 * SQL file the pipeline writes rebuilds (D1_CITY_INDEX_SQL). Grouping the
 * whole restaurants table per request took ~3 s at 500k rows and failed
 * uncached requests with Worker error 1101 (2026-11-28). The live query is
 * only the fallback for a database that has no index tables at all: an index
 * read that fails or comes back empty (D1 busy, a rebuild in progress) is a
 * 503, which edgeCached answers with the last good copy. Running the 3-second
 * GROUP BY then would hold D1 for every other request.
 */
import { jsonResponse, dbUnavailable, edgeCached, readDb } from './_utils.js';

export const onRequestGet = context => edgeCached(context, handleGet, { params: [] });

const LIVE_CITIES_SQL = `SELECT city, state,
              COUNT(*) AS restaurant_count,
              SUM(vetted_grade = 'A') AS grade_a,
              SUM(vetted_grade = 'F') AS grade_f,
              ROUND(AVG(weighted_score), 1) AS avg_score,
              MIN(lat) AS south, MAX(lat) AS north,
              MIN(lng) AS west, MAX(lng) AS east,
              MAX(inspection_date) AS latest_inspection
         FROM restaurants
        WHERE lat IS NOT NULL
        GROUP BY city, state
       HAVING COUNT(*) >= 25
        ORDER BY restaurant_count DESC`;

const NO_TABLE_RE = /no such table/i;

/**
 * The city index, or null when its tables do not exist (the live query's
 * case). Throws on any other failure, and when the index is empty.
 */
export async function readCityIndex(db) {
  let meta, cities;
  try {
    [{ results: meta }, { results: cities }] = await Promise.all([
      db.prepare('SELECT total FROM city_index_meta WHERE id = 1').all(),
      db.prepare(`SELECT city, state, restaurant_count, grade_a, grade_f, avg_score,
                         south, north, west, east, latest_inspection
                    FROM city_index ORDER BY restaurant_count DESC`).all(),
    ]);
  } catch (error) {
    if (NO_TABLE_RE.test(String(error && error.message || error))) return null;
    throw error;
  }
  if (!meta.length || !cities.length) throw new Error('city index is empty');
  return { total: meta[0].total ?? 0, cities, states: await readStateIndex(db) };
}

/**
 * Every state's count over ALL restaurants (`state_index`, rebuilt with the
 * city index). The city index lists cities with 25+ pinned places only, so a
 * state made of small towns (Connecticut's Chatham district) was missing from
 * /api/v1/coverage altogether. Undefined when the table is not there yet.
 */
async function readStateIndex(db) {
  try {
    const { results } = await db.prepare(
      'SELECT state, restaurants, cities, latest_inspection FROM state_index ORDER BY restaurants DESC').all();
    return results.length ? results : undefined;
  } catch {
    return undefined;
  }
}

async function handleGet({ env }) {
  if (!env.DB) return dbUnavailable();
  const db = readDb(env);
  try {
    const indexed = await readCityIndex(db);
    if (indexed) return jsonResponse(indexed);
    const [{ results: totals }, { results: cities }] = await Promise.all([
      db.prepare('SELECT COUNT(*) AS total FROM restaurants').all(),
      db.prepare(LIVE_CITIES_SQL).all(),
    ]);
    return jsonResponse({ total: totals[0]?.total ?? 0, cities });
  } catch {
    return dbUnavailable();
  }
}
