/**
 * GET /api/totals — the site-wide running tally the How grades work page
 * shows: every inspection stored in the database and every restaurant (and
 * other kitchen), plus how many inspections were added in the last week.
 *
 *   { inspections, restaurants, built_at, added_7d, since }
 *
 * Reads the one-row `site_totals` table and the daily `site_totals_daily`
 * rows that every SQL file the pipeline writes rebuilds
 * (D1_SITE_TOTALS_SQL, with the city index). Never counts the inspections
 * table here: a whole-table COUNT holds D1 for seconds and every page read
 * queued behind it fails (2026-12-11). With the table missing or empty the
 * answer is 503 (edgeCached serves the last good copy, and the page hides
 * the tally), never a live count. `added_7d` is null until a row a week old
 * is stored.
 */
import { jsonResponse, dbUnavailable, edgeCached, readDb, retryRead } from './_utils.js';

export const onRequestGet = context => edgeCached(context, handleGet, { params: [] });

// The totals change when a refresh or seed lands (several times a week, the
// Orange County poll daily); fifteen minutes keeps the tally close behind.
export const TOTALS_MAX_AGE = 900;

const NO_TABLE_RE = /no such table/i;

/** The totals, or null when the tables are not there yet. Throws on other failures. */
export async function readSiteTotals(db) {
  let current, past;
  try {
    [{ results: current }, { results: past }] = await Promise.all([
      retryRead(() => db.prepare(
        'SELECT restaurants, inspections, built_at FROM site_totals WHERE id = 1').all()),
      retryRead(() => db.prepare(
        `SELECT day, inspections FROM site_totals_daily
          WHERE day <= date('now', '-7 days') ORDER BY day DESC LIMIT 1`).all()),
    ]);
  } catch (error) {
    if (NO_TABLE_RE.test(String(error && error.message || error))) return null;
    throw error;
  }
  const row = current && current[0];
  const inspections = Number(row && row.inspections);
  if (!(inspections > 0)) return null;
  const restaurants = Number(row.restaurants);
  const before = past && past[0];
  const added = before ? inspections - Number(before.inspections) : NaN;
  return {
    inspections,
    restaurants: restaurants > 0 ? restaurants : null,
    built_at: row.built_at || null,
    added_7d: Number.isFinite(added) && added >= 0 ? added : null,
    since: Number.isFinite(added) && added >= 0 ? before.day : null,
  };
}

export async function handleGet({ env }) {
  if (!env.DB) return dbUnavailable();
  const totals = await readSiteTotals(readDb(env));
  if (!totals) return dbUnavailable();
  return jsonResponse(totals, { maxAge: TOTALS_MAX_AGE });
}
