/**
 * GET /badge/<restaurant id>.svg — the badge a restaurant puts on its own
 * website (functions/_lib/perfect_badge.js). It is live: "Perfect
 * inspection" with the month while the record says so (src/perfectRecord.js),
 * a plain "Health inspection record" badge otherwise, so an embedded badge
 * never shows stale praise. An id the database does not hold is a 404.
 *
 * Two indexed reads per miss (the restaurant by primary key, its newest
 * inspections through idx_inspections_restaurant with the findings counted
 * in SQL, never the lines' text), edge cached for six hours like the
 * restaurant page, with the last good copy served if D1 is busy.
 */
import { edgeCached, retryRead, readDb } from '../api/_utils.js';
import { badgeSvg } from '../_lib/perfect_badge.js';
import { perfectRecord, PERFECT_CITED_SQL } from '../../src/perfectRecord.js';
import { redirectTarget } from '../restaurant/[slug].js';

const MAX_AGE = 21600;
export const BADGE_HISTORY_ROWS = 20;

export const onRequestGet = context => edgeCached(context, handleGet, { staleIfError: true, params: [] });

function svg(body, status = 200, maxAge = MAX_AGE) {
  return new Response(body, {
    status,
    headers: {
      'Content-Type': 'image/svg+xml; charset=utf-8',
      'Cache-Control': maxAge > 0 ? `public, max-age=${maxAge}` : 'no-store',
      // An image for other sites to show, not a page for a search index.
      'X-Robots-Tag': 'noindex',
      'X-Content-Type-Options': 'nosniff',
    },
  });
}

function plain(text, status) {
  return new Response(text, { status, headers: { 'Content-Type': 'text/plain; charset=utf-8', 'Cache-Control': 'no-store' } });
}

export async function handleGet({ params, env }) {
  const m = /^([a-f0-9]{16})\.svg$/.exec(String(params?.file || ''));
  if (!m) return plain('Not found', 404);
  if (!env?.DB) return plain('Temporarily unavailable', 503);
  const db = readDb(env);
  let id = m[1];
  let row = await retryRead(() => db.prepare(
    'SELECT id, name, city, state, inspection_date, risk_score, vetted_grade, source, source_url FROM restaurants WHERE id = ?'
  ).bind(id).first());
  if (!row) {
    // A record merged into another keeps its badge: follow the redirect.
    const moved = await redirectTarget(db, id);
    if (!moved?.id || moved.id === id) return plain('Not found', 404);
    id = moved.id;
    row = await retryRead(() => db.prepare(
      'SELECT id, name, city, state, inspection_date, risk_score, vetted_grade, source, source_url FROM restaurants WHERE id = ?'
    ).bind(id).first());
    if (!row) return plain('Not found', 404);
  }
  let record = null;
  if (row.vetted_grade === 'A' && row.risk_score === 100) {
    const { results } = await retryRead(() => db.prepare(
      `SELECT inspection_date, risk_score, inspection_type, ${PERFECT_CITED_SQL} AS cited
         FROM inspections WHERE restaurant_id = ?
        ORDER BY inspection_date DESC LIMIT ${BADGE_HISTORY_ROWS}`
    ).bind(id).all());
    record = perfectRecord(row, results || [], undefined, { truncated: (results || []).length >= BADGE_HISTORY_ROWS });
  }
  return svg(badgeSvg(row, record));
}
