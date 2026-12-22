/**
 * GET /api/restaurants/:id/history — full inspection history for one
 * restaurant, newest first. Shaped like the modal's history rows.
 */
import { INSPECTION_HISTORY_ORDER } from '../../../_lib/inspection_order.js';
import { jsonResponse, dbUnavailable, parseJson, edgeCached, readCardDb } from '../../_utils.js';

// `qa` is the source QA audit's way past the cache (scripts/source_qa.py).
export const onRequestGet = context => edgeCached(context, handleGet, { params: ['qa'] });

async function handleGet({ params, env }) {
  if (!env.DB) return dbUnavailable();

  const id = params.id;
  if (!id || !/^[a-f0-9]{16}$/.test(id)) {
    return jsonResponse({ error: 'invalid_id' }, { status: 400, maxAge: 0 });
  }

  const { results } = await readCardDb(env, db => db.prepare(
    `SELECT id, inspection_date, risk_score, original_score,
            inspection_type, results, violations, source_url
       FROM inspections
      WHERE restaurant_id = ?
      ORDER BY ${INSPECTION_HISTORY_ORDER}
      LIMIT 50`
  ).bind(id).all());

  return jsonResponse(
    results.map(row => ({
      id: row.id,
      date: row.inspection_date || '',
      rs: row.risk_score || 0,
      os: row.original_score,
      type: row.inspection_type || '',
      result: row.results || '',
      url: row.source_url || null,
      v: parseJson(row.violations, []),
    }))
  );
}
