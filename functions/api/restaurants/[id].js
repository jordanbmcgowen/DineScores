/**
 * GET /api/restaurants/:id — one restaurant's full compact record, including
 * the violation summaries omitted from lite bulk transfers. The id of a record
 * folded into another (a saved or shared #r/ link) answers with that one.
 */
import { jsonResponse, dbUnavailable, toCompactRecord, edgeCached, readCardDb } from '../_utils.js';
import { mergedInto } from '../../_lib/place_links.js';

export const onRequestGet = context => edgeCached(context, handleGet, { params: ['qa'] });

async function handleGet({ params, env }) {
  if (!env.DB) return dbUnavailable();

  const id = params.id;
  if (!id || !/^[a-f0-9]{16}$/.test(id)) {
    return jsonResponse({ error: 'invalid_id' }, { status: 400, maxAge: 0 });
  }

  const row = await readCardDb(env, async db => await db.prepare('SELECT * FROM restaurants WHERE id = ?')
    .bind(id).first() || mergedInto(db, id));
  if (!row) {
    return jsonResponse({ error: 'not_found' }, { status: 404, maxAge: 0 });
  }
  return jsonResponse(toCompactRecord(row));
}
