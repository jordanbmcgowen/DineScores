import { jsonResponse, dbUnavailable, edgeCached, readCardDb } from '../../_utils.js';
import { restaurantPath } from '../../../_lib/seo.js';
import { readFollowups } from '../../../_lib/followups.js';

export const onRequestGet = context => edgeCached(context, handleGet, { params: ['qa'] });

export async function handleGet({ params, env }) {
  if (!env.DB) return dbUnavailable();
  if (!/^[a-f0-9]{16}$/.test(params.id || '')) {
    return jsonResponse({ error: 'invalid_id' }, { status: 400, maxAge: 0 });
  }
  const items = await readCardDb(env, async db => {
    const row = await db.prepare('SELECT name FROM restaurants WHERE id = ?').bind(params.id).first();
    return row ? readFollowups(db, params.id, restaurantPath(params.id, row.name)) : null;
  });
  if (!items) return jsonResponse({ error: 'not_found' }, { status: 404, maxAge: 0 });
  return jsonResponse(items);
}
