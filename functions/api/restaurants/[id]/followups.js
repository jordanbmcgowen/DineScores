import { jsonResponse, dbUnavailable, edgeCached } from '../../_utils.js';
import { restaurantPath } from '../../../_lib/seo.js';
import { readFollowups } from '../../../_lib/followups.js';

export const onRequestGet = context => edgeCached(context, handleGet);

export async function handleGet({ params, env }) {
  if (!env.DB) return dbUnavailable();
  if (!/^[a-f0-9]{16}$/.test(params.id || '')) {
    return jsonResponse({ error: 'invalid_id' }, { status: 400, maxAge: 0 });
  }
  const row = await env.DB.prepare('SELECT name FROM restaurants WHERE id = ?').bind(params.id).first();
  if (!row) return jsonResponse({ error: 'not_found' }, { status: 404, maxAge: 0 });
  return jsonResponse(await readFollowups(env.DB, params.id, restaurantPath(params.id, row.name)));
}
