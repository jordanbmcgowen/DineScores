/**
 * GET /api/restaurants/:id/links — other records at the restaurant's address
 * under a close name (src/placeLinks.js), for the map card.
 */
import { jsonResponse, dbUnavailable, edgeCached, readDb } from '../../_utils.js';
import { readPlaceLinks } from '../../../_lib/place_links.js';

export const onRequestGet = context => edgeCached(context, handleGet, { params: [] });

export async function handleGet({ params, env }) {
  if (!env.DB) return dbUnavailable();
  if (!/^[a-f0-9]{16}$/.test(params.id || '')) {
    return jsonResponse({ error: 'invalid_id' }, { status: 400, maxAge: 0 });
  }
  const links = await readPlaceLinks(readDb(env), params.id);
  return jsonResponse(links.map(({ source, score, ...l }) => l));
}
