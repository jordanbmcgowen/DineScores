/**
 * GET /api/geo/suggest?q=<text>: up to five US address suggestions for the
 * area alert form as people type (functions/_lib/geo_suggest.js). The
 * region bias `b` is set here from Cloudflare's guess at the visitor's place
 * (a whole degree), never taken from the request, and is part of the cache
 * key, so a typed prefix is asked of Photon once a day per region.
 */
import { edgeCached } from '../_utils.js';
import { checkRateLimit, limitFor } from '../../_lib/rate_limit.js';
import { SUGGEST_MIN_CHARS, inUS, normalizeQuery, suggestAddresses } from '../../_lib/geo_suggest.js';

const answer = (status, data, cache = 'no-store', extra = {}) => new Response(JSON.stringify(data), {
  status,
  headers: { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': cache, ...extra },
});

export async function handleSuggest(context, fetchImpl = fetch) {
  const { request, env } = context;
  const url = new URL(request.url);
  const q = normalizeQuery(url.searchParams.get('q'));
  if (q.length < SUGGEST_MIN_CHARS) return answer(200, { ok: true, suggestions: [] }, 'public, max-age=86400');
  const limited = await checkRateLimit(request, env, { scope: 'geo', perMinute: limitFor(env, 'GEO_RATE_PER_MIN', 90) });
  if (limited) return answer(429, { ok: false, suggestions: [] }, 'no-store', { 'Retry-After': String(limited.retryAfter) });
  const b = String(url.searchParams.get('b') || '').split(',').map(Number);
  const { suggestions, upstream, source } = await suggestAddresses(q, b.length === 2 ? b : null, fetchImpl, {
    geoapifyKey: (env && env.GEOAPIFY_KEY) || '',
  });
  // An answer Photon did not give is never kept; one it gave empty is, for an hour.
  const cache = upstream === 200 ? `public, max-age=${suggestions.length ? 86400 : 3600}` : 'no-store';
  return answer(200, { ok: true, suggestions, source }, cache, { 'X-Geo-Upstream': `${source} ${upstream}` });
}

/** The URL the cache keys: the text as normalized and the server's own region. */
export function suggestKeyUrl(request) {
  const url = new URL(request.url);
  const q = normalizeQuery(url.searchParams.get('q'));
  const cf = request.cf || {};
  const lat = Math.round(Number(cf.latitude));
  const lng = Math.round(Number(cf.longitude));
  const keyed = new URL(url.pathname, url.origin);
  keyed.searchParams.set('q', q);
  if (cf.latitude != null && cf.longitude != null && inUS(lat, lng)) keyed.searchParams.set('b', `${lat},${lng}`);
  return keyed.toString();
}

export async function onRequestGet(context) {
  const request = new Request(suggestKeyUrl(context.request), context.request);
  return edgeCached({ ...context, request }, handleSuggest, { params: ['q', 'b'], staleIfError: false });
}
