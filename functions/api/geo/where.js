/**
 * GET /api/geo/where?lat=&lng=: the town at a point, 'Dallas, TX', for the
 * area alert form's "Use my location" (functions/_lib/geo_suggest.js). The
 * form sends the point rounded to two decimals (about a kilometre), only to
 * show the visitor which town it found; the alert itself is placed by
 * /api/alerts/area.
 */
import { edgeCached } from '../_utils.js';
import { checkRateLimit, limitFor } from '../../_lib/rate_limit.js';
import { inUS, townAt } from '../../_lib/geo_suggest.js';

const answer = (status, data, cache = 'no-store') => new Response(JSON.stringify(data), {
  status, headers: { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': cache },
});
const round2 = x => Math.round(Number(x) * 100) / 100;

export async function handleWhere(context, fetchImpl = fetch) {
  const { request, env } = context;
  const url = new URL(request.url);
  const lat = round2(url.searchParams.get('lat'));
  const lng = round2(url.searchParams.get('lng'));
  if (!url.searchParams.get('lat') || !url.searchParams.get('lng') || !inUS(lat, lng)) {
    return answer(200, { ok: false, place: '', error: 'outside_us' }, 'public, max-age=86400');
  }
  const limited = await checkRateLimit(request, env, { scope: 'geo', perMinute: limitFor(env, 'GEO_RATE_PER_MIN', 90) });
  if (limited) return answer(429, { ok: false, place: '' });
  const place = await townAt(lat, lng, fetchImpl);
  return answer(200, { ok: true, place }, place ? 'public, max-age=2592000' : 'no-store');
}

export async function onRequestGet(context) {
  return edgeCached(context, handleWhere, { params: ['lat', 'lng'], staleIfError: false });
}
