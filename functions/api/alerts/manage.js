/**
 * POST /api/alerts/manage: what the /alerts/ page does with an address's
 * alerts link (the token from its URL fragment). JSON in:
 *   { t, action: 'list' | 'confirm' | 'stop' | 'stop_area' | 'stop_all', follow?, area? }
 * JSON out: { ok, email (masked), confirmed, follows: [...], areas: [...] }, or
 * { ok: false, error } with 400 or 404 (a link that is no longer valid).
 * Never cached; a post from another site's page is refused.
 */
import { checkRateLimit, limitFor } from '../../_lib/rate_limit.js';
import { crossSite } from '../contact.js';
import {
  addressByToken, confirmAddress, dropAddress, listFollows, maskEmail, stopFollow, withTables,
} from '../../_lib/alerts.js';
import { listAreas, stopArea } from '../../_lib/alert_areas.js';

function answer(status, data, extra = {}) {
  return new Response(JSON.stringify(data), {
    status,
    headers: { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store', ...extra },
  });
}

const GONE = 'This alerts link is no longer valid. Your alerts may have been stopped; follow a restaurant again to start new ones.';

export async function onRequest({ request, env }) {
  if (request.method !== 'POST') return answer(405, { ok: false, error: 'Use the alerts page.' }, { Allow: 'POST' });
  if (crossSite(request)) return answer(403, { ok: false, error: 'Please manage alerts from dinescores.com.' });
  const limited = await checkRateLimit(request, env, {
    scope: 'alerts-manage', perMinute: limitFor(env, 'ALERT_MANAGE_PER_MIN', 30), network: true,
  });
  if (limited) return answer(429, { ok: false, error: 'Too many requests. Please wait a minute.' }, { 'Retry-After': String(limited.retryAfter) });
  let body;
  try {
    const text = await request.text();
    if (text.length > 2000) return answer(413, { ok: false, error: 'That request is too long.' });
    body = JSON.parse(text || '{}');
  } catch {
    return answer(400, { ok: false, error: 'That request could not be read.' });
  }
  if (!body || typeof body !== 'object') return answer(400, { ok: false, error: 'That request could not be read.' });
  const action = String(body.action || 'list');
  if (!['list', 'confirm', 'stop', 'stop_area', 'stop_all'].includes(action)) return answer(400, { ok: false, error: 'Unknown action.' });
  if (!env || !env.DB) return answer(503, { ok: false, error: 'Alerts are not working right now. Please try again later.' });
  try {
    return await withTables(env.DB, async () => {
      const db = env.DB;
      const address = await addressByToken(db, body.t);
      if (!address) return answer(404, { ok: false, error: GONE });
      if (action === 'stop_all') {
        await dropAddress(db, address.id);
        return answer(200, { ok: true, stopped: true, follows: [], areas: [] });
      }
      if (action === 'confirm') await confirmAddress(db, address);
      if (action === 'stop') {
        if (!/^[a-f0-9]{24}$/.test(String(body.follow || ''))) return answer(400, { ok: false, error: 'Unknown restaurant.' });
        await stopFollow(db, address.id, body.follow);
      }
      if (action === 'stop_area') await stopArea(db, address.id, body.area);
      const confirmed = action === 'confirm' || !!address.confirmed_at;
      return answer(200, {
        ok: true, email: maskEmail(address.email), confirmed,
        follows: await listFollows(db, address.id), areas: await listAreas(db, address.id),
      });
    });
  } catch {
    return answer(503, { ok: false, error: 'Alerts are not working right now. Please try again in a few minutes.' }, { 'Retry-After': '120' });
  }
}
