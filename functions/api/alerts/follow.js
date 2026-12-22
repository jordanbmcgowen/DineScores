/**
 * POST /api/alerts/follow: follow a restaurant's grade by e-mail
 * (functions/_lib/alerts.js has the rules). Answers JSON:
 *   { ok: true, status: 'active' }        on at once (this browser's alerts link)
 *   { ok: true, status: 'check_email' }   a confirmation e-mail is on its way,
 *                                         or one already is
 *   { ok: false, field?, error }          with 400, 403, 404, 413, 429 or 503
 * Never cached. A post from another site's page is refused; the IP address
 * is used only in memory for the rate limits, never stored.
 */
import { checkRateLimit, countToday, limitFor } from '../../_lib/rate_limit.js';
import { crossSite } from '../contact.js';
import {
  CONFIRM_DAILY_MAX, SENDER_DAILY_MAX, addFollow, buildConfirmEmail, sendEmail, takeDailySlot,
  validateFollow, withTables,
} from '../../_lib/alerts.js';

const MAX_BODY = 4_000;

function answer(status, data, extra = {}) {
  return new Response(JSON.stringify(data), {
    status,
    headers: { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store', ...extra },
  });
}

async function readFields(request) {
  const text = await request.text();
  if (text.length > MAX_BODY) return { tooBig: true };
  if (/application\/json/i.test(request.headers.get('Content-Type') || '')) {
    const parsed = JSON.parse(text);
    return parsed && typeof parsed === 'object' && !Array.isArray(parsed) ? parsed : {};
  }
  return Object.fromEntries(new URLSearchParams(text));
}

export async function onRequest(context) {
  const { request, env } = context;
  if (request.method !== 'POST') {
    return new Response('Use the Follow button on a restaurant.', { status: 405, headers: { Allow: 'POST', 'Cache-Control': 'no-store' } });
  }
  if (crossSite(request)) return answer(403, { ok: false, error: 'Please follow restaurants from dinescores.com.' });
  const limited = await checkRateLimit(request, env, {
    scope: 'alerts', perMinute: limitFor(env, 'ALERT_RATE_PER_MIN', 6), network: true,
  });
  if (limited) {
    return answer(429, { ok: false, error: 'Too many at once. Please wait a minute and try again.' },
      { 'Retry-After': String(limited.retryAfter) });
  }
  let fields;
  try {
    fields = await readFields(request);
  } catch {
    return answer(400, { ok: false, error: 'That form could not be read. Please try again.' });
  }
  if (fields.tooBig) return answer(413, { ok: false, error: 'That request is too long.' });
  const checked = validateFollow(fields);
  if (!checked.ok) return answer(400, { ok: false, field: checked.field, error: checked.error });
  if (checked.spam) return answer(200, { ok: true, status: 'check_email' });
  if (!env || !env.DB) return answer(503, { ok: false, error: 'Alerts are not working right now. Please try again later.' });
  if (countToday(request, 'alerts') > limitFor(env, 'ALERT_SENDER_DAILY_MAX', SENDER_DAILY_MAX)) {
    return answer(429, { ok: false, error: 'You have followed many places today. Please try again tomorrow.' },
      { 'Retry-After': '3600' });
  }

  let result;
  try {
    result = await withTables(env.DB, () => addFollow(env.DB, {
      email: checked.email, restaurantId: checked.restaurant, token: checked.token,
    }));
  } catch {
    return answer(503, { ok: false, error: 'Alerts are not working right now. Please try again in a few minutes.' },
      { 'Retry-After': '120' });
  }
  if (result.status === 'not_found') return answer(404, { ok: false, field: 'restaurant', error: 'That restaurant could not be found.' });
  if (result.status === 'limit') {
    return answer(400, { ok: false, error: 'This email already follows 50 places, the most DineScores allows. Stop one from your alerts page first.' });
  }
  if (result.status === 'active') return answer(200, { ok: true, status: 'active' });

  if (result.confirm && (result.confirm.length || (result.areas && result.areas.length) || result.reminder)) {
    const mailing = (async () => {
      const max = limitFor(env, 'ALERT_CONFIRM_DAILY_MAX', CONFIRM_DAILY_MAX);
      if (!(await takeDailySlot(env.DB, 'confirm', max))) return;
      await sendEmail(env, buildConfirmEmail({
        email: checked.email, token: result.address.token, places: result.confirm, areas: result.areas || [],
        already: result.reminder ? result.restaurant : null,
      }));
    })().catch(() => {});
    if (typeof context.waitUntil === 'function') context.waitUntil(mailing);
    else await mailing;
  }
  return answer(200, { ok: true, status: 'check_email' });
}
