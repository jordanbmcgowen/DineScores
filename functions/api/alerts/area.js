/**
 * POST /api/alerts/area: a weekly e-mail about new closures and C or F
 * grades within half a mile, 1 or 3 miles of an address
 * (functions/_lib/alert_areas.js). The address is sent once to the Census
 * Bureau's geocoder and never stored: only its point rounded to about a
 * block, the radius and the town. With "Use my location" the form sends the
 * point alone, rounded in the browser; a picked suggestion sends its label
 * and its point, the point used when the Census cannot place the label.
 * Same answers, brakes and confirmation as /api/alerts/follow.
 */
import { checkRateLimit, countToday, limitFor } from '../../_lib/rate_limit.js';
import { crossSite } from '../contact.js';
import { geocodeAddress } from '../../_lib/public_api.js';
import { townAt } from '../../_lib/geo_suggest.js';
import {
  CONFIRM_DAILY_MAX, SENDER_DAILY_MAX, buildConfirmEmail, radiusText, sendEmail, takeDailySlot, withTables,
} from '../../_lib/alerts.js';
import { MAX_AREAS, addArea, placeFromMatch, roundCoord, validateArea } from '../../_lib/alert_areas.js';

function answer(status, data, extra = {}) {
  return new Response(JSON.stringify(data), {
    status,
    headers: { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store', ...extra },
  });
}

export async function onRequest(context) {
  const { request, env } = context;
  if (request.method !== 'POST') return answer(405, { ok: false, error: 'Use the form on dinescores.com.' }, { Allow: 'POST' });
  if (crossSite(request)) return answer(403, { ok: false, error: 'Please sign up from dinescores.com.' });
  const limited = await checkRateLimit(request, env, {
    scope: 'alerts', perMinute: limitFor(env, 'ALERT_RATE_PER_MIN', 6), network: true,
  });
  if (limited) {
    return answer(429, { ok: false, error: 'Too many at once. Please wait a minute and try again.' },
      { 'Retry-After': String(limited.retryAfter) });
  }
  let fields;
  try {
    const text = await request.text();
    if (text.length > 4000) return answer(413, { ok: false, error: 'That request is too long.' });
    fields = /application\/json/i.test(request.headers.get('Content-Type') || '')
      ? JSON.parse(text || '{}') : Object.fromEntries(new URLSearchParams(text));
  } catch {
    return answer(400, { ok: false, error: 'That form could not be read. Please try again.' });
  }
  const checked = validateArea(fields && typeof fields === 'object' ? fields : {});
  if (!checked.ok) return answer(400, { ok: false, field: checked.field, error: checked.error });
  if (checked.spam) return answer(200, { ok: true, status: 'check_email' });
  if (!env || !env.DB) return answer(503, { ok: false, error: 'Alerts are not working right now. Please try again later.' });
  if (countToday(request, 'alerts') > limitFor(env, 'ALERT_SENDER_DAILY_MAX', SENDER_DAILY_MAX)) {
    return answer(429, { ok: false, error: 'You have signed up many times today. Please try again tomorrow.' }, { 'Retry-After': '3600' });
  }
  let point = null;
  if (checked.address) {
    const found = await geocodeAddress(checked.address);
    if (found) point = { lat: roundCoord(found.lat), lng: roundCoord(found.lng), place: placeFromMatch(found.matched_address) };
  }
  if (!point && checked.point) point = { ...checked.point, place: await townAt(checked.point.lat, checked.point.lng) };
  if (!point) {
    return answer(400, { ok: false, field: 'address', error: "We couldn't find that address. Try the street number and name, city and state." });
  }
  let result;
  try {
    result = await withTables(env.DB, () => addArea(env.DB, {
      email: checked.email, point, radius: checked.radius, token: checked.token,
    }));
  } catch {
    return answer(503, { ok: false, error: 'Alerts are not working right now. Please try again in a few minutes.' }, { 'Retry-After': '120' });
  }
  if (result.status === 'limit') {
    return answer(400, { ok: false, error: `This email already has ${MAX_AREAS} areas, the most DineScores allows. Stop one from your alerts page first.` });
  }
  const label = `within ${radiusText(checked.radius)} of ${point.place || (checked.address ? 'that address' : 'your location')}`;
  if (result.status === 'active') return answer(200, { ok: true, status: 'active', label });
  if (result.confirm && (result.confirm.length || (result.areas && result.areas.length) || result.reminder)) {
    const mailing = (async () => {
      if (!(await takeDailySlot(env.DB, 'confirm', limitFor(env, 'ALERT_CONFIRM_DAILY_MAX', CONFIRM_DAILY_MAX)))) return;
      await sendEmail(env, buildConfirmEmail({
        email: checked.email, token: result.address.token, places: result.confirm, areas: result.areas || [],
        already: result.reminder ? { name: `everything ${label}` } : null,
      }));
    })().catch(() => {});
    if (typeof context.waitUntil === 'function') context.waitUntil(mailing);
    else await mailing;
  }
  return answer(200, { ok: true, status: 'check_email', label });
}
