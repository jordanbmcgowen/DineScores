/**
 * Area alerts (owner, 2026-12-22: "an automatic alert for any location within
 * a specified radius of an address"): once a week, one e-mail listing the
 * restaurants within half a mile, 1 or 3 miles of an address that were
 * closed or graded C or F in reports that came in that week. Read from
 * recent_lows (the closures pages' table, functions/_lib/closures.js), so a
 * run reads one week of that small table, never restaurants by area.
 *
 * The address typed is sent once to the Census Bureau's geocoder and never
 * stored: only its point rounded to three decimals (about a block), the
 * radius and the town for the e-mail's wording. "Use my location" sends the
 * browser's point already rounded to three decimals, and a picked suggestion
 * (functions/_lib/geo_suggest.js) its point, used when the Census cannot
 * place the label; the town is then the Census Bureau's for that point. Signup, confirmation,
 * stopping and the caps are the grade alerts' (functions/_lib/alerts.js):
 * the same address row, token, confirmation e-mail and daily e-mail slots.
 * Pure apart from the functions that take a db or fetch;
 * tests/test_alert_areas.mjs.
 */
import { SITE, displayName, restaurantPath } from './seo.js';
import { gradeFill, gradeInk } from '../../src/designTokens.js';
import { distanceMiles } from './public_api.js';
import { buildEntries } from './closures.js';
import { inUS } from './geo_suggest.js';
import { findingTitle } from '../../src/findingText.js';
import { formatInspectionDate } from '../../src/datePrecision.js';
import { GRADE_LABELS } from '../../src/gradeLabels.js';
import {
  ALERT_EMAIL_DAILY_MAX, ALERT_FROM, ALERT_REPLY_TO, DISPATCH_BATCH, TOKEN_RE, addressFor, confirmDecision,
  dropAddress, manageUrl, normalizeEmail, radiusText, returnDailySlot, sendEmail, takeDailySlot, unsubscribeUrl,
} from './alerts.js';

export const AREA_RADII = [0.5, 1, 3];
export const MAX_AREAS = 5;
export const AREA_ENTRIES_SHOWN = 15;
// Due a week after the last one, less half a day for the runs' timing.
export const AREA_DUE_MS = 6.5 * 86400000;
// A window never reaches further back than this (a run missed for weeks).
const AREA_MAX_WINDOW_MS = 14 * 86400000;
const AREA_ID_RE = /^[a-f0-9]{24}$/;

export const roundCoord = x => Math.round(Number(x) * 1000) / 1000;

/** 'Dallas, TX' from the geocoder's matched address ('1 MAIN ST, DALLAS, TX, 75201'). */
export function placeFromMatch(matched) {
  const parts = String(matched || '').split(',').map(p => p.trim()).filter(Boolean);
  if (parts.length < 3) return '';
  const town = parts[parts.length - 3].toLowerCase().replace(/\b[a-z]/g, c => c.toUpperCase());
  const st = parts[parts.length - 2].toUpperCase();
  return /^[A-Z]{2}$/.test(st) ? `${town}, ${st}` : town;
}

/**
 * The area form's fields: { ok, email, address, point, radius, token } or
 * { ok: false, field, error }. `point` ({ lat, lng }, rounded to about a
 * block) is the browser's location or a picked suggestion's; with one the
 * address may be empty.
 */
export function validateArea(fields = {}) {
  if (String(fields.website || '').trim()) return { ok: true, spam: true };
  const email = normalizeEmail(fields.email);
  if (!email) return { ok: false, field: 'email', error: 'Please enter a valid email address.' };
  const address = String(fields.address || '').replace(/\s+/g, ' ').trim();
  const hasPoint = fields.lat != null && fields.lng != null && String(fields.lat) !== '' && String(fields.lng) !== '';
  const lat = hasPoint ? roundCoord(fields.lat) : NaN;
  const lng = hasPoint ? roundCoord(fields.lng) : NaN;
  if (hasPoint && !inUS(lat, lng)) {
    return { ok: false, field: 'address', error: 'Area alerts cover places in the United States. Please type a US address.' };
  }
  const point = hasPoint ? { lat, lng } : null;
  if (address.length > 200 || (!point && address.length < 5)) {
    return { ok: false, field: 'address', error: 'Please enter a street address, city and state.' };
  }
  const radius = Number(fields.radius);
  if (!AREA_RADII.includes(radius)) return { ok: false, field: 'radius', error: 'Please pick a distance.' };
  const token = TOKEN_RE.test(String(fields.t || '')) ? String(fields.t) : null;
  return { ok: true, email, address, point, radius, token };
}

/**
 * Add an area for an address. `point` = { lat, lng, place }, already rounded.
 * Returns { status: 'limit' | 'active' | 'pending', address, confirm, areas }
 * like addFollow; the same point and radius twice is one area.
 */
export async function addArea(db, { email, point, radius, token = null, now = new Date() }) {
  const address = await addressFor(db, email, now);
  const iso = now.toISOString();
  const same = await db.prepare(
    'SELECT id, status FROM alert_areas WHERE address_id = ? AND lat = ? AND lng = ? AND radius_mi = ?'
  ).bind(address.id, point.lat, point.lng, radius).first();
  if (!same) {
    const { n } = await db.prepare('SELECT COUNT(*) AS n FROM alert_areas WHERE address_id = ?').bind(address.id).first();
    if (Number(n) >= MAX_AREAS) return { status: 'limit', address };
  }
  const trusted = !!(token && address.confirmed_at && token === address.token);
  if (same && same.status === 'active') {
    if (trusted) return { status: 'active', address, confirm: null };
    return confirmDecision(db, address, now, { status: 'pending', address, reminder: true });
  }
  const weekAgo = new Date(now.getTime() - 7 * 86400000).toISOString();
  if (same) {
    await db.prepare('UPDATE alert_areas SET status = ?, created_at = ?, last_sent_at = ? WHERE id = ?')
      .bind(trusted ? 'active' : 'pending', iso, trusted ? weekAgo : null, same.id).run();
  } else {
    await db.prepare(
      `INSERT INTO alert_areas (id, address_id, lat, lng, radius_mi, place, status, created_at, last_sent_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`
    ).bind(newAreaId(), address.id, point.lat, point.lng, radius, point.place || null,
      trusted ? 'active' : 'pending', iso, trusted ? weekAgo : null).run();
  }
  if (trusted) return { status: 'active', address, confirm: null };
  return confirmDecision(db, address, now, { status: 'pending', address });
}

function newAreaId() {
  return [...crypto.getRandomValues(new Uint8Array(12))].map(b => b.toString(16).padStart(2, '0')).join('');
}

export async function listAreas(db, addressId) {
  const { results } = await db.prepare(
    `SELECT id, radius_mi, place, status, created_at FROM alert_areas
      WHERE address_id = ? ORDER BY created_at DESC LIMIT ${MAX_AREAS}`
  ).bind(addressId).all();
  return (results || []).map(a => ({
    id: a.id, status: a.status, radius: a.radius_mi, place: a.place || '',
    label: `Within ${radiusText(a.radius_mi)} of ${a.place || 'your address'}`,
  }));
}

export async function stopArea(db, addressId, areaId) {
  if (!AREA_ID_RE.test(String(areaId || ''))) return false;
  const res = await db.prepare('DELETE FROM alert_areas WHERE id = ? AND address_id = ?').bind(areaId, addressId).run();
  return Number(res?.meta?.changes ?? 0) > 0;
}

// ── the weekly e-mail ────────────────────────────────────────────────────

/** Confirmed areas whose last e-mail is a week old, by address. */
export async function readDueAreas(db, now = new Date(), limit = 500) {
  const before = new Date(now.getTime() - AREA_DUE_MS).toISOString();
  const { results } = await db.prepare(
    `SELECT ar.id, ar.lat, ar.lng, ar.radius_mi, ar.place, ar.last_sent_at, a.id AS aid, a.email, a.token
       FROM alert_areas ar JOIN alert_addresses a ON a.id = ar.address_id
      WHERE ar.status = 'active' AND a.confirmed_at IS NOT NULL
        AND (ar.last_sent_at IS NULL OR ar.last_sent_at <= ?)
      ORDER BY a.id LIMIT ${Number(limit) | 0}`
  ).bind(before).all();
  const byAddress = new Map();
  for (const row of results || []) {
    if (!byAddress.has(row.aid)) byAddress.set(row.aid, { aid: row.aid, email: row.email, token: row.token, areas: [] });
    byAddress.get(row.aid).areas.push(row);
  }
  return [...byAddress.values()];
}

/** Every low visit that came in since `since`, with its place's pin. */
export async function readLowsSince(db, since) {
  const { results } = await db.prepare(
    `SELECT l.added_at AS added_at, i.inspection_date AS d, i.risk_score AS vs, i.inspection_type AS vtype,
            i.results AS vres, r.id AS id, r.name AS name, r.address AS address, r.city AS city,
            r.state AS state, r.lat AS lat, r.lng AS lng, r.inspection_date AS rd, r.risk_score AS rs,
            r.weighted_score AS ws, r.vetted_grade AS vg, r.summaries AS summaries, r.source AS source
       FROM recent_lows l INDEXED BY idx_recent_lows_added
       JOIN inspections i ON i.id = l.inspection_id
       JOIN restaurants r ON r.id = l.restaurant_id
      WHERE l.added_at > ? AND r.lat IS NOT NULL
      LIMIT 30000`
  ).bind(since).all();
  return results || [];
}

/** An area's entries: low visits that came in after `since`, within its radius, nearest first within a kind. */
export function areaEntries(rows, area, since) {
  const near = [];
  for (const row of rows || []) {
    if (!(String(row.added_at || '') > since)) continue;
    const miles = distanceMiles(area.lat, area.lng, Number(row.lat), Number(row.lng));
    if (Number.isFinite(miles) && miles <= area.radius_mi) near.push({ ...row, miles });
  }
  const order = { closed: 0, F: 1, C: 2, reopened: 3 };
  return buildEntries(near)
    .filter(e => e.kind !== 'reopened')
    .sort((a, b) => order[a.kind] - order[b.kind] || a.row.miles - b.row.miles);
}

const esc = s => String(s ?? '').replace(/[&<>"']/g, c => ({
  '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;',
}[c]));
const FOOT = 'DineScores shows restaurant grades from official health department inspection records. Not affiliated with any health department.';

function topFinding(e) {
  if (e.row.d !== e.row.rd) return '';
  let list = [];
  try { list = JSON.parse(e.row.summaries || '[]'); } catch { list = []; }
  return Array.isArray(list) && list.length ? findingTitle(list[0]) : '';
}

/** One e-mail for an address: a section per area with something to report. */
export function buildAreaEmail({ email, token, groups }) {
  const total = groups.reduce((n, g) => n + g.entries.length, 0);
  const one = groups.length === 1 ? groups[0].area : null;
  const subject = `${total} ${total === 1 ? 'restaurant' : 'restaurants'} closed or graded C or F near ${one?.place || 'your areas'} this week`;
  const textParts = [];
  const htmlParts = [];
  for (const { area, entries } of groups) {
    const head = `Within ${radiusText(area.radius_mi)} of ${area.place || 'your address'}`;
    const shown = entries.slice(0, AREA_ENTRIES_SHOWN);
    const lines = shown.map(e => {
      const r = e.row;
      const url = `${SITE}${restaurantPath(r.id, r.name)}`;
      const what = e.kind === 'closed' ? 'Closed' : `Graded ${e.letter} (${GRADE_LABELS[e.letter]})`;
      const when = formatInspectionDate(r.d, r.source);
      const found = topFinding(e);
      return {
        text: `- ${displayName(r.name)}, ${r.address || r.city} (${r.miles.toFixed(1)} mi): ${what}, ${when}.${found ? ` ${found}.` : ''}\n  ${url}`,
        html: `<tr><td style="padding:6px 8px 6px 0;vertical-align:top"><span style="display:inline-block;min-width:22px;text-align:center;border-radius:8px;color:${gradeInk(e.letter)};font-weight:800;background:${gradeFill(e.letter)}">${esc(e.letter)}</span></td>`
          + `<td style="padding:6px 0"><a href="${esc(url)}" style="color:#0f172a;font-weight:700">${esc(displayName(r.name))}</a>`
          + `<br><span style="color:#475569;font-size:13px">${esc(r.address || r.city)} &middot; ${r.miles.toFixed(1)} mi</span>`
          + `<br><span style="font-size:14px">${esc(what)}, ${esc(when)}.${found ? ` ${esc(found)}.` : ''}</span></td></tr>`,
      };
    });
    const more = entries.length - shown.length;
    textParts.push(`${head}:\n${lines.map(l => l.text).join('\n')}${more > 0 ? `\n- and ${more} more` : ''}`);
    htmlParts.push(`<p style="margin:18px 0 4px;font-weight:700">${esc(head)}</p><table style="border-collapse:collapse">${lines.map(l => l.html).join('')}</table>`
      + (more > 0 ? `<p style="color:#475569;font-size:13px">and ${more} more</p>` : ''));
  }
  const manage = manageUrl(token);
  const why = `You get this weekly email because you asked DineScores to tell ${email} about new closures and low grades near an address. We only write when there is something to report.`;
  return {
    to: email,
    from: { address: ALERT_FROM, name: 'DineScores alerts' },
    reply_to: ALERT_REPLY_TO,
    subject,
    text: `New health inspection reports from the last week:\n\n${textParts.join('\n\n')}\n\n${why}\nChange or stop it: ${manage}\n\n${FOOT}\n`,
    html: '<div style="font-family:system-ui,-apple-system,Segoe UI,sans-serif;font-size:15px;line-height:1.5;color:#0f172a;max-width:560px">'
      + '<p>New health inspection reports from the last week:</p>' + htmlParts.join('')
      + `<p style="font-size:13px;color:#475569;margin-top:18px">${esc(why)} <a href="${esc(manage)}" style="color:#0f172a;font-weight:700">Change or stop it</a>.</p>`
      + `<p style="font-size:12px;color:#475569">${esc(FOOT)}</p></div>`,
    headers: {
      'List-Unsubscribe': `<${unsubscribeUrl(token)}>`,
      'List-Unsubscribe-Post': 'List-Unsubscribe=One-Click',
    },
  };
}

async function claimArea(db, area, iso) {
  const res = await db.prepare('UPDATE alert_areas SET last_sent_at = ? WHERE id = ? AND last_sent_at IS ?')
    .bind(iso, area.id, area.last_sent_at).run();
  return Number(res?.meta?.changes ?? 0) > 0;
}

async function releaseArea(db, area) {
  await db.prepare('UPDATE alert_areas SET last_sent_at = ? WHERE id = ?').bind(area.last_sent_at, area.id).run();
}

/**
 * Send the weekly area e-mails due: one e-mail per address, at most `batch`
 * a call. An area with nothing new moves its week on without an e-mail.
 * Returns counts only.
 */
export async function dispatchAreas(env, db, { fetchImpl = fetch, now = new Date(), batch = DISPATCH_BATCH } = {}) {
  const iso = now.toISOString();
  const max = Number(env.ALERT_EMAIL_DAILY_MAX) > 0 ? Number(env.ALERT_EMAIL_DAILY_MAX) : ALERT_EMAIL_DAILY_MAX;
  const counts = { area_addresses: 0, area_sent: 0, area_quiet: 0, area_failed: 0, area_capped: false, area_remaining: 0 };
  const due = await readDueAreas(db, now);
  if (!due.length) return counts;
  const floor = new Date(now.getTime() - AREA_MAX_WINDOW_MS).toISOString();
  const sinceOf = a => (a.last_sent_at && a.last_sent_at > floor ? a.last_sent_at : floor);
  const earliest = due.flatMap(g => g.areas).map(sinceOf).sort()[0];
  const rows = await readLowsSince(db, earliest);
  let done = 0;
  for (const group of due) {
    if (done >= batch) {
      counts.area_remaining += 1;
      continue;
    }
    const claimed = [];
    for (const area of group.areas) {
      const entries = areaEntries(rows, area, sinceOf(area));
      if (!(await claimArea(db, area, iso))) continue;
      if (entries.length) claimed.push({ area, entries });
      else counts.area_quiet += 1;
    }
    if (!claimed.length) continue;
    done += 1;
    counts.area_addresses += 1;
    if (!(env.ALERT_EMAIL_TOKEN || env.CONTACT_EMAIL_TOKEN)) {
      for (const c of claimed) await releaseArea(db, c.area);
      break;
    }
    if (!(await takeDailySlot(db, 'alert', max, now))) {
      counts.area_capped = true;
      counts.area_remaining += 1;
      for (const c of claimed) await releaseArea(db, c.area);
      break;
    }
    const { result } = await sendEmail(env, buildAreaEmail({ email: group.email, token: group.token, groups: claimed }), fetchImpl);
    if (result === 'sent') counts.area_sent += 1;
    else if (result === 'gone') await dropAddress(db, group.aid);
    else {
      counts.area_failed += 1;
      await returnDailySlot(db, 'alert', now);
      for (const c of claimed) await releaseArea(db, c.area);
      if (result === 'limited') {
        counts.area_capped = true;
        break;
      }
    }
  }
  return counts;
}
