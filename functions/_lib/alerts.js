/**
 * Grade alerts (owner's ask, 2026-12-22): a visitor follows a restaurant and
 * gets an e-mail when its grade changes. The rules and the D1 work behind
 * POST /api/alerts/follow, /api/alerts/manage, /api/alerts/unsubscribe and
 * /api/alerts/dispatch, and the /alerts/ page (scripts/seo/build_seo.mjs).
 *
 * - Double opt-in: a follow starts 'pending' and nothing is sent about it
 *   until the address's owner opens the confirmation e-mail's link and presses
 *   Confirm on /alerts/ (a button, not the link itself: mail scanners open
 *   links). A browser that has confirmed keeps its alerts link
 *   (localStorage) and follows more places at once with it.
 * - One secret per address (alert_addresses.token, 32 random bytes): the
 *   links in our e-mails carry it in the URL fragment of /alerts/, which no
 *   server, log or analytics tag sees; only List-Unsubscribe's one-click URL
 *   carries it in a query string, as RFC 8058 needs.
 * - Stopping deletes: "Stop" deletes that follow, "Stop all" and the
 *   one-click unsubscribe delete the address and every follow. A bounce or a
 *   suppressed address is deleted the same way.
 * - Brakes: a post from another site's page is refused (crossSite), a
 *   honeypot, per-client rate limits, MAX_FOLLOWS a address, at most
 *   CONFIRM_PER_ADDRESS confirmation e-mails an address a day and
 *   CONFIRM_DAILY_MAX in all, ALERT_EMAIL_DAILY_MAX grade e-mails a day.
 *   Unconfirmed addresses and follows are deleted after PENDING_KEEP_DAYS.
 * - The repository is public: nothing here logs an address, a token or a
 *   restaurant; a failed send logs only its HTTP status and error codes.
 *
 * Sent with Cloudflare Email Sending's REST API and the contact form's token
 * (CONTACT_EMAIL_TOKEN, or ALERT_EMAIL_TOKEN), from alerts@dinescores.com.
 * Pure apart from the functions that take a db or fetch;
 * tests/test_alerts.mjs.
 */
import { SITE, displayName, restaurantPath } from './seo.js';
import { GRADE_LABELS } from '../../src/gradeLabels.js';
import { findingTitle } from '../../src/findingText.js';
import { formatInspectionDate } from '../../src/datePrecision.js';

export const ALERT_FROM = 'alerts@dinescores.com';
export const ALERT_REPLY_TO = 'contact@dinescores.com';
export const MAX_FOLLOWS = 50;
export const CONFIRM_PER_ADDRESS = 3;
export const CONFIRM_RESEND_MINUTES = 10;
export const CONFIRM_DAILY_MAX = 300;
export const ALERT_EMAIL_DAILY_MAX = 300;
export const SENDER_DAILY_MAX = 20;
export const PENDING_KEEP_DAYS = 7;
export const DISPATCH_BATCH = 25;
const DEFAULT_ACCOUNT_ID = '884f2ca4201285b9ea9c1cca3b5ee0bb';
const API = 'https://api.cloudflare.com/client/v4';
const ID_RE = /^[a-f0-9]{16}$/;
export const TOKEN_RE = /^[a-f0-9]{64}$/;
const EMAIL_RE = /^[^\s@<>()",;:\\[\]]+@[^\s@<>()",;:\\[\]]+\.[a-z]{2,}$/i;

export const ALERT_TABLE_SQL = [
  `CREATE TABLE IF NOT EXISTS alert_addresses (
  id TEXT PRIMARY KEY,
  email TEXT NOT NULL UNIQUE,
  token TEXT NOT NULL UNIQUE,
  created_at TEXT NOT NULL,
  confirmed_at TEXT,
  confirm_day TEXT,
  confirm_sends INTEGER NOT NULL DEFAULT 0,
  confirm_last_at TEXT
)`,
  `CREATE TABLE IF NOT EXISTS alert_follows (
  id TEXT PRIMARY KEY,
  address_id TEXT NOT NULL,
  restaurant_id TEXT NOT NULL,
  status TEXT NOT NULL,
  created_at TEXT NOT NULL,
  last_grade TEXT,
  last_date TEXT,
  notified_at TEXT,
  UNIQUE (address_id, restaurant_id)
)`,
  'CREATE INDEX IF NOT EXISTS idx_alert_follows_status ON alert_follows(status, address_id)',
  // Area alerts (functions/_lib/alert_areas.js): a point rounded to about a
  // block (never the address typed), a radius, the town for the e-mail.
  `CREATE TABLE IF NOT EXISTS alert_areas (
  id TEXT PRIMARY KEY,
  address_id TEXT NOT NULL,
  lat REAL NOT NULL,
  lng REAL NOT NULL,
  radius_mi REAL NOT NULL,
  place TEXT,
  status TEXT NOT NULL,
  created_at TEXT NOT NULL,
  last_sent_at TEXT
)`,
  'CREATE INDEX IF NOT EXISTS idx_alert_areas_address ON alert_areas(address_id)',
  'CREATE INDEX IF NOT EXISTS idx_alert_areas_status ON alert_areas(status, address_id)',
  `CREATE TABLE IF NOT EXISTS alert_sends (
  day TEXT NOT NULL,
  kind TEXT NOT NULL,
  sent INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (day, kind)
)`,
];

const GRADES = ['A', 'B', 'C', 'F'];

export function normalizeEmail(raw) {
  const email = String(raw ?? '').trim().toLowerCase();
  if (!email || email.length > 254 || !EMAIL_RE.test(email)) return null;
  return email;
}

/** 'jo***@gmail.com': enough to recognise one's own address on a page. */
export function maskEmail(email) {
  const [user, domain] = String(email || '').split('@');
  if (!user || !domain) return '';
  return `${user.slice(0, Math.min(2, user.length - 1) || 1)}***@${domain}`;
}

function hex(bytes) {
  return [...bytes].map(b => b.toString(16).padStart(2, '0')).join('');
}

export function newToken() {
  return hex(crypto.getRandomValues(new Uint8Array(32)));
}

export function newId() {
  return hex(crypto.getRandomValues(new Uint8Array(12)));
}

/** The follow form's fields: { ok, email, restaurant, token } or { ok: false, field, error }. */
export function validateFollow(fields = {}) {
  if (String(fields.website || '').trim()) return { ok: true, spam: true };
  const email = normalizeEmail(fields.email);
  if (!email) return { ok: false, field: 'email', error: 'Please enter a valid email address.' };
  const restaurant = String(fields.restaurant || '').trim().toLowerCase();
  if (!ID_RE.test(restaurant)) return { ok: false, field: 'restaurant', error: 'That restaurant could not be found.' };
  const token = TOKEN_RE.test(String(fields.t || '')) ? String(fields.t) : null;
  return { ok: true, email, restaurant, token };
}

const isMissingTable = err => /no such table/i.test(String(err && err.message || err));

/** Run `fn`; if an alert table is missing, create them and run it again. */
export async function withTables(db, fn) {
  try {
    return await fn();
  } catch (err) {
    if (!isMissingTable(err)) throw err;
    for (const sql of ALERT_TABLE_SQL) await db.prepare(sql).run();
    return fn();
  }
}

/**
 * Count one more e-mail of `kind` for the UTC day, unless the day already
 * holds `max`: true when there was room. One statement, so two requests at
 * once cannot both take the last place.
 */
export async function takeDailySlot(db, kind, max, now = new Date()) {
  const day = now.toISOString().slice(0, 10);
  const res = await db.prepare(
    `INSERT INTO alert_sends (day, kind, sent) VALUES (?, ?, 1)
       ON CONFLICT(day, kind) DO UPDATE SET sent = sent + 1 WHERE sent < ?`
  ).bind(day, kind, max).run();
  return Number(res?.meta?.changes ?? 0) > 0;
}

/** Give back a slot taken for an e-mail that was not sent. */
export async function returnDailySlot(db, kind, now = new Date()) {
  await db.prepare('UPDATE alert_sends SET sent = sent - 1 WHERE day = ? AND kind = ? AND sent > 0')
    .bind(now.toISOString().slice(0, 10), kind).run();
}

async function cleanup(db, now) {
  const cutoff = new Date(now.getTime() - PENDING_KEEP_DAYS * 86400000).toISOString();
  await db.batch([
    db.prepare(`DELETE FROM alert_follows WHERE address_id IN
      (SELECT id FROM alert_addresses WHERE confirmed_at IS NULL AND created_at < ?)`).bind(cutoff),
    db.prepare(`DELETE FROM alert_areas WHERE address_id IN
      (SELECT id FROM alert_addresses WHERE confirmed_at IS NULL AND created_at < ?)`).bind(cutoff),
    db.prepare('DELETE FROM alert_addresses WHERE confirmed_at IS NULL AND created_at < ?').bind(cutoff),
    db.prepare("DELETE FROM alert_follows WHERE status = 'pending' AND created_at < ?").bind(cutoff),
    db.prepare("DELETE FROM alert_areas WHERE status = 'pending' AND created_at < ?").bind(cutoff),
  ]);
}

/** Clear old unconfirmed requests, then the address row for `email` (made if new). */
export async function addressFor(db, email, now = new Date()) {
  await cleanup(db, now);
  await db.prepare(
    `INSERT INTO alert_addresses (id, email, token, created_at) VALUES (?, ?, ?, ?)
       ON CONFLICT(email) DO NOTHING`
  ).bind(newId(), email, newToken(), now.toISOString()).run();
  const address = await db.prepare('SELECT * FROM alert_addresses WHERE email = ?').bind(email).first();
  if (!address) throw new Error('address not stored');
  return address;
}

export async function readRestaurant(db, id) {
  return db.prepare(
    'SELECT id, name, address, city, state, vetted_grade, inspection_date FROM restaurants WHERE id = ?'
  ).bind(id).first();
}

/**
 * Add a follow. Returns { status, restaurant, address, confirm }:
 *   'not_found'  no such restaurant
 *   'limit'      the address already follows MAX_FOLLOWS places
 *   'active'     the browser presented this address's token: on at once
 *   'pending'    waiting for the address to confirm; `confirm` is the list
 *                of places to put in a confirmation e-mail, or null when
 *                none should be sent now (one went out in the last
 *                CONFIRM_RESEND_MINUTES, or the address's daily share is used)
 */
export async function addFollow(db, { email, restaurantId, token = null, now = new Date() }) {
  const restaurant = await readRestaurant(db, restaurantId);
  if (!restaurant) return { status: 'not_found' };
  const iso = now.toISOString();
  const address = await addressFor(db, email, now);
  const already = await db.prepare(
    'SELECT status FROM alert_follows WHERE address_id = ? AND restaurant_id = ?'
  ).bind(address.id, restaurantId).first();
  if (!already) {
    const { n } = await db.prepare('SELECT COUNT(*) AS n FROM alert_follows WHERE address_id = ?')
      .bind(address.id).first();
    if (Number(n) >= MAX_FOLLOWS) return { status: 'limit', restaurant, address };
  }
  const trusted = !!(token && address.confirmed_at && token === address.token);
  if (already && already.status === 'active') {
    if (trusted) return { status: 'active', restaurant, address, confirm: null };
    // Followed already, from another browser or by someone else: the answer
    // says nothing about it, and the address's owner gets its alerts link.
    return confirmDecision(db, address, now, { status: 'pending', restaurant, address, reminder: true });
  }
  const status = trusted ? 'active' : 'pending';
  await db.prepare(
    `INSERT INTO alert_follows (id, address_id, restaurant_id, status, created_at, last_grade, last_date)
       VALUES (?, ?, ?, ?, ?, ?, ?)
       ON CONFLICT(address_id, restaurant_id) DO UPDATE SET status = excluded.status,
         created_at = excluded.created_at, last_grade = excluded.last_grade, last_date = excluded.last_date`
  ).bind(newId(), address.id, restaurantId, status, iso,
    GRADES.includes(restaurant.vetted_grade) ? restaurant.vetted_grade : null, restaurant.inspection_date || null).run();
  if (trusted) return { status: 'active', restaurant, address, confirm: null };
  return confirmDecision(db, address, now, { status: 'pending', restaurant, address });
}

/**
 * Whether to send the address a confirmation (or, `reminder`, its alerts
 * link) now: not when one went out in the last CONFIRM_RESEND_MINUTES or the
 * address has had CONFIRM_PER_ADDRESS today. `confirm` is the places waiting
 * (an empty list for a reminder), or null for no e-mail.
 */
export async function confirmDecision(db, address, now, result) {
  const iso = now.toISOString();
  const day = iso.slice(0, 10);
  const sendsToday = address.confirm_day === day ? Number(address.confirm_sends) || 0 : 0;
  const recent = address.confirm_last_at
    && now.getTime() - Date.parse(address.confirm_last_at) < CONFIRM_RESEND_MINUTES * 60000;
  if (recent || sendsToday >= CONFIRM_PER_ADDRESS) return { ...result, confirm: null };
  const { results } = await db.prepare(
    `SELECT r.id, r.name, r.city, r.state FROM alert_follows f JOIN restaurants r ON r.id = f.restaurant_id
      WHERE f.address_id = ? AND f.status = 'pending' ORDER BY f.created_at DESC LIMIT ${MAX_FOLLOWS}`
  ).bind(address.id).all();
  const areas = await db.prepare(
    `SELECT radius_mi, place FROM alert_areas WHERE address_id = ? AND status = 'pending'
      ORDER BY created_at DESC LIMIT 10`
  ).bind(address.id).all();
  await db.prepare(
    'UPDATE alert_addresses SET confirm_day = ?, confirm_sends = ?, confirm_last_at = ? WHERE id = ?'
  ).bind(day, sendsToday + 1, iso, address.id).run();
  return { ...result, confirm: results || [], areas: areas.results || [] };
}

export async function addressByToken(db, token) {
  if (!TOKEN_RE.test(String(token || ''))) return null;
  return db.prepare('SELECT * FROM alert_addresses WHERE token = ?').bind(token).first();
}

export async function listFollows(db, addressId) {
  const { results } = await db.prepare(
    `SELECT f.id, f.status, f.created_at, f.last_grade, r.id AS restaurant_id, r.name, r.address,
            r.city, r.state, r.vetted_grade, r.inspection_date
       FROM alert_follows f JOIN restaurants r ON r.id = f.restaurant_id
      WHERE f.address_id = ? ORDER BY f.created_at DESC LIMIT ${MAX_FOLLOWS}`
  ).bind(addressId).all();
  return (results || []).map(r => ({
    id: r.id,
    status: r.status,
    restaurant: r.restaurant_id,
    name: displayName(r.name),
    place: [r.address, r.city, r.state].filter(Boolean).join(', '),
    grade: GRADES.includes(r.vetted_grade) ? r.vetted_grade : null,
    inspected: r.inspection_date || null,
    path: restaurantPath(r.restaurant_id, r.name),
  }));
}

/** Confirm the address: every pending follow starts from the grade it has now. */
export async function confirmAddress(db, address, now = new Date()) {
  const iso = now.toISOString();
  await db.batch([
    db.prepare('UPDATE alert_addresses SET confirmed_at = COALESCE(confirmed_at, ?) WHERE id = ?').bind(iso, address.id),
    db.prepare(
      `UPDATE alert_follows SET status = 'active',
         last_grade = (SELECT vetted_grade FROM restaurants WHERE restaurants.id = alert_follows.restaurant_id),
         last_date = (SELECT inspection_date FROM restaurants WHERE restaurants.id = alert_follows.restaurant_id)
       WHERE address_id = ? AND status = 'pending'`
    ).bind(address.id),
    // the first weekly e-mail covers the week before: due at the next run
    db.prepare(`UPDATE alert_areas SET status = 'active', last_sent_at = ?
       WHERE address_id = ? AND status = 'pending'`)
      .bind(new Date(now.getTime() - 7 * 86400000).toISOString(), address.id),
  ]);
}

export async function stopFollow(db, addressId, followId) {
  const res = await db.prepare('DELETE FROM alert_follows WHERE id = ? AND address_id = ?').bind(followId, addressId).run();
  return Number(res?.meta?.changes ?? 0) > 0;
}

/** Delete the address and every follow: "Stop all", one-click unsubscribe, a bounce. */
export async function dropAddress(db, addressId) {
  await db.batch([
    db.prepare('DELETE FROM alert_follows WHERE address_id = ?').bind(addressId),
    db.prepare('DELETE FROM alert_areas WHERE address_id = ?').bind(addressId),
    db.prepare('DELETE FROM alert_addresses WHERE id = ?').bind(addressId),
  ]);
}

// ── e-mail ───────────────────────────────────────────────────────────────

function esc(s) {
  return String(s ?? '').replace(/[&<>"']/g, c => ({
    '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;',
  }[c]));
}

const gradeWord = g => (GRADES.includes(g) ? `${g} (${GRADE_LABELS[g]})` : 'unrated');
export const manageUrl = token => `${SITE}/alerts/#t=${token}`;
export const confirmUrl = token => `${SITE}/alerts/#confirm=${token}`;
export const unsubscribeUrl = token => `${SITE}/api/alerts/unsubscribe?t=${token}`;

const FOOT_TEXT = 'DineScores shows restaurant grades from official health department inspection records. Not affiliated with any health department.';

function wrapHtml(inner) {
  return '<div style="font-family:system-ui,-apple-system,Segoe UI,sans-serif;font-size:15px;line-height:1.55;color:#0f172a;max-width:560px">'
    + inner + `<p style="font-size:12px;color:#475569;margin-top:24px">${esc(FOOT_TEXT)}</p></div>`;
}

const placeLine = p => [p.city, p.state].filter(Boolean).join(', ');

/** The confirmation e-mail: the places waiting and the one link that confirms them. */
export const areaLine = a => `everything within ${radiusText(a.radius_mi)} of ${a.place || 'the address you gave'}`;

export function radiusText(mi) {
  const n = Number(mi);
  return n === 0.5 ? 'half a mile' : n === 1 ? '1 mile' : `${n} miles`;
}

export function buildConfirmEmail({ email, token, places, areas = [], already = null }) {
  const list = (places || []).slice(0, MAX_FOLLOWS);
  if (!list.length && !areas.length && already) {
    const name = displayName(already.name);
    const manage = manageUrl(token);
    return {
      to: email,
      from: { address: ALERT_FROM, name: 'DineScores alerts' },
      reply_to: ALERT_REPLY_TO,
      subject: 'Your DineScores grade alerts',
      text: `Someone (we hope you) asked to follow ${name} with ${email}. This address already gets those alerts.\n\n`
        + `To see or stop your alerts, or to follow more places from this browser without confirming each one, open:\n${manage}\n\n`
        + "If that wasn't you, you can ignore this email.\n\n" + FOOT_TEXT + '\n',
      html: wrapHtml(`<p>Someone (we hope you) asked to follow <b>${esc(name)}</b> with ${esc(email)}. This address already gets those alerts.</p>`
        + `<p><a href="${esc(manage)}" style="color:#0f172a;font-weight:700">See or stop your alerts</a>, or open it to follow more places from this browser without confirming each one.</p>`
        + "<p>If that wasn't you, you can ignore this email.</p>"),
    };
  }
  const names = list.map(p => `${displayName(p.name)}${placeLine(p) ? `, ${placeLine(p)}` : ''}`);
  const zones = (areas || []).map(areaLine);
  const one = names.length === 1 && !zones.length;
  const subject = one ? `Confirm grade alerts for ${displayName(list[0].name)}`
    : !names.length && zones.length ? 'Confirm your weekly DineScores area alert' : 'Confirm your DineScores grade alerts';
  const link = confirmUrl(token);
  const text = `Someone (we hope you) asked DineScores to email ${email}:\n\n`
    + names.map(n => `- when the health inspection grade changes for ${n}`).join('\n')
    + (names.length && zones.length ? '\n' : '')
    + zones.map(z => `- once a week, about new closures and C or F grades at ${z}`).join('\n')
    + `\n\nTo start these alerts, open this link and press Confirm:\n${link}\n\n`
    + "If you didn't ask for this, ignore this email: nothing else will be sent, and the request is deleted in a week.\n\n"
    + FOOT_TEXT + '\n';
  const html = wrapHtml(
    `<p>Someone (we hope you) asked DineScores to email <b>${esc(email)}</b>:</p>`
    + `<ul>${names.map(n => `<li>when the health inspection grade changes for ${esc(n)}</li>`).join('')}`
    + `${zones.map(z => `<li>once a week, about new closures and C or F grades at ${esc(z)}</li>`).join('')}</ul>`
    + `<p><a href="${esc(link)}" style="display:inline-block;background:#0f172a;color:#ffffff;text-decoration:none;font-weight:700;padding:12px 20px;border-radius:999px">Confirm alerts</a></p>`
    + "<p>If you didn't ask for this, ignore this email: nothing else will be sent, and the request is deleted in a week.</p>");
  return {
    to: email,
    from: { address: ALERT_FROM, name: 'DineScores alerts' },
    reply_to: ALERT_REPLY_TO,
    subject, text, html,
  };
}

function findings(summaries, max = 3) {
  let list = [];
  try {
    list = typeof summaries === 'string' ? JSON.parse(summaries || '[]') : (summaries || []);
  } catch {
    list = [];
  }
  const out = [];
  for (const s of Array.isArray(list) ? list : []) {
    const t = findingTitle(s);
    if (t && !out.includes(t)) out.push(t);
    if (out.length >= max) break;
  }
  return out;
}

/**
 * One e-mail for an address with every change found for it in this run:
 * changes = [{ id, name, address, city, state, oldGrade, newGrade, date,
 * source, summaries }].
 */
export function buildAlertEmail({ email, token, changes }) {
  const list = changes || [];
  const first = list[0];
  const subject = list.length === 1
    ? `${displayName(first.name)} is now graded ${first.newGrade} (was ${first.oldGrade || 'unrated'})`
    : `Grade changes at ${list.length} places you follow`;
  const blocks = list.map(c => {
    const name = displayName(c.name);
    const url = `${SITE}${restaurantPath(c.id, c.name)}`;
    const where = [c.address, placeLine(c)].filter(Boolean).join(', ');
    const when = c.date ? formatInspectionDate(c.date, c.source) : '';
    const found = findings(c.summaries);
    const up = GRADES.indexOf(c.newGrade) < GRADES.indexOf(c.oldGrade);
    return {
      text: `${name}${where ? `, ${where}` : ''}\n`
        + `Now ${gradeWord(c.newGrade)}, was ${gradeWord(c.oldGrade)}.${when ? ` Latest inspection ${when}${c.source ? ` by ${c.source}` : ''}.` : ''}\n`
        + (found.length && !up ? `What the inspector found: ${found.join('; ')}.\n` : '')
        + `Details: ${url}\n`,
      html: `<div style="border-top:1px solid #e2e8f0;padding:12px 0">`
        + `<p style="margin:0;font-size:17px;font-weight:700"><a href="${esc(url)}" style="color:#0f172a">${esc(name)}</a></p>`
        + (where ? `<p style="margin:2px 0;color:#475569;font-size:13px">${esc(where)}</p>` : '')
        + `<p style="margin:6px 0">Now <b>${esc(gradeWord(c.newGrade))}</b>, was ${esc(gradeWord(c.oldGrade))}.${when ? ` Latest inspection ${esc(when)}${c.source ? ` by ${esc(c.source)}` : ''}.` : ''}</p>`
        + (found.length && !up ? `<p style="margin:6px 0">What the inspector found:</p><ul style="margin:0 0 6px">${found.map(f => `<li>${esc(f)}</li>`).join('')}</ul>` : '')
        + `<p style="margin:6px 0"><a href="${esc(url)}" style="color:#0f172a;font-weight:700">See the inspection and the official report</a></p></div>`,
    };
  });
  const manage = manageUrl(token);
  const why = `You get this because you asked DineScores to email ${email} when these grades change.`;
  const text = blocks.map(b => b.text).join('\n')
    + `\n${why}\nFollow more places, or stop these alerts: ${manage}\n\n${FOOT_TEXT}\n`;
  const html = wrapHtml(blocks.map(b => b.html).join('')
    + `<p style="font-size:13px;color:#475569;margin-top:18px">${esc(why)} <a href="${esc(manage)}" style="color:#0f172a;font-weight:700">Manage or stop your alerts</a>.</p>`);
  return {
    to: email,
    from: { address: ALERT_FROM, name: 'DineScores alerts' },
    reply_to: ALERT_REPLY_TO,
    subject, text, html,
    headers: {
      'List-Unsubscribe': `<${unsubscribeUrl(token)}>`,
      'List-Unsubscribe-Post': 'List-Unsubscribe=One-Click',
    },
  };
}

/**
 * Send one e-mail. Returns { result, status } where result is 'sent', 'off'
 * (no token), 'gone' (a permanent bounce or a suppressed address: delete
 * it), 'limited' (Cloudflare's daily or rate limit: try later) or 'failed'.
 * Logs only the HTTP status and error codes.
 */
export async function sendEmail(env, mail, fetchImpl = fetch) {
  const token = env && (env.ALERT_EMAIL_TOKEN || env.CONTACT_EMAIL_TOKEN);
  if (!token) return { result: 'off' };
  const account = env.CF_ACCOUNT_ID || DEFAULT_ACCOUNT_ID;
  try {
    const res = await fetchImpl(`${API}/accounts/${account}/email/sending/send`, {
      method: 'POST',
      headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
      body: JSON.stringify(mail),
    });
    let data = null;
    try { data = await res.json(); } catch { /* no body */ }
    if (res.ok) {
      const bounced = data && data.result && Array.isArray(data.result.permanent_bounces)
        && data.result.permanent_bounces.length > 0;
      const dropped = data && data.result && Array.isArray(data.result.suppressed_recipients)
        && data.result.suppressed_recipients.length > 0;
      return { result: bounced || dropped ? 'gone' : 'sent', status: res.status };
    }
    const errors = (data && data.errors) || [];
    const codes = errors.map(e => e && e.code).filter(Boolean).join(',');
    console.warn(`alert e-mail not sent: HTTP ${res.status}${codes ? ` (${codes})` : ''}`);
    if (res.status === 429) return { result: 'limited', status: res.status };
    if (res.status === 400 && errors.some(e => /suppress/i.test(String(e && e.message)))) {
      return { result: 'gone', status: res.status };
    }
    return { result: 'failed', status: res.status };
  } catch (err) {
    console.warn(`alert e-mail not sent: ${err && err.name ? err.name : 'error'}`);
    return { result: 'failed' };
  }
}

// ── the sender ───────────────────────────────────────────────────────────

/** Confirmed follows whose place's letter is not the one last told, grouped by address. */
export async function readChanges(db, limit = 500) {
  const { results } = await db.prepare(
    `SELECT f.id AS fid, f.last_grade, f.last_date, a.id AS aid, a.email, a.token,
            r.id, r.name, r.address, r.city, r.state, r.vetted_grade, r.inspection_date,
            r.summaries, r.source
       FROM alert_follows f
       JOIN alert_addresses a ON a.id = f.address_id
       JOIN restaurants r ON r.id = f.restaurant_id
      WHERE f.status = 'active' AND a.confirmed_at IS NOT NULL
        AND r.vetted_grade IN ('A', 'B', 'C', 'F') AND r.vetted_grade IS NOT f.last_grade
      ORDER BY a.id LIMIT ${Number(limit) | 0}`
  ).all();
  const byAddress = new Map();
  for (const row of results || []) {
    if (!byAddress.has(row.aid)) byAddress.set(row.aid, { aid: row.aid, email: row.email, token: row.token, rows: [] });
    byAddress.get(row.aid).rows.push(row);
  }
  return [...byAddress.values()];
}

/**
 * Take the change before sending: only the call whose UPDATE finds the old
 * letter still there sends, so two dispatches at once never e-mail twice.
 */
async function claim(db, row, iso) {
  const res = await db.prepare(
    `UPDATE alert_follows SET last_grade = ?, last_date = ?, notified_at = ?
      WHERE id = ? AND last_grade IS ? AND status = 'active'`
  ).bind(row.vetted_grade, row.inspection_date || null, iso, row.fid, row.last_grade).run();
  return Number(res?.meta?.changes ?? 0) > 0;
}

async function release(db, row) {
  await db.prepare('UPDATE alert_follows SET last_grade = ?, last_date = ?, notified_at = NULL WHERE id = ?')
    .bind(row.last_grade, row.last_date, row.fid).run();
}

/**
 * Send the grade-change e-mails due: one e-mail per address, at most
 * `batch` addresses a call. A follow with no letter on record (the place had
 * none when followed) takes the letter it has now without an e-mail.
 * Returns counts only.
 */
export async function dispatchAlerts(env, db, { fetchImpl = fetch, now = new Date(), batch = DISPATCH_BATCH } = {}) {
  const iso = now.toISOString();
  const max = Number(env.ALERT_EMAIL_DAILY_MAX) > 0 ? Number(env.ALERT_EMAIL_DAILY_MAX) : ALERT_EMAIL_DAILY_MAX;
  const counts = { addresses: 0, sent: 0, changes: 0, silent: 0, gone: 0, failed: 0, capped: false, off: false, remaining: 0 };
  const due = await readChanges(db);
  let done = 0;
  for (const group of due) {
    if (done >= batch) {
      counts.remaining += 1;
      continue;
    }
    const claimed = [];
    for (const row of group.rows) {
      if (!GRADES.includes(row.last_grade)) {
        if (await claim(db, row, iso)) counts.silent += 1;
        continue;
      }
      if (await claim(db, row, iso)) claimed.push(row);
    }
    if (!claimed.length) continue;
    done += 1;
    counts.addresses += 1;
    if (!(env.ALERT_EMAIL_TOKEN || env.CONTACT_EMAIL_TOKEN)) {
      counts.off = true;
      for (const row of claimed) await release(db, row);
      break;
    }
    if (!(await takeDailySlot(db, 'alert', max, now))) {
      counts.capped = true;
      for (const row of claimed) await release(db, row);
      counts.remaining += 1;
      break;
    }
    const mail = buildAlertEmail({
      email: group.email,
      token: group.token,
      changes: claimed.map(r => ({
        id: r.id, name: r.name, address: r.address, city: r.city, state: r.state,
        oldGrade: r.last_grade, newGrade: r.vetted_grade, date: r.inspection_date,
        source: r.source, summaries: r.summaries,
      })),
    });
    const { result } = await sendEmail(env, mail, fetchImpl);
    if (result === 'sent') {
      counts.sent += 1;
      counts.changes += claimed.length;
    } else if (result === 'gone') {
      counts.gone += 1;
      await dropAddress(db, group.aid);
    } else {
      counts.failed += 1;
      await returnDailySlot(db, 'alert', now);
      for (const row of claimed) await release(db, row);
      if (result === 'limited') {
        counts.capped = true;
        break;
      }
    }
  }
  return counts;
}
