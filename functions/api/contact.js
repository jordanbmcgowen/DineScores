/**
 * POST /api/contact: the site's contact form (/contact/, and the grade form
 * at the end of /about/). See functions/_lib/contact.js for the rules.
 *
 * Stores a message in D1 (contact_messages: what was typed and when; never
 * the sender's IP address, which is used only in memory for the rate limit).
 * Answers JSON to the page's script (Accept: application/json) and a page of
 * its own to a browser that posted the form without script.
 *
 * Abuse brakes: a per-client rate limit (CONTACT_RATE_PER_MIN, default 5) and
 * daily quota (CONTACT_SENDER_DAILY_MAX, the first CONTACT_SENDER_EMAIL_MAX
 * e-mailed), a client being an IPv4 address or an IPv6 /64; a post from
 * another site refused (a page elsewhere could make its visitors' browsers
 * fill the form); a honeypot field, a 20 KB body cap and CONTACT_DAILY_MAX
 * messages a UTC day in all. Nothing here is cached: it is a POST, and every
 * answer says no-store.
 *
 * Once stored, a copy goes by e-mail to contactform@dinescores.com when the
 * CONTACT_EMAIL_TOKEN secret is set (functions/_lib/contact_email.js), after
 * the answer, through waitUntil: a failed e-mail never fails the form.
 */
import { checkRateLimit, countToday, limitFor } from '../_lib/rate_limit.js';
import { renderPage, esc } from '../_lib/seo.js';
import {
  CONTACT_DAILY_MAX, CONTACT_KEEP_DAYS, CONTACT_SENDER_DAILY_MAX, CONTACT_SENDER_EMAIL_MAX,
  CONTACT_TABLE_SQL, sentNote, validateContact,
} from '../_lib/contact.js';
import { sendContactEmail } from '../_lib/contact_email.js';

const MAX_BODY = 20_000;

function answer(wantsJson, status, data, extraHeaders = {}) {
  const headers = { 'Cache-Control': 'no-store', ...extraHeaders };
  if (wantsJson) {
    return new Response(JSON.stringify(data), {
      status, headers: { ...headers, 'Content-Type': 'application/json; charset=utf-8' },
    });
  }
  const ok = !!data.ok;
  const body = `
<h1>${ok ? 'Message sent' : 'Your message did not send'}</h1>
<p>${esc(ok ? data.note : data.error)}</p>
<p>${ok ? '<a href="/">Back to the map</a> &middot; <a href="/about/">How grades work</a>' : '<a href="/contact/" onclick="history.back();return false">Go back to the form</a>'}</p>`;
  const html = renderPage({
    title: ok ? 'Message sent | DineScores' : 'Message not sent | DineScores',
    description: 'DineScores contact form.',
    path: '/contact/',
    body,
    noindex: true,
  });
  return new Response(html, { status, headers: { ...headers, 'Content-Type': 'text/html; charset=utf-8' } });
}

async function readFields(request) {
  const type = request.headers.get('Content-Type') || '';
  const text = await request.text();
  if (text.length > MAX_BODY) return { tooBig: true };
  if (/application\/json/i.test(type)) {
    const parsed = JSON.parse(text);
    return parsed && typeof parsed === 'object' && !Array.isArray(parsed) ? parsed : {};
  }
  if (/multipart\/form-data/i.test(type)) {
    const form = await new Response(text, { headers: { 'Content-Type': type } }).formData();
    const out = {};
    for (const [k, v] of form) if (typeof v === 'string') out[k] = v;
    return out;
  }
  return Object.fromEntries(new URLSearchParams(text));
}

function newId() {
  if (globalThis.crypto && typeof crypto.randomUUID === 'function') return crypto.randomUUID();
  return `${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 12)}`;
}

async function store(db, record, now) {
  const created = now.toISOString();
  const dayStart = `${created.slice(0, 10)}T00:00:00.000Z`;
  const cutoff = new Date(now.getTime() - CONTACT_KEEP_DAYS * 86_400_000).toISOString();
  const run = async () => {
    const row = await db.prepare('SELECT COUNT(*) AS n FROM contact_messages WHERE created_at >= ?')
      .bind(dayStart).first();
    const today = row ? Number(row.n) || 0 : 0;
    if (today >= CONTACT_DAILY_MAX) return { status: 'full' };
    const id = newId();
    await db.batch([
      db.prepare(`INSERT INTO contact_messages (id, created_at, topic, message, email, report_url, restaurant, page)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)`).bind(
        id, created, record.topic, record.message, record.email, record.report_url,
        record.restaurant, record.page,
      ),
      db.prepare('DELETE FROM contact_messages WHERE created_at < ?').bind(cutoff),
    ]);
    return { status: 'stored', id, created, today };
  };
  try {
    return await run();
  } catch (err) {
    // The table is created by a seed; if that has not loaded, make it here.
    if (!/no such table/i.test(String(err && err.message))) throw err;
    for (const sql of CONTACT_TABLE_SQL) await db.prepare(sql).run();
    return run();
  }
}

/**
 * A post another site's page sent through its visitor's browser: the browser
 * says so in Sec-Fetch-Site, or names another host in Origin. A request with
 * neither (a script, an old browser) is not refused here; the quotas apply.
 */
export function crossSite(request) {
  if (/^cross-site$/i.test(request.headers.get('Sec-Fetch-Site') || '')) return true;
  const origin = request.headers.get('Origin');
  if (!origin || origin === 'null') return false;
  try {
    return new URL(origin).host !== new URL(request.url).host;
  } catch {
    return true;
  }
}

export async function onRequest(context) {
  const { request, env } = context;
  if (request.method !== 'POST') {
    return new Response('Use the form at /contact/.', {
      status: 405, headers: { Allow: 'POST', 'Cache-Control': 'no-store' },
    });
  }
  const wantsJson = /application\/json/i.test(request.headers.get('Accept') || '')
    || /application\/json/i.test(request.headers.get('Content-Type') || '');
  if (crossSite(request)) {
    return answer(wantsJson, 403, { ok: false, error: 'Please send your message from the form on dinescores.com.' });
  }

  const limited = await checkRateLimit(request, env, {
    scope: 'contact', perMinute: limitFor(env, 'CONTACT_RATE_PER_MIN', 5), network: true,
  });
  if (limited) {
    return answer(wantsJson, 429, { ok: false, error: 'Too many messages at once. Please wait a minute and send it again.' },
      { 'Retry-After': String(limited.retryAfter) });
  }

  let fields;
  try {
    fields = await readFields(request);
  } catch {
    return answer(wantsJson, 400, { ok: false, error: 'That form could not be read. Please try again.' });
  }
  if (fields.tooBig) return answer(wantsJson, 413, { ok: false, error: 'That message is too long.' });

  const checked = validateContact(fields);
  if (!checked.ok) return answer(wantsJson, 400, { ok: false, field: checked.field, error: checked.error });
  const topic = checked.spam ? 'other' : checked.record.topic;
  const sent = { ok: true, note: sentNote(topic) };
  if (checked.spam) return answer(wantsJson, 200, sent);

  if (!env || !env.DB) {
    return answer(wantsJson, 503, { ok: false, error: 'The form is not working right now. Please try again later.' });
  }
  const fromSender = countToday(request, 'contact');
  if (fromSender > limitFor(env, 'CONTACT_SENDER_DAILY_MAX', CONTACT_SENDER_DAILY_MAX)) {
    return answer(wantsJson, 429, { ok: false, error: 'You have sent several messages today. Please send this one tomorrow.' },
      { 'Retry-After': '3600' });
  }
  try {
    const result = await store(env.DB, checked.record, new Date());
    if (result.status === 'full') {
      return answer(wantsJson, 503, { ok: false, error: 'We have had a lot of messages today. Please try again tomorrow.' },
        { 'Retry-After': '3600' });
    }
    if (fromSender <= CONTACT_SENDER_EMAIL_MAX) {
      const mailing = sendContactEmail(env, checked.record,
        { id: result.id, created: result.created, sentToday: result.today });
      if (typeof context.waitUntil === 'function') context.waitUntil(mailing);
      else await mailing;
    }
  } catch {
    return answer(wantsJson, 503, { ok: false, error: 'The form is not working right now. Please try again in a few minutes.' },
      { 'Retry-After': '120' });
  }
  return answer(wantsJson, 200, sent);
}
