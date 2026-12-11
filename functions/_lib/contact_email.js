/**
 * A copy of each contact-form message, by e-mail, to the site's inbox
 * (owner's ask, 2026-12-10: "direct them to contactform@dinescores.com so I
 * have visibility"; that address forwards through Cloudflare Email Routing).
 *
 * Sent with Cloudflare Email Sending's REST API, because a Pages Function has
 * no send_email binding. It runs only when the Pages secret
 * CONTACT_EMAIL_TOKEN (an API token with "Email Sending: Edit") is set, and
 * only after the message is stored in D1: the stored row is the record, the
 * e-mail a notice. A failure is logged as a status code and never reaches
 * the sender, whose message is already saved.
 *
 * Variables (all optional but the token): CONTACT_EMAIL_TO (default
 * contactform@dinescores.com), CONTACT_EMAIL_FROM (default
 * contact-form@dinescores.com, a domain onboarded to Email Sending),
 * CF_ACCOUNT_ID, CONTACT_EMAIL_DAILY_MAX (default 100 a UTC day; past it
 * messages are only stored).
 *
 * The repository is public: nothing here logs a message, an address or a
 * link. Pure apart from `sendContactEmail`'s fetch; tests/test_contact.mjs.
 */
import { CONTACT_TOPICS } from './contact.js';

export const CONTACT_EMAIL_TO = 'contactform@dinescores.com';
export const CONTACT_EMAIL_FROM = 'contact-form@dinescores.com';
export const CONTACT_EMAIL_DAILY_MAX = 100;
// The DineScores Cloudflare account (not a secret: it is in every dashboard URL).
const DEFAULT_ACCOUNT_ID = '884f2ca4201285b9ea9c1cca3b5ee0bb';
const API = 'https://api.cloudflare.com/client/v4';
const TOPIC_LABELS = Object.fromEntries(CONTACT_TOPICS);
const SIMPLE_EMAIL = /^[^\s@<>()",;:]+@[^\s@<>()",;:]+\.[^\s@<>()",;:]+$/;

function esc(s) {
  return String(s ?? '').replace(/[&<>"']/g, c => ({
    '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;',
  }[c]));
}

function oneLine(s, max) {
  const t = String(s ?? '').replace(/[\r\n\t]+/g, ' ').replace(/\s+/g, ' ').trim();
  return t.length > max ? `${t.slice(0, max - 1)}…` : t;
}

/** The e-mail for one stored message: { to, from, subject, text, html, reply_to? }. */
export function buildContactEmail(record, { id = '', created = '', to = CONTACT_EMAIL_TO, from = CONTACT_EMAIL_FROM } = {}) {
  const label = TOPIC_LABELS[record.topic] || 'Something else';
  const what = record.topic === 'grade' ? 'Grade question' : label;
  const about = record.restaurant ? `: ${oneLine(record.restaurant, 80)}` : '';
  const subject = `[DineScores] ${what}${about}`;
  const rows = [
    ['Topic', label],
    ['Restaurant', record.restaurant],
    ['Official report', record.report_url],
    ['Reply to', record.email || '(no e-mail given)'],
    ['Sent from', record.page ? `https://dinescores.com${record.page}` : ''],
    ['Received', created],
    ['Stored as', id ? `contact_messages ${id}` : ''],
  ].filter(([, v]) => v);
  const text = `${record.message}\n\n${rows.map(([k, v]) => `${k}: ${v}`).join('\n')}\n`;
  const link = v => (/^https:\/\//i.test(v) ? `<a href="${esc(v)}">${esc(v)}</a>` : esc(v));
  const html = `<div style="font-family:system-ui,sans-serif;font-size:15px;line-height:1.5;color:#0f172a">`
    + `<p style="white-space:pre-wrap;margin:0 0 16px">${esc(record.message)}</p>`
    + `<table style="border-collapse:collapse;font-size:13px;color:#475569">`
    + rows.map(([k, v]) => `<tr><td style="padding:2px 12px 2px 0;vertical-align:top"><b>${esc(k)}</b></td>`
      + `<td style="padding:2px 0">${link(v)}</td></tr>`).join('')
    + `</table></div>`;
  const mail = { to, from: { address: from, name: 'DineScores contact form' }, subject, text, html };
  if (record.email && SIMPLE_EMAIL.test(record.email)) mail.reply_to = record.email;
  return mail;
}

/**
 * Send the copy. Returns 'off' (no token), 'capped', 'sent' or 'failed';
 * never throws. `sentToday` is how many messages the day held before this one.
 */
export async function sendContactEmail(env, record, { id, created, sentToday = 0 } = {}, fetchImpl = fetch) {
  const token = env && env.CONTACT_EMAIL_TOKEN;
  if (!token) return 'off';
  const max = Number(env.CONTACT_EMAIL_DAILY_MAX) > 0 ? Number(env.CONTACT_EMAIL_DAILY_MAX) : CONTACT_EMAIL_DAILY_MAX;
  if (sentToday >= max) return 'capped';
  const account = env.CF_ACCOUNT_ID || DEFAULT_ACCOUNT_ID;
  const mail = buildContactEmail(record, {
    id, created, to: env.CONTACT_EMAIL_TO || CONTACT_EMAIL_TO, from: env.CONTACT_EMAIL_FROM || CONTACT_EMAIL_FROM,
  });
  try {
    const res = await fetchImpl(`${API}/accounts/${account}/email/sending/send`, {
      method: 'POST',
      headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
      body: JSON.stringify(mail),
    });
    if (res.ok) return 'sent';
    let codes = '';
    try {
      const data = await res.json();
      codes = (data && data.errors || []).map(e => e && e.code).filter(Boolean).join(',');
    } catch { /* no body */ }
    console.warn(`contact e-mail not sent: HTTP ${res.status}${codes ? ` (${codes})` : ''}`);
    return 'failed';
  } catch (err) {
    console.warn(`contact e-mail not sent: ${err && err.name ? err.name : 'error'}`);
    return 'failed';
  }
}
