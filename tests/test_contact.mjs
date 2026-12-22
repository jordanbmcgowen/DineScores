// The contact form and POST /api/contact: node tests/test_contact.mjs (no network, no D1).
import assert from 'node:assert/strict';
import vm from 'node:vm';
import {
  validateContact, contactFormHtml, CONTACT_SCRIPT, CONTACT_TOPICS, CONTACT_DAILY_MAX, CONTACT_TABLE_SQL,
  CONTACT_SENDER_DAILY_MAX, CONTACT_SENDER_EMAIL_MAX,
} from '../functions/_lib/contact.js';
import { onRequest, crossSite } from '../functions/api/contact.js';
import { buildContactEmail, sendContactEmail, CONTACT_EMAIL_TO } from '../functions/_lib/contact_email.js';
import { resetRateLimits } from '../functions/_lib/rate_limit.js';

let passed = 0;
async function test(name, fn) {
  try { await fn(); passed += 1; } catch (e) { console.error(`FAIL ${name}`); throw e; }
}

const OFFICIAL = 'https://inspections.example.gov/report?id=123';
const GRADE = { topic: 'grade', restaurant: "Joe's Grill, Dallas TX", report_url: OFFICIAL, message: 'The report cites one core item, the grade says F.' };

// A D1 stand-in: records every statement, can lack the table or be full.
function fakeDb({ missingTable = false, count = 0, failInsert = false } = {}) {
  const calls = [];
  let tableExists = !missingTable;
  const stmt = (sql, args = []) => ({
    sql, args,
    bind(...a) { return stmt(sql, a); },
    async first() {
      calls.push({ sql, args });
      if (!tableExists) throw new Error('D1_ERROR: no such table: contact_messages: SQLITE_ERROR');
      return { n: count };
    },
    async run() {
      calls.push({ sql, args });
      if (/CREATE TABLE/.test(sql)) tableExists = true;
      return { success: true };
    },
  });
  return {
    calls,
    prepare: sql => stmt(sql),
    async batch(list) {
      for (const s of list) calls.push({ sql: s.sql, args: s.args });
      if (failInsert) throw new Error('D1_ERROR: network');
      return list.map(() => ({ success: true }));
    },
  };
}

function post(body, { json = true, accept = json, ip = '203.0.113.9', type, extra = {} } = {}) {
  const headers = { 'cf-connecting-ip': ip, ...extra };
  if (accept) headers.Accept = 'application/json';
  headers['Content-Type'] = type || (json ? 'application/json' : 'application/x-www-form-urlencoded');
  return new Request('https://dinescores.com/api/contact', {
    method: 'POST', headers, body: json ? JSON.stringify(body) : new URLSearchParams(body).toString(),
  });
}

await test('a grade question needs only a message; the report link is optional', () => {
  // Owner, 2026-12-11: the grade form invites questions and comments, so
  // neither the restaurant nor the official report link is required.
  const q = validateContact({ topic: 'grade', message: 'Why does a closure count as an F?' });
  assert.equal(q.ok, true);
  assert.deepEqual(q.record, {
    topic: 'grade', message: 'Why does a closure count as an F?', email: null, report_url: null, restaurant: null, page: null,
  });
  assert.equal(validateContact({ ...GRADE, report_url: '' }).ok, true);
  assert.equal(validateContact({ ...GRADE, restaurant: ' ' }).ok, true);
  assert.equal(validateContact({ topic: 'grade', message: ' ' }).field, 'message');
  assert.equal(validateContact({ ...GRADE, report_url: 'javascript:alert(1)' }).field, 'report_url');
  assert.equal(validateContact({ ...GRADE, report_url: 'not a link' }).field, 'report_url');
  // DineScores' own page is not the department's report: it is kept as the
  // restaurant when none was given, and never refused.
  const page = 'https://dinescores.com/restaurant/joes-grill-0123456789abcdef';
  const own = validateContact({ ...GRADE, restaurant: '', report_url: page });
  assert.equal(own.ok, true);
  assert.equal(own.record.report_url, null, "DineScores' own page is not the official report");
  assert.equal(own.record.restaurant, page);
  const both = validateContact({ ...GRADE, report_url: 'https://www.dinescores.com/x' });
  assert.equal(both.record.report_url, null);
  assert.equal(both.record.restaurant, GRADE.restaurant);
  const ok = validateContact(GRADE);
  assert.equal(ok.ok, true);
  assert.deepEqual(ok.record, {
    topic: 'grade', message: GRADE.message, email: null, report_url: OFFICIAL, restaurant: GRADE.restaurant, page: null,
  });
});

await test('other topics need only a message; fields are cleaned and capped', () => {
  const r = validateContact({ topic: 'api', message: '  Can we get\r\nhigher limits?\u0007  ', email: ' dev@example.com ', page: '/developers/' });
  assert.equal(r.ok, true);
  assert.deepEqual(r.record, {
    topic: 'api', message: 'Can we get\nhigher limits?', email: 'dev@example.com', report_url: null, restaurant: null, page: '/developers/',
  });
  assert.equal(validateContact({ topic: 'nonsense', message: 'hello there' }).record.topic, 'other');
  // Any message counts, however short: "test" was refused with "Please
  // write a message." and read as a broken form (2026-12-10).
  assert.equal(validateContact({ topic: 'other', message: 'hi' }).ok, true);
  assert.equal(validateContact({ topic: 'other', message: 'test' }).record.message, 'test');
  assert.equal(validateContact({ topic: 'other', message: '   ' }).field, 'message');
  assert.equal(validateContact({ topic: 'other' }).field, 'message');
  assert.equal(validateContact({ topic: 'other', message: 'x'.repeat(4001) }).field, 'message');
  assert.equal(validateContact({ topic: 'other', message: 'hello there', email: 'nope' }).field, 'email');
  assert.equal(validateContact({ topic: 'other', message: 'hello there', page: 'https://evil.example/' }).record.page, null);
  assert.equal(validateContact({ topic: 'data', message: 'hello there', report_url: OFFICIAL }).record.report_url, OFFICIAL);
  assert.equal(validateContact({}).ok, false);
});

await test('a filled honeypot is answered as sent and stored nowhere', () => {
  assert.deepEqual(validateContact({ ...GRADE, website: 'http://spam.example' }), { ok: true, spam: true });
});

await test('the grade form asks for questions and comments; the general form lets the visitor pick', () => {
  const grade = contactFormHtml({ topic: 'grade', page: '/about/' });
  assert.ok(grade.includes('<input type="hidden" name="topic" value="grade">'));
  assert.ok(!grade.includes('<select'));
  assert.ok(!/name="report_url"[^>]*required/.test(grade), 'the report link is optional');
  assert.ok(!/name="restaurant"[^>]*required/.test(grade), 'the restaurant is optional');
  assert.match(grade, /Your question or comment/);
  assert.ok(!/wrong|cannot be investigated/i.test(grade), 'no "wrong" wording on the grade form');
  assert.ok(grade.includes('name="page" value="/about/"'));
  const general = contactFormHtml();
  assert.equal((general.match(/<option /g) || []).length, CONTACT_TOPICS.length);
  assert.ok(general.includes('<option value="other" selected>'));
  assert.ok(!/name="report_url"[^>]*required/.test(general), 'required only once grade is picked (the script)');
  assert.ok(general.includes('class="hp"') && general.includes('name="website"'));
});

await test('the page script preselects ?topic= and fills ?restaurant= without breaking', () => {
  // Run the script against a tiny DOM stand-in and check what it set.
  const src = CONTACT_SCRIPT.replace(/^<script>|<\/script>$/g, '');
  const fields = {
    sel: { value: 'other', addEventListener() {}, querySelector: s => (/value="grade"/.test(s) ? {} : null) },
    box: { hidden: false },
    rest: { value: '', required: false },
  };
  const form = {
    querySelector: s => ({ 'select[name=topic]': fields.sel, '[data-grade-only]': fields.box, '[name=restaurant]': fields.rest, '.status': {} })[s] || null,
    addEventListener() {},
  };
  const ctx = {
    location: { search: '?topic=grade&restaurant=https%3A%2F%2Fdinescores.com%2Frestaurant%2Fx-1' },
    URLSearchParams, document: { querySelectorAll: () => [form] }, window: {},
  };
  vm.runInNewContext(src, ctx);
  assert.equal(fields.sel.value, 'grade');
  assert.equal(fields.rest.value, 'https://dinescores.com/restaurant/x-1');
  assert.equal(fields.box.hidden, false);
  assert.equal(fields.rest.required, false, 'nothing but the message is required');
});

await test('POST stores the message without the IP address and answers JSON', async () => {
  resetRateLimits();
  const DB = fakeDb();
  const res = await onRequest({ request: post({ ...GRADE, email: 'me@example.com', page: '/about/' }), env: { DB } });
  assert.equal(res.status, 200);
  assert.match(res.headers.get('Cache-Control'), /no-store/);
  const body = await res.json();
  assert.equal(body.ok, true);
  assert.match(body.note, /check grades against the health department's own report/);
  const insert = DB.calls.find(c => /INSERT INTO contact_messages/.test(c.sql));
  assert.ok(insert, 'inserted');
  const [, created, topic, message, email, reportUrl, restaurant, page] = insert.args;
  assert.deepEqual([topic, message, email, reportUrl, restaurant, page], ['grade', GRADE.message, 'me@example.com', OFFICIAL, GRADE.restaurant, '/about/']);
  assert.match(created, /^\d{4}-\d\d-\d\dT/);
  assert.ok(!JSON.stringify(DB.calls).includes('203.0.113.9'), 'the IP address is never stored');
  assert.ok(DB.calls.some(c => /DELETE FROM contact_messages WHERE created_at < \?/.test(c.sql)), 'old messages are removed');
});

await test('a missing table is created, then the message stored', async () => {
  resetRateLimits();
  const DB = fakeDb({ missingTable: true });
  const res = await onRequest({ request: post(GRADE), env: { DB } });
  assert.equal(res.status, 200);
  assert.equal(DB.calls.filter(c => /CREATE (TABLE|INDEX) IF NOT EXISTS/.test(c.sql)).length, CONTACT_TABLE_SQL.length);
  assert.ok(DB.calls.some(c => /INSERT INTO contact_messages/.test(c.sql)));
});

await test('a form posted without script gets a page back, errors included', async () => {
  resetRateLimits();
  const DB = fakeDb();
  const ok = await onRequest({ request: post({ topic: 'other', message: 'Please add Tulsa' }, { json: false }), env: { DB } });
  assert.equal(ok.status, 200);
  assert.match(ok.headers.get('Content-Type'), /text\/html/);
  const page = await ok.text();
  assert.match(page, /Message sent/);
  assert.match(page, /noindex/);
  const bad = await onRequest({ request: post({ ...GRADE, report_url: 'not a link' }, { json: false }), env: { DB: fakeDb() } });
  assert.equal(bad.status, 400);
  assert.match(await bad.text(), /must be a web address/);
  const multi = new FormData();
  for (const [k, v] of Object.entries(GRADE)) multi.append(k, v);
  const req = new Request('https://dinescores.com/api/contact', { method: 'POST', body: multi, headers: { Accept: 'application/json' } });
  const res = await onRequest({ request: req, env: { DB: fakeDb() } });
  assert.equal(res.status, 200, 'the page script sends multipart FormData');
});

await test('brakes: rate limit, daily cap, honeypot, body size, method, D1 down', async () => {
  resetRateLimits();
  const env = { DB: fakeDb(), CONTACT_RATE_PER_MIN: '2' };
  assert.equal((await onRequest({ request: post(GRADE, { ip: '198.51.100.1' }), env })).status, 200);
  assert.equal((await onRequest({ request: post(GRADE, { ip: '198.51.100.1' }), env })).status, 200);
  const limited = await onRequest({ request: post(GRADE, { ip: '198.51.100.1' }), env });
  assert.equal(limited.status, 429);
  assert.ok(Number(limited.headers.get('Retry-After')) > 0);
  assert.equal((await onRequest({ request: post(GRADE, { ip: '198.51.100.2' }), env })).status, 200, 'per client');

  resetRateLimits();
  const full = fakeDb({ count: CONTACT_DAILY_MAX });
  const capped = await onRequest({ request: post(GRADE), env: { DB: full } });
  assert.equal(capped.status, 503);
  assert.ok(!full.calls.some(c => /INSERT/.test(c.sql)));

  resetRateLimits();
  const trap = fakeDb();
  const spam = await onRequest({ request: post({ ...GRADE, website: 'x' }), env: { DB: trap } });
  assert.equal(spam.status, 200);
  assert.equal((await spam.json()).ok, true);
  assert.equal(trap.calls.length, 0);

  resetRateLimits();
  assert.equal((await onRequest({ request: post({ ...GRADE, message: 'x'.repeat(25_000) }), env: { DB: fakeDb() } })).status, 413);
  const broken = new Request('https://dinescores.com/api/contact', { method: 'POST', body: '{"broken', headers: { 'Content-Type': 'application/json' } });
  assert.equal((await onRequest({ request: broken, env: { DB: fakeDb() } })).status, 400);
  const get = await onRequest({ request: new Request('https://dinescores.com/api/contact'), env: {} });
  assert.equal(get.status, 405);
  assert.equal((await onRequest({ request: post(GRADE), env: {} })).status, 503);
  const down = await onRequest({ request: post(GRADE), env: { DB: fakeDb({ failInsert: true }) } });
  assert.equal(down.status, 503);
  assert.equal((await down.json()).ok, false);
});

await test('security scan 2026-12-22: posts from other sites are refused', async () => {
  resetRateLimits();
  const page = { Origin: 'https://dinescores.com', 'Sec-Fetch-Site': 'same-origin' };
  assert.equal(crossSite(post(GRADE, { extra: page })), false);
  assert.equal(crossSite(post(GRADE)), false, 'no browser headers: a script, quotas still apply');
  assert.equal(crossSite(post(GRADE, { extra: { Origin: 'null' } })), false);
  assert.equal(crossSite(post(GRADE, { extra: { 'Sec-Fetch-Site': 'cross-site' } })), true);
  assert.equal(crossSite(post(GRADE, { extra: { Origin: 'https://evil.example' } })), true);
  assert.equal(crossSite(post(GRADE, { extra: { Origin: 'https://dinescores.com.evil.example' } })), true);
  const DB = fakeDb();
  const res = await onRequest({ request: post(GRADE, { extra: { Origin: 'https://evil.example', 'Sec-Fetch-Site': 'cross-site' } }), env: { DB } });
  assert.equal(res.status, 403);
  assert.equal(DB.calls.length, 0, 'nothing read or stored');
  const ours = await onRequest({ request: post(GRADE, { extra: page }), env: { DB: fakeDb() } });
  assert.equal(ours.status, 200);
});

await test('security scan 2026-12-22: one sender, even across its /64, has a daily quota', async () => {
  resetRateLimits();
  const sent = [];
  const realFetch = globalThis.fetch;
  globalThis.fetch = async (url, init) => { sent.push(init); return new Response('{}', { status: 200 }); };
  try {
    const env = { DB: fakeDb(), CONTACT_EMAIL_TOKEN: 't', CONTACT_RATE_PER_MIN: '1000' };
    const codes = [];
    for (let i = 0; i < CONTACT_SENDER_DAILY_MAX + 2; i += 1) {
      // A new address in the same IPv6 /64 each time
      const res = await onRequest({ request: post(GRADE, { ip: `2001:db8:7:9::${(i + 1).toString(16)}` }), env });
      codes.push(res.status);
    }
    assert.deepEqual(codes, [...Array(CONTACT_SENDER_DAILY_MAX).fill(200), 429, 429]);
    assert.equal(sent.length, CONTACT_SENDER_EMAIL_MAX, "one sender cannot spend the owner's e-mails");
    const other = await onRequest({ request: post(GRADE, { ip: '2001:db8:7:a::1' }), env });
    assert.equal(other.status, 200, 'another /64 is another sender');
    assert.ok(CONTACT_DAILY_MAX >= 100 * CONTACT_SENDER_DAILY_MAX, 'the site-wide cap takes a hundred senders to reach');
  } finally {
    globalThis.fetch = realFetch;
  }
  resetRateLimits();
});

await test('the e-mail copy: subject, body, reply-to only for a real address', () => {
  const rec = validateContact({ ...GRADE, email: 'me@example.com', page: '/about/' }).record;
  const mail = buildContactEmail(rec, { id: 'abc', created: '2026-12-10T17:00:00.000Z' });
  assert.equal(mail.to, 'contactform@dinescores.com');
  assert.deepEqual(mail.from, { address: 'contact-form@dinescores.com', name: 'DineScores contact form' });
  assert.equal(mail.subject, "[DineScores] Grade question: Joe's Grill, Dallas TX");
  assert.equal(mail.reply_to, 'me@example.com');
  assert.ok(mail.text.startsWith(GRADE.message));
  assert.match(mail.text, /Official report: https:\/\/inspections\.example\.gov\/report\?id=123/);
  assert.match(mail.text, /Sent from: https:\/\/dinescores\.com\/about\//);
  assert.match(mail.text, /Stored as: contact_messages abc/);
  const plain = buildContactEmail({ topic: 'other', message: '<b>hi</b>', email: null, page: null }, {});
  assert.equal(plain.subject, '[DineScores] Something else');
  assert.ok(!('reply_to' in plain));
  assert.match(plain.text, /Reply to: \(no e-mail given\)/);
  assert.ok(plain.html.includes('&lt;b&gt;hi&lt;/b&gt;') && !plain.html.includes('<b>hi</b>'));
});

await test('sendContactEmail: off without the token, capped, sent, failed without throwing', async () => {
  const rec = validateContact({ topic: 'other', message: 'test' }).record;
  const calls = [];
  const ok = async (url, init) => { calls.push({ url, init }); return new Response('{"success":true}', { status: 200 }); };
  assert.equal(await sendContactEmail({}, rec, {}, ok), 'off');
  assert.equal(await sendContactEmail({ CONTACT_EMAIL_TOKEN: 't' }, rec, { sentToday: 100 }, ok), 'capped');
  assert.equal(calls.length, 0);
  assert.equal(await sendContactEmail({ CONTACT_EMAIL_TOKEN: 't', CF_ACCOUNT_ID: 'acc' }, rec, { id: 'x' }, ok), 'sent');
  assert.equal(calls[0].url, 'https://api.cloudflare.com/client/v4/accounts/acc/email/sending/send');
  assert.equal(calls[0].init.method, 'POST');
  assert.equal(calls[0].init.headers.Authorization, 'Bearer t');
  assert.equal(JSON.parse(calls[0].init.body).to, CONTACT_EMAIL_TO);
  const warned = [];
  const warn = console.warn;
  console.warn = m => warned.push(m);
  try {
    const refused = async () => new Response('{"success":false,"errors":[{"code":10102}]}', { status: 403 });
    assert.equal(await sendContactEmail({ CONTACT_EMAIL_TOKEN: 't' }, rec, {}, refused), 'failed');
    assert.equal(await sendContactEmail({ CONTACT_EMAIL_TOKEN: 't' }, rec, {}, async () => { throw new TypeError('x'); }), 'failed');
  } finally {
    console.warn = warn;
  }
  assert.deepEqual(warned, ['contact e-mail not sent: HTTP 403 (10102)', 'contact e-mail not sent: TypeError']);
  assert.ok(!warned.join(' ').includes('test'), 'a log line never carries the message');
});

await test('POST e-mails a copy after storing it; spam and a failed send change nothing', async () => {
  const sent = [];
  const realFetch = globalThis.fetch;
  globalThis.fetch = async (url, init) => { sent.push(JSON.parse(init.body)); return new Response('{}', { status: 200 }); };
  try {
    resetRateLimits();
    const waits = [];
    const DB = fakeDb();
    const env = { DB, CONTACT_EMAIL_TOKEN: 't' };
    const res = await onRequest({ request: post({ topic: 'data', message: 'test' }), env, waitUntil: p => waits.push(p) });
    assert.equal(res.status, 200);
    assert.equal(waits.length, 1);
    assert.equal(await waits[0], 'sent');
    assert.equal(sent.length, 1);
    assert.equal(sent[0].text.split('\n')[0], 'test');
    const stored = DB.calls.find(c => /INSERT INTO contact_messages/.test(c.sql)).args[0];
    assert.match(sent[0].text, new RegExp(`Stored as: contact_messages ${stored}`));
    await onRequest({ request: post({ ...GRADE, website: 'x' }), env: { DB: fakeDb(), CONTACT_EMAIL_TOKEN: 't' } });
    assert.equal(sent.length, 1, 'the honeypot sends nothing');
    globalThis.fetch = async () => new Response('', { status: 500 });
    const warn = console.warn;
    console.warn = () => {};
    try {
      const still = await onRequest({ request: post(GRADE), env: { DB: fakeDb(), CONTACT_EMAIL_TOKEN: 't' } });
      assert.equal(still.status, 200, 'a failed e-mail never fails the form');
    } finally {
      console.warn = warn;
    }
  } finally {
    globalThis.fetch = realFetch;
  }
});

console.log(`test_contact: ${passed} passed`);
