// Grade alerts (functions/_lib/alerts.js and /api/alerts/*) on the real SQL,
// in node:sqlite, with Cloudflare's e-mail API mocked:
// node tests/test_alerts.mjs (no network, no D1).
import assert from 'node:assert/strict';
import { webcrypto } from 'node:crypto';
import { d1, pipelineSql } from './d1_sqlite.mjs';
import {
  validateFollow, normalizeEmail, maskEmail, dispatchAlerts, buildAlertEmail, buildConfirmEmail,
  addFollow, MAX_FOLLOWS, CONFIRM_PER_ADDRESS, PENDING_KEEP_DAYS, withTables,
} from '../functions/_lib/alerts.js';
import { onRequest as follow } from '../functions/api/alerts/follow.js';
import { onRequest as manage } from '../functions/api/alerts/manage.js';
import { onRequest as unsubscribe } from '../functions/api/alerts/unsubscribe.js';
import { onRequest as dispatch } from '../functions/api/alerts/dispatch.js';
import { resetJwksCache } from '../functions/_lib/github_oidc.js';
import { resetRateLimits } from '../functions/_lib/rate_limit.js';
import { followRestaurant, ALERT_EMAIL_KEY, ALERT_TOKEN_KEY } from '../src/alertsClient.js';

let passed = 0;
async function test(name, fn) {
  try { resetRateLimits(); await fn(); passed += 1; } catch (e) { console.error(`FAIL ${name}`); throw e; }
}

const R1 = 'a000000000000001';
const R2 = 'a000000000000002';
const R3 = 'a000000000000003';

function setup() {
  const db = d1();
  db.exec(pipelineSql('D1_SCHEMA_SQL'));
  const add = (id, name, grade, date) => db.sqlite.prepare(
    `INSERT INTO restaurants (id, name, address, city, state, inspection_date, risk_score, weighted_score,
       vetted_grade, summaries, infractions, source) VALUES (?, ?, '1 Main St', 'Dallas', 'TX', ?, 85, 85, ?, ?, '[]', 'Dallas Code Compliance')`
  ).run(id, name, date, grade, JSON.stringify([{ text: 'Food held at the wrong temperature', severity: 'CRITICAL', verbatim: 'Chicken at 50 F' }]));
  add(R1, 'Taco Spot', 'B', '2026-11-01');
  add(R2, 'Burger Barn', 'A', '2026-10-01');
  add(R3, 'Noodle House', 'A', '2026-09-01');
  return db;
}

// Cloudflare Email Sending, mocked: every request is kept; `answer` decides the reply.
const mails = [];
let answer = () => new Response(JSON.stringify({ success: true, result: { delivered: ['x'] } }), { status: 200 });
let oidcKeys = null;
globalThis.fetch = async (url, init = {}) => {
  url = String(url);
  if (url.endsWith('/.well-known/jwks')) return new Response(JSON.stringify({ keys: oidcKeys }), { status: 200 });
  if (/\/email\/sending\/send$/.test(url)) {
    const mail = JSON.parse(init.body);
    mails.push({ mail, auth: init.headers.Authorization });
    return answer(mail);
  }
  throw new Error(`unexpected fetch ${url}`);
};

const ENV = db => ({ DB: db, CONTACT_EMAIL_TOKEN: 'tok', ALERT_RATE_PER_MIN: '1000', ALERT_MANAGE_PER_MIN: '1000' });

function post(path, body, { ip = '203.0.113.7', extra = {} } = {}) {
  return new Request(`https://dinescores.com${path}`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', Accept: 'application/json', 'cf-connecting-ip': ip, ...extra },
    body: JSON.stringify(body),
  });
}

const tokenOf = mail => (mail.text.match(/#(?:confirm|t)=([a-f0-9]{64})/) || [])[1];
const call = async (fn, req, env) => { const res = await fn({ request: req, env }); return { res, data: await res.json().catch(() => null) }; };

await test('the form: an email and a restaurant id; the honeypot is answered and ignored', () => {
  assert.equal(normalizeEmail('  Jo@Example.COM '), 'jo@example.com');
  for (const bad of ['', 'jo', 'jo@x', 'a b@x.com', '<a@x.com>', `${'x'.repeat(250)}@x.com`]) assert.equal(normalizeEmail(bad), null, bad);
  assert.equal(maskEmail('jordan@example.com'), 'jo***@example.com');
  assert.equal(maskEmail('j@example.com'), 'j***@example.com');
  assert.deepEqual(validateFollow({ email: 'a@b.co', restaurant: R1 }), { ok: true, email: 'a@b.co', restaurant: R1, token: null });
  assert.equal(validateFollow({ email: 'nope', restaurant: R1 }).field, 'email');
  assert.equal(validateFollow({ email: 'a@b.co', restaurant: 'x' }).field, 'restaurant');
  assert.equal(validateFollow({ email: 'a@b.co', restaurant: R1, website: 'spam' }).spam, true);
});

await test('follow, confirm by the link, then follow more at once from the same browser', async () => {
  const db = setup();
  mails.length = 0;
  let r = await call(follow, post('/api/alerts/follow', { email: 'Diner@Example.com', restaurant: R1 }), ENV(db));
  assert.equal(r.res.status, 200);
  assert.deepEqual(r.data, { ok: true, status: 'check_email' });
  assert.equal(mails.length, 1, 'one confirmation e-mail');
  const confirm = mails[0].mail;
  assert.equal(confirm.to, 'diner@example.com');
  assert.equal(confirm.from.address, 'alerts@dinescores.com');
  assert.match(confirm.subject, /Confirm grade alerts for Taco Spot/);
  assert.match(confirm.text, /https:\/\/dinescores\.com\/alerts\/#confirm=[a-f0-9]{64}/, 'the token in the fragment');
  assert.ok(!/\?t=/.test(confirm.text), 'never in a query string');
  const token = tokenOf(confirm);

  // a second follow within minutes adds to the same confirmation, no second e-mail
  r = await call(follow, post('/api/alerts/follow', { email: 'diner@example.com', restaurant: R2 }), ENV(db));
  assert.equal(r.data.status, 'check_email');
  assert.equal(mails.length, 1);

  r = await call(manage, post('/api/alerts/manage', { t: token, action: 'list' }), ENV(db));
  assert.equal(r.data.email, 'di***@example.com');
  assert.equal(r.data.confirmed, false);
  assert.deepEqual(r.data.follows.map(f => [f.name, f.status]).sort(), [['Burger Barn', 'pending'], ['Taco Spot', 'pending']]);

  r = await call(manage, post('/api/alerts/manage', { t: token, action: 'confirm' }), ENV(db));
  assert.equal(r.data.confirmed, true);
  assert.ok(r.data.follows.every(f => f.status === 'active'));
  const grades = db.sqlite.prepare('SELECT restaurant_id, last_grade FROM alert_follows ORDER BY 1').all().map(x => [x.restaurant_id, x.last_grade]);
  assert.deepEqual(grades, [[R1, 'B'], [R2, 'A']], 'each starts from its grade now');

  // this browser has the token: on at once, no e-mail
  r = await call(follow, post('/api/alerts/follow', { email: 'diner@example.com', restaurant: R3, t: token }), ENV(db));
  assert.deepEqual(r.data, { ok: true, status: 'active' });
  assert.equal(mails.length, 1);
  // the same place again from a browser without the token: the answer says
  // nothing, and the address gets its alerts link (not within minutes of the last)
  db.sqlite.prepare("UPDATE alert_addresses SET confirm_last_at = '2000-01-01T00:00:00Z'").run();
  r = await call(follow, post('/api/alerts/follow', { email: 'diner@example.com', restaurant: R1 }, { ip: '198.51.100.4' }), ENV(db));
  assert.deepEqual(r.data, { ok: true, status: 'check_email' });
  assert.equal(mails.length, 2);
  assert.equal(mails[1].mail.subject, 'Your DineScores grade alerts');
  assert.match(mails[1].mail.text, new RegExp(`#t=${token}`));
  mails.pop();
  // another address's token proves nothing
  r = await call(follow, post('/api/alerts/follow', { email: 'other@example.com', restaurant: R3, t: token }), ENV(db));
  assert.equal(r.data.status, 'check_email');
  assert.equal(mails.length, 2);
});

await test('grade changes: one e-mail per address, once, with one-click unsubscribe', async () => {
  const db = setup();
  mails.length = 0;
  await call(follow, post('/api/alerts/follow', { email: 'a@example.com', restaurant: R1 }), ENV(db));
  const token = tokenOf(mails[0].mail);
  await call(manage, post('/api/alerts/manage', { t: token, action: 'confirm' }), ENV(db));
  await call(follow, post('/api/alerts/follow', { email: 'a@example.com', restaurant: R2, t: token }), ENV(db));
  mails.length = 0;

  let counts = await dispatchAlerts(ENV(db), db);
  assert.equal(counts.sent, 0, 'nothing changed yet');

  db.sqlite.prepare("UPDATE restaurants SET vetted_grade = 'C', inspection_date = '2026-12-20' WHERE id = ?").run(R1);
  db.sqlite.prepare("UPDATE restaurants SET vetted_grade = 'F', inspection_date = '2026-12-21' WHERE id = ?").run(R2);
  counts = await dispatchAlerts(ENV(db), db);
  assert.equal(counts.sent, 1);
  assert.equal(counts.changes, 2);
  assert.equal(mails.length, 1);
  const mail = mails[0].mail;
  assert.equal(mail.to, 'a@example.com');
  assert.equal(mail.subject, 'Grade changes at 2 places you follow');
  assert.match(mail.text, /Taco Spot[\s\S]*Now C \(Warning\), was B \(Caution\)/);
  assert.match(mail.text, /Burger Barn[\s\S]*Now F \(Avoid\), was A \(Safe\)/);
  assert.match(mail.text, /Food held at the wrong temperature/);
  assert.match(mail.text, /https:\/\/dinescores\.com\/restaurant\/taco-spot-a000000000000001/);
  assert.equal(mail.headers['List-Unsubscribe'], `<https://dinescores.com/api/alerts/unsubscribe?t=${token}>`);
  assert.equal(mail.headers['List-Unsubscribe-Post'], 'List-Unsubscribe=One-Click');
  assert.equal(mails[0].auth, 'Bearer tok');

  counts = await dispatchAlerts(ENV(db), db);
  assert.equal(counts.sent, 0, 'never twice for one change');

  // one-click unsubscribe deletes the address and its follows
  const res = await unsubscribe({ request: new Request(`https://dinescores.com/api/alerts/unsubscribe?t=${token}`, { method: 'POST', body: 'List-Unsubscribe=One-Click' }), env: ENV(db) });
  assert.equal(res.status, 200);
  assert.equal(db.sqlite.prepare('SELECT COUNT(*) AS n FROM alert_addresses').get().n, 0);
  assert.equal(db.sqlite.prepare('SELECT COUNT(*) AS n FROM alert_follows').get().n, 0);
  const viaGet = await unsubscribe({ request: new Request(`https://dinescores.com/api/alerts/unsubscribe?t=${token}`), env: ENV(db) });
  assert.equal(viaGet.status, 303);
  assert.equal(viaGet.headers.get('Location'), `/alerts/#t=${token}`);
});

await test('a single change reads as one sentence; an improvement skips the findings', () => {
  const one = buildAlertEmail({
    email: 'a@b.co', token: 'f'.repeat(64),
    changes: [{ id: R1, name: 'Taco Spot', city: 'Dallas', state: 'TX', oldGrade: 'C', newGrade: 'A', date: '2026-12-20', source: 'Dallas', summaries: '[{"text":"Roaches"}]' }],
  });
  assert.equal(one.subject, 'Taco Spot is now graded A (was C)');
  assert.ok(!one.text.includes('Roaches'));
  const c = buildConfirmEmail({ email: 'a@b.co', token: 'f'.repeat(64), places: [{ name: 'A' }, { name: 'B' }] });
  assert.equal(c.subject, 'Confirm your DineScores grade alerts');
});

await test('a failed send is tried again later; a bounce deletes the address; the daily cap holds', async () => {
  const db = setup();
  mails.length = 0;
  await call(follow, post('/api/alerts/follow', { email: 'b@example.com', restaurant: R1 }), ENV(db));
  const token = tokenOf(mails[0].mail);
  await call(manage, post('/api/alerts/manage', { t: token, action: 'confirm' }), ENV(db));
  db.sqlite.prepare("UPDATE restaurants SET vetted_grade = 'F' WHERE id = ?").run(R1);

  answer = () => new Response(JSON.stringify({ success: false, errors: [{ code: 10000, message: 'internal' }] }), { status: 500 });
  let counts = await dispatchAlerts(ENV(db), db);
  assert.equal(counts.failed, 1);
  assert.equal(db.sqlite.prepare('SELECT last_grade FROM alert_follows').get().last_grade, 'B', 'released for the next run');

  answer = () => new Response(JSON.stringify({ success: true, result: { delivered: [] } }), { status: 200 });
  counts = await dispatchAlerts({ ...ENV(db), ALERT_EMAIL_DAILY_MAX: '1' }, db);
  assert.equal(counts.sent, 1);
  db.sqlite.prepare("UPDATE restaurants SET vetted_grade = 'A' WHERE id = ?").run(R1);
  counts = await dispatchAlerts({ ...ENV(db), ALERT_EMAIL_DAILY_MAX: '1' }, db);
  assert.equal(counts.capped, true, 'one a day: the second waits');
  assert.equal(db.sqlite.prepare('SELECT last_grade FROM alert_follows').get().last_grade, 'F');

  answer = () => new Response(JSON.stringify({ success: true, result: { delivered: [], permanent_bounces: ['b@example.com'] } }), { status: 200 });
  counts = await dispatchAlerts(ENV(db), db);
  assert.equal(counts.gone, 1);
  assert.equal(db.sqlite.prepare('SELECT COUNT(*) AS n FROM alert_addresses').get().n, 0);
  answer = () => new Response(JSON.stringify({ success: true, result: { delivered: ['x'] } }), { status: 200 });
});

await test('no e-mail token: nothing is claimed or lost', async () => {
  const db = setup();
  mails.length = 0;
  await call(follow, post('/api/alerts/follow', { email: 'c@example.com', restaurant: R1 }), ENV(db));
  const token = tokenOf(mails[0].mail);
  await call(manage, post('/api/alerts/manage', { t: token, action: 'confirm' }), ENV(db));
  db.sqlite.prepare("UPDATE restaurants SET vetted_grade = 'F' WHERE id = ?").run(R1);
  const counts = await dispatchAlerts({ DB: db }, db);
  assert.equal(counts.off, true);
  assert.equal(db.sqlite.prepare('SELECT last_grade FROM alert_follows').get().last_grade, 'B');
});

await test('stop one, stop all; an old link says so', async () => {
  const db = setup();
  mails.length = 0;
  await call(follow, post('/api/alerts/follow', { email: 'd@example.com', restaurant: R1 }), ENV(db));
  await call(follow, post('/api/alerts/follow', { email: 'd@example.com', restaurant: R2 }), ENV(db));
  const token = tokenOf(mails[0].mail);
  let r = await call(manage, post('/api/alerts/manage', { t: token, action: 'confirm' }), ENV(db));
  const one = r.data.follows.find(f => f.name === 'Taco Spot').id;
  r = await call(manage, post('/api/alerts/manage', { t: token, action: 'stop', follow: one }), ENV(db));
  assert.deepEqual(r.data.follows.map(f => f.name), ['Burger Barn']);
  r = await call(manage, post('/api/alerts/manage', { t: token, action: 'stop_all' }), ENV(db));
  assert.equal(r.data.stopped, true);
  r = await call(manage, post('/api/alerts/manage', { t: token, action: 'list' }), ENV(db));
  assert.equal(r.res.status, 404);
  assert.match(r.data.error, /no longer valid/);
  r = await call(manage, post('/api/alerts/manage', { t: 'nope', action: 'list' }), ENV(db));
  assert.equal(r.res.status, 404);
  r = await call(manage, post('/api/alerts/manage', { t: token, action: 'drop_tables' }), ENV(db));
  assert.equal(r.res.status, 400);
});

await test('brakes: other sites, bad input, unknown places, the per-address and per-day limits', async () => {
  const db = setup();
  mails.length = 0;
  let r = await call(follow, post('/api/alerts/follow', { email: 'e@example.com', restaurant: R1 }, { extra: { Origin: 'https://evil.example' } }), ENV(db));
  assert.equal(r.res.status, 403);
  r = await call(follow, post('/api/alerts/follow', { email: 'e@example.com', restaurant: R1 }, { extra: { 'Sec-Fetch-Site': 'cross-site' } }), ENV(db));
  assert.equal(r.res.status, 403);
  r = await call(manage, post('/api/alerts/manage', { t: 'x' }, { extra: { Origin: 'https://evil.example' } }), ENV(db));
  assert.equal(r.res.status, 403);
  r = await call(follow, post('/api/alerts/follow', { email: 'bad', restaurant: R1 }), ENV(db));
  assert.equal(r.res.status, 400);
  r = await call(follow, post('/api/alerts/follow', { email: 'e@example.com', restaurant: 'ffffffffffffffff' }), ENV(db));
  assert.equal(r.res.status, 404);
  r = await call(follow, post('/api/alerts/follow', { email: 'e@example.com', restaurant: R1, website: 'http://spam' }), ENV(db));
  assert.equal(r.data.status, 'check_email');
  const stored = db.sqlite.prepare("SELECT COUNT(*) AS n FROM sqlite_master WHERE name = 'alert_addresses'").get().n
    && db.sqlite.prepare('SELECT COUNT(*) AS n FROM alert_addresses').get().n;
  assert.equal(stored, 0, 'the honeypot stores nothing');
  assert.equal(mails.length, 0);

  // at most CONFIRM_PER_ADDRESS confirmation e-mails an address a day
  const t0 = new Date('2026-12-22T08:00:00Z');
  for (let k = 0; k < CONFIRM_PER_ADDRESS + 2; k++) {
    const now = new Date(t0.getTime() + k * 3600000);
    const res = await withTables(db, () => addFollow(db, { email: 'f@example.com', restaurantId: [R1, R2, R3][k % 3], now }));
    assert.equal(!!(res.confirm && res.confirm.length), k < CONFIRM_PER_ADDRESS, `request ${k}`);
  }
  // MAX_FOLLOWS a address
  for (let k = 0; k < MAX_FOLLOWS + 1; k++) {
    const id = `c${String(k).padStart(15, '0')}`;
    db.sqlite.prepare(`INSERT INTO restaurants (id, name, city, state, vetted_grade) VALUES (?, 'P', 'Dallas', 'TX', 'A')`).run(id);
    const res = await addFollow(db, { email: 'g@example.com', restaurantId: id });
    assert.equal(res.status, k < MAX_FOLLOWS ? 'pending' : 'limit');
  }
  // unconfirmed requests go after PENDING_KEEP_DAYS
  const later = new Date(Date.now() + (PENDING_KEEP_DAYS + 1) * 86400000);
  await addFollow(db, { email: 'h@example.com', restaurantId: R1, now: later });
  const left = db.sqlite.prepare('SELECT email FROM alert_addresses ORDER BY 1').all().map(x => x.email);
  assert.deepEqual(left, ['h@example.com']);
});

await test('the sender answers only a GitHub OIDC token of this repository with its audience', async () => {
  const subtle = webcrypto.subtle;
  const { publicKey, privateKey } = await subtle.generateKey(
    { name: 'RSASSA-PKCS1-v1_5', modulusLength: 2048, publicExponent: new Uint8Array([1, 0, 1]), hash: 'SHA-256' }, true, ['sign', 'verify']);
  const jwk = await subtle.exportKey('jwk', publicKey);
  jwk.kid = 'k1';
  oidcKeys = [jwk];
  resetJwksCache();
  const b64 = b => Buffer.from(b).toString('base64').replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
  const now = Math.floor(Date.now() / 1000);
  const sign = async payload => {
    const h = b64(JSON.stringify({ alg: 'RS256', kid: 'k1' }));
    const p = b64(JSON.stringify(payload));
    const s = await subtle.sign('RSASSA-PKCS1-v1_5', privateKey, Buffer.from(`${h}.${p}`));
    return `${h}.${p}.${b64(s)}`;
  };
  const claims = {
    iss: 'https://token.actions.githubusercontent.com', aud: 'dinescores-alerts', exp: now + 300,
    repository: 'jordanbmcgowen/DineScores', repository_id: '1163315559', repository_owner_id: '244274424',
  };
  const db = setup();
  const req = token => new Request('https://dinescores.com/api/alerts/dispatch', { method: 'POST', headers: token ? { 'X-Alerts-Token': token } : {} });
  assert.equal((await dispatch({ request: req(null), env: ENV(db) })).status, 403);
  assert.equal((await dispatch({ request: req(await sign({ ...claims, aud: 'dinescores-portal-relay' })), env: ENV(db) })).status, 403, "the relay's audience");
  assert.equal((await dispatch({ request: req(await sign({ ...claims, repository: 'fork/DineScores' })), env: ENV(db) })).status, 403);
  const ok = await dispatch({ request: req(await sign(claims)), env: ENV(db) });
  assert.equal(ok.status, 200);
  const body = await ok.json();
  assert.equal(body.sent, 0);
  assert.ok(!JSON.stringify(body).includes('@'), 'counts only');
  assert.equal((await dispatch({ request: new Request('https://dinescores.com/api/alerts/dispatch'), env: ENV(db) })).status, 405);
});

await test("the card's client keeps the email and sends this browser's token", async () => {
  const mem = new Map();
  const storage = { getItem: k => mem.get(k) ?? null, setItem: (k, v) => mem.set(k, v) };
  mem.set(ALERT_TOKEN_KEY, 'a'.repeat(64));
  let sent = null;
  const fetchImpl = async (url, init) => { sent = JSON.parse(init.body); return new Response(JSON.stringify({ ok: true, status: 'active' })); };
  const r = await followRestaurant({ email: ' me@example.com ', restaurant: R1 }, { fetchImpl, storage });
  assert.deepEqual(r, { ok: true, status: 'active' });
  assert.equal(sent.t, 'a'.repeat(64));
  assert.equal(sent.email, 'me@example.com');
  assert.equal(mem.get(ALERT_EMAIL_KEY), 'me@example.com');
  assert.equal((await followRestaurant({ email: 'nope', restaurant: R1 }, { fetchImpl, storage })).field, 'email');
  const down = await followRestaurant({ email: 'me@example.com', restaurant: R1 }, { fetchImpl: async () => { throw new Error('offline'); }, storage });
  assert.equal(down.ok, false);
});

console.log(`test_alerts: ${passed} passed`);
