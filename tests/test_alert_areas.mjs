// Weekly area alerts (functions/_lib/alert_areas.js, /api/alerts/area) on
// the real SQL in node:sqlite, with the geocoder and Cloudflare's e-mail API
// mocked: node tests/test_alert_areas.mjs (no network, no D1).
import assert from 'node:assert/strict';
import { d1, pipelineSql } from './d1_sqlite.mjs';
import {
  validateArea, placeFromMatch, roundCoord, areaEntries, dispatchAreas, buildAreaEmail, MAX_AREAS, readLowsSince,
} from '../functions/_lib/alert_areas.js';
import { ALERT_TABLE_SQL } from '../functions/_lib/alerts.js';
import { onRequest as area } from '../functions/api/alerts/area.js';
import { onRequest as manage } from '../functions/api/alerts/manage.js';
import { resetRateLimits } from '../functions/_lib/rate_limit.js';
import { areaFormHtml } from '../functions/_lib/alerts_ui.js';

let passed = 0;
async function test(name, fn) {
  try { resetRateLimits(); await fn(); passed += 1; } catch (e) { console.error(`FAIL ${name}`); throw e; }
}

const ago = n => new Date(Date.now() - n * 86400000).toISOString().slice(0, 10);
const agoIso = n => new Date(Date.now() - n * 86400000).toISOString();
// Dallas, about Main St and Akard
const HOME = { lat: 32.7801234, lng: -96.7998765 };

function setup() {
  const db = d1();
  db.exec(pipelineSql('D1_SCHEMA_SQL'));
  db.exec(pipelineSql('D1_FOLLOWUP_SCHEMA_SQL'));
  db.exec(pipelineSql('D1_RECENT_LOWS_SCHEMA_SQL'));
  const place = (id, name, lat, lng, { rd = ago(2), rs = 65, ws = 65, vg = 'F', results = '', added = agoIso(1), d = rd, vs = rs } = {}) => {
    db.sqlite.prepare(`INSERT INTO restaurants (id, name, address, city, state, lat, lng, inspection_date, risk_score,
      weighted_score, vetted_grade, summaries, infractions, source) VALUES (?, ?, '1 Elm St', 'Dallas', 'TX', ?, ?, ?, ?, ?, ?, ?, '[]', 'Dallas')`)
      .run(id, name, lat, lng, rd, rs, ws, vg, JSON.stringify([{ text: 'Roaches found', severity: 'CRITICAL' }]));
    db.sqlite.prepare(`INSERT INTO inspections (id, restaurant_id, inspection_date, risk_score, inspection_type, results, violations)
      VALUES (?, ?, ?, ?, 'Routine', ?, '[]')`).run(`i${id}`, id, d, vs, results);
    db.sqlite.prepare('INSERT INTO recent_lows VALUES (?, ?, ?, ?, ?, ?)').run(`i${id}`, id, 'Dallas', 'TX', d, added);
  };
  place('a000000000000001', 'Near Closed', 32.784, -96.80, { results: 'Closed', rs: 60, ws: 60 });   // ~0.3 mi
  place('a000000000000002', 'Cafe Warning', 32.79, -96.80, { rs: 75, ws: 75, vg: 'C' });                  // ~0.7 mi
  place('a000000000000003', 'Two Miles', 32.81, -96.80, { rs: 62, ws: 62 });                        // ~2 mi
  place('a000000000000004', 'Old News', 32.781, -96.80, { rs: 60, ws: 60, added: agoIso(20) });     // came in 3 weeks ago
  place('a000000000000005', 'Far Away', 33.2, -96.8, { rs: 60, ws: 60 });                           // ~29 mi
  return db;
}

const mails = [];
const coordinateAsks = [];
globalThis.fetch = async (url, init = {}) => {
  url = String(url);
  if (url.startsWith('https://geocoding.geo.census.gov/geocoder/geographies/coordinates')) {
    coordinateAsks.push(url);
    return new Response(JSON.stringify({ result: { geographies: {
      States: [{ STUSAB: 'TX', NAME: 'Texas' }], 'Incorporated Places': [{ BASENAME: 'Dallas', NAME: 'Dallas city' }],
    } } }));
  }
  if (url.startsWith('https://geocoding.geo.census.gov/')) {
    if (/nowhere/i.test(decodeURIComponent(url))) return new Response(JSON.stringify({ result: { addressMatches: [] } }));
    return new Response(JSON.stringify({ result: { addressMatches: [{
      coordinates: { x: HOME.lng, y: HOME.lat }, matchedAddress: '1500 MAIN ST, DALLAS, TX, 75201',
    }] } }));
  }
  if (/\/email\/sending\/send$/.test(url)) {
    mails.push(JSON.parse(init.body));
    return new Response(JSON.stringify({ success: true, result: { delivered: ['x'] } }));
  }
  throw new Error(`unexpected fetch ${url}`);
};
const ENV = db => ({ DB: db, CONTACT_EMAIL_TOKEN: 'tok', ALERT_RATE_PER_MIN: '1000', ALERT_MANAGE_PER_MIN: '1000' });
const post = (path, body, extra = {}) => new Request(`https://dinescores.com${path}`, {
  method: 'POST', headers: { 'Content-Type': 'application/json', Accept: 'application/json', 'cf-connecting-ip': '203.0.113.5', ...extra },
  body: JSON.stringify(body),
});
const call = async (fn, req, env) => { const res = await fn({ request: req, env }); return { res, data: await res.json().catch(() => null) }; };
const tokenOf = mail => (mail.text.match(/#(?:confirm|t)=([a-f0-9]{64})/) || [])[1];

await test('the form: an address, a listed distance, an email', () => {
  assert.equal(validateArea({ email: 'a@b.co', address: '1 Main St, Dallas TX', radius: '1' }).radius, 1);
  assert.equal(validateArea({ email: 'a@b.co', address: '1 Main St, Dallas TX', radius: '2' }).field, 'radius');
  assert.equal(validateArea({ email: 'a@b.co', address: 'x', radius: '1' }).field, 'address');
  assert.equal(validateArea({ email: 'nope', address: '1 Main St', radius: '1' }).field, 'email');
  assert.equal(placeFromMatch('1500 MAIN ST, DALLAS, TX, 75201'), 'Dallas, TX');
  assert.equal(placeFromMatch('1 OAK LN, FORT WORTH, TX, 76102'), 'Fort Worth, TX');
  assert.equal(roundCoord(32.7801234), 32.78);
  assert.equal(roundCoord(-96.7998765), -96.8);
  assert.ok(areaFormHtml('x').includes('/api/alerts/area'));
  // a location instead of an address: rounded to about a block, US only
  const gps = validateArea({ email: 'a@b.co', address: '', lat: 32.780491, lng: -96.800213, radius: '1' });
  assert.deepEqual(gps.point, { lat: 32.78, lng: -96.8 });
  assert.equal(gps.address, '');
  assert.equal(validateArea({ email: 'a@b.co', address: '', lat: 51.5, lng: -0.12, radius: '1' }).field, 'address', 'London');
  assert.equal(validateArea({ email: 'a@b.co', address: '', lat: 'x', lng: '', radius: '1' }).field, 'address');
  assert.equal(validateArea({ email: 'a@b.co', address: '', lat: 21.3, lng: -157.85, radius: '3' }).point.lat, 21.3, 'Honolulu');
});

await test('the form script: its checks survive the template literal', () => {
  const html = areaFormHtml('closures_city');
  // a '\s' written in the template once became a bare 's', refusing every email with an s after the @
  assert.ok(html.includes('/^[^\\s@]+@[^\\s@]+\\.[^\\s@]+$/'), 'the email check keeps its backslashes');
  assert.ok(html.includes("replace(/\\s+/g, ' ')"));
  assert.ok(html.includes('/api/geo/suggest?q='));
  assert.ok(html.includes('id="area-loc"') && html.includes('getCurrentPosition'));
  assert.ok(html.includes('round(pos.coords.latitude, 3)'), 'the fix is rounded before it leaves the page');
  assert.ok(html.includes('href="/alerts/#near"') && html.includes('href="/alerts/"'));
  assert.ok(!areaFormHtml('alerts_page', { folded: false, more: false }).includes('<details'), 'open on /alerts/');
  assert.ok(!areaFormHtml('alerts_page', { folded: false, more: false }).includes('/alerts/#near'));
  assert.ok(!/gtag\([^)]*(address|lat|lng|input\.value)/.test(html), 'GA never gets the place');
  new Function(html.match(/<script>([\s\S]*)<\/script>/)[1]);
});

await test('sign up with "Use my location": the point, the town from the Census', async () => {
  const db = setup();
  mails.length = 0;
  coordinateAsks.length = 0;
  const r = await call(area, post('/api/alerts/area', { email: 'g@example.com', address: '', lat: 32.78, lng: -96.8, radius: 1 }), ENV(db));
  assert.equal(r.res.status, 200, JSON.stringify(r.data));
  assert.equal(r.data.label, 'within 1 mile of Dallas, TX');
  assert.equal(coordinateAsks.length, 1);
  assert.match(coordinateAsks[0], /x=-96\.8&y=32\.78&/);
  const stored = db.sqlite.prepare('SELECT lat, lng, place, status FROM alert_areas').get();
  assert.deepEqual({ ...stored }, { lat: 32.78, lng: -96.8, place: 'Dallas, TX', status: 'pending' });
  assert.equal(mails.length, 1);
});

await test("a picked suggestion the Census can't place uses the suggestion's point", async () => {
  const db = setup();
  coordinateAsks.length = 0;
  let r = await call(area, post('/api/alerts/area', { email: 'p@example.com', address: 'Nowhere Park, Dallas, TX', lat: 32.7891, lng: -96.8012, radius: 0.5 }), ENV(db));
  assert.equal(r.res.status, 200, JSON.stringify(r.data));
  assert.equal(r.data.label, 'within half a mile of Dallas, TX');
  assert.deepEqual({ ...db.sqlite.prepare('SELECT lat, lng FROM alert_areas').get() }, { lat: 32.789, lng: -96.801 });
  // a label the Census places wins over the suggestion's point
  r = await call(area, post('/api/alerts/area', { email: 'p@example.com', address: '1500 Main St, Dallas, TX', lat: 30, lng: -97, radius: 1 }), ENV(db));
  assert.equal(r.res.status, 200);
  assert.equal(db.sqlite.prepare('SELECT COUNT(*) AS n FROM alert_areas WHERE lat = 32.78 AND radius_mi = 1').get().n, 1);
  assert.equal(coordinateAsks.length, 1, 'the Census reverse lookup only when needed');
});

await test('sign up, confirm, and the first weekly email lists what is near and new', async () => {
  const db = setup();
  mails.length = 0;
  let r = await call(area, post('/api/alerts/area', { email: 'n@example.com', address: '1500 Main St, Dallas, TX', radius: 1 }), ENV(db));
  assert.equal(r.res.status, 200);
  assert.equal(r.data.status, 'check_email');
  assert.equal(r.data.label, 'within 1 mile of Dallas, TX');
  const stored = db.sqlite.prepare('SELECT lat, lng, radius_mi, place, status FROM alert_areas').get();
  assert.deepEqual({ ...stored }, { lat: 32.78, lng: -96.8, radius_mi: 1, place: 'Dallas, TX', status: 'pending' }, 'a rounded point, never the address');
  assert.ok(!JSON.stringify(db.sqlite.prepare('SELECT * FROM alert_areas').all()).includes('1500'), 'the street is not stored');
  assert.equal(mails.length, 1);
  assert.match(mails[0].subject, /Confirm your weekly DineScores area alert/);
  assert.match(mails[0].text, /once a week, about new closures and C or F grades at everything within 1 mile of Dallas, TX/);
  const token = tokenOf(mails[0]);

  r = await call(manage, post('/api/alerts/manage', { t: token, action: 'confirm' }), ENV(db));
  assert.equal(r.data.areas[0].status, 'active');
  assert.equal(r.data.areas[0].label, 'Within 1 mile of Dallas, TX');

  mails.length = 0;
  let counts = await dispatchAreas(ENV(db), db);
  assert.equal(counts.area_sent, 1);
  const mail = mails[0];
  assert.equal(mail.subject, '2 restaurants closed or graded C or F near Dallas, TX this week');
  assert.ok(mail.text.indexOf('Near Closed') < mail.text.indexOf('Cafe Warning'), 'closures first');
  assert.match(mail.text, /Near Closed[^\n]*\(0\.\d mi\): Closed/);
  assert.match(mail.text, /Roaches found/);
  for (const name of ['Two Miles', 'Old News', 'Far Away']) assert.ok(!mail.text.includes(name), name);
  assert.equal(mail.headers['List-Unsubscribe-Post'], 'List-Unsubscribe=One-Click');

  counts = await dispatchAreas(ENV(db), db);
  assert.equal(counts.area_sent, 0, 'weekly: not again the same day');
});

await test('a quiet week sends nothing and moves the week on; a 3-mile area takes more', async () => {
  const db = setup();
  for (const sql of ALERT_TABLE_SQL) db.exec(sql);
  db.sqlite.prepare(`INSERT INTO alert_addresses (id, email, token, created_at, confirmed_at) VALUES ('ad1', 'q@example.com', ?, ?, ?)`)
    .run('b'.repeat(64), agoIso(30), agoIso(30));
  db.sqlite.prepare(`INSERT INTO alert_areas VALUES ('a1', 'ad1', 40.7, -74.0, 1, 'New York, NY', 'active', ?, ?)`).run(agoIso(30), agoIso(8));
  db.sqlite.prepare(`INSERT INTO alert_areas VALUES ('a2', 'ad1', 32.78, -96.8, 3, 'Dallas, TX', 'active', ?, ?)`).run(agoIso(30), agoIso(8));
  mails.length = 0;
  const counts = await dispatchAreas(ENV(db), db);
  assert.equal(counts.area_sent, 1);
  assert.equal(counts.area_quiet, 1, 'New York had nothing');
  assert.match(mails[0].text, /Within 3 miles of Dallas, TX/);
  assert.ok(mails[0].text.includes('Two Miles'));
  assert.ok(!mails[0].text.includes('New York'));
  const sent = db.sqlite.prepare('SELECT id, last_sent_at FROM alert_areas ORDER BY id').all();
  assert.ok(sent.every(a => a.last_sent_at > agoIso(1)), 'both weeks moved on');
});

await test("the weekly read goes through recent_lows' added_at index", () => {
  const db = setup();
  let sql = '';
  const spy = { prepare: s => { sql = s; return { bind: () => ({ all: async () => ({ results: [] }) }) }; } };
  readLowsSince(spy, agoIso(7));
  const plan = db.sqlite.prepare(`EXPLAIN QUERY PLAN ${sql}`).all(agoIso(7)).map(p => p.detail);
  assert.ok(plan.some(p => /idx_recent_lows_added/.test(p)), plan.join(' | '));
  assert.ok(!plan.some(p => /^SCAN (i|r)\b/.test(p)), plan.join(' | '));
});

await test('areaEntries: in range, came in since, no reopenings', () => {
  const rows = [
    { id: 'a000000000000001', name: 'X', lat: 32.781, lng: -96.8, d: ago(1), rd: ago(1), vs: 60, rs: 60, added_at: agoIso(1) },
    { id: 'a000000000000002', name: 'Y', lat: 32.781, lng: -96.8, d: ago(1), rd: ago(1), vs: 70, rs: 70, vtype: 'Reopening', added_at: agoIso(1) },
    { id: 'a000000000000003', name: 'Z', lat: 32.781, lng: -96.8, d: ago(9), rd: ago(9), vs: 60, rs: 60, added_at: agoIso(9) },
  ];
  const e = areaEntries(rows, { lat: 32.78, lng: -96.8, radius_mi: 0.5 }, agoIso(7));
  assert.deepEqual(e.map(x => x.row.name), ['X']);
});

await test('limits and bad addresses', async () => {
  const db = setup();
  mails.length = 0;
  let r = await call(area, post('/api/alerts/area', { email: 'l@example.com', address: 'Nowhere road', radius: 1 }), ENV(db));
  assert.equal(r.res.status, 400);
  assert.equal(r.data.field, 'address');
  r = await call(area, post('/api/alerts/area', { email: 'l@example.com', address: '1500 Main St', radius: 1 }, { Origin: 'https://evil.example' }), ENV(db));
  assert.equal(r.res.status, 403);
  for (const radius of [0.5, 1, 3]) {
    r = await call(area, post('/api/alerts/area', { email: 'l@example.com', address: '1500 Main St, Dallas', radius }), ENV(db));
    assert.equal(r.res.status, 200);
  }
  // the same point and distance twice is one area
  r = await call(area, post('/api/alerts/area', { email: 'l@example.com', address: '1500 Main St, Dallas', radius: 1 }), ENV(db));
  assert.equal(db.sqlite.prepare('SELECT COUNT(*) AS n FROM alert_areas').get().n, 3);
  db.sqlite.prepare("UPDATE alert_areas SET lat = lat + 0.01 * rowid").run();
  r = await call(area, post('/api/alerts/area', { email: 'l@example.com', address: '1500 Main St, Dallas', radius: 1 }), ENV(db));
  r = await call(area, post('/api/alerts/area', { email: 'l@example.com', address: '1500 Main St, Dallas', radius: 3 }), ENV(db));
  assert.equal(db.sqlite.prepare('SELECT COUNT(*) AS n FROM alert_areas').get().n, MAX_AREAS);
  db.sqlite.prepare("UPDATE alert_areas SET lat = lat + 0.1 * rowid").run();
  r = await call(area, post('/api/alerts/area', { email: 'l@example.com', address: '1500 Main St, Dallas', radius: 0.5 }), ENV(db));
  assert.equal(r.res.status, 400, `more than ${MAX_AREAS}`);
});

await test('stop one area; stop all deletes them with the address', async () => {
  const db = setup();
  mails.length = 0;
  await call(area, post('/api/alerts/area', { email: 's@example.com', address: '1500 Main St, Dallas', radius: 1 }), ENV(db));
  const token = tokenOf(mails[0]);
  let r = await call(manage, post('/api/alerts/manage', { t: token, action: 'confirm' }), ENV(db));
  r = await call(manage, post('/api/alerts/manage', { t: token, action: 'stop_area', area: r.data.areas[0].id }), ENV(db));
  assert.deepEqual(r.data.areas, []);
  await call(area, post('/api/alerts/area', { email: 's@example.com', address: '1500 Main St, Dallas', radius: 3, t: token }), ENV(db));
  assert.equal(db.sqlite.prepare("SELECT status FROM alert_areas").get().status, 'active', "this browser's token: on at once");
  await call(manage, post('/api/alerts/manage', { t: token, action: 'stop_all' }), ENV(db));
  assert.equal(db.sqlite.prepare('SELECT COUNT(*) AS n FROM alert_areas').get().n, 0);
});

await test('the weekly email reads well with several areas', () => {
  const e = (name, letter, kind, miles) => ({ letter, kind, row: { id: 'a000000000000001', name, address: '1 Elm St', city: 'Dallas', d: ago(2), rd: ago(9), source: 'Dallas', miles } });
  const mail = buildAreaEmail({
    email: 'x@example.com', token: 'c'.repeat(64),
    groups: [
      { area: { radius_mi: 0.5, place: 'Dallas, TX' }, entries: [e('A1', 'F', 'closed', 0.2)] },
      { area: { radius_mi: 3, place: 'Plano, TX' }, entries: [e('B1', 'C', 'C', 2.5), e('B2', 'F', 'F', 1.1)] },
    ],
  });
  assert.equal(mail.subject, '3 restaurants closed or graded C or F near your areas this week');
  assert.match(mail.text, /Within half a mile of Dallas, TX:\n- A1, 1 Elm St \(0\.2 mi\): Closed/);
  assert.match(mail.text, /Within 3 miles of Plano, TX/);
  assert.ok(mail.html.includes('B2'));
});

console.log(`test_alert_areas: ${passed} passed`);
