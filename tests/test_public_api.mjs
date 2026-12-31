// Public API (/api/v1) and MCP server (/mcp): node tests/test_public_api.mjs
// No network. D1 is stood in for by node:sqlite with the pipeline's schema.
import assert from 'node:assert/strict';
import { DatabaseSync } from 'node:sqlite';
import { onRequestGet as apiGet, route, CACHE_PARAMS } from '../functions/api/v1/[[path]].js';
import { onRequestPost as mcpPost, onRequestGet as mcpGet, TOOLS, parseFreeText, SUPPORTED_PROTOCOL_VERSIONS, MAX_BATCH_TOOL_CALLS } from '../functions/mcp.js';
import {
  cityVariants, CITY_VARIANTS_MAX, nameTokens, normalizeState, distanceMiles, publicRestaurant,
  coverageFrom, geocodeAddress, monthsAgo, ATTRIBUTION, seedRanges, searchRestaurants,
} from '../functions/_lib/public_api.js';
import { openApiSpec } from '../functions/_lib/openapi.js';
import { resetRateLimits, checkRateLimit, clientKey, ipv6Network } from '../functions/_lib/rate_limit.js';

let passed = 0;
async function test(name, fn) {
  try { await fn(); passed += 1; } catch (e) { console.error(`FAIL ${name}`); throw e; }
}

const SCHEMA = `
CREATE TABLE restaurants (id TEXT PRIMARY KEY, name TEXT NOT NULL, address TEXT, city TEXT NOT NULL,
  state TEXT, zip TEXT, lat REAL, lng REAL, metro TEXT, inspection_date TEXT, original_score INTEGER,
  risk_score INTEGER, weighted_score INTEGER, vetted_grade TEXT, infractions TEXT, summaries TEXT,
  inspection_count INTEGER DEFAULT 1, source TEXT, source_url TEXT, updated_at TEXT, kind TEXT);
CREATE INDEX idx_restaurants_city ON restaurants(city);
CREATE INDEX idx_restaurants_geo ON restaurants(lat, lng);
CREATE INDEX idx_restaurants_name_nocase ON restaurants(name COLLATE NOCASE);
CREATE TABLE inspections (id TEXT PRIMARY KEY, restaurant_id TEXT NOT NULL, inspection_date TEXT,
  risk_score INTEGER, original_score INTEGER, inspection_type TEXT, results TEXT, violations TEXT,
  source_id TEXT, source_url TEXT);
CREATE INDEX idx_inspections_restaurant ON inspections(restaurant_id, inspection_date DESC);`;

const recent = monthsAgo(1);
const old = '2020-01-01';
const R = (id, name, city, state, lat, lng, grade, score, date = recent, extra = {}) => ({
  id, name, address: `${id.slice(0, 3)} Main St`, city, state, zip: '75201', lat, lng, metro: '',
  inspection_date: date, original_score: null, risk_score: score, weighted_score: score, vetted_grade: grade,
  infractions: '["pests"]', summaries: JSON.stringify([{ text: '15: 3717-1-03.2(J) Food in contact with an un...', verbatim: '15: 3717-1-03.2(J) Food in contact with an unclean surface. **Observed cut broccoli', severity: 'WARNING' }]),
  inspection_count: 2, source: 'Dallas Code Compliance', source_url: 'https://example.gov/r/1', ...extra,
});

const ROWS = [
  R('aaaaaaaaaaaaaaa1', "Joe'S Pizza", 'Dallas', 'TX', 32.7800, -96.8000, 'A', 95),
  R('aaaaaaaaaaaaaaa2', "Joe'S Pizza Express", 'Dallas', 'TX', 32.7810, -96.8010, 'F', 74),
  R('aaaaaaaaaaaaaaa3', 'Pizza Hut', 'Dallas', 'TX', 32.7900, -96.8000, 'C', 72),
  R('aaaaaaaaaaaaaaa4', "Joe'S Pizza", 'Austin', 'TX', 30.2700, -97.7400, 'B', 85),
  R('aaaaaaaaaaaaaaa5', 'Taco Stand', 'Mckinney', 'TX', 33.1972, -96.6397, 'F', 55),
  R('aaaaaaaaaaaaaaa6', 'Old Diner', 'Dallas', 'TX', 32.7805, -96.8005, 'F', 50, old),
  R('aaaaaaaaaaaaaaa7', '100% Burger_Bar', 'Dallas', 'TX', 32.7, -96.7, 'A', 99),
];

function makeDb(rows = ROWS) {
  const sqlite = new DatabaseSync(':memory:');
  sqlite.exec(SCHEMA);
  const cols = Object.keys(rows[0]);
  const ins = sqlite.prepare(`INSERT INTO restaurants (${cols}) VALUES (${cols.map(() => '?')})`);
  for (const r of rows) ins.run(...cols.map(c => r[c]));
  sqlite.prepare("INSERT INTO inspections (id, restaurant_id, inspection_date, risk_score, inspection_type, results) VALUES ('i1','aaaaaaaaaaaaaaa2',?,74,'Routine','Pests seen')").run(recent);
  const queries = [];
  return {
    queries,
    exec: sql => sqlite.exec(sql),
    // D1's batch: every statement's result, in order
    async batch(list) { return Promise.all(list.map(st => st.all())); },
    prepare(sql) {
      const stmt = sqlite.prepare(sql);
      let args = [];
      const api = {
        bind(...a) { args = a; return api; },
        async all() { queries.push(sql); return { results: stmt.all(...args).map(r => ({ ...r })) }; },
        async first() { queries.push(sql); const r = stmt.get(...args); return r ? { ...r } : null; },
      };
      return api;
    },
  };
}

let ipCounter = 0;
function ctx(path, { env = { DB: makeDb() }, method = 'GET', body, ip } = {}) {
  const headers = { 'cf-connecting-ip': ip || `10.0.0.${(ipCounter += 1) % 250}` };
  const init = { method, headers };
  if (body !== undefined) {
    init.body = typeof body === 'string' ? body : JSON.stringify(body);
    headers['content-type'] = 'application/json';
  }
  return { request: new Request(`https://dinescores.com${path}`, init), env, waitUntil() {} };
}

const getJson = async path => {
  const res = await apiGet(ctx(path));
  return { status: res.status, body: await res.json(), res };
};

await test('input helpers', () => {
  assert.deepEqual(cityVariants('mckinney'), ['Mckinney', 'mckinney']);
  assert.ok(cityVariants("lee's summit").includes("Lee'S Summit"));
  assert.ok(cityVariants("lee's summit").includes("Lee's Summit"));
  assert.ok(cityVariants('st. louis').includes('St. Louis'));
  // a town is stored under one spelling and asked for under any
  for (const asked of ['saint petersburg', 'St Petersburg', 'st. petersburg', 'ST PETERSBURG']) {
    assert.ok(cityVariants(asked).includes('St. Petersburg'), asked);
  }
  assert.ok(cityVariants('st. augustine').includes('Saint Augustine'));
  assert.ok(cityVariants('winston salem').includes('Winston-Salem'));
  assert.ok(cityVariants('Winston-Salem').includes('Winston Salem'));
  assert.ok(cityVariants('mt pleasant').includes('Mount Pleasant'));
  assert.ok(cityVariants('mount holly').includes('Mt. Holly'));
  assert.ok(cityVariants('ft. worth').includes('Fort Worth'));
  assert.ok(cityVariants('port saint lucie').includes('Port St. Lucie'));
  assert.ok(cityVariants('howey in the hills').includes('Howey-In-The-Hills'));
  // a word that only starts like one is left alone, and the list stays short
  assert.deepEqual(cityVariants('stanton'), ['Stanton', 'stanton']);
  assert.deepEqual(cityVariants('Fortville'), ['Fortville']);
  assert.deepEqual(cityVariants('Dallas'), ['Dallas']);
  for (const asked of ['port saint lucie', "lee's summit", 'st. mt. ft. saint mount fort-a b c']) {
    assert.ok(cityVariants(asked).length <= CITY_VARIANTS_MAX, asked);
  }
  assert.deepEqual(nameTokens("Joe’s  Pizza"), ['joes', 'pizza']);
  assert.equal(normalizeState('texas'), 'TX');
  assert.equal(normalizeState('tx'), 'TX');
  assert.equal(normalizeState(''), '');
  assert.equal(normalizeState('Narnia'), null);
  assert.ok(Math.abs(distanceMiles(32.78, -96.8, 32.79, -96.8) - 0.69) < 0.01);
});

await test('search: every word must match, scoped by city and state, exact name first', async () => {
  const { status, body } = await getJson('/api/v1/restaurants/search?name=joes%20pizza&city=dallas&state=Texas');
  assert.equal(status, 200);
  assert.deepEqual(body.results.map(r => r.id), ['aaaaaaaaaaaaaaa1', 'aaaaaaaaaaaaaaa2']);
  const joe = body.results[0];
  assert.equal(joe.name, "Joe's Pizza");
  assert.equal(joe.grade, 'A');
  assert.match(joe.grade_meaning, /^A \(90-100\)/);
  assert.equal(joe.grade_label, 'Safe', 'the word the site shows beside the letter');
  assert.match(joe.grade_meaning, /Safe/);
  assert.equal(joe.dinescores_url, 'https://dinescores.com/restaurant/joes-pizza-aaaaaaaaaaaaaaa1');
  assert.equal(joe.official_report_url, 'https://example.gov/r/1');
  assert.equal(joe.violations, undefined, 'lists stay lean');
  assert.deepEqual(body.attribution, ATTRIBUTION);
  const all = await getJson('/api/v1/restaurants/search?name=pizza%20joe');
  assert.equal(all.body.count, 3, 'word order does not matter; no city = all cities');
  const mck = await getJson('/api/v1/restaurants/search?name=taco&city=McKinney');
  assert.equal(mck.body.count, 1, 'McKinney finds the stored Mckinney');
});

await test('search: without a city it reads the name index, never the whole table', async () => {
  // Security scan, 2026-12-22: a name search with no city was a LIKE scan
  // of every restaurant, and an MCP batch ran twenty of them per request.
  const db = makeDb();
  const env = { DB: db };
  const r = await apiGet(ctx('/api/v1/restaurants/search?name=joes%20pizza&state=TX', { env }));
  assert.equal(r.status, 200);
  assert.deepEqual((await r.json()).results.map(x => x.id).sort(),
    ['aaaaaaaaaaaaaaa1', 'aaaaaaaaaaaaaaa2', 'aaaaaaaaaaaaaaa4'], "'joes' reads the joe range and finds Joe's");
  const sql = db.queries.at(-1);
  assert.match(sql, /INDEXED BY idx_restaurants_name_nocase/);
  assert.ok(!/ UNION /.test(sql), 'one statement a range: D1 refused a UNION of six');
  assert.ok(db.queries.filter(q => /INDEXED BY idx_restaurants_name_nocase/.test(q)).length >= 4);
  // Each range is read on the index, never as a scan of the table
  const sqlite = new DatabaseSync(':memory:');
  sqlite.exec(SCHEMA);
  const plan = sqlite.prepare(`EXPLAIN QUERY PLAN ${sql}`).all(...Array(sql.split('?').length - 1).fill('x'))
    .map(row => row.detail);
  assert.ok(!plan.some(d => /SCAN restaurants\b(?! USING)/.test(d)), plan.join(' | '));
  assert.ok(plan.some(d => /USING INDEX idx_restaurants_name_nocase \(name>\? AND name<\?\)/.test(d)),
    plan.join(' | '));
  // Seeds: the name as typed, then its words (a trailing s dropped), never
  // "the" or "and", at most four, each also after "the "
  assert.equal(seedRanges([], ''), null);
  assert.equal(seedRanges(['the'], 'the'), null);
  assert.equal(seedRanges(nameTokens('one two three four five'), 'one two three four five').length, 8);
  assert.deepEqual(seedRanges(['mcdonalds'])[0].binds.slice(0, 2), ['mcdonald', 'mcdonale']);
  assert.deepEqual(seedRanges(['bjs'])[0].binds.slice(0, 2), ['bj', 'bk'], "BJ's with or without the apostrophe");
  assert.deepEqual(seedRanges(['pf', 'changs'], 'P.F. Chang’s')[0].binds[0], "p.f. chang's", 'the typed name first');
  const short = await apiGet(ctx('/api/v1/restaurants/search?name=the', { env }));
  assert.equal(short.status, 400);
  assert.equal((await short.json()).error, 'name_too_short');
  // Names that start with a short word or a number, typed in full, are found
  const chains = makeDb([...ROWS,
    R('bbbbbbbbbbbbbbb1', 'El Pollo Loco', 'Phoenix', 'AZ', 33.4, -112, 'A', 96),
    R('bbbbbbbbbbbbbbb2', "P.F. Chang'S", 'Austin', 'TX', 30.3, -97.7, 'B', 86),
    R('bbbbbbbbbbbbbbb3', "Bj'S Restaurant & Brewhouse", 'Plano', 'TX', 33.0, -96.7, 'A', 93),
    R('bbbbbbbbbbbbbbb4', '7-Eleven #35112', 'Dallas', 'TX', 32.8, -96.8, 'A', 98),
  ]);
  const found = async q => (await (await apiGet(ctx(`/api/v1/restaurants/search?name=${encodeURIComponent(q)}`, { env: { DB: chains } }))).json()).results.map(x => x.id);
  assert.deepEqual(await found('El Pollo Loco'), ['bbbbbbbbbbbbbbb1']);
  assert.deepEqual(await found("P.F. Chang's"), ['bbbbbbbbbbbbbbb2']);
  assert.deepEqual(await found('BJs Restaurant'), ['bbbbbbbbbbbbbbb3']);
  assert.deepEqual(await found("BJ's"), ['bbbbbbbbbbbbbbb3']);
  assert.deepEqual(await found('7-Eleven'), ['bbbbbbbbbbbbbbb4']);
  assert.deepEqual(await found('pollo loco'), [], 'a word inside the name needs a city');
  assert.deepEqual((await (await apiGet(ctx('/api/v1/restaurants/search?name=pollo%20loco&city=Phoenix', { env: { DB: chains } }))).json()).results.map(x => x.id), ['bbbbbbbbbbbbbbb1']);
  // A city still matches the words anywhere in the name
  const city = await getJson('/api/v1/restaurants/search?name=pizza&city=Dallas');
  assert.equal(city.body.count, 3);
  // A database without the index is refused, never scanned
  const noIndex = { prepare(q) { if (/INDEXED BY/.test(q)) throw new Error('no such index: idx_restaurants_name_nocase'); return db.prepare(q); } };
  await assert.rejects(searchRestaurants(noIndex, { name: 'pizza' }), e => e.code === 'city_required');
});

await test('search: every LIKE pattern fits D1\'s 50-byte limit', async () => {
  // A 60-letter name was an internal error on D1 (2026-12-22)
  const bytes = v => new TextEncoder().encode(v).length;
  const long = `${'a'.repeat(60)} ${'é'.repeat(40)} pizza`;
  for (const t of nameTokens(long)) assert.ok(bytes(`%${t}%`) <= 48, t);
  for (const r of seedRanges(nameTokens(long), long)) assert.ok(bytes(r.binds[2]) <= 48, r.binds[2]);
  const db = makeDb();
  const seen = [];
  const spy = { ...db, prepare(sql) { const st = db.prepare(sql); return { bind(...a) { seen.push(...a); return st.bind(...a); }, all: st.all }; },
    batch: db.batch };
  await searchRestaurants(spy, { name: long });
  await searchRestaurants(spy, { name: long, city: 'Dallas' });
  for (const b of seen.filter(v => typeof v === 'string' && v.includes('%'))) assert.ok(bytes(b) <= 50, b);
});

await test('search: LIKE wildcards are word breaks, never patterns', async () => {
  assert.deepEqual(nameTokens('100% Burger_Bar'), ['100', 'burger', 'bar']);
  assert.equal((await getJson('/api/v1/restaurants/search?name=100%25%20burger_bar')).body.count, 1);
  assert.equal((await getJson('/api/v1/restaurants/search?name=%25%25')).body.error, 'missing_name');
});

await test('search: errors are 400 with a code, never cached', async () => {
  const a = await getJson('/api/v1/restaurants/search?name=a');
  assert.equal(a.status, 400);
  assert.equal(a.body.error, 'missing_name');
  assert.equal(a.res.headers.get('Cache-Control'), 'public, max-age=0');
  const b = await getJson('/api/v1/restaurants/search?name=pizza&state=Narnia');
  assert.equal(b.body.error, 'invalid_state');
  const c = await getJson('/api/v1/nope');
  assert.equal(c.status, 404);
});

await test('restaurant: violations in plain words, history, grade note', async () => {
  const { status, body } = await getJson('/api/v1/restaurants/aaaaaaaaaaaaaaa2');
  assert.equal(status, 200);
  const r = body.restaurant;
  assert.equal(r.grade, 'F');
  assert.match(r.grade_note, /live pests, droppings or sewage/);
  assert.equal(r.violations[0].severity, 'Moderate');
  assert.equal(r.violations[0].finding, 'Food in contact with an unclean surface');
  assert.equal(r.inspection_history.length, 1);
  assert.equal(r.inspection_history[0].result, 'Pests seen');
  const slug = await getJson('/api/v1/restaurants/joes-pizza-express-aaaaaaaaaaaaaaa2');
  assert.equal(slug.status, 200, 'a full page slug works as an id');
  assert.equal((await getJson('/api/v1/restaurants/ffffffffffffffff')).status, 404);
  assert.equal((await getJson('/api/v1/restaurants/xyz')).status, 400);
});

await test('near: radius, nearest first, grade and recency filters', async () => {
  const { body } = await getJson('/api/v1/restaurants/near?lat=32.78&lng=-96.80&radius_miles=1');
  assert.deepEqual(body.results.map(r => r.id), ['aaaaaaaaaaaaaaa1', 'aaaaaaaaaaaaaaa6', 'aaaaaaaaaaaaaaa2', 'aaaaaaaaaaaaaaa3']);
  assert.ok(body.results[0].distance_miles <= body.results[1].distance_miles);
  const low = await getJson('/api/v1/restaurants/near?lat=32.78&lng=-96.80&grade=C,F&since_months=18');
  assert.deepEqual(low.body.results.map(r => r.id), ['aaaaaaaaaaaaaaa2', 'aaaaaaaaaaaaaaa3']);
  const capped = await getJson('/api/v1/restaurants/near?lat=32.78&lng=-96.80&radius_miles=500');
  assert.equal(capped.body.query.radius_miles, 10);
  assert.equal((await getJson('/api/v1/restaurants/near?lat=95&lng=0')).body.error, 'invalid_location');
  assert.equal((await getJson('/api/v1/restaurants/near')).body.error, 'missing_location');
  assert.equal((await getJson('/api/v1/restaurants/near?lat=1&lng=1&grade=Z')).body.error, 'invalid_grade');
});

await test('lowest: recent C and F only, F first', async () => {
  const { body } = await getJson('/api/v1/restaurants/lowest?city=Dallas&state=TX');
  assert.deepEqual(body.results.map(r => r.id), ['aaaaaaaaaaaaaaa2', 'aaaaaaaaaaaaaaa3'], 'the 2020 F is too old');
  assert.equal((await getJson('/api/v1/restaurants/lowest')).body.error, 'missing_city');
});

// Dallas places whose grades have different reasons, in two ZIPs
const future = `${new Date().getUTCFullYear() + 1}-12-01`;
const LOW = [
  R('bbbbbbbbbbbbbbb1', 'Roach Corner', 'Dallas', 'TX', 32.78, -96.8, 'F', 91, recent, { zip: '75230-2459', original_score: 93, summaries: '[{"text":"Roaches found","severity":"CRITICAL"}]' }),
  R('bbbbbbbbbbbbbbb2', 'Failed Grill', 'Dallas', 'TX', 32.78, -96.8, 'F', 66, recent, { zip: '75230', original_score: 15, summaries: '[]', source: 'Waco-McLennan County Public Health District' }),
  R('bbbbbbbbbbbbbbb3', 'Low Visit', 'Dallas', 'TX', 32.78, -96.8, 'F', 74, recent, { zip: '75230', risk_score: 62, original_score: 62, summaries: '[]' }),
  R('bbbbbbbbbbbbbbb4', 'Plain F', 'Dallas', 'TX', 32.78, -96.8, 'F', 52, recent, { zip: '75201', summaries: '[]' }),
  R('bbbbbbbbbbbbbbb5', 'Plain C', 'Dallas', 'TX', 32.78, -96.8, 'C', 74, recent, { zip: '75230', summaries: '[]' }),
  R('bbbbbbbbbbbbbbb6', 'Capped C', 'Dallas', 'TX', 32.78, -96.8, 'C', 91, recent, { zip: '75230', summaries: '[]' }),
  R('bbbbbbbbbbbbbbb7', 'Mystery F', 'Dallas', 'TX', 32.78, -96.8, 'F', 88, recent, { zip: '75230', summaries: '[]' }),
  R('bbbbbbbbbbbbbbb8', 'Typed A Year Ahead', 'Dallas', 'TX', 32.78, -96.8, 'F', 40, future, { zip: '75230', summaries: '[]' }),
  R('bbbbbbbbbbbbbbb9', 'No Zip', 'Dallas', 'TX', 32.78, -96.8, 'F', 60, recent, { zip: null, summaries: '[]' }),
];
const lowDb = () => {
  const db = makeDb(LOW);
  db.exec(`INSERT INTO inspections (id, restaurant_id, inspection_date, risk_score, results, violations)
    VALUES ('v2','bbbbbbbbbbbbbbb2','${recent}',65,'FAILED','[]')`);
  return db;
};
const lowest = async (query, env = { DB: lowDb() }) => (await apiGet(ctx(`/api/v1/restaurants/lowest?${query}`, { env }))).json();

await test('lowest: one ZIP code of the city', async () => {
  const all = await lowest('city=Dallas&state=TX');
  assert.equal(all.query.zip, undefined, 'an answer with no zip reads as before');
  assert.equal(all.count, 8, 'every C and F but the future-dated one');
  assert.ok(!all.results.some(r => r.name === 'Typed A Year Ahead'), 'a date after today is no recent inspection');
  for (const zip of ['75230', '75230-2459', '%2075230%20']) {
    const body = await lowest(`city=Dallas&state=TX&zip=${zip}`);
    assert.equal(body.query.zip, '75230');
    assert.deepEqual(body.results.map(r => r.name), ['Failed Grill', 'Low Visit', 'Mystery F', 'Roach Corner', 'Plain C', 'Capped C']);
  }
  const none = await lowest('city=Dallas&zip=75999');
  assert.equal(none.count, 0);
  assert.match(none.note, /75999/);
  for (const zip of ['7523', '75230x', 'dallas', '752301']) {
    const res = await apiGet(ctx(`/api/v1/restaurants/lowest?city=Dallas&zip=${zip}`, { env: { DB: lowDb() } }));
    assert.equal(res.status, 400);
    assert.equal((await res.json()).error, 'invalid_zip');
  }
  assert.ok(CACHE_PARAMS.includes('zip'), 'a ZIP is part of the cache key, or one ZIP would answer for another');
});

await test('lowest: the reason for each grade and the department\'s own number', async () => {
  const by = Object.fromEntries((await lowest('city=Dallas')).results.map(r => [r.name, r]));
  assert.deepEqual(by['Roach Corner'].grade_reason, { code: 'live_pests', text: 'Live pests or droppings recorded' });
  assert.equal(by['Roach Corner'].official_score, 93);
  assert.equal(by['Roach Corner'].official_score_text, 'Official score 93');
  assert.equal(by['Failed Grill'].grade_reason.code, 'failed_inspection');
  assert.equal(by['Failed Grill'].official_score_text, '15 demerits');
  assert.deepEqual(by['Low Visit'].grade_reason, { code: 'low_latest_inspection', text: 'Latest inspection scored 62' });
  assert.deepEqual(by['Plain F'].grade_reason, { code: 'score', text: 'Its score of 52 is under 70' });
  assert.equal(by['Plain F'].official_score_text, null);
  assert.deepEqual(by['Plain C'].grade_reason, { code: 'score', text: 'Its score of 74 is between 70 and 79' });
  assert.equal(by['Capped C'].grade_reason, null, 'grade_note says why a C sits over its score');
  assert.match(by['Capped C'].grade_note, /dead or trapped pests/);
  assert.equal(by['Mystery F'].grade_reason, null, 'nothing on record: never a guess');
  for (const r of Object.values(by)) {
    if (r.name !== 'Failed Grill') assert.ok(!/failed/i.test((r.grade_reason || {}).text || ''), `${r.name} was not failed`);
  }
});

await test('lowest: a reason that cannot be read never costs the answer', async () => {
  const db = lowDb();
  db.batch = async () => { throw new Error('D1 is overloaded'); };
  const body = await lowest('city=Dallas&zip=75230', { DB: db });
  assert.equal(body.count, 6);
  assert.equal(body.results.find(r => r.name === 'Roach Corner').grade_reason, null);
  assert.equal(body.results.find(r => r.name === 'Low Visit').grade_reason.code, 'low_latest_inspection');
});

await test('one restaurant carries its reason; a search or nearby list is as before', async () => {
  const env = { DB: lowDb() };
  const one = await (await apiGet(ctx('/api/v1/restaurants/bbbbbbbbbbbbbbb2', { env }))).json();
  assert.equal(one.restaurant.grade_reason.code, 'failed_inspection');
  const a = await getJson('/api/v1/restaurants/aaaaaaaaaaaaaaa1');
  assert.equal(a.body.restaurant.grade_reason, null, 'an A needs none');
  const list = await (await apiGet(ctx('/api/v1/restaurants/search?name=grill&city=Dallas', { env }))).json();
  assert.ok(list.results.length && !('grade_reason' in list.results[0]));
});

await test('queries stay on indexes or are capped', async () => {
  const env = { DB: makeDb() };
  await apiGet(ctx('/api/v1/restaurants/near?lat=32.78&lng=-96.8', { env }));
  await apiGet(ctx('/api/v1/restaurants/lowest?city=Dallas', { env }));
  await apiGet(ctx('/api/v1/restaurants/lowest?city=Dallas&zip=75201', { env }));
  await apiGet(ctx('/api/v1/restaurants/aaaaaaaaaaaaaaa2', { env }));
  // the grade reasons read at most one answer's rows, by primary key and index
  for (const sql of env.DB.queries) assert.match(sql, /LIMIT|WHERE id (?:=|IN \()|INDEXED BY idx_inspections_restaurant/);
});

await test('coverage: from the cities index, filtered by state', () => {
  const index = { total: 900, cities: [
    { city: 'Dallas', state: 'TX', restaurant_count: 500, grade_a: 400, grade_f: 10, latest_inspection: '2026-11-20' },
    { city: 'Austin', state: 'TX', restaurant_count: 300, grade_a: 200, grade_f: 5, latest_inspection: '2026-10-01' },
    { city: 'Reno', state: 'NV', restaurant_count: 100, grade_a: 90, grade_f: 1, latest_inspection: '2026-11-01' },
  ] };
  const all = coverageFrom(index);
  assert.equal(all.states[0].state, 'TX');
  assert.equal(all.states[0].restaurants, 800);
  assert.equal(all.states[0].latest_inspection, '2026-11-20');
  assert.equal(coverageFrom(index, { state: 'nevada' }).cities.length, 1);
});

await test('coverage: the state index lists states of small towns', () => {
  const index = { total: 950, cities: [
    { city: 'Dallas', state: 'TX', restaurant_count: 500, grade_a: 400, grade_f: 10, latest_inspection: '2026-11-20' },
  ], states: [
    { state: 'TX', restaurants: 900, cities: 40, latest_inspection: '2026-11-21' },
    { state: 'CT', restaurants: 50, cities: 6, latest_inspection: '2026-12-02' },
  ] };
  const all = coverageFrom(index);
  assert.deepEqual(all.states.map(s => [s.state, s.restaurants]), [['TX', 900], ['CT', 50]]);
  assert.equal(all.states[1].state_name, 'Connecticut');
  assert.equal(all.cities.length, 1);
});

await test('database down: 503, not cached', async () => {
  const res = await apiGet(ctx('/api/v1/restaurants/search?name=pizza', { env: {} }));
  assert.equal(res.status, 503);
});

await test('geocoder: Census answer parsed; failures are null', async () => {
  const ok = async () => new Response(JSON.stringify({ result: { addressMatches: [{ matchedAddress: '1 MAIN ST, DALLAS, TX', coordinates: { x: -96.8, y: 32.78 } }] } }));
  assert.deepEqual(await geocodeAddress('1 Main St Dallas TX', ok), { lat: 32.78, lng: -96.8, matched_address: '1 MAIN ST, DALLAS, TX' });
  assert.equal(await geocodeAddress('1 Main St Dallas TX', async () => new Response('{"result":{"addressMatches":[]}}')), null);
  assert.equal(await geocodeAddress('1 Main St Dallas TX', async () => { throw new Error('down'); }), null);
  assert.equal(await geocodeAddress('x'), null);
});

await test('rate limit: per client, per minute, 429 with Retry-After', async () => {
  resetRateLimits();
  const env = { DB: makeDb(), PUBLIC_API_RATE_PER_MIN: '3' };
  const codes = [];
  for (let i = 0; i < 5; i++) codes.push((await apiGet(ctx('/api/v1', { env, ip: '1.2.3.4' }))).status);
  assert.deepEqual(codes, [200, 200, 200, 429, 429]);
  const r = await apiGet(ctx('/api/v1', { env, ip: '1.2.3.4' }));
  assert.ok(Number(r.headers.get('Retry-After')) >= 1);
  assert.equal((await apiGet(ctx('/api/v1', { env, ip: '5.6.7.8' }))).status, 200, 'other clients unaffected');
  assert.equal(await checkRateLimit(new Request('https://x/'), {}, { scope: 't', perMinute: 1, now: 0 }), null);
  assert.ok(await checkRateLimit(new Request('https://x/'), {}, { scope: 't', perMinute: 1, now: 1 }));
  assert.equal(await checkRateLimit(new Request('https://x/'), {}, { scope: 't', perMinute: 1, now: 60001 }), null, 'window resets');
  const bound = { API_RATE_LIMITER: { limit: async () => ({ success: false }) } };
  assert.deepEqual(await checkRateLimit(new Request('https://x/'), bound, { scope: 'b', perMinute: 99 }), { retryAfter: 60 });
  resetRateLimits();
});

await test('rate limit: an IPv6 sender is keyed on its /64 where asked (the contact form)', () => {
  assert.equal(ipv6Network('2001:db8:85a3:1:2:3:4:5'), '2001:db8:85a3:1::/64');
  assert.equal(ipv6Network('2001:0db8:0000:0042::abcd'), '2001:db8:0:42::/64');
  assert.equal(ipv6Network('[2001:db8:1:2:3::4]'), '2001:db8:1:2::/64');
  assert.equal(ipv6Network('1.2.3.4'), null);
  assert.equal(ipv6Network('::ffff:1.2.3.4'), null, 'an IPv4 sender stays keyed on its address');
  assert.equal(ipv6Network('2001:db8:1:2:3:4:5:6:7'), null);
  const req = ip => new Request('https://x/', { headers: { 'cf-connecting-ip': ip } });
  const net = { network: true };
  assert.equal(clientKey(req('2001:db8:1:2::a'), net), clientKey(req('2001:db8:1:2:ffff:1:2:3'), net));
  assert.notEqual(clientKey(req('2001:db8:1:2::a'), net), clientKey(req('2001:db8:1:3::a'), net));
  assert.equal(clientKey(req('9.9.9.9'), net), '9.9.9.9');
  // The API and MCP count by address: AI connectors share their servers' networks
  assert.notEqual(clientKey(req('2001:db8:1:2::a')), clientKey(req('2001:db8:1:2::b')));
});

await test('rate limit: a cost counts one request as several', async () => {
  resetRateLimits();
  const req = new Request('https://x/', { headers: { 'cf-connecting-ip': '7.7.7.7' } });
  assert.equal(await checkRateLimit(req, {}, { scope: 'c', perMinute: 5, cost: 4, now: 0 }), null);
  assert.ok(await checkRateLimit(req, {}, { scope: 'c', perMinute: 5, cost: 2, now: 1 }));
  let calls = 0;
  const bound = { API_RATE_LIMITER: { limit: async () => ({ success: (calls += 1) < 3 }) } };
  assert.deepEqual(await checkRateLimit(req, bound, { scope: 'd', perMinute: 99, cost: 5 }), { retryAfter: 60 });
  assert.equal(calls, 3, 'the binding is asked once per unit, stopping at the first refusal');
  resetRateLimits();
});

await test('openapi: every documented path answers', async () => {
  const spec = openApiSpec();
  assert.equal(spec.openapi, '3.1.0');
  const samples = {
    '/api/v1/restaurants/search': '?name=pizza',
    '/api/v1/restaurants/near': '?lat=32.78&lng=-96.8',
    '/api/v1/restaurants/lowest': '?city=Dallas',
    '/api/v1/restaurants/{id}': '',
  };
  for (const p of Object.keys(spec.paths)) {
    if (p === '/api/v1/coverage') continue; // needs the cities index; covered above
    if (p.startsWith('/api/v1/insights/')) continue; // need the insights table: tests/test_insights_api.mjs
    const path = p.replace('{id}', 'aaaaaaaaaaaaaaa1') + samples[p];
    const res = await route(ctx(path));
    assert.equal(res.status, 200, path);
  }
  const low = spec.paths['/api/v1/restaurants/lowest'].get.parameters;
  assert.deepEqual(low.map(p => [p.name, p.required]), [['city', true], ['state', false], ['zip', false], ['limit', false]]);
  // every field an answer carries is documented
  const documented = Object.keys(spec.components.schemas.Restaurant.properties);
  for (const r of (await lowest('city=Dallas')).results) {
    for (const key of Object.keys(r)) assert.ok(documented.includes(key), `${key} is in the OpenAPI description`);
  }
  const served = await getJson('/api/v1/openapi.json');
  assert.equal(served.body.info.title, 'DineScores public API');
});

// ------------------------------------------------------------------ MCP

const rpc = async (body, env) => {
  const res = await mcpPost(ctx('/mcp', { method: 'POST', body, env }));
  return { status: res.status, body: res.status === 202 ? null : await res.json(), res };
};

await test('mcp: initialize negotiates the protocol version', async () => {
  const { body, res } = await rpc({ jsonrpc: '2.0', id: 1, method: 'initialize', params: { protocolVersion: '2025-06-18', capabilities: {}, clientInfo: { name: 't', version: '1' } } });
  assert.equal(body.result.protocolVersion, '2025-06-18');
  assert.deepEqual(body.result.capabilities, { tools: { listChanged: false } });
  assert.equal(body.result.serverInfo.name, 'dinescores');
  assert.match(body.result.instructions, /dinescores_url/);
  assert.equal(res.headers.get('Access-Control-Allow-Origin'), '*');
  const future = await rpc({ jsonrpc: '2.0', id: 2, method: 'initialize', params: { protocolVersion: '2099-01-01' } });
  assert.equal(future.body.result.protocolVersion, SUPPORTED_PROTOCOL_VERSIONS[0]);
});

await test('mcp: notifications get 202, unknown methods -32601, bad JSON -32700', async () => {
  assert.equal((await rpc({ jsonrpc: '2.0', method: 'notifications/initialized' })).status, 202);
  assert.equal((await rpc({ jsonrpc: '2.0', id: 3, method: 'nope' })).body.error.code, -32601);
  assert.equal((await rpc('{not json')).body.error.code, -32700);
  assert.equal((await rpc({ jsonrpc: '2.0', id: 4, method: 'ping' })).body.result.constructor, Object);
  const batch = await rpc([{ jsonrpc: '2.0', id: 5, method: 'ping' }, { jsonrpc: '2.0', method: 'notifications/initialized' }]);
  assert.equal(batch.body.length, 1);
  assert.equal(mcpGet().status, 405);
});

await test('mcp: tools are listed read-only with valid schemas', async () => {
  const { body } = await rpc({ jsonrpc: '2.0', id: 6, method: 'tools/list' });
  const names = body.result.tools.map(t => t.name);
  assert.deepEqual(names, ['search_restaurants', 'get_restaurant', 'find_restaurants_near', 'lowest_scores_in_city', 'food_safety_priorities', 'worst_for_problem', 'chain_food_safety_report', 'compare_chains', 'get_coverage', 'search', 'fetch']);
  for (const t of TOOLS) {
    assert.equal(t.inputSchema.type, 'object');
    assert.equal(t.annotations.readOnlyHint, true);
    assert.ok(t.description.length > 20);
  }
});

const call = async (name, args, env) => (await rpc({ jsonrpc: '2.0', id: 7, method: 'tools/call', params: { name, arguments: args } }, env)).body;

await test('mcp: search_restaurants and get_restaurant return the API records', async () => {
  const s = await call('search_restaurants', { name: "Joe's Pizza", city: 'Dallas', state: 'TX' });
  assert.equal(s.result.isError, undefined);
  assert.equal(s.result.structuredContent.results[0].id, 'aaaaaaaaaaaaaaa1');
  assert.deepEqual(JSON.parse(s.result.content[0].text), s.result.structuredContent);
  const g = await call('get_restaurant', { id: 'aaaaaaaaaaaaaaa2' });
  assert.equal(g.result.structuredContent.restaurant.grade, 'F');
  assert.ok(g.result.structuredContent.attribution.disclaimer);
});

await test('mcp: tool errors are isError results, not protocol errors', async () => {
  const bad = await call('get_restaurant', { id: 'nope' });
  assert.equal(bad.result.isError, true);
  assert.match(bad.result.content[0].text, /16-character/);
  const near = await call('find_restaurants_near', {});
  assert.equal(near.result.isError, true);
  const unknown = await call('drop_tables', {});
  assert.equal(unknown.error.code, -32602);
  const down = await call('search_restaurants', { name: 'pizza' }, {});
  assert.match(down.result.content[0].text, /temporarily unavailable/);
});

await test('mcp: near and lowest', async () => {
  const n = await call('find_restaurants_near', { latitude: 32.78, longitude: -96.8, grades: ['C', 'F'], recent_only: true });
  assert.deepEqual(n.result.structuredContent.results.map(r => r.id), ['aaaaaaaaaaaaaaa2', 'aaaaaaaaaaaaaaa3']);
  const l = await call('lowest_scores_in_city', { city: 'dallas' });
  assert.equal(l.result.structuredContent.results[0].grade, 'F');
  // the ZIP reaches the API, and is optional
  const z = await call('lowest_scores_in_city', { city: 'Dallas', state: 'TX', zip: '75230', limit: 2 }, { DB: lowDb() });
  assert.deepEqual(z.result.structuredContent.results.map(r => r.name), ['Failed Grill', 'Low Visit']);
  assert.equal(z.result.structuredContent.results[0].grade_reason.code, 'failed_inspection');
  const badZip = await call('lowest_scores_in_city', { city: 'Dallas', zip: '12' }, { DB: lowDb() });
  assert.equal(badZip.result.isError, true);
  assert.match(badZip.result.content[0].text, /five-digit/);
  const tool = TOOLS.find(t => t.name === 'lowest_scores_in_city');
  assert.deepEqual(tool.inputSchema.required, ['city']);
  assert.deepEqual(Object.keys(tool.inputSchema.properties), ['city', 'state', 'zip', 'limit']);
  const doc = JSON.parse((await call('fetch', { id: 'bbbbbbbbbbbbbbb2' }, { DB: lowDb() })).result.content[0].text);
  assert.match(doc.text, /Why: Failed inspection \(the health department's own result\)\./);
  assert.match(doc.text, /own number for that inspection: 15 demerits\./);
});

await test('mcp: free-text search and fetch (ChatGPT shape)', async () => {
  assert.deepEqual(parseFreeText("Joe's Pizza Dallas TX")[1], { name: "Joe's Pizza", city: 'Dallas', state: 'TX' });
  assert.deepEqual(parseFreeText('taco stand in mckinney, texas'), [{ name: 'taco stand', city: 'mckinney', state: 'TX' }]);
  assert.deepEqual(parseFreeText('pizza hut new york'), [
    { name: 'pizza hut', city: '', state: 'NY' }, { name: 'pizza', city: 'hut', state: 'NY' },
  ]);
  const s = await call('search', { query: "Joe's Pizza Austin TX" });
  const results = JSON.parse(s.result.content[0].text).results;
  assert.equal(results.length, 1);
  assert.equal(results[0].id, 'aaaaaaaaaaaaaaa4');
  assert.match(results[0].title, /grade B/);
  assert.match(results[0].url, /^https:\/\/dinescores\.com\/restaurant\//);
  const f = await call('fetch', { id: results[0].id });
  const doc = JSON.parse(f.result.content[0].text);
  assert.equal(doc.id, 'aaaaaaaaaaaaaaa4');
  assert.match(doc.text, /DineScores grade: B/);
  assert.match(doc.text, /not affiliated/);
  assert.equal(doc.metadata.grade, 'B');
});

await test('mcp: rate limited with a JSON-RPC error', async () => {
  resetRateLimits();
  const env = { DB: makeDb(), MCP_RATE_PER_MIN: '1' };
  const first = await mcpPost(ctx('/mcp', { method: 'POST', body: { jsonrpc: '2.0', id: 1, method: 'ping' }, env, ip: '9.9.9.9' }));
  assert.equal(first.status, 200);
  const second = await mcpPost(ctx('/mcp', { method: 'POST', body: { jsonrpc: '2.0', id: 1, method: 'ping' }, env, ip: '9.9.9.9' }));
  assert.equal(second.status, 429);
  assert.equal((await second.json()).error.code, -32000);
  resetRateLimits();
});

await test('mcp: a batch charges each tool call and runs at most a few', async () => {
  resetRateLimits();
  const tool = id => ({ jsonrpc: '2.0', id, method: 'tools/call', params: { name: 'get_restaurant', arguments: { id: 'aaaaaaaaaaaaaaa1' } } });
  const post = (body, env, ip) => mcpPost(ctx('/mcp', { method: 'POST', body, env, ip }));
  const env = { DB: makeDb(), MCP_RATE_PER_MIN: '4' };
  const three = await post([tool(1), tool(2), tool(3)], env, '8.8.4.4');
  assert.equal(three.status, 200);
  assert.deepEqual((await three.json()).map(m => m.id), [1, 2, 3], 'answered in order');
  // 3 of 4 spent: a batch of two more is over the limit
  const two = await post([tool(4), tool(5)], env, '8.8.4.4');
  assert.equal(two.status, 429);
  assert.equal((await two.json()).error.code, -32000);
  const many = await post(Array.from({ length: MAX_BATCH_TOOL_CALLS + 1 }, (_, i) => tool(i)), { DB: makeDb() }, '8.8.8.8');
  assert.equal(many.status, 400);
  assert.match((await many.json()).error.message, /at most 5 tool calls/);
  // pings and notifications are not tool calls
  const pings = await post(Array.from({ length: 20 }, (_, i) => ({ jsonrpc: '2.0', id: i, method: 'ping' })), { DB: makeDb() }, '8.8.8.9');
  assert.equal(pings.status, 200);
  resetRateLimits();
});

await test('publicRestaurant: missing fields are null, not undefined', () => {
  const r = publicRestaurant({ id: 'aaaaaaaaaaaaaaa9', name: 'X', city: 'Y' });
  assert.equal(r.grade, null);
  assert.equal(r.score, null);
  assert.equal(r.latitude, null);
  assert.deepEqual(r.issue_types, []);
});

await test('publicRestaurant: a report link is http(s) or null', () => {
  const r = publicRestaurant({ id: 'aaaaaaaaaaaaaaa9', name: 'X', city: 'Y', source_url: 'javascript:alert(1)' }, {
    history: [{ id: 'h', inspection_date: '2026-01-01', risk_score: 90, source_url: 'data:text/html,x' }],
  });
  assert.equal(r.official_report_url, null);
  assert.equal(r.official_report_kind, null);
  assert.equal(r.inspection_history[0].report_url, null);
  assert.equal(publicRestaurant({ id: 'aaaaaaaaaaaaaaa9', name: 'X', city: 'Y', source_url: 'https://e.gov/r' }).official_report_url, 'https://e.gov/r');
});

await test('publicRestaurant: facility_type names institutional kitchens', () => {
  assert.equal(publicRestaurant({ id: 'aaaaaaaaaaaaaaa9', name: 'Taco Joint', city: 'Y' }).facility_type, 'restaurant');
  assert.equal(publicRestaurant({ id: 'aaaaaaaaaaaaaaa9', name: 'Grace Commons', city: 'Y', kind: 'care' }).facility_type, 'care');
  assert.equal(publicRestaurant({ id: 'aaaaaaaaaaaaaaa9', name: 'Lincoln Elementary', city: 'Y' }).facility_type, 'school');
  const props = openApiSpec().components.schemas.Restaurant.properties;
  assert.ok(props.facility_type.enum.includes('hospital'));
});

console.log(`ok ${passed} public API / MCP tests`);
