// The MCP server submitted to Google's app directory (/mcp/google/v1):
//   node tests/test_mcp_google.mjs            check
//   node tests/test_mcp_google.mjs --write    store the list again. Only before
//     Google has reviewed it: after that a change goes in a v2.
// No network. D1 is stood in for by node:sqlite with the pipeline's schema.
import assert from 'node:assert/strict';
import fs from 'node:fs';
import { onRequestGet, onRequestOptions, onRequestPost } from '../functions/mcp/google/v1.js';
import { onRequestPost as mcpPost, TOOLS } from '../functions/mcp.js';
import { GOOGLE_INSTRUCTIONS, GOOGLE_TOOLS } from '../functions/_lib/mcp_google.js';
import { AREAS, resolveProblem } from '../functions/_lib/insight_problems.js';
import { CHAIN_KINDS } from '../functions/_lib/insights.js';
import { monthsAgo } from '../functions/_lib/public_api.js';
import { d1, pipelineSql } from './d1_sqlite.mjs';

const FIXTURE = new URL('./fixtures/mcp_google_v1.json', import.meta.url);
const listed = { instructions: GOOGLE_INSTRUCTIONS, tools: GOOGLE_TOOLS };
if (process.argv.includes('--write')) {
  fs.writeFileSync(FIXTURE, `${JSON.stringify(listed, null, 1)}\n`);
  console.log('wrote', FIXTURE.pathname);
}

let passed = 0;
async function test(name, fn) {
  try { await fn(); passed += 1; } catch (e) { console.error(`FAIL ${name}`); throw e; }
}

const recent = monthsAgo(1);
const FINDING = { text: 'Food in contact with an unclean surface', verbatim: 'Food in contact with an unclean surface. Observed cut broccoli', severity: 'WARNING' };
const db = d1();
db.sqlite.exec(pipelineSql('D1_SCHEMA_SQL'));
const add = db.sqlite.prepare(`INSERT INTO restaurants (id, name, address, city, state, zip, lat, lng, inspection_date, risk_score,
  weighted_score, vetted_grade, infractions, summaries, inspection_count, source, source_url)
  VALUES (?, ?, '1 Main St', ?, ?, ?, ?, ?, ?, ?, ?, ?, '["pests"]', ?, 2, ?, 'https://example.gov/r/1')`);
const id = n => n.toString(16).padStart(16, '0');
for (let i = 1; i <= 30; i += 1) {
  add.run(id(i), `Taco Stand ${i}`, 'Dallas', 'TX', '75201', 32.78 + i / 10000, -96.8, recent, 60, 60, 'F', JSON.stringify([FINDING]), 'Dallas Code Compliance');
}
add.run(id(99), 'Riverside Diner', 'Riverside', 'CA', '92501', 33.95, -117.39, recent, 80, 80, 'B', '[]', 'Riverside County Environmental Health');
const visit = db.sqlite.prepare("INSERT INTO inspections (id, restaurant_id, inspection_date, risk_score, inspection_type, results) VALUES (?, ?, ?, 60, 'Routine', '')");
for (let i = 1; i <= 15; i += 1) visit.run(`v${i}`, id(1), monthsAgo(i));
db.sqlite.exec(`CREATE TABLE city_index (city TEXT, state TEXT, restaurant_count INTEGER, grade_a INTEGER, grade_f INTEGER,
    avg_score REAL, south REAL, north REAL, west REAL, east REAL, latest_inspection TEXT);
  CREATE TABLE city_index_meta (id INTEGER PRIMARY KEY, total INTEGER, built_at TEXT);
  CREATE TABLE state_index (state TEXT PRIMARY KEY, restaurants INTEGER, cities INTEGER, latest_inspection TEXT);
  INSERT INTO city_index_meta VALUES (1, 31, '');
  INSERT INTO state_index VALUES ('TX', 9000, 90, '${recent}'), ('CT', 50, 6, '${recent}');
  INSERT INTO city_index VALUES ('St. Paul', 'TX', 40, 30, 1, 90, 32, 33, -97, -96, '${recent}');
  CREATE TABLE insights (scope TEXT, key TEXT, body TEXT, run TEXT, PRIMARY KEY (scope, key));`);
const town = db.sqlite.prepare(`INSERT INTO city_index VALUES (?, 'TX', ?, 5, 1, 90, 32, 33, -97, -96, '${recent}')`);
for (let i = 1; i <= 70; i += 1) town.run(`Town ${i}`, 100 + i);
const insight = db.sqlite.prepare("INSERT INTO insights VALUES (?, ?, ?, 'r')");
insight.run('meta', 'meta', JSON.stringify({ as_of: '2026-12-28', chains: {} }));
insight.run('overview', 'us|90', JSON.stringify({
  places: 5000, departments: 12, from: '2026-09-30', to: '2026-12-27', grades: { A: 4000, B: 700, C: 200, F: 100 }, none_cited: 1000, states: 40,
  areas: [{ area: 'maintenance', cited: 2000, share: 0.4, points_share: 0.2 }], state_top: { TX: ['holding_temps'] },
  problems: [{ problem: 'holding_temps', cited: 500, share: 0.1, points: 900, points_share: 0.2, serious: 100, low_share: 0.42, a_share: 0.09, cold: 400, hot: 90, states_top3: 30 }],
}));

let ip = 0;
const post = async (body, handler = onRequestPost, env = { DB: db }) => {
  const res = await handler({
    request: new Request('https://dinescores.com/mcp/google/v1', {
      method: 'POST', body: JSON.stringify(body),
      headers: { 'content-type': 'application/json', 'cf-connecting-ip': `10.2.0.${(ip += 1) % 250}` },
    }), env, waitUntil() {},
  });
  return { status: res.status, body: res.status === 202 ? null : await res.json() };
};
const rpc = async (method, params, handler) => (await post({ jsonrpc: '2.0', id: 1, method, params }, handler)).body;
const call = async (name, args = {}) => {
  const { result } = await rpc('tools/call', { name, arguments: args });
  assert.deepEqual(result.content.map(c => c.type), ['text'], name);
  assert.equal(result.structuredContent, undefined, 'text only: Google does not read structuredContent');
  return result.isError ? result : { ...JSON.parse(result.content[0].text), bytes: result.content[0].text.length };
};

await test('the tool list and instructions are the ones Google reviews', () => {
  assert.deepEqual(JSON.parse(JSON.stringify(listed)), JSON.parse(fs.readFileSync(FIXTURE, 'utf8')),
    'Google keeps a copy of this list and may disable an app that changes it: put the change in a v2 (functions/_lib/mcp_google.js)');
});

await test('served over the same transport, with its own list', async () => {
  const init = await rpc('initialize', { protocolVersion: '2025-11-25', capabilities: {}, clientInfo: { name: 't', version: '1' } });
  assert.equal(init.result.protocolVersion, '2025-11-25', "the newest version Google's client speaks");
  assert.equal(init.result.instructions, GOOGLE_INSTRUCTIONS);
  assert.equal((await rpc('initialize', { protocolVersion: '2026-07-28' })).result.protocolVersion, '2025-11-25');
  assert.equal((await post({ jsonrpc: '2.0', method: 'notifications/initialized' })).status, 202);
  assert.deepEqual((await rpc('tools/list')).result.tools, GOOGLE_TOOLS);
  assert.equal((await rpc('tools/call', { name: 'fetch', arguments: { id: id(1) } })).error.code, -32602, 'a tool of /mcp alone');
  const get = onRequestGet();
  assert.equal(get.status, 405);
  assert.match((await get.json()).message, /dinescores\.com\/mcp\/google\/v1 /);
  assert.equal(onRequestOptions().status, 204);
  // /mcp keeps its own
  assert.deepEqual((await rpc('tools/list', {}, mcpPost)).result.tools, TOOLS);
});

await test("the list follows Google's rules", () => {
  assert.equal(GOOGLE_TOOLS.length, 9);
  for (const t of GOOGLE_TOOLS) {
    assert.ok(TOOLS.some(x => x.name === t.name), `${t.name} is answered by mcp.js`);
    assert.deepEqual(t.annotations, { title: t.title, readOnlyHint: true, destructiveHint: false, idempotentHint: true, openWorldHint: false });
    for (const [k, p] of Object.entries(t.inputSchema.properties)) assert.ok(p.description, `${t.name}.${k} is described`);
    // a tool says what it returns, in its own words: no orders, no other tool
    const words = JSON.stringify(t);
    assert.doesNotMatch(words, /\b(MUST|ALWAYS|NEVER|CRITICAL|IMPORTANT)\b/);
    for (const o of TOOLS) if (o.name !== t.name && o.name.includes('_')) assert.ok(!words.includes(o.name), `${t.name} names ${o.name}`);
  }
  for (const o of TOOLS) if (o.name.includes('_')) assert.ok(!GOOGLE_INSTRUCTIONS.includes(o.name));
  assert.doesNotMatch(JSON.stringify(listed), /\u2014|\brating of\b|ChatGPT|Claude|OpenAI/);
});

await test('the values written out in the list are still ones the API takes', () => {
  const type = GOOGLE_TOOLS.find(t => t.name === 'compare_chains').inputSchema.properties.chain_type;
  for (const k of type.enum) assert.ok(k === 'all' || CHAIN_KINDS[k], k);
  for (const a of ['temperature', 'contamination', 'hygiene', 'pests', 'maintenance', 'records']) assert.ok(AREAS[a], a);
  for (const p of ['roaches', 'hand sinks', 'cold holding', 'broken equipment']) assert.ok(resolveProblem(p), p);
});

await test('lists are short and carry what an answer needs', async () => {
  const low = await call('lowest_scores_in_city', { city: 'Dallas', state: 'TX' });
  assert.equal(low.results.length, 10, 'ten by default');
  const r = low.results[0];
  for (const k of ['id', 'name', 'address', 'grade', 'score', 'latest_inspection_date', 'inspected_by', 'dinescores_url']) assert.ok(r[k], k);
  for (const k of ['latitude', 'map_url', 'grade_meaning', 'official_score_kind']) assert.ok(!(k in r), k);
  assert.equal(typeof r.grade_reason, 'string');
  assert.match(low.source, /dinescores\.com/);
  assert.ok(low.bytes < 7000, `${low.bytes} bytes`);
  assert.equal((await call('lowest_scores_in_city', { city: 'Dallas', state: 'TX', limit: 500 })).results.length, 25);
  assert.equal((await call('find_restaurants_near', { latitude: 32.78, longitude: -96.8, grades: ['C', 'F'], limit: 3 })).results.length, 3);
  const one = await call('search_restaurants', { name: 'Riverside Diner', city: 'Riverside', state: 'CA' });
  assert.equal(one.results[0].grade, 'B');
});

await test('one restaurant: findings, reason and a capped history', async () => {
  const x = await call('get_restaurant', { id: id(1) });
  assert.equal(x.grade, 'F');
  assert.ok(x.grade_reason);
  assert.equal(x.findings[0].severity, 'Moderate');
  assert.match(x.findings[0].inspector_notes, /broccoli/);
  assert.equal(x.inspection_history.length, 12);
  assert.equal(x.official_report_url, 'https://example.gov/r/1');
  assert.ok(x.disclaimer);
  assert.match((await call('get_restaurant', { id: id(99) })).findings_note, /No findings are on file/);
});

await test('coverage: states, one state, one city', async () => {
  const all = await call('get_coverage');
  assert.deepEqual(all.states.map(s => s.state), ['Texas', 'Connecticut']);
  assert.equal(all.cities, undefined);
  const tx = await call('get_coverage', { state: 'texas' });
  assert.equal(tx.state.places, 9000);
  assert.equal(tx.cities.length, 60);
  assert.equal(tx.cities[0].city, 'Town 70');
  assert.match(tx.note, /60 largest of 71/);
  assert.equal((await call('get_coverage', { state: 'TX', city: 'Saint Paul' })).city.places, 40);
  assert.match((await call('get_coverage', { state: 'TX', city: 'Nowhere' })).note, /smaller town/);
  const ct = await call('get_coverage', { state: 'CT' });
  assert.equal(ct.state.places, 50, 'a state of small towns is covered');
  assert.match((await call('get_coverage', { state: 'NV' })).note, /no inspection data/);
  assert.equal((await call('get_coverage', { city: 'Reno' })).isError, true);
});

await test('broad questions and errors', async () => {
  const p = await call('food_safety_priorities');
  assert.match(p.answer, /biggest opportunity/);
  assert.equal(p.top_three_by_state, undefined);
  const bad = await call('get_restaurant', { id: 'nope' });
  assert.equal(bad.isError, true);
  assert.match(bad.content[0].text, /16-character/);
  assert.equal((await call('find_restaurants_near', {})).isError, true);
  const down = (await post({ jsonrpc: '2.0', id: 1, method: 'tools/call', params: { name: 'search_restaurants', arguments: { name: 'taco' } } }, onRequestPost, {})).body;
  assert.match(down.result.content[0].text, /temporarily unavailable/);
});

console.log(`ok ${passed} Google MCP tests`);
