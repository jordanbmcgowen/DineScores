// The broad food safety answers (/api/v1/insights/*, functions/_lib/insights.js)
// and their MCP tools: node tests/test_insights_api.mjs. No network.
import assert from 'node:assert/strict';
import { DatabaseSync } from 'node:sqlite';
import { onRequestGet as apiGet } from '../functions/api/v1/[[path]].js';
import { onRequestPost as mcpPost, TOOLS } from '../functions/mcp.js';
import { openApiSpec } from '../functions/_lib/openapi.js';
import { resolveChain, parseDays } from '../functions/_lib/insights.js';
import { resolveProblem, PROBLEMS, AREAS, describe } from '../functions/_lib/insight_problems.js';

let passed = 0;
async function test(name, fn) {
  try { await fn(); passed += 1; } catch (e) { console.error(`FAIL ${name}`); throw e; }
}

const v = (cited, share, peer, ratio, low, high) => ({ cited, share, peer_share: peer, ratio, low, high });
const problem = (code, extra = {}) => ({ problem: code, cited: 500, share: 0.1, points: 900, points_share: 0.2, serious: 100, low_share: 0.42, a_share: 0.09, ...extra });
const overview = (extra = {}) => ({
  places: 5000, departments: 12, from: '2026-09-30', to: '2026-12-27', grades: { A: 4000, B: 700, C: 200, F: 100 }, none_cited: 1000,
  areas: [{ area: 'maintenance', cited: 2000, share: 0.4, points_share: 0.2 }],
  problems: [problem('holding_temps', { cold: 400, hot: 90, states_top3: 30 }), problem('floors_walls')], ...extra,
});
const rank = list => ({ list });
const chainRow = (chain, name, kind, places, ...n) => ({ chain, name, kind, places, ...v(...n) });
const ROWS = {
  'meta meta': { as_of: '2026-12-28', chains: { mcdonalds: ["McDonald's", 'restaurant', {}], 'pf-changs': ["P.F. Chang's", 'restaurant', {}], '7-eleven': ['7-Eleven', 'convenience', {}], 'cook-out': ['Cook Out', 'restaurant', {}], moes: ["Moe's Southwest Grill", 'restaurant', {}], 'taco-bell': ['Taco Bell', 'restaurant', {}], 'taco-bueno': ['Taco Bueno', 'restaurant', {}] } },
  'overview us|90': overview({ states: 40, state_top: { TX: ['holding_temps', 'hand_sinks', 'floors_walls'] } }),
  'overview tx|90': overview(),
  'overview tx/dallas|365': overview(),
  'worst maintenance|us|90': { cited_places: 2000, places: 5000, list: [
    { id: 'aaaaaaaaaaaaaaa1', day: '2026-12-01', points: 30, findings: 9, problems: ['floors_walls', 'plumbing'], found: ['Floor drain backing up'] },
    { id: 'aaaaaaaaaaaaaaa9', day: '2026-12-01', points: 20, findings: 9, problems: ['plumbing'], found: ['gone since'] },
    { id: 'aaaaaaaaaaaaaaa2', day: '2026-10-01', points: 10, findings: 3, problems: ['plumbing'], found: [] }] },
  'worst maintenance|tx/dallas|365': { cited_places: 20, places: 200, list: [{ id: 'aaaaaaaaaaaaaaa1', day: '2026-12-01', points: 30, findings: 9, problems: ['floors_walls'], found: [] }] },
  'chains maintenance|90': rank([chainRow('taco-bell', 'Taco Bell', 'restaurant', 300, 200, 0.66, 0.4, 1.6, 1.4, 1.8), chainRow('7-eleven', '7-Eleven', 'convenience', 300, 200, 0.6, 0.4, 1.5, 1.3, 1.7), chainRow('mcdonalds', "McDonald's", 'restaurant', 900, 90, 0.1, 0.4, 0.25, 0.2, 0.3)]),
  'chains all|365': rank([chainRow('taco-bell', 'Taco Bell', 'restaurant', 300, 30, 0.1, 0.05, 2, 1.5, 2.5), chainRow('mcdonalds', "McDonald's", 'restaurant', 900, 9, 0.01, 0.05, 0.2, 0.1, 0.3)]),
  'chain mcdonalds|365': {
    chain: 'mcdonalds', name: "McDonald's", kind: 'restaurant', places: 900, states: 40, departments: 100, from: '2025-12-29', to: '2026-12-27',
    grades: { A: 880, B: 11, C: 5, F: 4 }, none_cited: 300, low: { places: 9, share: 0.01, peer_share: 0.05, ratio: 0.2, low: 0.1, high: 0.3 }, points_ratio: 0.7,
    areas: [{ area: 'maintenance', ...v(400, 0.44, 0.4, 1.1, 1.06, 1.2) }],
    problems: [
      { problem: 'holding_temps', ...v(80, 0.09, 0.14, 0.63, 0.5, 0.7), points_share: 0.1, extra_points: -200, serious: 60 },
      { problem: 'plumbing', ...v(120, 0.13, 0.1, 1.3, 1.2, 1.4), points_share: 0.08, extra_points: 90, serious: 10 }],
    by_state: [{ state: 'TX', places: 60, low: 2, expected_low: 3.1, points_ratio: 1.2, top: ['plumbing', 'holding_temps'] }],
    units: [{ id: 'aaaaaaaaaaaaaaa2', day: '2026-10-01', top: ['plumbing'] }, { id: 'aaaaaaaaaaaaaaa3', day: '2026-10-01', top: ['holding_temps'] }],
  },
};

function makeDb({ insights = true } = {}) {
  const sqlite = new DatabaseSync(':memory:');
  sqlite.exec(`CREATE TABLE restaurants (id TEXT PRIMARY KEY, name TEXT, address TEXT, city TEXT, state TEXT, zip TEXT, lat REAL, lng REAL,
    inspection_date TEXT, original_score INTEGER, risk_score INTEGER, weighted_score INTEGER, vetted_grade TEXT, infractions TEXT,
    summaries TEXT, inspection_count INTEGER, source TEXT, source_url TEXT, kind TEXT)`);
  const add = sqlite.prepare(`INSERT INTO restaurants (id, name, address, city, state, inspection_date, risk_score, weighted_score, vetted_grade, source, source_url)
    VALUES (?, ?, '1 Main St', ?, ?, ?, 60, 60, 'F', 'Dallas Code Compliance', 'https://example.gov/r')`);
  add.run('aaaaaaaaaaaaaaa1', 'Old Diner', 'Dallas', 'TX', '2026-12-01');
  add.run('aaaaaaaaaaaaaaa2', "Mcdonald'S 12", 'Dallas', 'TX', '2026-12-20');
  add.run('aaaaaaaaaaaaaaa3', "Mcdonald'S 13", 'Tulsa', 'OK', '2026-10-01');
  if (insights) {
    sqlite.exec('CREATE TABLE insights (scope TEXT, key TEXT, body TEXT, run TEXT, PRIMARY KEY (scope, key)) WITHOUT ROWID');
    const ins = sqlite.prepare("INSERT INTO insights VALUES (?, ?, ?, 'r')");
    for (const [k, body] of Object.entries(ROWS)) ins.run(...k.split(/ (.*)/).slice(0, 2), JSON.stringify(body));
  }
  const queries = [];
  return {
    queries, sqlite,
    prepare(sql) {
      let args = [];
      const api = {
        bind(...a) { args = a; return api; },
        async all() { queries.push([sql, args]); return { results: sqlite.prepare(sql).all(...args).map(r => ({ ...r })) }; },
        async first() { queries.push([sql, args]); return sqlite.prepare(sql).get(...args) || null; },
      };
      return api;
    },
  };
}

let ip = 0;
const headers = () => ({ 'cf-connecting-ip': `10.1.0.${(ip += 1) % 250}` });
async function get(path, db = makeDb()) {
  const res = await apiGet({ request: new Request(`https://dinescores.com/api/v1/insights/${path}`, { headers: headers() }), env: { DB: db }, waitUntil() {} });
  return { status: res.status, body: await res.json(), db };
}
async function tool(name, args, db = makeDb()) {
  const res = await mcpPost({ request: new Request('https://dinescores.com/mcp', { method: 'POST', headers: headers(), body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'tools/call', params: { name, arguments: args } }) }), env: { DB: db }, waitUntil() {} });
  return (await res.json()).result;
}

await test('what people type finds the problem', () => {
  for (const [asked, want] of Object.entries({
    maintenance: 'maintenance', Pests: 'pests', mice: 'rodents', 'dirty floors': 'floors_walls', 'broken equipment': 'equipment_repair',
    'holding temps': 'holding_temps', holding_temps: 'holding_temps', bathrooms: 'restrooms', 'hot water': 'plumbing', unicorns: null, '': null,
  })) assert.equal(resolveProblem(asked), want, asked);
  for (const code of [...Object.keys(PROBLEMS), ...Object.keys(AREAS)]) {
    assert.equal(resolveProblem(code), code);
    assert.equal(resolveProblem(describe(code).label), code);
    assert.doesNotMatch(JSON.stringify(describe(code)), /violation|\bratings?\b|\u2014/i, 'brand book words');
  }
});

await test('what people type finds the chain', () => {
  const { chains } = ROWS['meta meta'];
  for (const [asked, want] of Object.entries({
    "McDonald's": 'mcdonalds', 'mcdonalds restaurants': 'mcdonalds', 'McDonald’s': 'mcdonalds', 'PF Changs': 'pf-changs', '7 eleven': '7-eleven',
    "Moe's": 'moes', cookout: 'cook-out', taco: null, "Joe's": null, '': null,
  })) assert.equal(resolveChain(asked, chains), want, asked);
  assert.equal(parseDays('30', 90), 90);
  assert.equal(parseDays('200', 90), 365);
  assert.throws(() => parseDays('soon', 90));
});

await test('the biggest opportunity: country, state, and a city with one window', async () => {
  const { status, body, db } = await get('priorities');
  assert.equal(status, 200);
  assert.match(body.answer, /^The biggest opportunity in the United States: cold food not kept cold.*\. Inspectors cited it at 10% of the 5,000 kitchens.*last 90 days, 42% of those graded C or F and 9% of those graded A\.$/);
  assert.equal(body.priorities[0].code, 'holding_temps');
  assert.ok(body.priorities[0].what_fixes_it);
  assert.equal(body.priorities[0].states_where_it_is_in_the_top_three, 30);
  assert.ok(body.attribution.disclaimer);
  assert.ok(db.queries.length <= 3 && db.queries.every(([sql]) => /FROM insights WHERE \(scope = \? AND key = \?\)/.test(sql)), 'primary key reads only');
  const dallas = (await get('priorities?state=Texas&city=dallas&days=90')).body;
  assert.equal(dallas.question.days, 365);
  assert.match(dallas.question.note, /no 90-day answer/);
  assert.equal((await get('priorities?city=Dallas')).body.error, 'missing_state');
  assert.equal((await get('priorities?state=WY')).status, 404);
  assert.equal((await get('priorities?state=Narnia')).status, 400);
});

await test('the biggest problem with maintenance: places as they stand today, and chains', async () => {
  const { status, body, db } = await get('problems?problem=maintenance');
  assert.equal(status, 200);
  assert.deepEqual(body.places.map(p => p.name), ['Old Diner', "McDonald's 12"], 'a place that is gone is dropped');
  assert.deepEqual(body.places[0].what_inspectors_wrote, ['Floor drain backing up']);
  assert.equal(body.places[0].inspected_again_since, undefined);
  assert.equal(body.places[1].inspected_again_since, true);
  assert.deepEqual(body.chains.cited_more_than_neighbors.map(c => c.chain), ['Taco Bell'], 'restaurants unless asked');
  assert.deepEqual(body.chains.cited_less_than_neighbors.map(c => c.chain), ["McDonald's"]);
  assert.ok(db.queries.some(([sql]) => /FROM restaurants WHERE id IN/.test(sql)));
  const stores = (await get('problems?problem=upkeep&chain_type=convenience')).body;
  assert.deepEqual(stores.chains.cited_more_than_neighbors.map(c => c.chain), ['7-Eleven']);
  const city = (await get('problems?problem=dirty%20floors&state=TX&city=Dallas')).body;
  assert.equal(city.chains, undefined);
  assert.match(city.places_note, /City lists are kept by area/);
  assert.equal((await get('problems?problem=unicorns')).body.error, 'unknown_problem');
  assert.equal((await get('problems')).body.error, 'missing_problem');
});

await test('a chain: what to fix first', async () => {
  const { status, body } = await get("chain?chain=McDonald's");
  assert.equal(status, 200);
  assert.match(body.answer, /^Start with this at McDonald's: cold food not kept cold.*80 of 900 locations.*leaks, plumbing and hot water \(1\.3 times the expected rate\)\.$/);
  assert.deepEqual(body.fix_first.map(p => p.code), ['holding_temps', 'plumbing']);
  assert.deepEqual(body.worse_than_neighbors.map(p => p.code), ['plumbing']);
  assert.deepEqual(body.better_than_neighbors.map(p => p.code), ['holding_temps']);
  assert.equal(body.graded_c_or_f.compared_with_neighbors, 'better');
  assert.equal(body.locations_graded_c_or_f.length, 2);
  const tx = (await get('chain?chain=mcdonalds&state=TX')).body;
  assert.equal(tx.state_detail.places, 60);
  assert.deepEqual(tx.locations_graded_c_or_f.map(p => p.state), ['TX']);
  const none = await get('chain?chain=Taco');
  assert.equal(none.status, 404);
  assert.match(none.body.message, /Taco Bell, Taco Bueno/);
});

await test('chains ranked worst and best', async () => {
  const worst = (await get('chains')).body;
  assert.deepEqual(worst.chains.map(c => [c.rank, c.chain, c.places_graded_c_or_f]), [[1, 'Taco Bell', 30], [2, "McDonald's", 9]]);
  assert.equal((await get('chains?order=best')).body.chains[0].chain, "McDonald's");
  assert.equal((await get('chains?order=sideways')).status, 400);
  assert.equal((await get('chains?chain_type=spaceship')).status, 400);
});

await test('before the table exists the answer is a 503, not an error page', async () => {
  const r = await get('priorities', makeDb({ insights: false }));
  assert.equal(r.status, 503);
  assert.equal(r.body.error, 'insights_unavailable');
});

await test('the MCP tools answer the same, and every tool is read-only', async () => {
  const a = await tool('food_safety_priorities', {});
  assert.equal(a.structuredContent.priorities[0].code, 'holding_temps');
  assert.equal((await tool('worst_for_problem', { problem: 'maintenance' })).structuredContent.places.length, 2);
  assert.equal((await tool('chain_food_safety_report', { chain: "McDonald's" })).structuredContent.places, 900);
  assert.equal((await tool('compare_chains', { order: 'best' })).structuredContent.chains[0].chain, "McDonald's");
  assert.equal((await tool('chain_food_safety_report', { chain: 'Nobody' })).isError, true);
  assert.ok(TOOLS.every(t => t.annotations.readOnlyHint && t.title));
  for (const t of TOOLS.slice(4, 8)) assert.doesNotMatch(JSON.stringify(t), /violation|\u2014/);
});

await test('every documented insights path answers', async () => {
  const samples = { priorities: '', problems: '?problem=pests', chains: '', chain: '?chain=mcdonalds' };
  const paths = Object.keys(openApiSpec().paths).filter(p => p.startsWith('/api/v1/insights/')).map(p => p.split('/').pop());
  assert.deepEqual(paths.sort(), Object.keys(samples).sort());
  for (const p of paths) if (p !== 'problems') assert.equal((await get(p + samples[p])).status, 200, p);
});

console.log(`${passed} insights API tests passed`);
