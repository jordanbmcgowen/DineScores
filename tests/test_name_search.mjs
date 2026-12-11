// A name search with no area reads two ranges of idx_restaurants_name_nocase
// instead of scanning every restaurant (functions/api/restaurants.js).
import assert from 'node:assert/strict';
import fs from 'node:fs';
import zlib from 'node:zlib';
import { namePrefixRanges, handleGet } from '../functions/api/restaurants.js';

let passed = 0;
async function test(name, fn) {
  try { await fn(); passed++; } catch (e) { console.error(`FAIL ${name}`); throw e; }
}

const flat = ranges => ranges.flatMap(r => r.binds);

await test('ranges: the query and "the " + query, each a NOCASE range plus an exact LIKE', () => {
  const r = namePrefixRanges('Joe');
  assert.deepEqual(flat(r), ['joe', 'jof', 'joe%', 'the joe', 'the jof', 'the joe%']);
  assert.ok(r.every(x => (x.where.match(/COLLATE NOCASE/g) || []).length === 2 && !/ OR /.test(x.where)));
  assert.deepEqual(flat(namePrefixRanges('The Grill')), ['the grill', 'the grilm', 'the grill%'], 'no "the the"');
  assert.deepEqual(flat(namePrefixRanges('50%_off')).slice(0, 3), ['50%_off', '50%_ofg', '50\\%\\_off%']);
  assert.equal(namePrefixRanges(' a'), null, 'two characters after the spaces');
  assert.equal(namePrefixRanges('ab\uffff'), null);
});

const SQLITE = await import('node:sqlite').catch(() => null);

await test('sqlite: same rows as a prefix LIKE, read through the index', () => {
  if (!SQLITE) return;
  const db = new SQLITE.DatabaseSync(':memory:');
  const seed = zlib.gunzipSync(fs.readFileSync(new URL('../data/d1_seed_2026-12-11_name_nocase.sql.gz', import.meta.url))).toString();
  db.exec('CREATE TABLE restaurants (id TEXT PRIMARY KEY, name TEXT NOT NULL, inspection_date TEXT)');
  db.exec('CREATE INDEX idx_restaurants_name ON restaurants(name)');
  db.exec(seed);
  const names = ["JOE'S PIZZA", "Joe's Diner", 'joel crab', 'The Joe Bar', 'THE JOES', 'Jof Cafe', 'Big Joe',
    'Theater Grill', 'The Grill', '50%_off Tacos', '50x off', 'Café Joe', 'joe', 'Jo', 'Ýoe', '@home', 'Ahome', '[home'];
  const ins = db.prepare('INSERT INTO restaurants VALUES (?, ?, ?)');
  names.forEach((n, i) => ins.run(`r${i}`, n, `2026-01-${String(i + 1).padStart(2, '0')}`));
  const read = (q, extra = '') => {
    const r = namePrefixRanges(q);
    const sql = r.map(x => `SELECT name, inspection_date FROM restaurants INDEXED BY idx_restaurants_name_nocase WHERE ${extra}${x.where}`)
      .join(' UNION ') + ' ORDER BY inspection_date DESC LIMIT 50';
    return { sql, binds: r.flatMap(x => x.binds) };
  };
  for (const q of ['joe', 'JOE', "joe's", 'the joe', 'the', 'th', '50%_off', '50%', '@h', 'jo', 'grill', 'Ýo']) {
    const { sql, binds } = read(q);
    const got = db.prepare(sql).all(...binds).map(r => r.name);
    const lower = q.replace(/[A-Z]/g, ch => ch.toLowerCase());
    const want = names.filter(n => {
      const l = n.replace(/[A-Z]/g, ch => ch.toLowerCase());
      return l.startsWith(lower) || (!lower.startsWith('the ') && l.startsWith(`the ${lower}`));
    });
    const order = (a, b) => (a < b ? -1 : a > b ? 1 : 0);
    assert.deepEqual(got.sort(order), want.sort(order), q);
    assert.equal(new Set(got).size, got.length, `${q}: each place once`);
  }
  const { sql, binds } = read('joe');
  const plan = db.prepare(`EXPLAIN QUERY PLAN ${sql}`).all(...binds).map(p => p.detail);
  assert.equal(plan.filter(d => /SEARCH restaurants USING INDEX idx_restaurants_name_nocase \(name>\? AND name<\?\)/.test(d)).length, 2, plan.join(' | '));
  assert.ok(!plan.some(d => /^SCAN restaurants/.test(d)), plan.join(' | '));
});

function fakeEnv({ noIndex = false } = {}) {
  const calls = [];
  return {
    calls,
    env: {
      DB: {
        prepare(sql) {
          if (noIndex && /INDEXED BY/.test(sql)) throw new Error('no such index: idx_restaurants_name_nocase');
          return { bind: (...args) => { calls.push({ sql, args }); return { all: async () => ({ results: [] }) }; } };
        },
      },
    },
  };
}
const get = (env, qs) => handleGet({ request: new Request(`https://dinescores.com/api/restaurants?${qs}`), env });

await test('api: no area means the prefix ranges; an area keeps any part of the name', async () => {
  const a = fakeEnv();
  assert.equal((await get(a.env, 'q=Joe&fields=lite&limit=10&grade=A')).status, 200);
  const first = a.calls[0];
  assert.match(first.sql, /INDEXED BY idx_restaurants_name_nocase .* UNION SELECT .* ORDER BY inspection_date DESC LIMIT \?$/);
  assert.equal((first.sql.match(/vetted_grade = \?/g) || []).length, 2);
  assert.deepEqual(first.args, ['A', 'joe', 'jof', 'joe%', 'A', 'the joe', 'the jof', 'the joe%', 10]);

  const b = fakeEnv();
  await get(b.env, 'q=Joe&bbox=-97,32,-96,33&fields=lite&limit=30');
  assert.ok(!/INDEXED BY/.test(b.calls[0].sql));
  assert.deepEqual(b.calls[0].args, [32, 33, -97, -96, '%Joe%', 30]);

  const c = fakeEnv();
  await get(c.env, 'q=Joe&city=Dallas&state=TX');
  assert.deepEqual(c.calls[0].args.slice(0, 3), ['Dallas', 'TX', '%Joe%']);
});

await test('api: before the index exists the old scan answers', async () => {
  const a = fakeEnv({ noIndex: true });
  assert.equal((await get(a.env, 'q=Joe&fields=lite&limit=10')).status, 200);
  assert.equal(a.calls.length, 1, 'the failed index read binds nothing; the scan answers');
  assert.deepEqual(a.calls[0].args, ['%Joe%', 10]);
  assert.equal((await get(fakeEnv().env, 'q=J')).status, 400);
  assert.equal((await get(fakeEnv().env, 'fields=lite')).status, 400);
});

console.log(`test_name_search: ${passed} passed`);
