// The edge cache in front of every GET (functions/api/_utils.js) and the
// cheap-shapes rules of /api/restaurants: what keeps D1 standing when many
// people arrive at once (docs/traffic-spike-runbook.md).
import assert from 'node:assert/strict';
import {
  edgeCached, cacheKeyUrl, guarded, busyResponse, readDb, STALE_MAX_AGE,
} from '../functions/api/_utils.js';
import { handleGet, BBOX_MAX_WIDTH, BBOX_MAX_HEIGHT } from '../functions/api/restaurants.js';
import { attachReopened, resetFollowupsCache } from '../functions/_lib/followups.js';
import { readCityIndex } from '../functions/api/cities.js';

let passed = 0;
async function test(name, fn) {
  try { await fn(); passed++; } catch (e) { console.error(`FAIL ${name}`); throw e; }
}

// A stand-in for caches.default: keyed on the URL, like the real one.
function fakeCache({ broken = false } = {}) {
  const store = new Map();
  return {
    store,
    async match(req) {
      if (broken) throw new Error('cache down');
      const hit = store.get(new URL(req.url).toString());
      return hit ? new Response(hit.body.slice(0), { status: hit.status, headers: hit.headers }) : undefined;
    },
    async put(req, res) {
      if (broken) throw new Error('cache down');
      store.set(new URL(req.url).toString(), { status: res.status, headers: [...res.headers], body: await res.arrayBuffer() });
    },
  };
}
function useCache(cache) { globalThis.caches = { default: cache }; return cache; }

function ctx(url, { method = 'GET', accept } = {}) {
  const waits = [];
  const headers = accept ? { Accept: accept } : {};
  return { request: new Request(url, { method, headers }), env: {}, waitUntil: p => waits.push(p), waits };
}
const json = (data, maxAge = 3600, status = 200) => new Response(JSON.stringify(data), {
  status, headers: { 'Content-Type': 'application/json', 'Cache-Control': `public, max-age=${maxAge}` },
});
const settle = c => Promise.all(c.waits);

await test('cache key: tracking tags dropped, params sorted, cache-busters kept', () => {
  assert.equal(
    cacheKeyUrl('https://dinescores.com/restaurant/joes-ab12?utm_source=tiktok&fbclid=X1&UTM_Medium=s#top'),
    'https://dinescores.com/restaurant/joes-ab12');
  assert.equal(
    cacheKeyUrl('https://dinescores.com/api/restaurants?state=TX&gclid=1&city=Dallas&qa=s1&v=1'),
    'https://dinescores.com/api/restaurants?city=Dallas&qa=s1&state=TX&v=1');
  assert.equal(cacheKeyUrl('https://dinescores.com/?srsltid=abc&_gl=1*x'), 'https://dinescores.com/');
});

await test('cache key: a route keeps only the parameters it reads', async () => {
  // Security scan, 2026-12-22: `?x=<n>` was a new key, so every request with
  // a made-up parameter went to D1 (a sitemap shard reads 50,000 rows).
  assert.equal(cacheKeyUrl('https://dinescores.com/sitemaps/restaurants-0.xml?x=1&utm_source=a', []),
    'https://dinescores.com/sitemaps/restaurants-0.xml');
  assert.equal(cacheKeyUrl('https://dinescores.com/restaurant/a-1?x=9&followup=f1', ['followup']),
    'https://dinescores.com/restaurant/a-1?followup=f1');
  assert.equal(cacheKeyUrl('https://dinescores.com/api/restaurants/ab/history?qa=s1&zz=2', ['qa']),
    'https://dinescores.com/api/restaurants/ab/history?qa=s1', 'the QA audit still reaches past the cache');
  useCache(fakeCache());
  let calls = 0;
  const handler = async () => { calls++; return json({ n: calls }); };
  const params = { params: [] };
  for (const qs of ['', '?x=1', '?x=2', '?__stale=1', '?a=b&c=d']) {
    const c = ctx(`https://dinescores.com/sitemaps/restaurants-0.xml${qs}`);
    await edgeCached(c, handler, params);
    await settle(c);
  }
  assert.equal(calls, 1, 'made-up parameters are the same cached answer');
  // Each route names what it reads
  const { CACHE_PARAMS: restaurantParams } = await import('../functions/api/restaurants.js');
  const { CACHE_PARAMS: v1Params } = await import('../functions/api/v1/[[path]].js');
  assert.ok(['bbox', 'city', 'state', 'metro', 'q', 'grade', 'fields', 'limit', 'cursor'].every(p => restaurantParams.includes(p)));
  assert.ok(['name', 'q', 'city', 'state', 'limit', 'lat', 'lng', 'address', 'radius_miles', 'grade', 'since_months'].every(p => v1Params.includes(p)));
  // Every parameter a route's source reads is in its list: a parameter left
  // out would be served another request's answer from the cache.
  const { readFileSync } = await import('node:fs');
  const read = f => readFileSync(new URL(`../${f}`, import.meta.url), 'utf8');
  const named = src => new Set([...src.matchAll(/(?:searchParams|\bp)\.(?:get|has)\('([a-z_]+)'\)/g)].map(m => m[1]));
  const declared = src => {
    const m = src.match(/params: (\[[^\]]*\])|CACHE_PARAMS = (\[[^\]]*\])/);
    return JSON.parse((m[1] || m[2]).replace(/'/g, '"'));
  };
  for (const f of ['functions/api/restaurants.js', 'functions/api/v1/[[path]].js', 'functions/restaurant/[slug].js',
    'functions/api/map-cells.js', 'functions/sitemaps/[file].js', 'functions/api/cities.js', 'functions/api/totals.js',
    'functions/api/geo/suggest.js', 'functions/api/geo/where.js']) {
    const src = read(f);
    const keep = declared(src);
    for (const p of named(src)) assert.ok(keep.includes(p), `${f} reads ${p} but its cache key drops it`);
  }
});

await test('a crowd on one cold URL asks the handler once', async () => {
  const cache = useCache(fakeCache());
  let calls = 0;
  let release;
  const gate = new Promise(r => { release = r; });
  const handler = async () => { calls++; await gate; return json({ ok: 1 }); };
  const crowd = ['', '?utm_source=x', '?fbclid=y'].map(qs => ctx(`https://dinescores.com/restaurant/a-1${qs}`));
  const answers = crowd.map(c => edgeCached(c, handler));
  await new Promise(r => setTimeout(r, 5));
  release();
  const res = await Promise.all(answers);
  assert.equal(calls, 1);
  assert.deepEqual(res.map(r => r.headers.get('X-Edge-Cache')).sort(), ['MISS', 'SHARED', 'SHARED']);
  for (const r of res) assert.deepEqual(await r.json(), { ok: 1 }, 'every waiter gets its own readable body');
  await settle(crowd[0]);
  assert.ok(cache.store.has('https://dinescores.com/restaurant/a-1'));
  assert.ok(cache.store.has('https://dinescores.com/restaurant/a-1?__stale=1'));
  const stale = new Headers(cache.store.get('https://dinescores.com/restaurant/a-1?__stale=1').headers);
  assert.equal(stale.get('Cache-Control'), `public, max-age=${STALE_MAX_AGE}`);

  const again = await edgeCached(ctx('https://dinescores.com/restaurant/a-1?gclid=z'), handler);
  assert.equal(again.headers.get('X-Edge-Cache'), 'HIT');
  assert.equal(calls, 1);
});

await test('a waiter whose leader is stuck builds its own', async () => {
  useCache(fakeCache());
  let calls = 0;
  const handler = async () => {
    calls++;
    if (calls === 1) await new Promise(r => setTimeout(r, 200));
    return json({ n: calls });
  };
  const first = edgeCached(ctx('https://dinescores.com/api/x'), handler, { coalesceWaitMs: 20 });
  await new Promise(r => setTimeout(r, 5));
  const second = await edgeCached(ctx('https://dinescores.com/api/x'), handler, { coalesceWaitMs: 20 });
  assert.equal(second.headers.get('X-Edge-Cache'), 'MISS');
  assert.deepEqual(await second.json(), { n: 2 });
  assert.equal((await first).status, 200);
});

await test('D1 down: the last good copy, never stored as fresh', async () => {
  const cache = useCache(fakeCache());
  const url = 'https://dinescores.com/sitemaps/restaurants-0a.xml';
  const first = ctx(url);
  await edgeCached(first, async () => json({ v: 'good' }));
  await settle(first);
  cache.store.delete(url); // the fresh copy expired
  const down = async () => new Response('busy', { status: 503 });
  const r = await edgeCached(ctx(url), down);
  assert.equal(r.status, 200);
  assert.equal(r.headers.get('X-Edge-Cache'), 'STALE');
  assert.equal(r.headers.get('Cache-Control'), 'no-store');
  assert.deepEqual(await r.json(), { v: 'good' });
  assert.ok(!cache.store.has(url), 'the stale answer is not put back as fresh');

  const off = await edgeCached(ctx(url), down, { staleIfError: false });
  assert.equal(off.status, 503);
  const never = await edgeCached(ctx('https://dinescores.com/sitemaps/never.xml'), down);
  assert.equal(never.status, 503, 'no copy to fall back on');
});

await test('a handler that throws is a 503 with Retry-After, in the form asked for', async () => {
  useCache(fakeCache());
  const boom = async () => { throw new Error('D1_ERROR: overloaded\nstack'); };
  const api = await edgeCached(ctx('https://dinescores.com/api/restaurants/abc'), boom);
  assert.equal(api.status, 503);
  assert.equal(api.headers.get('Retry-After'), '30');
  assert.equal(api.headers.get('Cache-Control'), 'no-store');
  assert.deepEqual(await api.json(), { error: 'temporarily_unavailable' });
  const page = await edgeCached(ctx('https://dinescores.com/restaurant/b-2', { accept: 'text/html,*/*' }), boom);
  assert.equal(page.status, 503);
  assert.match(page.headers.get('Content-Type'), /text\/html/);
  assert.match(await page.text(), /very busy/);
  const direct = await guarded({ request: new Request('https://dinescores.com/x') }, boom);
  assert.equal(direct.status, 503);
  assert.equal(busyResponse(new Request('https://dinescores.com/x')).status, 503);
});

await test('only good answers with a max-age are stored', async () => {
  const cache = useCache(fakeCache());
  let calls = 0;
  const bad = async () => { calls++; return json({ error: 'missing_filter' }, 0, 400); };
  const c1 = ctx('https://dinescores.com/api/restaurants?grade=F');
  assert.equal((await edgeCached(c1, bad)).status, 400);
  await settle(c1);
  assert.equal((await edgeCached(ctx('https://dinescores.com/api/restaurants?grade=F'), bad)).status, 400);
  assert.equal(calls, 2);
  assert.equal(cache.store.size, 0);
  const post = await edgeCached(ctx('https://dinescores.com/api/contact', { method: 'POST' }), async () => json({ ok: 1 }));
  assert.equal(post.status, 200);
  assert.equal(cache.store.size, 0, 'a POST is never cached');
});

await test('a broken cache is a miss, never an error', async () => {
  useCache(fakeCache({ broken: true }));
  const c = ctx('https://dinescores.com/api/cities');
  const r = await edgeCached(c, async () => json({ total: 1 }));
  await settle(c);
  assert.equal(r.status, 200);
  assert.deepEqual(await r.json(), { total: 1 });
});

await test('readDb: a replica session when the binding has one, else the binding', () => {
  const session = { prepare() {} };
  const asked = [];
  const db = { withSession: c => { asked.push(c); return session; } };
  assert.equal(readDb({ DB: db }), session);
  assert.deepEqual(asked, ['first-unconstrained']);
  const plain = { prepare() {} };
  assert.equal(readDb({ DB: plain }), plain);
  const failing = { withSession() { throw new Error('old runtime'); } };
  assert.equal(readDb({ DB: failing }), failing);
  assert.equal(readDb({}), undefined);
});

// /api/restaurants against a fake D1 that records each statement.
function fakeD1({ fail } = {}) {
  const calls = [];
  return {
    calls,
    env: {
      DB: {
        prepare(sql) {
          const run = args => {
            calls.push({ sql, args });
            if (fail && fail.test(sql)) throw new Error('D1_ERROR: D1 DB is overloaded. Requests queued for too long.');
            return { results: [] };
          };
          return { bind: (...args) => ({ all: async () => run(args) }), all: async () => run([]) };
        },
      },
    },
  };
}
const get = (env, qs) => handleGet({ request: new Request(`https://dinescores.com/api/restaurants?${qs}`), env });
const errorOf = async r => (await r.json()).error;

await test('restaurants: a long search fits D1\'s 50-byte LIKE limit', async () => {
  // A 60-letter search answered 503: D1 refuses a LIKE pattern over 50 bytes.
  const likeBinds = calls => calls.flatMap(c => c.args).filter(a => typeof a === 'string' && a.includes('%'));
  const bytes = v => new TextEncoder().encode(v).length;
  for (const q of ['a'.repeat(60), 'é'.repeat(40), `${'%_'.repeat(30)}x`]) {
    for (const area of ['&city=Dallas&state=TX', '&bbox=-97.2,32.6,-96.5,33.1', '']) {
      const d = fakeD1();
      await get(d.env, `q=${encodeURIComponent(q)}${area}&fields=lite&limit=5`);
      const binds = likeBinds(d.calls);
      assert.ok(binds.length, `${area}: a LIKE was sent`);
      for (const b of binds) assert.ok(bytes(b) <= 50, `${bytes(b)} bytes: ${b}`);
    }
  }
});

await test('restaurants: shapes that would read the whole table answer 400 or 410', async () => {
  const d = fakeD1();
  let r = await get(d.env, 'cursor=&fields=lite&limit=30000');
  assert.equal(r.status, 410);
  assert.equal(await errorOf(r), 'cursor_removed');
  r = await get(d.env, 'grade=F&limit=5000');
  assert.equal(r.status, 400);
  assert.equal(await errorOf(r), 'missing_filter');
  r = await get(d.env, `bbox=-125,24,${-125 + BBOX_MAX_WIDTH + 1},49`);
  assert.equal(await errorOf(r), 'bbox_too_large');
  r = await get(d.env, `bbox=-100,20,-90,${20 + BBOX_MAX_HEIGHT + 1}`);
  assert.equal(await errorOf(r), 'bbox_too_large');
  for (const box of ['-96,33,-97,32', '-97,33,-96,32', '-97,32,Infinity,33', '-97,32,-96']) {
    r = await get(d.env, `bbox=${box}`);
    assert.equal(r.status, 400, box);
    assert.equal(await errorOf(r), 'invalid_bbox', box);
  }
  r = await get(d.env, `q=${encodeURIComponent('ab￿')}`);
  assert.equal(await errorOf(r), 'query_unsupported');
  assert.equal(d.calls.length, 0, 'none of them reached D1');
});

await test('restaurants: row caps follow the shape', async () => {
  const limitOf = async qs => { const d = fakeD1(); await get(d.env, qs); return d.calls[0].args.at(-1); };
  assert.equal(await limitOf('bbox=-97.2,32.6,-96.5,33.1&fields=lite&limit=30000'), 5000);
  assert.equal(await limitOf('city=Dallas&state=TX&fields=lite&limit=30000'), 30000);
  assert.equal(await limitOf('q=pizza&limit=1000'), 100);
  assert.equal(await limitOf('q=pizza&bbox=-97.2,32.6,-96.5,33.1&limit=1000'), 100);
  assert.equal(await limitOf('q=pizza&city=Dallas&state=TX&limit=1000'), 1000);
  assert.equal(await limitOf('bbox=-97.2,32.6,-96.5,33.1&grade=F'), 2000);
  // SQLite reads a negative LIMIT as none at all (security scan, 2026-12-22)
  assert.equal(await limitOf('bbox=-97.2,32.6,-96.5,33.1&limit=-1'), 2000);
  assert.equal(await limitOf('city=Dallas&state=TX&fields=lite&limit=-30000'), 2000);
  assert.equal(await limitOf('q=pizza&limit=-5'), 100);
  assert.equal(await limitOf('q=pizza&limit=0'), 100);
  assert.equal(await limitOf('city=Dallas&limit=abc'), 2000);
});

await test('restaurants: a busy D1 is a 503 with the stale copy, never a fallback scan', async () => {
  const d = fakeD1({ fail: /INDEXED BY/ });
  await assert.rejects(get(d.env, 'q=pizza&limit=10'), /overloaded/);
  assert.equal(d.calls.length, 1, 'no name LIKE scan after the index read failed');
  useCache(fakeCache());
  const r = await edgeCached(
    { request: new Request('https://dinescores.com/api/restaurants?q=pizza&limit=10'), env: d.env }, handleGet);
  assert.equal(r.status, 503);
});

await test('follow-ups: one grouped read per isolate while the copy is fresh', async () => {
  resetFollowupsCache();
  let reads = 0;
  const db = {
    prepare: () => ({
      all: async () => {
        reads++;
        await new Promise(r => setTimeout(r, 5));
        return { results: [{ restaurant_id: 'r1', status: 'cleared_to_reopen', d: '2026-12-01' }] };
      },
    }),
  };
  const recs = () => [{ i: 'r1', d: '2026-11-20' }, { i: 'r2', d: '2026-11-20' }];
  const [a, b] = await Promise.all([
    attachReopened(db, recs(), { cacheMs: 1000, now: 0 }),
    attachReopened(db, recs(), { cacheMs: 1000, now: 0 }),
  ]);
  assert.equal(reads, 1, 'concurrent requests share the read');
  assert.deepEqual(a, b);
  await attachReopened(db, recs(), { cacheMs: 1000, now: 999 });
  assert.equal(reads, 1, 'fresh copy reused');
  await attachReopened(db, recs(), { cacheMs: 1000, now: 1000 });
  assert.equal(reads, 2, 'expired copy read again');
  await attachReopened(db, recs());
  assert.equal(reads, 3, 'no cacheMs: read every time, as before');
  resetFollowupsCache();
  const down = { prepare: () => ({ all: async () => { throw new Error('busy'); } }) };
  assert.deepEqual(await attachReopened(down, recs(), { cacheMs: 1000 }), recs(), 'fails soft');
});

await test('cities: a missing index falls back, a busy or empty one is an error', async () => {
  const db = msg => ({ prepare: () => ({ all: async () => { throw new Error(msg); } }) });
  assert.equal(await readCityIndex(db('D1_ERROR: no such table: city_index_meta')), null);
  await assert.rejects(readCityIndex(db('D1_ERROR: overloaded')), /overloaded/);
  const empty = { prepare: () => ({ all: async () => ({ results: [] }) }) };
  await assert.rejects(readCityIndex(empty), /empty/);
});

console.log(`test_edge_cache: ${passed} passed`);
