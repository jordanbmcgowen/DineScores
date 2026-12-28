// Crawlable pages: node tests/test_seo.mjs (no network, no D1).
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { slugify, displayName, restaurantPath, esc, jsonLd, renderPage, safeHref, gradeWords } from '../functions/_lib/seo.js';
import { handleGet as restaurantGet, onRequestGet as restaurantRequest, renderRestaurant, nearbyRestaurants, nearbyCells, NEARBY_CELL_SQL, NEARBY_COUNT, sameCityRestaurants, SAME_CITY_COUNT, townStats, townComparison, whyFHtml } from '../functions/restaurant/[slug].js';
import { DatabaseSync } from 'node:sqlite';
import { handleGet as sitemapGet, onRequestGet as sitemapRequest, renderSitemap, shardEnd } from '../functions/sitemaps/[file].js';
import { retryRead, DB_RETRY_WAITS_MS } from '../functions/api/_utils.js';
import {
  buildSeo, groupCities, loadCitySizes, loadDatabaseTotal, aboutCount, MIN_INDEXED_CITY, RESTAURANT_SITEMAP_SHARDS,
  loadCityAliases, cityRedirects, REDIRECTS_MAX,
} from '../scripts/seo/build_seo.mjs';

let passed = 0;
async function test(name, fn) {
  try { await fn(); passed += 1; } catch (e) { console.error(`FAIL ${name}`); throw e; }
}

const ROW = {
  id: '0123456789abcdef', name: "Joe'S <Grill> & Bar", address: '1 Main St', city: 'Dallas',
  state: 'TX', zip: '75201', lat: 32.78, lng: -96.8, inspection_date: '2026-11-20',
  risk_score: 72, weighted_score: 68, vetted_grade: 'F', inspection_count: 3,
  summaries: JSON.stringify([{ text: 'Roaches seen', verbatim: 'Live roaches </script> in kitchen', severity: 'CRITICAL' }]),
  source: 'Dallas Code Compliance', source_url: 'https://example.gov/r/1',
};

function fakeDb({ row = ROW, history = [], rows = [] } = {}) {
  const calls = [];
  return {
    calls,
    prepare(sql) {
      return {
        bind(...args) {
          calls.push({ sql, args });
          return {
            first: async () => (args[0] === row?.id ? row : null),
            // The table the query reads first: a sitemap shard's NOT EXISTS
            // over inspections is a filter on restaurants, not a history read.
            all: async () => ({ results: (sql.match(/\bFROM\s+(\w+)/) || [])[1] === 'inspections' ? history : rows }),
          };
        },
      };
    },
  };
}

function assets(index) {
  return { fetch: async () => new Response(JSON.stringify(index), { headers: { 'Content-Type': 'application/json' } }) };
}

await test('slugify and display names', () => {
  assert.equal(slugify("Lee's Summit"), 'lees-summit');
  assert.equal(slugify('St. Louis'), 'st-louis');
  assert.equal(slugify('Cañon City'), 'canon-city');
  assert.equal(slugify('A & W'), 'a-and-w');
  assert.equal(displayName("Mcdonald'S Restaurant"), "McDonald's Restaurant");
  // The slug is lower-cased, so tidying a name never moves its URL
  assert.equal(restaurantPath('0123456789abcdef', 'Smokey Joe Bbq Llc'), '/restaurant/smokey-joe-bbq-llc-0123456789abcdef');
  assert.equal(restaurantPath('0123456789abcdef', "Joe'S Grill"), '/restaurant/joes-grill-0123456789abcdef');
  assert.equal(restaurantPath('0123456789abcdef', '***'), '/restaurant/0123456789abcdef');
});

await test('escaping: HTML and JSON-LD cannot be broken out of', () => {
  assert.equal(esc('<a href="x">\'&'), '&lt;a href=&quot;x&quot;&gt;&#39;&amp;');
  assert.ok(!jsonLd({ a: '</script>' }).includes('</script>'));
  const page = renderRestaurant(ROW, [], null);
  assert.ok(!page.includes('<Grill>'));
  assert.equal((page.match(/<\/script>/g) || []).length, (page.match(/<script/g) || []).length);
  for (const m of page.matchAll(/<script type="application\/ld\+json">([\s\S]*?)<\/script>/g)) JSON.parse(m[1]);
});

await test('restaurant page: questions about the grade go to How grades work, naming the page', () => {
  const page = renderRestaurant(ROW, [], null);
  const m = page.match(/Questions or comments about this grade\? See <a href="\/about\/\?restaurant=([^"]+)" rel="nofollow">how DineScores grades work<\/a>/);
  assert.ok(m, 'links How grades work, whose form gets the restaurant');
  assert.ok(!/grade is wrong|misreads the inspection/.test(page));
  assert.equal(decodeURIComponent(m[1]), `https://dinescores.com${restaurantPath(ROW.id, ROW.name)}`);
});

await test('restaurant page: canonical URL renders, with grade, violations and history', async () => {
  const canonical = restaurantPath(ROW.id, ROW.name);
  const env = {
    DB: fakeDb({ history: [{ inspection_date: '2026-11-20', risk_score: 72, inspection_type: 'Routine', results: 'Fail', source_url: null }] }),
    ASSETS: assets({ dallas: 'Dallas' }),
  };
  const res = await restaurantGet({ request: new Request(`https://dinescores.com${canonical}`), params: { slug: canonical.split('/').pop() }, env });
  assert.equal(res.status, 200);
  assert.match(res.headers.get('Content-Type'), /text\/html/);
  assert.match(res.headers.get('Cache-Control'), /max-age=[1-9]/);
  const body = await res.text();
  assert.ok(body.includes(`<link rel="canonical" href="https://dinescores.com${canonical}">`));
  assert.ok(body.includes('Grade F'));
  assert.ok(body.includes('Live roaches &lt;/script&gt; in kitchen'));
  assert.ok(body.includes('href="/inspections/tx/dallas/"'), 'links the city page when it exists');
  assert.ok(body.includes('"@type":"Restaurant"'));
  assert.ok(body.includes('Routine'));
  assert.ok(!body.includes('noindex'));
});

await test('restaurant page: bare id or stale slug 301s to the canonical URL', async () => {
  const env = { DB: fakeDb(), ASSETS: assets({}) };
  for (const slug of [ROW.id, `old-name-${ROW.id}`]) {
    const res = await restaurantGet({ request: new Request(`https://dinescores.com/restaurant/${slug}`), params: { slug }, env });
    assert.equal(res.status, 301);
    assert.equal(res.headers.get('Location'), restaurantPath(ROW.id, ROW.name));
  }
});

await test('restaurant page: unknown id and junk are real 404s, noindex, never cached', async () => {
  const env = { DB: fakeDb(), ASSETS: assets({}) };
  for (const slug of ['nope', 'x-ffffffffffffffff']) {
    const res = await restaurantGet({ request: new Request(`https://dinescores.com/restaurant/${slug}`), params: { slug }, env });
    assert.equal(res.status, 404);
    assert.equal(res.headers.get('Cache-Control'), 'no-store');
    assert.match(await res.text(), /noindex/);
  }
});

await test('restaurant page: no city link when the city page does not exist; 503 without D1', async () => {
  const page = renderRestaurant(ROW, [], { plano: 'Plano' });
  assert.ok(!page.includes('/inspections/tx/dallas/'));
  const res = await restaurantGet({ request: new Request('https://dinescores.com/restaurant/a-0123456789abcdef'), params: { slug: 'a-0123456789abcdef' }, env: {} });
  assert.equal(res.status, 503);
  assert.equal(res.headers.get('Cache-Control'), 'no-store');
  assert.equal(res.headers.get('Retry-After'), '300');
});

// A D1 that fails the first `failures` reads, then answers like fakeDb.
function flakyDb(failures, opts) {
  const db = fakeDb(opts);
  let left = failures;
  return {
    calls: db.calls,
    prepare(sql) {
      const stmt = db.prepare(sql);
      return {
        bind(...args) {
          const bound = stmt.bind(...args);
          const maybeFail = fn => async () => {
            if (left > 0) { left -= 1; throw new Error('D1_ERROR: Network connection lost.'); }
            return fn();
          };
          return { first: maybeFail(bound.first), all: maybeFail(bound.all) };
        },
      };
    },
  };
}

await test('D1 reads: tried five times over about nine seconds; a missing table throws at once', async () => {
  assert.deepEqual(DB_RETRY_WAITS_MS, [300, 1000, 3000, 5000]);
  const failing = (n, message = 'D1_ERROR: D1 DB is overloaded. Requests queued for too long.') => {
    const state = { calls: 0 };
    state.read = async () => { state.calls += 1; if (state.calls <= n) throw new Error(message); return 'ok'; };
    return state;
  };
  const three = failing(3);
  assert.equal(await retryRead(three.read, [0, 0, 0]), 'ok', 'a read that fails three times still answers');
  assert.equal(three.calls, 4);
  const four = failing(4);
  await assert.rejects(retryRead(four.read, [0, 0, 0]), /overloaded/);
  assert.equal(four.calls, 4);
  const noTable = failing(9, 'D1_ERROR: no such table: map_cell_tiles: SQLITE_ERROR');
  await assert.rejects(retryRead(noTable.read, [0, 0, 0]), /no such table/);
  assert.equal(noTable.calls, 1, 'a missing table is not waited on');
});

// The tests below fail reads on purpose: no real waits between the tries.
DB_RETRY_WAITS_MS.splice(0, DB_RETRY_WAITS_MS.length, ...DB_RETRY_WAITS_MS.map(() => 0));

await test('restaurant page: a failed D1 read is tried again; when every try fails it answers 503, never a crash', async () => {
  const canonical = restaurantPath(ROW.id, ROW.name);
  const req = () => ({ request: new Request(`https://dinescores.com${canonical}`), params: { slug: canonical.split('/').pop() } });
  const once = await restaurantGet({ ...req(), env: { DB: flakyDb(1), ASSETS: assets({}) } });
  assert.equal(once.status, 200, 'one dropped read is retried');
  const thrice = await restaurantGet({ ...req(), env: { DB: flakyDb(3), ASSETS: assets({}) } });
  assert.equal(thrice.status, 200, 'a read queued behind a long scan is tried until it ends');
  const down = await restaurantGet({ ...req(), env: { DB: flakyDb(99), ASSETS: assets({}) } });
  assert.equal(down.status, 503);
  assert.equal(down.headers.get('Retry-After'), '300');
  assert.equal(down.headers.get('Cache-Control'), 'no-store');
});

// A stand-in for the Workers Cache API (caches.default), keyed by URL.
function fakeCaches({ failing = false } = {}) {
  const store = new Map();
  return {
    store,
    default: {
      async match(req) {
        if (failing) throw new Error('cache unavailable');
        const hit = store.get(req.url);
        return hit ? hit.clone() : undefined;
      },
      async put(req, res) {
        if (failing) throw new Error('cache unavailable');
        store.set(req.url, res);
      },
    },
  };
}

async function withCaches(fake, fn) {
  const before = globalThis.caches;
  globalThis.caches = fake;
  try { return await fn(); } finally {
    if (before === undefined) delete globalThis.caches; else globalThis.caches = before;
  }
}

await test('restaurant page: when D1 is down, the last good copy is served instead of a 5xx', async () => {
  const canonical = restaurantPath(ROW.id, ROW.name);
  const url = `https://dinescores.com${canonical}`;
  const ctx = DB => ({ request: new Request(url), params: { slug: canonical.split('/').pop() }, env: { DB, ASSETS: assets({}) } });
  const fake = fakeCaches();
  await withCaches(fake, async () => {
    const first = await restaurantRequest(ctx(fakeDb({ history: [] })));
    assert.equal(first.status, 200);
    assert.equal(first.headers.get('X-Edge-Cache'), 'MISS');
    assert.equal(fake.store.size, 2, 'the page and its last good copy are stored');
    fake.store.delete(url); // the hour-long copy has expired; the week-long one has not
    const down = await restaurantRequest(ctx(flakyDb(99)));
    assert.equal(down.status, 200, 'a stale page beats a 503');
    assert.equal(down.headers.get('X-Edge-Cache'), 'STALE');
    assert.equal(down.headers.get('Cache-Control'), 'no-store');
    assert.ok((await down.text()).includes('<h1>'));
  });
  await withCaches(fakeCaches(), async () => {
    const down = await restaurantRequest(ctx(flakyDb(99)));
    assert.equal(down.status, 503, 'with no copy held, the 503 stands');
  });
  await withCaches(fakeCaches({ failing: true }), async () => {
    const page = await restaurantRequest(ctx(fakeDb({ history: [] })));
    assert.equal(page.status, 200, 'a failing cache never turns a page into an error');
  });
});

await test('restaurant sitemap: when D1 is down, the last good copy is served', async () => {
  const url = 'https://dinescores.com/sitemaps/restaurants-01.xml';
  const ctx = DB => ({ request: new Request(url), params: { file: 'restaurants-01.xml' }, env: { DB } });
  const fake = fakeCaches();
  await withCaches(fake, async () => {
    const first = await sitemapRequest(ctx(fakeDb({ rows: [{ id: '01'.padEnd(16, '0'), name: 'A', inspection_date: '2026-11-01' }] })));
    assert.equal(first.status, 200);
    fake.store.delete(url);
    const down = await sitemapRequest(ctx(flakyDb(99)));
    assert.equal(down.status, 200);
    assert.equal(down.headers.get('X-Edge-Cache'), 'STALE');
    assert.ok((await down.text()).includes('<urlset'));
  });
});

// A D1 that holds no restaurant but a restaurant_redirects row.
function movedDb(redirects, keeper) {
  return {
    prepare(sql) {
      return {
        bind(...args) {
          return {
            first: async () => {
              if (/restaurant_redirects/.test(sql)) {
                if (redirects === 'missing') throw new Error('D1_ERROR: no such table: restaurant_redirects');
                return redirects[args[0]] === keeper.id ? keeper : null;
              }
              return null;
            },
            all: async () => ({ results: [] }),
          };
        },
      };
    },
  };
}

await test('restaurant page: a merged record 301s to the one it went into; no table means a 404', async () => {
  const keeper = { id: 'abcdefabcdef0001', name: 'Joe & Sons' };
  const old = 'ffffffffffff0001';
  const res = await restaurantGet({ request: new Request(`https://dinescores.com/restaurant/joe-${old}`), params: { slug: `joe-${old}` }, env: { DB: movedDb({ [old]: keeper.id }, keeper) } });
  assert.equal(res.status, 301);
  assert.equal(res.headers.get('Location'), restaurantPath(keeper.id, keeper.name));
  const gone = await restaurantGet({ request: new Request('https://dinescores.com/restaurant/x-eeeeeeeeeeee0001'), params: { slug: 'x-eeeeeeeeeeee0001' }, env: { DB: movedDb({ [old]: keeper.id }, keeper) } });
  assert.equal(gone.status, 404);
  const noTable = await restaurantGet({ request: new Request(`https://dinescores.com/restaurant/joe-${old}`), params: { slug: `joe-${old}` }, env: { DB: movedDb('missing', keeper) } });
  assert.equal(noTable.status, 404);
});

await test('restaurant sitemaps: 256 two-digit shards, each a primary-key range', async () => {
  assert.equal(RESTAURANT_SITEMAP_SHARDS.length, 256);
  assert.equal(new Set(RESTAURANT_SITEMAP_SHARDS).size, 256);
  assert.deepEqual([shardEnd('a'), shardEnd('f'), shardEnd('00'), shardEnd('0f'), shardEnd('a9'), shardEnd('ff')], ['b', 'g', '01', '10', 'aa', 'g']);
  for (const [file, range] of [['restaurants-3c.xml', ['3c', '3d']], ['restaurants-ff.xml', ['ff', 'g']], ['restaurants-09.xml', ['09', '0a']]]) {
    const db = fakeDb();
    assert.equal((await sitemapGet({ params: { file }, env: { DB: db } })).status, 200);
    assert.deepEqual(db.calls[0].args, range);
  }
  for (const file of ['restaurants-g0.xml', 'restaurants-abc.xml', 'restaurants-.xml', 'restaurants-A.xml']) {
    assert.equal((await sitemapGet({ params: { file }, env: { DB: fakeDb() } })).status, 404, file);
  }
  const down = await sitemapGet({ params: { file: 'restaurants-3c.xml' }, env: { DB: flakyDb(99) } });
  assert.equal(down.status, 503);
  assert.equal((await sitemapGet({ params: { file: 'restaurants-3c.xml' }, env: { DB: flakyDb(1) } })).status, 200);
});

await test('restaurant sitemaps: one hex shard, a primary-key range, valid XML', async () => {
  const db = fakeDb({ rows: [{ id: 'a000000000000000', name: 'Taco & Co', inspection_date: '2026-11-01' }, { id: 'a000000000000001', name: '', inspection_date: null }] });
  const res = await sitemapGet({ params: { file: 'restaurants-a.xml' }, env: { DB: db } });
  assert.equal(res.status, 200);
  assert.deepEqual(db.calls[0].args, ['a', 'b']);
  const xml = await res.text();
  assert.ok(xml.includes('<loc>https://dinescores.com/restaurant/taco-and-co-a000000000000000</loc><lastmod>2026-11-01</lastmod>'));
  assert.equal((xml.match(/<url>/g) || []).length, 1, 'nameless rows are left out');
  const last = await sitemapGet({ params: { file: 'restaurants-f.xml' }, env: { DB: fakeDb() } });
  assert.equal(last.status, 200);
  assert.equal((await sitemapGet({ params: { file: 'restaurants-g.xml' }, env: { DB: fakeDb() } })).status, 404);
  assert.ok(renderSitemap([]).includes('<urlset'));
});

await test('a city is ranked on its size in the database, not on the sample data.js holds', () => {
  const recs = [];
  for (let k = 0; k < 5; k++) recs.push({ i: `n${k}`, n: `N${k}`, c: 'New York', s: 'NY', d: '2026-11-01', vg: 'A', ws: 95 });
  for (let k = 0; k < 9; k++) recs.push({ i: `s${k}`, n: `S${k}`, c: 'Salt Lake City', s: 'UT', d: '2026-11-01', vg: 'A', ws: 95 });
  recs.push({ i: 'l1', n: 'L1', c: 'St. Louis', s: 'MO', d: '2026-11-01', vg: 'A', ws: 95 });
  recs.push({ i: 'l2', n: 'L2', c: 'St Louis', s: 'MO', d: '2026-11-01', vg: 'A', ws: 95 });
  const sizes = { 'New York|NY': 28011, 'Salt Lake City|UT': 1356, 'St. Louis|MO': 900, 'St Louis|MO': 40 };
  const sized = groupCities(recs, sizes);
  assert.equal(sized.get('NY').get('new-york').size, 28011);
  assert.equal(sized.get('UT').get('salt-lake-city').size, 1356);
  assert.equal(sized.get('MO').get('st-louis').size, 940, 'both spellings count');
  // no counts: the sample is the size, as before
  const plain = groupCities(recs);
  assert.equal(plain.get('NY').get('new-york').size, 5);
  assert.equal(plain.get('UT').get('salt-lake-city').size, 9);
  // a count below what the file holds never shrinks a city
  assert.equal(groupCities(recs, { 'New York|NY': 2 }).get('NY').get('new-york').size, 5);

  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'sizes-'));
  const file = path.join(dir, 'sizes.json');
  fs.writeFileSync(file, JSON.stringify({ sizes }));
  assert.equal(loadCitySizes(file)['New York|NY'], 28011);
  assert.deepEqual(loadCitySizes(path.join(dir, 'missing.json')), {});
  fs.writeFileSync(file, 'not json');
  assert.deepEqual(loadCitySizes(file), {});

  const data = path.join(dir, 'data.js');
  fs.writeFileSync(data, `/* auto-generated 2026-11-30 */\nwindow.DATA = ${JSON.stringify(recs)};\n`);
  fs.writeFileSync(file, JSON.stringify({ sizes }));
  buildSeo({ dataFile: data, out: dir, sizesFile: file });
  const index = fs.readFileSync(path.join(dir, 'inspections', 'index.html'), 'utf8');
  assert.ok(index.indexOf('New York, NY') > -1 && index.indexOf('New York, NY') < index.indexOf('Salt Lake City, UT'),
    'New York leads the largest-cities list');
  buildSeo({ dataFile: data, out: dir });
  const before = fs.readFileSync(path.join(dir, 'inspections', 'index.html'), 'utf8');
  assert.ok(before.indexOf('Salt Lake City, UT') < before.indexOf('New York, NY'), 'without counts the sample ranks');
});

await test('the restaurant count in the copy is the database total, rounded', () => {
  assert.equal(aboutCount(735680), 'about 736,000');
  assert.equal(aboutCount(1499), 'about 1,000');
  assert.equal(aboutCount(0), 'hundreds of thousands of');
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'total-'));
  const file = path.join(dir, 'sizes.json');
  fs.writeFileSync(file, JSON.stringify({ total: 735680, sizes: { 'Dallas|TX': 3 } }));
  assert.equal(loadDatabaseTotal(file), 735680);
  assert.equal(loadDatabaseTotal(path.join(dir, 'missing.json')), 0);
  const data = path.join(dir, 'data.js');
  fs.writeFileSync(data, `window.DATA = ${JSON.stringify([{ i: '1', n: 'A', c: 'Dallas', s: 'TX', d: '2026-11-01', vg: 'A', ws: 95 }])};\n`);
  buildSeo({ dataFile: data, out: dir, sizesFile: file });
  for (const f of ['inspections/index.html', 'llms.txt']) {
    const text = fs.readFileSync(path.join(dir, f), 'utf8');
    assert.ok(/about 736,000/i.test(text), `${f} carries the database total`);
    assert.ok(!text.includes('376,000'), `${f} drops the old count`);
  }
});

await test('cities merge spellings that slug alike and keep the common one', () => {
  const recs = [
    { i: '1', n: 'A', c: 'St. Louis', s: 'MO', d: '2026-11-01', vg: 'A', ws: 95 },
    { i: '2', n: 'B', c: 'St. Louis', s: 'MO', d: '2026-11-02', vg: 'F', ws: 50 },
    { i: '3', n: 'C', c: 'St Louis', s: 'MO', d: '2026-11-03', vg: 'B', ws: 85 },
    { i: '4', n: 'D', c: 'Nowhere', s: 'ZZ', d: '2026-11-03' },
  ];
  const states = groupCities(recs);
  assert.deepEqual([...states.keys()], ['MO']);
  const city = states.get('MO').get('st-louis');
  assert.equal(city.name, 'St. Louis');
  assert.equal(city.records.length, 3);
  assert.equal(city.records[0].i, '3', 'newest first');
  assert.equal(city.indexed, 3 >= MIN_INDEXED_CITY);
});

await test("a town's spellings are one city page, and the old addresses redirect to it", () => {
  // data/city_aliases.json: {state: {spelling: the spelling the town is shown under}}
  const aliases = {
    FL: { 'Saint Petersburg': 'St. Petersburg', 'St Petersburg': 'St. Petersburg', 'St.Petersburg': 'St. Petersburg' },
    NC: { 'Winston Salem': 'Winston-Salem' },
    SC: { 'Mt Pleasant': 'Mount Pleasant', 'Mt. Pleasant': 'Mount Pleasant' },
    TX: { 'Ft Worth': 'Fort Worth' },
    GA: { 'Saint Marys': 'St. Marys' },
  };
  const rec = (i, c, s, d = '2026-11-01') => ({ i, n: `Place ${i}`, c, s, d, vg: 'A', ws: 95 });
  const recs = [
    rec('p1', 'St. Petersburg', 'FL'), rec('p2', 'Saint Petersburg', 'FL', '2026-11-05'),
    rec('p3', 'St Petersburg', 'FL'), rec('p4', 'St.Petersburg', 'FL'),
    rec('w1', 'Winston Salem', 'NC'), rec('w2', 'Winston-Salem', 'NC'),
    rec('m1', 'Mt Pleasant', 'SC'), rec('m2', 'Mount Pleasant', 'SC'),
    // the same spelling in a state the table does not fold it in is left alone
    rec('x1', 'Mt Pleasant', 'TX'), rec('x2', 'Mount Pleasant', 'TX'),
    rec('f1', 'Fort Worth', 'TX'),
    // no record of St. Marys is in the sample: nothing to redirect to
    rec('g1', 'Atlanta', 'GA'),
  ];
  const sizes = { 'St. Petersburg|FL': 1000, 'Saint Petersburg|FL': 30, 'St Petersburg|FL': 8, 'Winston-Salem|NC': 893 };
  const states = groupCities(recs, sizes, aliases);
  const fl = states.get('FL');
  assert.deepEqual([...fl.keys()], ['st-petersburg']);
  const city = fl.get('st-petersburg');
  assert.equal(city.name, 'St. Petersburg');
  assert.equal(city.records.length, 4);
  assert.ok(city.records.every(r => r.c === 'St. Petersburg'), 'rows show the one spelling');
  assert.equal(city.records[0].i, 'p2', 'newest first');
  assert.equal(recs[1].c, 'Saint Petersburg', 'the caller\'s records are not changed');
  assert.equal(city.size, 1038, 'a sizes file not folded yet still counts every spelling');
  assert.equal(states.get('NC').get('winston-salem').records.length, 2);
  assert.equal(states.get('NC').get('winston-salem').size, 893);
  assert.deepEqual([...states.get('SC').keys()], ['mount-pleasant']);
  assert.deepEqual([...states.get('TX').keys()].sort(), ['fort-worth', 'mount-pleasant', 'mt-pleasant']);
  // without the table nothing is folded, as before
  assert.deepEqual([...groupCities(recs).get('FL').keys()].sort(), ['saint-petersburg', 'st-petersburg']);

  const rules = cityRedirects(states, aliases);
  assert.deepEqual(rules.map(r => [r.from, r.to]), [
    // largest town first; 'St Petersburg', 'St.Petersburg' and 'Winston Salem' share their town's address
    ['/inspections/fl/saint-petersburg/', '/inspections/fl/st-petersburg/'],
    ['/inspections/sc/mt-pleasant/', '/inspections/sc/mount-pleasant/'],
    ['/inspections/tx/ft-worth/', '/inspections/tx/fort-worth/'],
  ]);
  // an address a page is built at is never redirected, even when the table names it
  const built = groupCities([...recs, rec('f2', 'Ft Worth', 'TX')], sizes, { TX: {} });
  assert.ok(built.get('TX').has('ft-worth'));
  assert.ok(!cityRedirects(built, aliases).some(r => r.from === '/inspections/tx/ft-worth/'));
  assert.deepEqual(cityRedirects(states, {}), []);
  assert.deepEqual(cityRedirects(states), []);
  // past the limit Pages reads, the largest towns keep their rules
  const many = { TX: {} };
  for (let k = 0; k < REDIRECTS_MAX; k += 1) many.TX[`Fort Worth Spelling ${k}`] = 'Fort Worth';
  const warn = console.warn; let warned = '';
  console.warn = (m) => { warned = String(m); };
  try {
    assert.equal(cityRedirects(states, many).length, REDIRECTS_MAX / 2);
  } finally { console.warn = warn; }
  assert.ok(/left out/.test(warned));

  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'aliases-'));
  const data = path.join(dir, 'data.js');
  fs.writeFileSync(data, `/* auto-generated 2026-12-12 */\nwindow.DATA = ${JSON.stringify(recs)};\n`);
  const file = path.join(dir, 'city_aliases.json');
  fs.writeFileSync(file, JSON.stringify({ aliases }));
  assert.deepEqual(loadCityAliases(file).NC, { 'Winston Salem': 'Winston-Salem' });
  assert.deepEqual(loadCityAliases(path.join(dir, 'missing.json')), {});
  const out = path.join(dir, 'out');
  const summary = buildSeo({ dataFile: data, out, aliasesFile: file });
  assert.equal(summary.redirects, 3);
  assert.equal(summary.cities, 7);
  assert.ok(fs.existsSync(path.join(out, 'inspections/fl/st-petersburg/index.html')));
  assert.ok(!fs.existsSync(path.join(out, 'inspections/fl/saint-petersburg')));
  const page = fs.readFileSync(path.join(out, 'inspections/fl/st-petersburg/index.html'), 'utf8');
  assert.ok(page.includes('<h1>St. Petersburg, FL restaurant health inspections</h1>'));
  assert.ok(!page.includes('Saint Petersburg'));
  const lines = fs.readFileSync(path.join(out, '_redirects'), 'utf8').trim().split('\n').filter(l => !l.startsWith('#'));
  assert.equal(lines.length, 6, 'each old address with and without its trailing slash');
  assert.ok(lines.includes('/inspections/fl/saint-petersburg /inspections/fl/st-petersburg/ 301'));
  assert.ok(lines.includes('/inspections/fl/saint-petersburg/ /inspections/fl/st-petersburg/ 301'));
  for (const line of lines) {
    assert.match(line, /^\/inspections\/[a-z]{2}\/[a-z0-9-]+\/? \/inspections\/[a-z]{2}\/[a-z0-9-]+\/ 301$/);
    assert.ok(line.length < 1000);
  }
  const sitemap = fs.readFileSync(path.join(out, 'sitemap-pages.xml'), 'utf8');
  assert.ok(!sitemap.includes('saint-petersburg'));
  fs.writeFileSync(file, 'not json');
  assert.deepEqual(loadCityAliases(file), {});
  assert.equal(buildSeo({ dataFile: data, out, aliasesFile: file }).redirects, 0);
});

await test('build: pages, robots, sitemaps and llms.txt from a data.js', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'seo-'));
  const recs = [];
  for (let k = 0; k < 4; k += 1) recs.push({ i: `d${k}`.padEnd(16, '0'), n: `Place ${k}`, a: `${k} Elm`, c: 'Dallas', s: 'TX', d: `2026-11-0${k + 1}`, vg: k ? 'A' : 'F', ws: k ? 96 : 55, rs: 90, src: 'Dallas' });
  recs.push({ i: 'e'.padEnd(16, '0'), n: 'Lone <Diner>', c: 'Tiny', s: 'TX', d: '2026-10-01', vg: 'A', ws: 100 });
  const data = path.join(dir, 'data.js');
  fs.writeFileSync(data, `/* DineScores embedded data — auto-generated 2026-11-26 */\nwindow.DATA = ${JSON.stringify(recs)};\n`);
  const out = path.join(dir, 'out');
  const summary = buildSeo({ dataFile: data, out });
  assert.deepEqual(summary, { states: 1, cities: 2, records: 5, redirects: 0 });
  assert.ok(fs.readFileSync(path.join(out, '_redirects'), 'utf8').startsWith('#'), 'no table: a comment and no rule');
  const dallas = fs.readFileSync(path.join(out, 'inspections/tx/dallas/index.html'), 'utf8');
  assert.ok(dallas.includes('<h1>Dallas, TX restaurant health inspections</h1>'));
  assert.ok(dallas.includes('/restaurant/place-0-d000000000000000'));
  assert.ok(dallas.includes('data-ev="select_restaurant"') && dallas.includes('&quot;via&quot;:&quot;city_lowest&quot;'));
  assert.ok(dallas.includes('data-ev="open_map" data-evp="{&quot;via&quot;:&quot;city_page&quot;}"'));
  assert.ok(!dallas.includes('noindex'));
  // A town under three places has no built page (functions/inspections
  // renders it from the database, noindex): spellings.json names it.
  assert.ok(!fs.existsSync(path.join(out, 'inspections/tx/tiny/index.html')), 'no file for a small town');
  assert.deepEqual(JSON.parse(fs.readFileSync(path.join(out, 'inspections/tx/spellings.json'), 'utf8')),
    { spellings: {}, moved: {}, small: { tiny: 'Tiny' } });
  assert.deepEqual(JSON.parse(fs.readFileSync(path.join(out, 'inspections/tx/cities.json'), 'utf8')), { dallas: 'Dallas' },
    'restaurant pages never link a noindex city page');
  const state = fs.readFileSync(path.join(out, 'inspections/tx/index.html'), 'utf8');
  assert.ok(state.includes('/inspections/tx/dallas/'));
  assert.ok(!state.includes('/inspections/tx/tiny/'), 'the state page never links a noindex city page');
  assert.ok(state.includes('Smaller towns') && state.includes('/restaurant/lone-diner-e000000000000000'),
    "a small town's restaurants are listed on the state page instead");
  assert.ok(state.includes('&quot;via&quot;:&quot;state_page&quot;'));
  const pages = fs.readFileSync(path.join(out, 'sitemap-pages.xml'), 'utf8');
  assert.ok(pages.includes('https://dinescores.com/inspections/tx/dallas/'));
  assert.ok(!pages.includes('/tiny/'));
  const index = fs.readFileSync(path.join(out, 'sitemap.xml'), 'utf8');
  // the page sitemap, the closures pages' and the 256 restaurant shards
  assert.equal((index.match(/<sitemap>/g) || []).length, 258);
  assert.ok(index.includes('<loc>https://dinescores.com/sitemaps/closures.xml</loc>'));
  assert.ok(index.includes('<loc>https://dinescores.com/sitemaps/restaurants-00.xml</loc>'));
  assert.ok(index.includes('<loc>https://dinescores.com/sitemaps/restaurants-ff.xml</loc>'));
  const robots = fs.readFileSync(path.join(out, 'robots.txt'), 'utf8');
  assert.match(robots, /Disallow: \/api\//);
  assert.match(robots, /^Disallow: \/about\/\?$/m);
  assert.match(robots, /^Disallow: \/contact\/\?$/m);
  assert.doesNotMatch(robots, /^Disallow: \/about\/$/m);
  // SEO-tool crawlers get their own group, blocked whole; the * group stays open.
  for (const ua of ['SemrushBot', 'AhrefsBot', 'MJ12bot', 'DataForSeoBot']) assert.match(robots, new RegExp(`^User-agent: ${ua}$`, 'm'));
  assert.match(robots, /^User-agent: BLEXBot\nDisallow: \/$/m);
  assert.doesNotMatch(robots, /^User-agent: \*\nDisallow: \/$/m);
  for (const ua of ['Googlebot', 'bingbot', 'GPTBot', 'OAI-SearchBot', 'PerplexityBot', 'ClaudeBot']) assert.doesNotMatch(robots, new RegExp(ua));
  assert.match(robots, /Sitemap: https:\/\/dinescores.com\/sitemap.xml/);
  assert.match(fs.readFileSync(path.join(out, 'llms.txt'), 'utf8'), /^# DineScores/);
  assert.ok(fs.existsSync(path.join(out, 'about/index.html')));
  const dev = fs.readFileSync(path.join(out, 'developers/index.html'), 'utf8');
  assert.ok(dev.includes('https://dinescores.com/mcp'));
  assert.ok(dev.includes('id="terms"'));
  assert.ok(fs.existsSync(path.join(out, 'privacy/index.html')));
  const notFound = fs.readFileSync(path.join(out, '404.html'), 'utf8');
  assert.ok(notFound.includes('noindex, follow'), 'the 404 page is never indexed');
  assert.ok(!notFound.includes('rel="canonical"') && !notFound.includes('og:url'),
    'the 404 page names no canonical, since it answers at any address');
  assert.ok(notFound.includes('location.pathname.match(/^\\/inspections\\/([a-z]{2})\\//)'));
  assert.ok(!pages.includes('404'), 'the 404 page is not in the sitemap');
  const privacy = fs.readFileSync(path.join(out, 'privacy/index.html'), 'utf8');
  assert.match(privacy, /Google Analytics/);
  assert.match(privacy, /never sent to us or to Google Analytics/);
  assert.match(privacy, /rounded out to a fixed grid/);
  assert.match(privacy, /Global Privacy Control/);
  assert.match(privacy, /tools\.google\.com\/dlpage\/gaoptout/);
  assert.ok(!privacy.includes('mailto:'), 'contact goes through the form, not an address that may not forward');
  assert.ok(privacy.includes('href="/contact/"') && /deleted within a year/.test(privacy) && /not stored with the message/.test(privacy));
  assert.ok(dev.includes('href="/contact/?topic=api">get in touch</a>'), 'the API terms say how to get in touch');
  assert.ok(dev.includes('class="cta" href="/contact/?topic=api"'), 'a contact button at the end of the developers page');
  const about = fs.readFileSync(path.join(out, 'about/index.html'), 'utf8');
  assert.ok(about.indexOf("Start from the department's own score") < about.indexOf("Inspector's notes take points off")
    && about.indexOf("Inspector's notes take points off") < about.indexOf('sets a ceiling'), 'the score in the order it is worked out');
  assert.match(about, /comments only/);
  // The running tally of inspections, right under the intro, read from
  // /api/totals in the browser; the box hides itself if the count fails.
  assert.ok(about.includes('id="tally"') && about.includes("fetch('/api/totals'"), 'the tally reads /api/totals');
  assert.ok(about.indexOf('id="tally"') > about.indexOf('<h1>') && about.indexOf('id="tally"') < about.indexOf('id="score"'),
    'the tally sits above the first section');
  assert.ok(about.includes('catch(hide)') && about.includes('prefers-reduced-motion'));
  assert.ok(about.includes('/^(\\d{4})-(\\d{2})-(\\d{2})/'), 'the date pattern survives the template literal');
  // The logo on every built page opens How grades work; the map is the button beside it.
  assert.ok(about.includes('<a class="brand" href="/about/"') && about.includes('class="cta" href="/"'));
  assert.ok(about.includes('id="reopenings"') && /DineScores counts it as a C, scored 70/.test(about)
    && /renovation, a new owner or the off season, keeps the grade it had/.test(about));
  assert.ok(about.includes('id="report"') && about.includes('action="/api/contact"'), 'a grade form at the end');
  assert.ok(about.includes('<input type="hidden" name="topic" value="grade">'));
  assert.ok(about.includes('Questions or comments about a grade?') && !/Think a grade is wrong/.test(about), 'the form invites questions');
  assert.ok(!/name="report_url"[^>]*required/.test(about), 'the report link is optional');
  assert.match(about, /Paste it here and we can check the grade against it/);
  assert.ok(!/is wrong\?|grade you think is wrong/.test(about), 'no "wrong" wording');
  const faq = JSON.parse(about.match(/<script type="application\/ld\+json">([\s\S]*?)<\/script>/)[1]);
  assert.ok(faq.mainEntity.some(q => /cleared to reopen/.test(q.name)));
  const contact = fs.readFileSync(path.join(out, 'contact/index.html'), 'utf8');
  assert.ok(contact.includes('<select name="topic">') && contact.includes('value="grade"'));
  assert.ok(!/name="report_url"[^>]*required/.test(contact), 'the report link is never required');
  assert.ok(contact.includes('A question or comment about a grade') && !/grade looks wrong|grade you think is wrong/.test(contact));
  assert.ok(pages.includes('https://dinescores.com/contact/'));
  for (const page of [about, contact, dev, privacy]) assert.ok(page.includes('<a href="/contact/">Contact</a>'), 'footer link');
  // The owner's name is on How grades work alone, under "Who runs
  // DineScores" (his pick, 2026-12-22: name and city), and no page the build
  // writes carries his GitHub account.
  const walk = (d) => fs.readdirSync(d, { withFileTypes: true }).flatMap(
    (e) => e.isDirectory() ? walk(path.join(d, e.name)) : [path.join(d, e.name)]);
  const aboutFile = path.join(out, 'about/index.html');
  for (const f of walk(out)) {
    const text = fs.readFileSync(f, 'utf8');
    assert.ok(!/jordanbmcgowen|github\.com/i.test(text), f);
    if (f !== aboutFile) assert.ok(!/mcgowen/i.test(text), f);
  }
  assert.equal((about.match(/McGowen/g) || []).length, 1);
  assert.match(about, /built and run by Jordan McGowen in Dallas, Texas/);
  assert.match(fs.readFileSync(path.join(out, 'llms.txt'), 'utf8'), /\/api\/v1\/openapi\.json/);
  assert.ok(pages.includes('https://dinescores.com/developers/'));
  fs.rmSync(dir, { recursive: true, force: true });
});

await test('index.html: Dataset JSON-LD carries the fields Search Console asks for', () => {
  const html = fs.readFileSync(new URL('../index.html', import.meta.url), 'utf8');
  const block = html.match(/<script type="application\/ld\+json">([\s\S]*?)<\/script>/)[1];
  const ds = JSON.parse(block)['@graph'].find(n => n['@type'] === 'Dataset');
  assert.ok(ds, 'Dataset node present');
  assert.equal(ds.license, 'https://dinescores.com/developers/#terms');
  assert.equal(ds.creator.name, 'DineScores');
  for (const k of ['name', 'description', 'url']) assert.ok(ds[k], k);
});

await test('renderPage: one canonical, one title', () => {
  const page = renderPage({ title: 't', description: 'd', path: '/x/', body: '' });
  assert.equal((page.match(/rel="canonical"/g) || []).length, 1);
  assert.equal((page.match(/<title>/g) || []).length, 1);
});

// A D1 stand-in for the nearby box: answers every 'lat BETWEEN' read with the
// places inside the box it was given, like the real index would.
function boxDb(places, { row = ROW } = {}) {
  const calls = [];
  return {
    calls,
    prepare(sql) {
      return {
        bind(...args) {
          calls.push({ sql, args });
          return {
            first: async () => (args[0] === row?.id ? row : null),
            all: async () => {
              if (!/lat BETWEEN/.test(sql)) return { results: /FROM inspections/.test(sql) ? [] : [] };
              const [la0, la1, lo0, lo1, self] = args;
              return { results: places.filter(p => p.lat >= la0 && p.lat <= la1 && p.lng >= lo0 && p.lng <= lo1 && p.id !== self) };
            },
          };
        },
      };
    },
  };
}

function place(i, dLat, dLng, extra = {}) {
  return { id: `b${String(i).padStart(15, '0')}`, name: `Place ${i}`, address: `${i} Elm St`, city: 'Dallas',
    lat: ROW.lat + dLat, lng: ROW.lng + dLng, vetted_grade: 'A', weighted_score: 95, risk_score: 95, ...extra };
}

await test('nearby: nearest first, never itself, at most NEARBY_COUNT, widens when the box is thin', async () => {
  const places = [
    { ...ROW },                                   // the restaurant itself
    place(1, 0.0005, 0), place(2, 0.0001, 0), place(3, 0, 0.0003),
    place(4, 0.03, 0),                            // ~2 miles: only the widest box
    place(5, 0.5, 0),                             // ~35 miles: never
    place(6, null, null, { lat: null, lng: null }),
  ];
  const db = boxDb(places);
  const near = await nearbyRestaurants(db, ROW);
  assert.deepEqual(near.map(n => n.name), ['Place 2', 'Place 3', 'Place 1', 'Place 4']);
  assert.ok(near[0].miles < near[1].miles);
  assert.equal(db.calls.length, 3, 'three boxes when the small ones hold too few');
  assert.ok(db.calls.every(c => /LIMIT \d+/.test(c.sql) && c.args[4] === ROW.id));

  const dense = Array.from({ length: 30 }, (_, i) => place(10 + i, 0.0001 * (i + 1), 0));
  const db2 = boxDb(dense);
  const near2 = await nearbyRestaurants(db2, ROW);
  assert.equal(near2.length, NEARBY_COUNT);
  assert.equal(near2[0].name, 'Place 10');
  assert.equal(db2.calls.length, 1, 'a full first box stops the search');
});

await test('nearby: no coordinates or a failing D1 means no section, never an error', async () => {
  assert.deepEqual(await nearbyRestaurants(boxDb([place(1, 0, 0)]), { ...ROW, lat: null, lng: null }), []);
  assert.deepEqual(await nearbyRestaurants(boxDb([place(1, 0, 0)]), { ...ROW, lat: 0, lng: 0 }), []);
  const broken = { prepare() { throw new Error('D1 down'); } };
  assert.deepEqual(await nearbyRestaurants(broken, ROW), []);
  assert.ok(!renderRestaurant(ROW, [], null, [], []).includes('Nearby restaurants'));
});

await test('nearby: the box is read cell by cell on idx_restaurants_cell, and alone without it', async () => {
  const places = [place(1, 0.0005, 0), place(2, 0.0001, 0), place(3, 0, 0.0003)];
  const db = boxDb(places);
  await nearbyRestaurants(db, ROW);
  const first = db.calls[0];
  assert.match(first.sql, /INDEXED BY idx_restaurants_cell/);
  const own = Math.trunc((ROW.lat + 90) * 200) * 100000 + Math.trunc((ROW.lng + 180) * 200);
  const listed = first.sql.match(/\) IN \(([\d,]+)\)/)[1].split(',').map(Number);
  assert.ok(listed.includes(own), "the restaurant's own cell is read");
  assert.ok(listed.length <= 9, `a 0.15-mile box touches a few cells, not ${listed.length}`);
  assert.ok(first.sql.includes(`(${NEARBY_CELL_SQL}) IN (`), 'the indexed expression, written as indexed');

  // Before the index exists the cell read fails; the box is read alone once
  // per radius after that, and the page still lists its neighbours.
  const noIndex = boxDb(places);
  const prepare = noIndex.prepare.bind(noIndex);
  noIndex.prepare = sql => {
    if (/INDEXED BY/.test(sql)) throw new Error('no such index: idx_restaurants_cell');
    return prepare(sql);
  };
  const near = await nearbyRestaurants(noIndex, ROW);
  assert.deepEqual(near.map(n => n.name), ['Place 2', 'Place 3', 'Place 1']);
  assert.equal(noIndex.calls.length, 3);
  assert.ok(noIndex.calls.every(c => !/INDEXED BY/.test(c.sql)));
});

await test('nearby: the cells cover every pin in the box, as SQLite computes them', async () => {
  const zlib = await import('node:zlib');
  const seedSql = zlib.gunzipSync(fs.readFileSync(new URL('../data/d1_seed_2026-12-11_restaurant_cells.sql.gz', import.meta.url))).toString();
  assert.ok(seedSql.includes(`idx_restaurants_cell ON restaurants((${NEARBY_CELL_SQL}))`), 'the seed indexes NEARBY_CELL_SQL');
  const pipeline = fs.readFileSync(new URL('../dinescores_pipeline.py', import.meta.url), 'utf8');
  assert.ok(pipeline.includes(`idx_restaurants_cell ON restaurants((${NEARBY_CELL_SQL}))`), 'D1_SCHEMA_SQL indexes NEARBY_CELL_SQL');
  assert.equal(nearbyCells(10, 9, 0, 1), null);
  assert.equal(nearbyCells(-91, 0, 0, 1), null);
  assert.equal(nearbyCells(40, 41, -100, -99), null, 'too many cells: the box alone');
  let DatabaseSync;
  try { ({ DatabaseSync } = await import('node:sqlite')); } catch { return; }
  const sq = new DatabaseSync(':memory:');
  sq.exec('CREATE TABLE restaurants (id TEXT PRIMARY KEY, lat REAL, lng REAL)');
  sq.exec(`CREATE INDEX idx_restaurants_cell ON restaurants((${NEARBY_CELL_SQL}))`);
  const ins = sq.prepare('INSERT INTO restaurants VALUES (?, ?, ?)');
  let seed = 7;
  const rnd = () => (seed = (seed * 16807) % 2147483647) / 2147483647;
  for (let i = 0; i < 20000; i++) ins.run(`r${i}`, 32.7 + rnd() * 0.2, -96.9 + rnd() * 0.2);
  // pins exactly on cell edges
  for (let i = 0; i < 40; i++) ins.run(`e${i}`, 32.75 + i * 0.005, -96.85 + i * 0.005);
  const plan = sq.prepare(`EXPLAIN QUERY PLAN SELECT id FROM restaurants INDEXED BY idx_restaurants_cell
    WHERE (${NEARBY_CELL_SQL}) IN (1,2) AND lat BETWEEN ? AND ?`).all(0, 1);
  assert.ok(plan.some(p => /USING INDEX idx_restaurants_cell/.test(p.detail)));
  for (let k = 0; k < 60; k++) {
    const la = 32.72 + rnd() * 0.16, lo = -96.88 + rnd() * 0.16, d = [0.002, 0.009, 0.04][k % 3];
    const box = [la - d, la + d, lo - d * 1.2, lo + d * 1.2];
    if (k % 5 === 0) box.splice(0, 4, 32.75, 32.75 + 2 * d, -96.85, -96.85 + 2.4 * d); // edges on cell edges
    const cells = nearbyCells(...box);
    const viaCells = sq.prepare(`SELECT id FROM restaurants INDEXED BY idx_restaurants_cell
      WHERE (${NEARBY_CELL_SQL}) IN (${cells.join(',')}) AND lat BETWEEN ? AND ? AND lng BETWEEN ? AND ? ORDER BY id`).all(...box);
    const viaBox = sq.prepare('SELECT id FROM restaurants WHERE lat BETWEEN ? AND ? AND lng BETWEEN ? AND ? ORDER BY id').all(...box);
    assert.deepEqual(viaCells.map(r => r.id), viaBox.map(r => r.id));
  }
});

await test('restaurant page: lists nearby restaurants with grades, distance and escaped links', async () => {
  const canonical = restaurantPath(ROW.id, ROW.name);
  const places = [place(1, 0.001, 0, { name: '<Bad> Taco', vetted_grade: 'C', weighted_score: 74 }),
    place(2, 0, 0, { city: 'Highland Park' })];
  const env = { DB: boxDb(places), ASSETS: assets({ dallas: 'Dallas' }) };
  const res = await restaurantGet({ request: new Request(`https://dinescores.com${canonical}`), params: { slug: canonical.split('/').pop() }, env });
  const body = await res.text();
  assert.ok(body.includes('<h2>Nearby restaurants</h2>'));
  assert.ok(body.includes(`href="${restaurantPath(places[0].id, '<Bad> Taco')}"`));
  assert.ok(body.includes('&lt;Bad&gt; Taco') && !body.includes('<Bad>'));
  assert.ok(body.includes('g-C') && body.includes('0.1 mi'));
  assert.ok(body.includes('Under 0.1 mi'), 'a place a few doors away reads as under 0.1 mi, never as the same address');
  assert.ok(body.includes('2 Elm St, Highland Park'), 'another town is named; the page\'s own town is not');
  assert.ok(body.indexOf('Every inspection') < body.indexOf('Nearby restaurants'));
  const nearbyLink = body.match(new RegExp(`<a href="${restaurantPath(places[0].id, '<Bad> Taco').replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}"([^>]*)>`))[1];
  assert.ok(nearbyLink.includes('data-ev="select_restaurant"') && nearbyLink.includes('&quot;via&quot;:&quot;nearby&quot;'));
  assert.ok(nearbyLink.includes('&quot;grade&quot;:&quot;C&quot;') && nearbyLink.includes('&quot;state&quot;:&quot;TX&quot;'));
});

await test('restaurant page: the map, official report and header links send events, with no position', () => {
  const followups = [];
  const history = [{ inspection_date: '2026-10-01', risk_score: 80, inspection_type: 'Routine', results: 'Pass', source_url: 'https://example.gov/r/0' }];
  const page = renderRestaurant(ROW, history, null, followups, []);
  const evs = [...page.matchAll(/ data-ev="([a-z_]+)" data-evp="([^"]*)"/g)]
    .map(m => [m[1], JSON.parse(m[2].replace(/&quot;/g, '"').replace(/&#39;/g, "'").replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&amp;/g, '&'))]);
  const vias = evs.map(([e, p]) => `${e}:${p.via}`);
  assert.deepEqual(vias.sort(), ['directions:restaurant_page', 'official_record:page', 'official_record:page_history', 'official_record:page_verify',
    'open_alerts:restaurant_page', 'open_city:restaurant_state', 'open_map:header', 'open_map:nearby_button',
    'select_inspection:restaurant_page'].sort());
  const map = evs.find(([e, p]) => e === 'open_map' && p.via === 'nearby_button')[1];
  assert.deepEqual(map, { restaurant_name: ROW.name, grade: 'F', city: 'Dallas', state: 'TX', via: 'nearby_button' });
  for (const [, p] of evs) {
    assert.ok(!Object.keys(p).some(k => /lat|lng|mile|dist|zip|address/.test(k)), 'public facts only');
  }
});

await test("restaurant page: the inspector's notes of the last scored inspection, in full", () => {
  const v = JSON.stringify([
    ['temp', 'priority', 'Chicken at 50F'],
    ['note', 'note', 'Walk-in floor drain slow; <b>discussed</b> repair.'],
    ['note', 'note-priority', 'Roaches behind the line'],
  ]);
  const history = [{ inspection_date: ROW.inspection_date, risk_score: 80, inspection_type: 'Routine', violations: v },
                   { inspection_date: '2025-01-01', risk_score: 90, violations: JSON.stringify([['note', 'note', 'Old note']]) }];
  const page = renderRestaurant(ROW, history, null, [], []);
  assert.ok(page.includes("<h2>Inspector's notes</h2>"));
  assert.ok(page.includes('Walk-in floor drain slow; &lt;b&gt;discussed&lt;/b&gt; repair.'), 'escaped, whole');
  const notesBlock = page.slice(page.indexOf("<h2>Inspector's notes</h2>"), page.indexOf('<h2>Every inspection</h2>'));
  assert.ok(!notesBlock.includes('Old note'), 'the last scored inspection only');
  const older = page.slice(page.indexOf('<h2>Every inspection</h2>'));
  assert.ok(/<details class="visit"[^>]*>[\s\S]*Old note[\s\S]*<\/details>/.test(older), "an older visit's notes open in its own row");
  assert.ok(!page.includes('<li>Roaches behind the line</li>'), 'a counted note is a finding, shown with the summaries');
  assert.ok(!renderRestaurant(ROW, [], null, [], []).includes("Inspector's notes"));
});

await test('restaurant page: a place with no pin lists its town instead of nearby places', async () => {
  const unpinned = { ...ROW, lat: null, lng: null };
  const others = [];
  for (let k = 0; k < 14; k++) {
    others.push({ id: `c${String(k).padStart(15, '0')}`, name: `Spot ${k}`, address: `${k} Oak St`, city: 'Dallas', state: 'TX',
      vetted_grade: 'B', weighted_score: 85, inspection_date: `2026-10-${String(10 + k).padStart(2, '0')}` });
  }
  others.push({ id: unpinned.id, name: 'Itself', city: 'Dallas', state: 'TX', inspection_date: '2026-12-01' });
  const db = fakeDb({ row: unpinned, rows: others });
  const list = await sameCityRestaurants(db, unpinned);
  assert.equal(list.length, SAME_CITY_COUNT);
  assert.equal(list[0].name, 'Spot 13', 'newest inspection first');
  assert.ok(!list.some(x => x.id === unpinned.id), 'never itself');
  const read = db.calls.find(c => /WHERE city = \? AND state = \?/.test(c.sql));
  assert.deepEqual(read.args, ['Dallas', 'TX', unpinned.id]);
  assert.match(read.sql, /LIMIT \d+/);

  const canonical = restaurantPath(ROW.id, ROW.name);
  const res = await restaurantGet({ request: new Request(`https://dinescores.com${canonical}`), params: { slug: canonical.split('/').pop() }, env: { DB: fakeDb({ row: unpinned, rows: others }), ASSETS: assets({}) } });
  const body = await res.text();
  assert.ok(body.includes('<h2>More restaurants in Dallas</h2>'));
  assert.ok(!body.includes('Nearby restaurants'));
  assert.ok(body.includes('&quot;via&quot;:&quot;same_city&quot;'));
  assert.ok(body.includes(restaurantPath(others[13].id, 'Spot 13')));

  const pinned = renderRestaurant(ROW, [], null, [], [{ ...others[0], lat: ROW.lat, lng: ROW.lng, miles: 0.1 }], others);
  assert.ok(pinned.includes('Nearby restaurants') && !pinned.includes('More restaurants in'), 'nearby wins when there is a pin');

  const failing = { prepare() { throw new Error('D1 down'); } };
  assert.deepEqual(await sameCityRestaurants(failing, unpinned), []);
  assert.deepEqual(await sameCityRestaurants(db, { ...unpinned, city: '' }), []);
});

await test('restaurant page: how it compares with its town, from one indexed row of the city index', async () => {
  const town = { city: 'Dallas', state: 'TX', restaurant_count: 4812, grade_a: 3750, grade_f: 31, avg_score: 91.44 };
  const line = townComparison(town, { city: 'Dallas', score: 95, grade: 'A' });
  assert.ok(line.includes('of the 4,812 places on the DineScores map in Dallas, 78% hold an A and under 1% an F, and the average score is 91.4.'));
  assert.ok(line.includes('Its score of 95 is above the Dallas average.'));
  assert.ok(townComparison(town, { city: 'Dallas', score: 72, grade: 'C' }).includes('is below the Dallas average'));
  assert.ok(townComparison(town, { city: 'Dallas', score: 91, grade: 'A' }).includes('is about the same as the Dallas average'));
  assert.ok(!townComparison(town, { city: 'Dallas', score: 95, grade: '' }).includes('Its score'), 'ungraded: the town only');
  assert.equal(townComparison(null, { city: 'Dallas' }), '');
  assert.equal(townComparison({ ...town, restaurant_count: 10 }, { city: 'Dallas' }), '');
  assert.equal(townComparison({ ...town, avg_score: null }, { city: 'Dallas' }), '');
  const page = renderRestaurant(ROW, [], null, [], [], [], town);
  assert.ok(page.includes('<strong>How it compares:</strong>'));
  assert.ok(!renderRestaurant(ROW, [], null, [], []).includes('How it compares'));

  // The real SQL: through the index, and no row (not a scan) without it.
  const sqlite = new DatabaseSync(':memory:');
  sqlite.exec(`CREATE TABLE city_index (city TEXT, state TEXT, restaurant_count INTEGER, grade_a INTEGER,
    grade_f INTEGER, avg_score REAL, south REAL, north REAL, west REAL, east REAL, latest_inspection TEXT);
    INSERT INTO city_index (city, state, restaurant_count, grade_a, grade_f, avg_score)
      VALUES ('Dallas', 'TX', 4812, 3750, 31, 91.4), ('Dallas', 'GA', 300, 200, 9, 90.1);`);
  const d1 = { prepare: sql => ({ bind: (...args) => ({ first: async () => sqlite.prepare(sql).get(...args) ?? null }) }) };
  assert.equal(await townStats(d1, { city: 'Dallas', state: 'TX' }), null, 'no index: no comparison');
  sqlite.exec('CREATE INDEX idx_city_index_city_state ON city_index(city, state)');
  assert.equal((await townStats(d1, { city: 'Dallas', state: 'TX' })).restaurant_count, 4812);
  assert.equal((await townStats(d1, { city: 'Dallas', state: 'GA' })).restaurant_count, 300, 'name AND state');
  assert.equal(await townStats(d1, { city: 'Nowhere', state: 'TX' }), null);
  assert.equal(await townStats(d1, { city: '', state: 'TX' }), null);
});

await test('restaurant page: a clean report reads as a finding, not an empty page', () => {
  const page = renderRestaurant({ ...ROW, summaries: '[]', vetted_grade: 'A', risk_score: 100, weighted_score: 98 }, [], null);
  assert.ok(page.includes('A clean report: the inspector cited nothing'));
  assert.ok(page.includes(', no violations noted.'));
  assert.ok(!/No violations were recorded/.test(page));
});

await test('restaurant page: a visit that lost points with no stored lines points to the record', () => {
  // A score-only source, or an older visit read before its lines were: not
  // a clean report, and not a claim that the department lists nothing.
  const row = { ...ROW, summaries: '[]', vetted_grade: 'B', risk_score: 88, weighted_score: 88 };
  const history = [{ id: 'x', inspection_date: ROW.inspection_date, risk_score: 88, source_url: 'https://example.gov/r/88', violations: '[]' }];
  const page = renderRestaurant(row, history, null);
  assert.ok(!page.includes('A clean report'));
  assert.ok(!page.includes('no violations noted'));
  assert.ok(page.includes("Details for this inspection aren't on DineScores"));
  assert.ok(page.includes('href="https://example.gov/r/88"'));
  assert.ok(page.includes('page_findings'), 'the link reports official_record via page_findings');
  // With no link anywhere the sentence still ends cleanly.
  const bare = renderRestaurant({ ...row, source_url: '' }, [{ ...history[0], source_url: '' }], null);
  assert.ok(bare.includes('may show what was cited.</p>'));
});

await test('restaurant page: a score-only department says so and links its records request', () => {
  const row = { ...ROW, source: 'Arlington Open Data', source_url: 'https://opendata.arlingtontx.gov/datasets/arlingtontx::food-establishments/about',
    summaries: '[]', vetted_grade: 'B', risk_score: 85, weighted_score: 85 };
  const history = [{ id: 'a', inspection_date: ROW.inspection_date, risk_score: 85, source_url: row.source_url, violations: '[]' }];
  const page = renderRestaurant(row, history, null);
  assert.ok(page.includes("This visit lost points, but the health department doesn't list what for online."));
  assert.ok(page.includes('ask the City of Arlington for the inspection report through an open records request'));
  assert.ok(page.includes('href="https://arlingtontx.govqa.us/WEBAPP/_rs/SupportHome.aspx"'));
  assert.ok(page.includes('records_request'), 'the link reports official_record via records_request');
  assert.ok(!page.includes("Details for this inspection aren't on DineScores"));
});

await test('restaurant page: a department that posts findings elsewhere is linked', () => {
  const row = { ...ROW, source: 'Austin Open Data', source_url: 'https://datahub.austintexas.gov/resource/ecmv-9xxi.json',
    summaries: '[]', vetted_grade: 'B', risk_score: 84, weighted_score: 84 };
  const page = renderRestaurant(row, [], null);
  assert.ok(page.includes('Austin Public Health posts each inspection'));
  assert.ok(page.includes('href="https://inspections.myhealthdepartment.com/aph"'));
  assert.ok(page.includes('department_search'));
});

await test('restaurant page: with no summary phrases the inspection\'s own lines are listed', () => {
  const row = { ...ROW, summaries: '[]', vetted_grade: 'B', risk_score: 86, weighted_score: 86 };
  const history = [{ id: 'y', inspection_date: ROW.inspection_date, risk_score: 86,
    violations: JSON.stringify([['P', 'priority', 'Raw chicken stored over lettuce'], ['note', 'note', 'Walk-in at 38F.']]) }];
  const page = renderRestaurant(row, history, null);
  assert.ok(page.includes('Raw chicken stored over lettuce'));
  assert.ok(page.includes(', 1 violation noted.'));
  assert.ok(!page.includes("aren't on DineScores"));
  assert.ok(page.includes("Inspector's notes") && page.includes('Walk-in at 38F.'));
});

await test('scraped report links: only http(s) reaches an href', () => {
  // Security scan, 2026-12-22: a javascript: URL from a source portal was
  // escaped but still ran on dinescores.com when clicked.
  assert.equal(safeHref('https://example.gov/r/1'), 'https://example.gov/r/1');
  assert.equal(safeHref(' http://example.gov/r?a=1 '), 'http://example.gov/r?a=1');
  for (const bad of ['javascript:alert(1)', ' JavaScript:alert(1)', 'data:text/html,<b>x</b>', 'vbscript:x',
    '//evil.example/x', '/relative', 'https://', 'https://ex\u0000ample.gov', '', null, undefined]) {
    assert.equal(safeHref(bad), '', String(bad));
  }
  const evil = 'javascript:fetch("//x/"+document.domain)';
  const history = [
    { id: 'i1', inspection_date: '2026-11-20', risk_score: 72, source_url: evil, violations: '[]' },
    { id: 'i2', inspection_date: '2026-06-01', risk_score: 95, source_url: 'data:text/html,hi', violations: '[]' },
  ];
  const page = renderRestaurant({ ...ROW, summaries: '[]', source_url: evil }, history, null);
  assert.ok(!/href="(?:javascript|data):/i.test(page), 'no script or data link');
  assert.ok(!page.includes('Official inspection report'), 'the link is left out, not rewritten');
  const good = renderRestaurant(ROW, [], null);
  assert.ok(good.includes('href="https://example.gov/r/1"'));
});

await test('restaurant page: "See nearby on the map" leads, then the alert and the official report', () => {
  const page = renderRestaurant(ROW, [], { dallas: 'Dallas' }, [], []);
  const near = '/#near/0123456789abcdef/32.78,-96.8';
  const button = page.match(/<a class="btn-map" href="([^"]+)"([^>]*)>/);
  assert.ok(button, 'a map button');
  assert.equal(button[1], near, 'opens the map at the place');
  assert.ok(button[2].includes('&quot;via&quot;:&quot;nearby_button&quot;'));
  assert.ok(page.includes(`<a class="cta" href="${near}"`), 'the header button goes there too');
  const at = s => page.indexOf(s);
  assert.ok(at('class="btn-map"') < at('id="follow-box"') && at('id="follow-box"') < at('Official inspection report'),
    'map, then alert, then the official report');
  assert.ok(at('Official inspection report') < at('DineScores grade <strong>'), 'all three above the grade explanation');
  // The address opens the place in Google Maps, one tap from directions
  const addr = page.match(/<a class="addr" href="([^"]+)" target="_blank" rel="nofollow noopener"([^>]*)>([^<]+)<\/a>/);
  assert.ok(addr, 'the address is a link');
  assert.equal(addr[1], 'https://www.google.com/maps/search/?api=1&amp;query=Joe&#39;s%20%3CGrill%3E%20%26%20Bar%201%20Main%20St%20Dallas');
  assert.equal(addr[3], '1 Main St, Dallas, TX 75201');
  assert.ok(addr[2].includes('data-ev="directions"') && addr[2].includes('&quot;via&quot;:&quot;restaurant_page&quot;'));
  assert.ok(!renderRestaurant({ ...ROW, address: '' }, [], null).includes('class="addr"'), 'no street, no link');
  // No pin: the card on the map
  const unpinned = renderRestaurant({ ...ROW, lat: null, lng: null }, [], null, [], []);
  assert.ok(unpinned.includes('<a class="btn-map" href="/#r/0123456789abcdef"'));
  assert.ok(unpinned.includes('Open on the map</span>') && !unpinned.includes('#near/'));
});

await test('restaurant page: every line of the last visit, whole, with a title and what was cited', () => {
  const long = `Observed ${'mouse droppings along the wall base behind the fryer and '.repeat(20)}end of note.`;
  const lines = [
    ['temp', 'priority', '10: 5-205.11(A) PRIVATE BAR HAND SINK MUST BE ACCESSIBLE'],
    ['x', 'core', '5: 2-501.11'],
    ['x', 'core', long],
    ...Array.from({ length: 9 }, (_, k) => ['x', 'core', `${20 + k}: 3-302.11 Raw item ${k} stored over ready to eat food`]),
  ];
  const row = { ...ROW, vetted_grade: 'B', risk_score: 82, weighted_score: 82,
    summaries: JSON.stringify([{ text: 'Hand sink blocked/dirty', verbatim: lines[0][2], severity: 'WARNING' }]) };
  const history = [{ id: 'h1', inspection_date: ROW.inspection_date, risk_score: 82, inspection_type: 'Routine', source_url: 'https://example.gov/r/1',
    violations: JSON.stringify(lines) }];
  const page = renderRestaurant(row, history, null, [], []);
  const block = page.slice(page.indexOf('<h2 id="findings">'), page.indexOf('<h2>Every inspection</h2>'));
  assert.equal((block.match(/<li>/g) || []).length, 12, 'every stored line, not the one summary phrase');
  assert.ok(block.includes('<strong>Hand sink blocked/dirty</strong>') && block.includes('Private bar hand sink must be accessible'));
  assert.ok(block.includes('No plan for cleaning up vomit or diarrhea') && block.includes('Item 5 · 2-501.11'), 'a bare code gets its title');
  assert.ok(block.includes('end of note.') && !/…|\.\.\.</.test(block), 'never cut');
  assert.ok(block.includes('class="sev sev-s">Serious</span>'), 'droppings read as serious');
  assert.ok(block.includes('12 findings, 1 serious'));
  assert.ok(block.includes('Compare with the official report'), 'proof beside the findings');
  assert.ok(page.includes(', 12 violations noted.'));
});

await test('restaurant page: every inspection opens to its own findings and report', () => {
  const history = [
    { id: 'a', inspection_date: ROW.inspection_date, risk_score: 72, inspection_type: 'Routine', results: 'Fail', source_url: 'https://example.gov/r/a',
      violations: JSON.stringify([['p', 'priority', 'Live roaches </script> in kitchen']]) },
    { id: 'b', inspection_date: '2026-05-02', risk_score: 88, original_score: 12, inspection_type: 'Routine', source_url: 'https://example.gov/r/b',
      violations: JSON.stringify([['t', 'priority', 'Cold holding at 47F in the prep cooler'], ['note', 'note', 'Discussed cooling logs.']]) },
    { id: 'c', inspection_date: '2025-11-02', risk_score: 100, inspection_type: 'Routine', violations: '[]' },
    { id: 'd', inspection_date: '2025-05-02', risk_score: 84, inspection_type: 'Routine', violations: '[]' },
  ];
  const page = renderRestaurant(ROW, history, null, [], []);
  const list = page.slice(page.indexOf('<h2>Every inspection</h2>'));
  assert.ok(/id="inspection-a"[^>]*>[\s\S]*?href="#findings">Findings above</.test(list), 'the graded visit points up');
  const b = list.slice(list.indexOf('id="inspection-b"'), list.indexOf('id="inspection-c"'));
  assert.ok(b.startsWith('id="inspection-b" data-ev="select_inspection"'), 'opening it is an event');
  assert.ok(b.includes('Cold holding at 47F in the prep cooler') && b.includes('Discussed cooling logs.'));
  assert.ok(b.includes('g-B') && b.includes('1 finding') && b.includes('href="https://example.gov/r/b"'));
  assert.ok(list.slice(list.indexOf('id="inspection-c"')).includes('Nothing cited at this visit.'));
  assert.ok(list.slice(list.indexOf('id="inspection-d"')).includes("what was cited isn't on DineScores"), 'lost points with no lines is not clean');
});

await test('restaurant page: more in the city: the city page, its closures and alerts near this place', () => {
  const town = { city: 'Dallas', state: 'TX', restaurant_count: 4812, grade_a: 3750, grade_f: 31, avg_score: 91.44 };
  const clean = { ...ROW, vetted_grade: 'A', risk_score: 96, weighted_score: 96, summaries: '[]' };
  const page = renderRestaurant(clean, [], { dallas: 'Dallas' }, [], [], [], town);
  const more = page.slice(page.indexOf('<h2>More in Dallas</h2>'));
  assert.ok(more.includes('href="/inspections/tx/dallas/"') && more.includes('All 4,812 places in Dallas and their grades'));
  assert.ok(more.includes('href="/closures/tx/dallas/"') && more.includes('&quot;via&quot;:&quot;restaurant_more&quot;'));
  const alerts = more.match(/href="(\/alerts\/#near[^"]+)" rel="nofollow"([^>]*)>/);
  assert.ok(alerts, 'weekly alerts near this place');
  assert.equal(alerts[1], '/alerts/#near&amp;addr=1%20Main%20St%2C%20Dallas%2C%20TX%2075201&amp;at=32.78,-96.8');
  assert.ok(!/lat|lng|addr|address/.test(alerts[2]), 'the event carries public facts only');
  // A town with no city page: its state's page; no closures link
  const lone = renderRestaurant(clean, [], null, [], [], [], null);
  assert.ok(lone.includes('href="/inspections/tx/"') && !lone.includes('/closures/tx/dallas/'));
});

await test('restaurant page: an F says why under the grade, and drops a band its score is outside', () => {
  assert.equal(gradeWords('F', 65), 'F (Avoid, below 70)');
  assert.equal(gradeWords('F', 93), 'F (Avoid)');
  assert.equal(gradeWords('C', 92), 'C (Warning)');
  assert.equal(gradeWords('A', 96), 'A (Safe, 90-100)');
  assert.equal(gradeWords('B', null), 'B (Caution, 80-89)');
  // Mali Thai Kitchen, Dallas: roaches at a 93
  const row = { ...ROW, risk_score: 93, weighted_score: 94, vetted_grade: 'F',
    summaries: JSON.stringify([{ text: 'Roaches found', verbatim: '38: OBSERVED ROACHES IN THE KITCHEN', severity: 'CRITICAL' }]) };
  const page = renderRestaurant(row, [{ inspection_date: row.inspection_date, risk_score: 93, results: '', violations: '[]' }], null);
  const hero = page.slice(page.indexOf('<div class="card hero">'), page.indexOf('<div class="acts">'));
  assert.ok(hero.includes('<strong>Why an F:</strong> Live pests or droppings recorded. That makes the grade an F whatever the score.'), hero);
  assert.ok(page.includes('DineScores grade <strong>F (Avoid)</strong>') && !page.includes('despite the score'));
  // a closure in the latest day's result, a latest inspection under 70, nothing named
  assert.ok(whyFHtml('F', 88, { code: 'closure', text: 'Closure recorded at its latest inspection' }).includes('Closure recorded at its latest inspection. That makes'));
  assert.ok(whyFHtml('F', 74, { code: 'low', text: 'Latest inspection scored 62' }).includes('Latest inspection scored 62. A latest inspection under 70 makes the grade an F whatever the blend.'));
  const none = whyFHtml('F', 91, null);
  assert.ok(none.includes('href="#findings"') && none.includes('whatever the score'), 'the rule, not a guess');
  assert.equal(whyFHtml('F', 62, null), '', 'an F under 70 needs no word');
  assert.equal(whyFHtml('C', 92, null), '');
});

console.log(`test_seo: ${passed} passed`);
