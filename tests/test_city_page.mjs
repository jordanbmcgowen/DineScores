// The city pages from the database (/inspections/<st>/<city>/,
// functions/_lib/city_page.js and functions/inspections/[[path]].js) on the
// real schema, in node:sqlite: node tests/test_city_page.mjs (no network).
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { d1, pipelineSql } from './d1_sqlite.mjs';
import {
  cityNames, readCityRows, summarizeCity, renderCityDbPage, cityTitle, streetZip, fullAddress, validDay,
  readCityReasonFacts, FULL_LIST_MAX, BIG_CITY_ROWS, LOWEST_ROWS, MIN_CITY_PLACES, CITY_SPELLINGS_MAX, TITLE_MAX,
} from '../functions/_lib/city_page.js';
import { gradeReason, verdictOf, hazardOfLines, officialCell, needsReason, REASON_CHUNK } from '../functions/_lib/grade_reason.js';
import { handleGet, onRequestGet, cityTarget } from '../functions/inspections/[[path]].js';
import { buildSeo, stateSpellings, stateLatest, groupCities, PAGE_UPDATED } from '../scripts/seo/build_seo.mjs';

let passed = 0;
async function test(name, fn) {
  try { await fn(); passed += 1; } catch (e) { console.error(`FAIL ${name}`); throw e; }
}

const NOW = new Date('2026-12-22T12:00:00Z');
const ago = n => new Date(NOW.getTime() - n * 86400000).toISOString().slice(0, 10);
const hex = n => n.toString(16).padStart(16, '0');
const formatShort = iso => new Date(`${iso}T12:00:00Z`).toLocaleDateString('en-US', { month: 'short', day: 'numeric', year: 'numeric', timeZone: 'UTC' });

function setup() {
  const db = d1();
  db.exec(pipelineSql('D1_SCHEMA_SQL'));
  const insert = db.sqlite.prepare(
    `INSERT INTO restaurants (id, name, address, city, state, inspection_date, risk_score, weighted_score,
       vetted_grade, summaries, infractions, source, kind) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, '[]', '[]', ?, ?)`
  );
  let n = 0;
  const place = (name, { city = 'Suwanee', state = 'GA', d = ago(10), ws = 95, vg = 'A', address = '1 Main St', source = 'Gwinnett County Health Dept', kind = null } = {}) => {
    n += 1;
    insert.run(hex(n), name, address, city, state, d, ws, ws, vg, source, kind);
    return hex(n);
  };
  return { db, place };
}

const CITIES = { GA: { suwanee: 'Suwanee', 'st-marys': 'St. Marys', tiny: 'Tiny' }, TX: { suwanee: 'Suwanee' } };
const SPELLINGS = { GA: {
  spellings: { 'st-marys': ['Saint Marys', 'St Marys'], hamlet: ['Hamlet Town'] },
  moved: { 'saint-marys': 'st-marys', 'hamlet-town': 'hamlet' },
  small: { hamlet: 'Hamlet', ghost: 'Ghost' },
} };

function assetsFor(log = []) {
  return {
    async fetch(input) {
      const url = String(input && input.url ? input.url : input);
      log.push(url);
      const m = url.match(/\/inspections\/([a-z]{2})\/(cities|spellings)\.json$/);
      if (m) {
        const body = (m[2] === 'cities' ? CITIES : SPELLINGS)[m[1].toUpperCase()];
        return body
          ? new Response(JSON.stringify(body), { headers: { 'Content-Type': 'application/json' } })
          : new Response('nf', { status: 404 });
      }
      const page = url.match(/\/inspections\/([a-z]{2})\/([a-z0-9-]+)\/$/);
      if (page && !(CITIES[page[1].toUpperCase()] || {})[page[2]]) {
        return new Response('<html>NOT FOUND PAGE</html>', { status: 404, headers: { 'Content-Type': 'text/html' } });
      }
      return new Response('<html>STATIC PAGE</html>', { headers: { 'Content-Type': 'text/html' } });
    },
  };
}

const ctx = (db, pathname, log) => ({
  request: new Request(`https://dinescores.com${pathname}`),
  env: { DB: db, ASSETS: assetsFor(log) },
});

await test('an address is a city page only when it is /inspections/<st>/<slug>', () => {
  assert.deepEqual(cityTarget('/inspections/ga/suwanee/'), { st: 'GA', slug: 'suwanee' });
  assert.deepEqual(cityTarget('/inspections/GA/Suwanee'), { st: 'GA', slug: 'suwanee' });
  assert.equal(cityTarget('/inspections/ga/'), null);
  assert.equal(cityTarget('/inspections/'), null);
  assert.equal(cityTarget('/inspections/ga/cities.json'), null);
  assert.equal(cityTarget('/inspections/ga/spellings.json'), null);
  assert.equal(cityTarget('/inspections/zz/suwanee/'), null);
  assert.equal(cityTarget('/inspections/ga/suwanee/extra/'), null);
});

await test('the page lists every place of the city, not a sample', async () => {
  const { db, place } = setup();
  for (let i = 0; i < 40; i += 1) place(`Cafe ${String(i).padStart(2, '0')}`, { d: ago(i + 1), ws: 90 + (i % 10) });
  place('Rat Shack', { ws: 55, vg: 'F', d: ago(3) });
  place('So So Grill', { ws: 74, vg: 'C', d: ago(5) });
  place('Old Fail', { ws: 40, vg: 'F', d: ago(900) });
  place('Suwanee Elementary School', { kind: 'school' });
  place('Texas Namesake', { state: 'TX' });
  place('Other Town Diner', { city: 'Duluth' });
  const res = await handleGet(ctx(db, '/inspections/ga/suwanee/'));
  assert.equal(res.status, 200);
  assert.match(res.headers.get('Cache-Control'), /max-age=21600/);
  const html = await res.text();
  assert.match(html, /grades for 44 restaurants and other food kitchens in Suwanee, Georgia/);
  assert.match(html, /All 44 restaurants in Suwanee, A to Z/);
  for (let i = 0; i < 40; i += 1) assert.ok(html.includes(`>Cafe ${String(i).padStart(2, '0')}</a>`), `Cafe ${i} listed`);
  assert.ok(!html.includes('Texas Namesake'), 'another state\'s town of the same name is left out');
  assert.ok(!html.includes('Other Town Diner'));
  assert.match(html, /<link rel="canonical" href="https:\/\/dinescores\.com\/inspections\/ga\/suwanee\/">/);
  assert.ok(!html.includes('noindex'));
  assert.match(html, /"numberOfItems":44/);
  assert.match(html, /<span class="tag">School<\/span>/);
  assert.match(html, /includes 1 school kitchen/);
});

await test('lowest grades: C and F from the last 18 months, F first, lowest score first', () => {
  const rows = [
    { id: hex(1), name: 'C Place', vetted_grade: 'C', weighted_score: 72, inspection_date: ago(20) },
    { id: hex(2), name: 'F High', vetted_grade: 'F', weighted_score: 91, inspection_date: ago(30) },
    { id: hex(3), name: 'F Low', vetted_grade: 'F', weighted_score: 40, inspection_date: ago(40) },
    { id: hex(4), name: 'Old F', vetted_grade: 'F', weighted_score: 10, inspection_date: ago(700) },
    { id: hex(5), name: 'Fine', vetted_grade: 'A', weighted_score: 99, inspection_date: ago(2) },
  ];
  const c = summarizeCity(rows, NOW);
  assert.deepEqual(c.lowest.map(r => r.name), ['F Low', 'F High', 'C Place']);
  assert.equal(c.recent[0].name, 'Fine');
  assert.equal(c.latest, ago(2));
  assert.deepEqual(c.counts, { A: 1, B: 0, C: 1, F: 3 });
  assert.equal(c.inYear, 4);
  assert.equal(c.recentLows, true);
  assert.ok(LOWEST_ROWS >= 3);
});

await test('a big city lists its most recently inspected and says how many it holds', () => {
  const rows = [];
  for (let i = 0; i < FULL_LIST_MAX + 50; i += 1) {
    rows.push({ id: hex(i + 1), name: `Place ${i}`, vetted_grade: 'A', weighted_score: 95, inspection_date: ago(i) });
  }
  const c = summarizeCity(rows, NOW);
  assert.equal(c.full, false);
  assert.equal(c.listed.length, BIG_CITY_ROWS);
  assert.equal(c.listed[0].name, 'Place 0');
  const html = renderCityDbPage({ state: 'NY', slug: 'new-york', name: 'New York', rows, now: NOW });
  assert.match(html, new RegExp(`The ${BIG_CITY_ROWS} most recently inspected of ${FULL_LIST_MAX + 50} in New York`));
  assert.ok(!html.includes(`>Place ${FULL_LIST_MAX + 49}</a>`));
});

await test('dates on the page are the data\'s, never the build\'s', () => {
  const rows = [1, 2, 3].map(i => ({ id: hex(i), name: `P${i}`, vetted_grade: 'A', weighted_score: 95, inspection_date: ago(30 + i), source: 'X Dept' }));
  const html = renderCityDbPage({ state: 'GA', slug: 'suwanee', name: 'Suwanee', rows, now: NOW });
  assert.match(html, new RegExp(`"dateModified":"${ago(31)}"`));
  assert.ok(!html.includes('Updated '), 'no "Updated <today>" line');
  assert.match(html, /Newest inspection/);
});

await test('a city page says how its main health department publishes, when that changes how grades read', () => {
  const rows = [1, 2, 3, 4].map(i => ({
    id: hex(i), name: `P${i}`, vetted_grade: i === 1 ? 'F' : 'B', weighted_score: i === 1 ? 65 : 84, inspection_date: ago(10 + i),
    source: i === 4 ? 'X Dept' : 'Riverside County Department of Environmental Health',
  }));
  const html = renderCityDbPage({ state: 'CA', slug: 'hemet', name: 'Hemet', rows, now: NOW });
  assert.match(html, /Riverside County posts only the inspections that scored under 90 and the places it closed/);
  const plain = rows.map(r => ({ ...r, source: 'X Dept' }));
  assert.doesNotMatch(renderCityDbPage({ state: 'CA', slug: 'hemet', name: 'Hemet', rows: plain, now: NOW }), /posts only/);
});

await test('names are escaped', () => {
  const rows = [1, 2, 3].map(i => ({ id: hex(i), name: i === 1 ? '<script>alert(1)</script> Cafe' : `P${i}`, address: '"><b>', vetted_grade: 'A', weighted_score: 95, inspection_date: ago(3) }));
  const html = renderCityDbPage({ state: 'GA', slug: 'suwanee', name: 'Suwanee', rows, now: NOW });
  assert.ok(!html.includes('<script>alert(1)</script>'));
  assert.ok(!html.includes('"><b>'));
});

await test('the town\'s other spellings are read too, capped', async () => {
  assert.deepEqual(cityNames('St. Marys', ['Saint Marys', 'St Marys', 'St. Marys']), ['St. Marys', 'Saint Marys', 'St Marys']);
  assert.equal(cityNames('A', Array.from({ length: 20 }, (_, i) => `B${i}`)).length, CITY_SPELLINGS_MAX);
  assert.deepEqual(cityNames('A', null), ['A']);
  const { db, place } = setup();
  place('One', { city: 'St. Marys' });
  place('Two', { city: 'Saint Marys' });
  place('Three', { city: 'St Marys' });
  place('Four', { city: 'St. Marys', state: 'OH' });
  const rows = await readCityRows(db, 'GA', ['St. Marys', 'Saint Marys', 'St Marys']);
  assert.deepEqual(rows.map(r => r.name).sort(), ['One', 'Three', 'Two']);
  const res = await handleGet(ctx(db, '/inspections/ga/st-marys/'));
  assert.match(await res.text(), /All 3 restaurants in St\. Marys, A to Z/);
});

await test('an old spelling\'s address and a missing slash answer 301', async () => {
  const { db, place } = setup();
  for (let i = 0; i < 3; i += 1) place(`P${i}`, { city: 'St. Marys' });
  const moved = await handleGet(ctx(db, '/inspections/ga/saint-marys/'));
  assert.equal(moved.status, 301);
  assert.equal(moved.headers.get('Location'), '/inspections/ga/st-marys/');
  const slash = await handleGet(ctx(db, '/inspections/GA/St-Marys'));
  assert.equal(slash.status, 301);
  assert.equal(slash.headers.get('Location'), '/inspections/ga/st-marys/');
});

await test('the built static page answers when the database cannot, or has no such city', async () => {
  const { db, place } = setup();
  place('Only One', { city: 'Tiny' });
  // an address the build knows no town for: the site's 404 page
  const unknown = await onRequestGet(ctx(db, '/inspections/ga/nowhere/'));
  assert.equal(unknown.status, 404);
  assert.equal(await unknown.text(), '<html>NOT FOUND PAGE</html>');
  // fewer places than a page needs: the built page stands
  const tiny = await onRequestGet(ctx(db, '/inspections/ga/tiny/'));
  assert.equal(await tiny.text(), '<html>STATIC PAGE</html>');
  // the database failing: the built page, never an error
  const broken = { prepare() { throw new Error('no such table: restaurants'); } };
  const down = await onRequestGet(ctx(broken, '/inspections/ga/suwanee/'));
  assert.equal(down.status, 200);
  assert.equal(await down.text(), '<html>STATIC PAGE</html>');
  // no database bound at all
  const none = await onRequestGet({ request: new Request('https://dinescores.com/inspections/ga/suwanee/'), env: { ASSETS: assetsFor() } });
  assert.equal(await none.text(), '<html>STATIC PAGE</html>');
  // state pages and JSON files never reach the database
  const log = [];
  const state = await onRequestGet(ctx(broken, '/inspections/ga/', log));
  assert.equal(await state.text(), '<html>STATIC PAGE</html>');
  assert.deepEqual(log, ['https://dinescores.com/inspections/ga/']);
});

await test('a town under three places has no built page: rendered here, noindex', async () => {
  const { db, place } = setup();
  place('Lone <Diner>', { city: 'Hamlet', ws: 100 });
  place('Second Stop', { city: 'Hamlet Town', ws: 88, vg: 'B' });
  const res = await onRequestGet(ctx(db, '/inspections/ga/hamlet/'));
  assert.equal(res.status, 200);
  const html = await res.text();
  assert.match(html, /<meta name="robots" content="noindex, follow">/);
  assert.match(html, /grades for 2 places in Hamlet, Georgia/);
  assert.ok(html.includes('Lone &lt;Diner&gt;') && html.includes('Second Stop'), 'both spellings\' places');
  assert.ok(!html.includes('Lowest grades in'), 'no city sections on a two-place page');
  // its old spelling's address moves to it
  const moved = await onRequestGet(ctx(db, '/inspections/ga/hamlet-town/'));
  assert.equal(moved.status, 301);
  assert.equal(moved.headers.get('Location'), '/inspections/ga/hamlet/');
  // a small town the database holds nothing for is a 404
  const ghost = await onRequestGet(ctx(db, '/inspections/ga/ghost/'));
  assert.equal(ghost.status, 404);
  // the database down and no stored copy: a 503 to try again, never a 404
  const broken = { prepare() { throw new Error('no such table: restaurants'); } };
  const down = await onRequestGet({ ...ctx(broken, '/inspections/ga/hamlet/'), request: new Request('https://dinescores.com/inspections/ga/hamlet/', { headers: { Accept: 'text/html' } }) });
  assert.equal(down.status, 503);
  assert.equal(down.headers.get('Retry-After'), '30');
});

await test('the read can only use the city index', () => {
  const src = fs.readFileSync(new URL('../functions/_lib/city_page.js', import.meta.url), 'utf8');
  assert.match(src, /FROM restaurants INDEXED BY idx_restaurants_city/);
  assert.match(src, /LIMIT \$\{CITY_READ_MAX\}/);
  assert.equal(MIN_CITY_PLACES, 3);
});

await test('the build writes each state\'s spellings and true dates', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ds-city-'));
  const rec = (i, c, d, extra = {}) => ({ i: hex(i), n: `Place ${i}`, a: `${i} Main St`, c, s: 'FL', d, rs: 95, ws: 95, vg: 'A', src: 'Florida DBPR', ...extra });
  const records = [
    rec(1, 'St. Petersburg', '2026-11-03'), rec(2, 'St. Petersburg', '2026-10-01'), rec(3, 'St. Petersburg', '2026-09-01'),
    rec(4, 'Tampa', '2026-12-01'), rec(5, 'Tampa', '2026-08-01'), rec(6, 'Tampa', '2026-07-01'),
    rec(7, 'Key Largo', '2026-06-01'),
  ];
  const dataFile = path.join(dir, 'data.js');
  fs.writeFileSync(dataFile, `// auto-generated 2026-12-22\nwindow.DATA = ${JSON.stringify(records)};`);
  const aliasesFile = path.join(dir, 'aliases.json');
  fs.writeFileSync(aliasesFile, JSON.stringify({ aliases: { FL: { 'Saint Petersburg': 'St. Petersburg', 'St Petersburg': 'St. Petersburg', 'Tampa Bch': 'Nowhere Beach' } } }));
  const sizesFile = path.join(dir, 'sizes.json');
  fs.writeFileSync(sizesFile, JSON.stringify({ total: 3000, sizes: { 'St. Petersburg|FL': 1038, 'Tampa|FL': 2000 } }));
  const out = path.join(dir, 'out');
  buildSeo({ dataFile, out, sizesFile, aliasesFile });
  const sp = JSON.parse(fs.readFileSync(path.join(out, 'inspections/fl/spellings.json'), 'utf8'));
  assert.deepEqual(sp.spellings, { 'st-petersburg': ['Saint Petersburg', 'St Petersburg'] });
  assert.deepEqual(sp.moved, { 'saint-petersburg': 'st-petersburg' });
  assert.deepEqual(sp.small, { 'key-largo': 'Key Largo' });
  assert.ok(!fs.existsSync(path.join(out, 'inspections/fl/key-largo/index.html')), 'no file for a town under three places');
  assert.ok(fs.existsSync(path.join(out, 'inspections/fl/tampa/index.html')));
  const sitemap = fs.readFileSync(path.join(out, 'sitemap-pages.xml'), 'utf8');
  assert.ok(sitemap.includes('<loc>https://dinescores.com/inspections/fl/</loc><lastmod>2026-12-01</lastmod>'), 'a state is dated by its newest inspection');
  assert.ok(sitemap.includes('<loc>https://dinescores.com/inspections/fl/st-petersburg/</loc><lastmod>2026-11-03</lastmod>'));
  assert.ok(sitemap.includes(`<loc>https://dinescores.com/about/</loc><lastmod>${PAGE_UPDATED.about}</lastmod>`));
  assert.ok(sitemap.includes(`<loc>https://dinescores.com/privacy/</loc><lastmod>${PAGE_UPDATED.privacy}</lastmod>`));
  const state = fs.readFileSync(path.join(out, 'inspections/fl/index.html'), 'utf8');
  assert.match(state, /Newest inspection Dec 1, 2026 &middot; 3,039 restaurants and food kitchens in 3 cities and towns/);
  assert.match(state, /St\. Petersburg<\/a> <span class="mut">\(1,038\)<\/span>/);
  const city = fs.readFileSync(path.join(out, 'inspections/fl/st-petersburg/index.html'), 'utf8');
  assert.match(city, /DineScores holds 1038 restaurants and food kitchens in St\. Petersburg, Florida\. This page lists the 3 most recently inspected/);
  assert.match(city, /"dateModified":"2026-11-03"/);
  const about = fs.readFileSync(path.join(out, 'about/index.html'), 'utf8');
  assert.match(about, /id="who">Who runs DineScores/);
  assert.match(about, /id="corrections">Corrections/);
  // pure helpers
  const states = groupCities(records, {}, {});
  assert.equal(stateLatest(states.get('FL')), '2026-12-01');
  assert.deepEqual(stateSpellings('FL', states.get('FL'), {}), { spellings: {}, moved: {}, small: { 'key-largo': 'Key Largo' } });
  fs.rmSync(dir, { recursive: true, force: true });
});

await test('the title is Jordan\'s, and a long town name gets the short one', () => {
  assert.equal(cityTitle('Dallas', 'TX'), 'Dallas, TX Restaurant Health Inspection Scores: Lowest Grades and Latest Results');
  const long = 'Dalworthington Gardens';
  const t = cityTitle(long, 'TX');
  assert.ok(t.length <= TITLE_MAX + 20, t);
  assert.equal(t, 'Dalworthington Gardens, TX Restaurant Health Inspection Scores: Lowest Grades');
  assert.ok(!cityTitle('Dallas', 'TX').includes('| DineScores'));
});

await test('every address carries its ZIP', () => {
  assert.equal(streetZip({ address: '7927 Forest Ln Ste B', zip: '75230-1234' }), '7927 Forest Ln Ste B, 75230');
  assert.equal(streetZip({ address: '1 Main St 75230', zip: '75230' }), '1 Main St 75230');
  assert.equal(streetZip({ address: '1 Main St', zip: null }), '1 Main St');
  assert.equal(fullAddress({ address: '7927 Forest Ln Ste B', zip: '75230' }, 'Dallas', 'TX'), '7927 Forest Ln Ste B, Dallas, TX 75230');
  assert.equal(fullAddress({ address: '1 Main St', zip: '' }, 'Dallas', 'TX'), '1 Main St, Dallas, TX');
});

await test('a date after today is never the newest', () => {
  assert.equal(validDay({ inspection_date: ago(-1) }, ago(0)), '');
  assert.equal(validDay({ inspection_date: ago(0) }, ago(0)), ago(0));
  const rows = [
    { id: hex(1), name: 'Typed A Year Ahead', vetted_grade: 'F', weighted_score: 50, inspection_date: '2027-12-01' },
    { id: hex(2), name: 'Real Newest', vetted_grade: 'A', weighted_score: 99, inspection_date: ago(2) },
    { id: hex(3), name: 'Real Low', vetted_grade: 'C', weighted_score: 74, inspection_date: ago(9) },
  ];
  const c = summarizeCity(rows, NOW);
  assert.equal(c.latest, ago(2));
  assert.deepEqual(c.recent.map(r => r.name), ['Real Newest', 'Real Low']);
  assert.equal(c.lead.name, 'Real Low', 'the lead skips a future-dated F');
  const html = renderCityDbPage({ state: 'GA', slug: 'suwanee', name: 'Suwanee', rows, now: NOW });
  assert.match(html, new RegExp(`"dateModified":"${ago(2)}"`));
});

await test('the reason beside an F at 70 or more, most serious first', () => {
  const F = (extra) => gradeReason({ grade: 'F', score: 88, latestScore: 88, ...extra });
  assert.equal(gradeReason({ grade: 'F', score: 55, latestScore: 55 }), null, 'under 70 the score says why');
  assert.equal(gradeReason({ grade: 'F', score: 66, latestScore: 65, results: ['FAILED'] }).code, 'failed', 'a department\'s own result is named at any score');
  assert.equal(gradeReason({ grade: 'F', score: 52, latestScore: 52, summaries: [{ text: 'Roaches found' }] }).code, 'pests');
  assert.equal(gradeReason({ grade: 'C', score: 75 }), null);
  assert.equal(F({ results: ['Closed by COA'] }).code, 'closure');
  assert.equal(F({ results: ['Establishment Closed by DOHMH'] }).code, 'closure');
  assert.equal(F({ results: ['Fail'], lines: [['pest_control', 'core', 'Observed live roaches in the dry storage']] }).code, 'pests');
  assert.equal(F({ lines: [['pest_control', 'core', '38: 6-501.111 OBSERVED ROACHES IN THE KITCHEN']] }).code, 'pests');
  assert.equal(F({ lines: [['plumbing', 'priority', 'Observed sewage backing up from the floor drain in the kitchen']] }).code, 'sewage');
  assert.equal(F({ summaries: [{ text: 'Rodents or droppings found' }] }).code, 'pests');
  assert.equal(F({ summaries: [{ text: 'Sewage backup/issue' }] }).code, 'sewage');
  assert.equal(F({ summaries: [{ text: 'Pests found' }] }), null, 'a cited pest item with nothing seen is not live pests');
  assert.equal(F({ lines: [['pest_control', 'core', 'One dead roach found on a glue trap']] }), null, 'dead or trapped pests only cap at C');
  assert.equal(gradeReason({ grade: 'F', score: 77, latestScore: 62, results: ['FAILED'] }).code, 'failed');
  assert.match(gradeReason({ grade: 'F', score: 77, latestScore: 62, results: ['FAILED'] }).text, /health department's own result/);
  const low = gradeReason({ grade: 'F', score: 77, latestScore: 62, results: [''] });
  assert.deepEqual(low, { code: 'low', text: 'Latest inspection scored 62' });
  assert.equal(F({ results: ['Pass'] }), null, 'nothing to go on: no guess');
  // a department result
  assert.equal(verdictOf(['Fail without Closure']), 'failed');
  assert.equal(verdictOf(['Pass w/ Conditions']), null);
  assert.equal(verdictOf(['Conditionally Satisfactory']), null);
  // only the word itself: King County calls 28% of its visits Unsatisfactory
  for (const word of ['Unsatisfactory', 'Rating Unacceptable', 'Not Pass']) assert.equal(verdictOf([word]), null, word);
  assert.deepEqual(F({ latestScore: 62, results: ['Unsatisfactory'] }), { code: 'low', text: 'Latest inspection scored 62' });
  assert.equal(verdictOf(['Establishment re-opened by DOHMH']), null);
  assert.equal(verdictOf(['Cleared to reopen']), null);
  assert.equal(verdictOf(['12 demerits (Failed)']), 'failed');
  assert.equal(hazardOfLines([['note', 'note', 'Previous mouse activity has been cleaned up and no longer shows evidence of mice.']]), null);
  assert.equal(needsReason({ vetted_grade: 'F', weighted_score: 70 }), true);
  assert.equal(needsReason({ vetted_grade: 'F', weighted_score: 69 }), false);
});

await test('the official score keeps its unit', () => {
  assert.equal(officialCell('Dallas Health Dept', 93), '93');
  assert.equal(officialCell('King County Open Data', 40), '40 penalty points');
  assert.equal(officialCell('McKinney Health Inspections', 0), '0 demerits');
  assert.equal(officialCell('Dallas Health Dept', null), '');
});

function seedReasons() {
  const { db, place } = setup();
  const visit = db.sqlite.prepare(
    `INSERT INTO inspections (id, restaurant_id, inspection_date, risk_score, original_score, inspection_type, results, violations)
     VALUES (?, ?, ?, ?, ?, 'Routine', ?, ?)`
  );
  const setRow = db.sqlite.prepare('UPDATE restaurants SET zip = ?, original_score = ?, risk_score = ?, summaries = ? WHERE id = ?');
  const withVisit = (name, { ws, rs = ws, vg, d = ago(5), os = null, results = '', lines = [], summaries = [], zip = '30024', source } = {}) => {
    const id = place(name, { ws, vg, d, source });
    setRow.run(zip, os, rs, JSON.stringify(summaries), id);
    visit.run(`${id}_v`, id, d, rs, os, results, JSON.stringify(lines));
    // an older visit of the same place never decides the reason
    visit.run(`${id}_old`, id, ago(400), 50, 50, 'Closed', '[]');
    return id;
  };
  withVisit('Roach Corner', { ws: 91, vg: 'F', os: 93, lines: [['pest_control', 'core', '38: 6-501.111 OBSERVED ROACHES IN THE KITCHEN']] });
  withVisit('Drain Trouble', { ws: 80, vg: 'F', os: 84, lines: [['plumbing', 'priority', 'Sewage overflowing from the floor drain near the prep sink']] });
  withVisit('Shut Down Grill', { ws: 77, rs: 65, vg: 'F', os: 88, results: 'Closed' });
  withVisit('Failed Taqueria', { ws: 75, rs: 62, vg: 'F', os: 62, results: 'Fail' });
  withVisit('Low Visit Cafe', { ws: 76, rs: 64, vg: 'F', os: 64 });
  withVisit('Mystery F', { ws: 85, vg: 'F', os: 85, lines: [['equipment', 'core', 'Clean the ice machine']] });
  withVisit('Plain Low F', { ws: 52, vg: 'F', os: 52 });
  withVisit('Waco Style Fail', { ws: 66, rs: 65, vg: 'F', os: 15, results: 'FAILED', source: 'Waco-McLennan County Public Health District' });
  withVisit('Points Place', { ws: 96, vg: 'A', os: 12, source: 'King County Open Data' });
  withVisit('Fine Diner', { ws: 99, vg: 'A', os: 99, d: ago(1) });
  return db;
}

await test('each shown F at 70 or more says why, read by id and index', async () => {
  const db = seedReasons();
  const res = await handleGet(ctx(db, '/inspections/ga/suwanee/'));
  assert.equal(res.status, 200);
  const html = await res.text();
  const row = name => html.split('<tr>').slice(1).find(t => t.includes(`>${name}</a>`)) || '';
  assert.match(row('Roach Corner'), /Why F: Live pests or droppings recorded/);
  assert.match(row('Drain Trouble'), /Why F: Sewage problem recorded/);
  assert.match(row('Shut Down Grill'), /Why F: Closure recorded at its latest inspection/);
  assert.match(row('Failed Taqueria'), /Why F: Failed inspection \(the health department&#39;s own result\)/);
  assert.match(row('Low Visit Cafe'), /Why F: Latest inspection scored 64/);
  assert.match(row('Mystery F'), /Why F: <a href="\/restaurant\/mystery-f-[0-9a-f]+">see its inspection<\/a>/);
  assert.ok(!row('Plain Low F').includes('Why F'), 'an F under 70 needs no reason');
  assert.match(row('Waco Style Fail'), /Why F: Failed inspection/, 'a department\'s fail is named under 70 too');
  assert.match(row('Waco Style Fail'), /<td>15 demerits<\/td>/);
  assert.ok(!row('Roach Corner').toLowerCase().includes('failed'), 'a pests F is never called a failed inspection');
  // the department's own number, with its unit
  assert.match(row('Roach Corner'), /<td>93<\/td>/);
  assert.match(row('Points Place'), /<td>12 penalty points<\/td>/);
  assert.match(html, /<th>DineScores grade<\/th><th>Official score<\/th>/);
  // the ZIP in every address
  assert.match(row('Roach Corner'), /1 Main St, 30024/);
  // the dated lead names the lowest-graded place, its address, score and date
  const lead = (html.match(/<p class="lead">[\s\S]*?<\/p>/) || [''])[0];
  assert.match(lead, /^<p class="lead">As of [A-Z][a-z]{2} \d{1,2}, \d{4}, the lowest grade in Suwanee belongs to <a [^>]+>Plain Low F<\/a>, 1 Main St, Suwanee, GA 30024: an F with a DineScores score of 52, from its inspection on /);
  assert.ok(lead.includes(`from its inspection on ${formatShort(ago(5))}.`), lead);
  assert.ok(lead.includes('The health department&#39;s own score for that inspection was 52.'), lead);
  // the title and the corrected copy
  assert.match(html, /<title>Suwanee, GA Restaurant Health Inspection Scores: Lowest Grades and Latest Results<\/title>/);
  assert.match(html, /Is a DineScores F a failed inspection\?<\/strong> No\./);
  assert.ok(!/C 70 to 79 and F below 70/.test(html), 'the old "F below 70" line is gone');
});

await test('the reason read is bounded and fails soft', async () => {
  const db = seedReasons();
  const rows = await readCityRows(db, 'GA', ['Suwanee']);
  const c = summarizeCity(rows, NOW);
  const statements = [];
  const spy = { prepare: sql => { statements.push(sql); return db.prepare(sql); }, batch: list => db.batch(list) };
  const facts = await readCityReasonFacts(spy, c);
  assert.equal(facts.size, 8, 'the F rows only');
  assert.ok(statements.every(sql => /WHERE id IN|INDEXED BY idx_inspections_restaurant/.test(sql)), 'by key and index only');
  const broken = { prepare() { throw new Error('D1 overloaded'); } };
  assert.equal((await readCityReasonFacts(broken, c)).size, 0);
  // still a page, with no reason it cannot back
  const html = renderCityDbPage({ state: 'GA', slug: 'suwanee', name: 'Suwanee', rows, now: NOW, facts: new Map() });
  assert.match(html, /Why F: Latest inspection scored 64/);
  assert.ok(REASON_CHUNK * 2 <= 100, 'D1 takes at most 100 bound values a statement');
});

await test('no low grade in 18 months: the lead names the lowest score instead', () => {
  const rows = [
    { id: hex(1), name: 'Good Spot', address: '2 Elm St', zip: '30024', vetted_grade: 'B', weighted_score: 84, inspection_date: ago(10) },
    { id: hex(2), name: 'Great Spot', address: '3 Elm St', zip: '30024', vetted_grade: 'A', weighted_score: 97, inspection_date: ago(4) },
    { id: hex(3), name: 'Ancient F', address: '4 Elm St', zip: '30024', vetted_grade: 'F', weighted_score: 40, inspection_date: ago(800) },
  ];
  const html = renderCityDbPage({ state: 'GA', slug: 'suwanee', name: 'Suwanee', rows, now: NOW });
  assert.match(html, /no place in Suwanee holds a C or an F from an inspection in the last 18 months\. The lowest score belongs to <a [^>]+>Good Spot<\/a>, 2 Elm St, Suwanee, GA 30024: a B with a DineScores score of 84/);
});

await test('the static fallback page: the same title, lead, ZIPs, reasons and official scores', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ds-city-static-'));
  const rec = (i, extra = {}) => ({ i: hex(i), n: `Place ${i}`, a: `${i} Oak St`, c: 'Mart', s: 'TX', z: '76664', d: '2026-12-01', os: 95, rs: 95, ws: 95, vg: 'A', ...extra });
  const records = [
    rec(1, { n: 'Typo Diner', d: '2027-11-30', vg: 'A' }),
    rec(2, { n: 'Roachy BBQ', vg: 'F', ws: 88, rs: 88, os: 88, src: 'Waco-McLennan County Public Health District', vs: [{ text: 'Roaches found', severity: 'CRITICAL' }] }),
    rec(3, { n: 'Failing Fry', vg: 'F', ws: 74, rs: 65, os: 22, d: '2026-11-20' }),
    rec(4, { n: 'Solid Cafe', d: '2026-11-10', src: 'Waco-McLennan County Public Health District', os: 4 }),
  ];
  const dataFile = path.join(dir, 'data.js');
  fs.writeFileSync(dataFile, `// auto-generated 2026-12-22\nwindow.DATA = ${JSON.stringify(records)};`);
  const out = path.join(dir, 'out');
  buildSeo({ dataFile, out });
  const html = fs.readFileSync(path.join(out, 'inspections/tx/mart/index.html'), 'utf8');
  assert.match(html, /<title>Mart, TX Restaurant Health Inspection Scores: Lowest Grades and Latest Results<\/title>/);
  assert.match(html, /<p class="mut">Newest inspection Dec 1, 2026/, 'a date a year ahead is not the newest');
  assert.match(html, /<p class="lead">As of Dec 22, 2026, the lowest grade in Mart belongs to <a [^>]+>Failing Fry<\/a>, 3 Oak St, Mart, TX 76664: an F with a DineScores score of 74, from its inspection on Nov 20, 2026\. Why it is an F: latest inspection scored 65\.<\/p>/);
  const row = name => html.split('<tr>').slice(1).find(t => t.includes(`>${name}</a>`)) || '';
  assert.match(row('Roachy BBQ'), /Why F: Live pests or droppings recorded/);
  assert.match(row('Roachy BBQ'), /2 Oak St, 76664/);
  assert.match(row('Roachy BBQ'), /<td>88 demerits<\/td>/, 'a known source keeps its unit');
  assert.match(row('Failing Fry'), /<a class="mut" href="\/restaurant\/failing-fry-[0-9a-f]+">On its page<\/a>/, 'no unit, no number');
  assert.ok(!html.includes('C 70 to 79 and F below 70'));
  const state = fs.readFileSync(path.join(out, 'inspections/tx/index.html'), 'utf8');
  assert.match(state, /Is a DineScores F a failed inspection\?<\/strong> No\./);
  assert.equal(groupCities(records, {}, {}, '2026-12-22').get('TX').get('mart').latest, '2026-12-01');
  fs.rmSync(dir, { recursive: true, force: true });
});

console.log(`test_city_page: ${passed} passed`);
