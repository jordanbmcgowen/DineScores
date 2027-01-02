#!/usr/bin/env node
/**
 * Build the crawlable side of the site from public/data.js, after `vite build`.
 *
 * The map is a client-rendered SPA, so before this every URL answered the same
 * empty shell (Pages falls back to index.html) and crawlers saw one page with
 * no data. This writes plain HTML that needs no JavaScript:
 *
 *   /about/                        how grades work, sources, update schedule
 *   /developers/                   the public API (/api/v1) and MCP server (/mcp)
 *   /privacy/                      privacy policy (the connector directories require one)
 *   /inspections/                  every state
 *   /inspections/<st>/             every city in a state
 *   /inspections/<st>/<city>/      the city's page built from the embedded
 *                                  sample: the fallback behind the page
 *                                  functions/inspections renders from D1
 *   /inspections/<st>/cities.json  slug -> name, read by the restaurant pages
 *   /inspections/<st>/spellings.json  the small towns with no built page, a
 *                                  town's other spellings and old
 *                                  addresses, read by the city pages
 *   /reports/food-safety-2026/     the national report and its CSV files, from
 *                                  data/reports/ (food_safety_report.mjs)
 *   /robots.txt, /sitemap.xml, /sitemap-pages.xml, /llms.txt
 *   /_redirects (old city page addresses, read by Cloudflare Pages)
 *
 * Restaurant pages (/restaurant/<slug>-<id>) and their sitemaps come from D1
 * in Pages Functions (functions/restaurant, functions/sitemaps): there are
 * ~376k of them, far over Pages' 20,000-file limit.
 *
 * Everything written here is build output (gitignored), regenerated on every
 * deploy, so it follows each weekly data.js commit.
 *
 *   node scripts/seo/build_seo.mjs [--data public/data.js] [--out public]
 */
import fs from 'node:fs';
import path from 'node:path';
import vm from 'node:vm';
import {
  SITE, STATE_NAMES, stateName, esc, slugify, displayName, restaurantPath,
  statePath, cityPath, gradeBadge, formatDate, renderPage, withAnalytics,
  evAttrs, restaurantEvParams,
} from '../../functions/_lib/seo.js';
import { closuresPath, WINDOW_DAYS } from '../../functions/_lib/closures.js';
import {
  cityTitle, cityRowsTable, leadSentence, summarizeCity, CITY_FAQ_HTML, GRADE_FAQ_HTML,
} from '../../functions/_lib/city_page.js';
import { ALERTS_PAGE_BODY } from '../../functions/_lib/alerts_ui.js';
import { contactFormHtml, CONTACT_SCRIPT } from '../../functions/_lib/contact.js';
import { GRADE_LABELS } from '../../src/gradeLabels.js';
import { REPORT_PATH, reportCsvs, reportPage } from './food_safety_report.mjs';

// A town with fewer restaurants than this still answers at its address (a
// URL Google already found resolves) but noindex, left out of the sitemap
// and NOT linked from anywhere: the state page lists their restaurants
// itself under "Smaller towns", and cities.json leaves them out so
// restaurant pages do not link them either. Linked, Google crawled ~2,900 of
// them after the 2026-11-29 expansion and reported "Excluded by 'noindex'
// tag". A page about one taco truck is thin. Since 2026-12-22 the build
// writes no file for them: functions/inspections renders them from the
// database (spellings.json `small` names them). They were a third of the
// build's files (6,700 of 18,400), against Cloudflare Pages' limit of 20,000
// files a deployment, with coverage adding 1,900 towns in ten days.
export const MIN_INDEXED_CITY = 3;
// Two hex digits of the restaurant id: 256 shards of ~2,900 URLs at 736k
// restaurants (functions/sitemaps/[file].js; 16 one-digit shards were at
// 46,850 of the protocol's 50,000 on 2026-12-07).
const HEX = '0123456789abcdef'.split('');
export const RESTAURANT_SITEMAP_SHARDS = HEX.flatMap(a => HEX.map(b => a + b));
const RECENT_ROWS = 60;
const LIST_ROWS = 15;

// The day each fixed page's words last changed: shown on the page and sent
// as its sitemap date. Bump a page's date when you edit the page. Until
// 2026-12-22 these pages carried the date of the last data refresh, a new
// "Updated" most days on pages that had not changed; Google trusts a
// sitemap's dates only while they are true.
export const PAGE_UPDATED = {
  about: '2026-12-28',
  developers: '2026-12-29',
  privacy: '2026-12-29',
  contact: '2026-12-22',
};

function arg(name, fallback) {
  const i = process.argv.indexOf(name);
  return i > -1 ? process.argv[i + 1] : fallback;
}

export function loadData(file) {
  const text = fs.readFileSync(file, 'utf8');
  const sandbox = { window: {} };
  vm.runInNewContext(text, sandbox, { filename: file });
  const generated = (text.slice(0, 200).match(/auto-generated (\d{4}-\d{2}-\d{2})/) || [])[1]
    || new Date().toISOString().slice(0, 10);
  return { records: sandbox.window.DATA || [], generated };
}

function score(r) {
  return Number.isFinite(r.ws) ? r.ws : r.rs;
}

function mostCommon(values) {
  const counts = new Map();
  for (const v of values) if (v) counts.set(v, (counts.get(v) || 0) + 1);
  return [...counts.entries()].sort((a, b) => b[1] - a[1]).map(([v]) => v);
}

function pct(n, total) {
  return total ? Math.round((100 * n) / total) : 0;
}

/** Group records into states -> cities keyed by slug (spellings that slug alike merge). */
// Restaurants per city in the database (data/city_sizes.json, written by
// scripts/city_sizes.py). data.js is a sample: on 2026-11-30 it held 49 of
// New York's 28,000 restaurants and 179 of Salt Lake City's 1,356, and the
// "largest cities" lists, ranked on the sample, led with Salt Lake City,
// Winston Salem and West Valley City. A missing file ranks on the sample.
export function loadCitySizes(file) {
  try {
    const sizes = JSON.parse(fs.readFileSync(file, 'utf8')).sizes;
    return sizes && typeof sizes === 'object' ? sizes : {};
  } catch {
    return {};
  }
}

// The database's restaurant count (the same file's `total`), rounded for
// copy: "about 736,000". The pages said "about 376,000" from 2026-11 until
// the count had doubled. 0 when the file is missing.
export function loadDatabaseTotal(file) {
  try {
    const total = Number(JSON.parse(fs.readFileSync(file, 'utf8')).total);
    return Number.isFinite(total) && total > 0 ? total : 0;
  } catch {
    return 0;
  }
}

export function aboutCount(total) {
  if (!(total >= 1000)) return 'hundreds of thousands of';
  const rounded = String(Math.round(total / 1000) * 1000).replace(/\B(?=(\d{3})+(?!\d))/g, ',');
  return `about ${rounded}`;
}

const upperFirst = (s) => s.charAt(0).toUpperCase() + s.slice(1);

// A town's minor spellings and the one it is shown under
// (data/city_aliases.json, written by scripts/city_spellings.py:
// {state: {spelling: shown}}). Sources spell one town several ways ('Saint
// Petersburg', 'St Petersburg', 'St. Petersburg'), and two of those slug
// differently, so St. Petersburg FL was two city pages. The pipeline writes
// the shown spelling into data.js; records kept from before it did are
// folded here too, so the pages are right at the first build. A missing file
// folds nothing.
export function loadCityAliases(file) {
  try {
    const aliases = JSON.parse(fs.readFileSync(file, 'utf8')).aliases;
    return aliases && typeof aliases === 'object' ? aliases : {};
  } catch {
    return {};
  }
}

export function groupCities(records, sizes = {}, aliases = {}, today = new Date().toISOString().slice(0, 10)) {
  const states = new Map();
  for (const r of records) {
    const st = String(r.s || '').toUpperCase();
    if (!STATE_NAMES[st] || !r.c || !r.i) continue;
    const shown = (aliases[st] && typeof aliases[st][r.c] === 'string' && aliases[st][r.c]) || r.c;
    const slug = slugify(shown);
    if (!slug) continue;
    if (!states.has(st)) states.set(st, new Map());
    const cities = states.get(st);
    if (!cities.has(slug)) cities.set(slug, { slug, state: st, names: [], spellings: new Set(), records: [] });
    const city = cities.get(slug);
    city.names.push(shown);
    city.spellings.add(r.c).add(shown);
    city.records.push(shown === r.c ? r : { ...r, c: shown });
  }
  for (const cities of states.values()) {
    for (const city of cities.values()) {
      city.name = mostCommon(city.names)[0];
      delete city.names;
      city.records.sort((a, b) => (b.d || '').localeCompare(a.d || ''));
      // a date after today is a typing slip, never the city's newest
      city.latest = city.records.find(r => r.d && r.d.slice(0, 10) <= today)?.d || '';
      city.indexed = city.records.length >= MIN_INDEXED_CITY;
      // spellings that slug alike, or that the alias table folds, are one
      // city here and may still be several in the sizes file
      let size = 0;
      for (const name of city.spellings) size += Number(sizes[`${name}|${city.state}`]) || 0;
      delete city.spellings;
      city.size = Math.max(city.records.length, size);
    }
  }
  return states;
}

// Cloudflare Pages reads at most this many static redirects from _redirects
// (2,000; developers.cloudflare.com/pages/configuration/redirects, read
// 2026-12-12). Each old address takes two lines.
export const REDIRECTS_MAX = 2000;

/**
 * The _redirects file: a 301 from the city page address of each minor
 * spelling to its town's page, so 'saint-petersburg' (a page until the
 * spellings were folded, 2026-12-12) lands on 'st-petersburg' and not on the
 * 404 page. Only for an address no page is built at, to a page that is built;
 * a rule there would win over the page itself (Pages follows a redirect
 * whether or not an asset matches). Both forms of the old address are listed:
 * a rule matches its path exactly, and Pages adds the trailing slash only for
 * a page that exists. Pages Functions routes are never touched by this file.
 * Past the limit the largest towns keep theirs.
 */
export function cityRedirects(states, aliases = {}) {
  const rules = [];
  for (const [state, table] of Object.entries(aliases || {})) {
    const st = String(state).toUpperCase();
    const cities = states.get(st);
    if (!cities || !table || typeof table !== 'object') continue;
    const seen = new Set();
    for (const [spelling, shown] of Object.entries(table)) {
      const from = slugify(spelling);
      const to = slugify(shown);
      if (!from || !to || from === to || seen.has(from)) continue;
      if (cities.has(from) || !cities.has(to)) continue;
      seen.add(from);
      rules.push({ from: cityPath(st, from), to: cityPath(st, to), size: cities.get(to).size });
    }
  }
  rules.sort((a, b) => b.size - a.size || a.from.localeCompare(b.from));
  const kept = rules.slice(0, Math.floor(REDIRECTS_MAX / 2));
  if (kept.length < rules.length) {
    console.warn(`City redirects: ${rules.length - kept.length} left out (over the ${REDIRECTS_MAX} static redirects Pages reads)`);
  }
  return kept;
}

function redirectsFile(rules) {
  const lines = ['# Written by scripts/seo/build_seo.mjs from data/city_aliases.json: old city page addresses.'];
  for (const r of rules) {
    lines.push(`${r.from.replace(/\/$/, '')} ${r.to} 301`);
    lines.push(`${r.from} ${r.to} 301`);
  }
  return lines.join('\n') + '\n';
}

function gradeCounts(records) {
  const c = { A: 0, B: 0, C: 0, F: 0 };
  for (const r of records) if (c[r.vg] !== undefined) c[r.vg] += 1;
  return c;
}

// A data.js record's public facts for a click event (name, grade, city, state)
function recordEv(r, via) {
  return evAttrs('select_restaurant', {
    ...restaurantEvParams({ name: r.n, vetted_grade: r.vg, city: r.c, state: r.s }), via,
  });
}

// State and /inspections/ pages: the grade questions the city pages answer
// too (functions/_lib/city_page.js), with the corrected F copy.
const FAQ_HTML = `
<h2>About these grades</h2>
${GRADE_FAQ_HTML}
<p><strong>Where does the data come from?</strong> Official inspection records published by the local health department, linked from every restaurant's page.</p>
<p><strong>How current is it?</strong> DineScores refreshes every week. Some departments post their reports days or weeks after the visit.</p>`;

/**
 * Whether the city's sample holds a C or an F inspected in the last
 * WINDOW_DAYS days: its closures page (functions/closures) then has
 * something on it, so the city page links it. The sample keeps each city's
 * newest records, so a recent low grade is in it.
 */
export function recentLows(city, generated) {
  const since = new Date(new Date(`${generated}T00:00:00Z`).getTime() - WINDOW_DAYS * 86400000).toISOString().slice(0, 10);
  return city.records.some(r => (r.vg === 'C' || r.vg === 'F') && String(r.d || '') >= since);
}

// A data.js record in the shape of a restaurants row, for the city page's
// shared parts (functions/_lib/city_page.js). The sample drops the source
// label from all but its newest records, so the official score's unit is
// unknown there and the table points to the place's page instead.
function cityRow(r) {
  return {
    id: r.i, name: r.n, address: r.a, zip: r.z, kind: r.k,
    weighted_score: r.ws, risk_score: r.rs, vetted_grade: r.vg, inspection_date: r.d,
    source: r.src || '', original_score: r.src ? r.os : null, officialUnknown: !r.src,
  };
}

// What the reasons beside an F at 70 or more can read from the sample: its
// summary phrases (kept only on its newest records). No results or lines.
function sampleFacts(records) {
  const facts = new Map();
  for (const r of records) if (r.vg === 'F') facts.set(r.i, { summaries: r.vs || [], results: [], lines: [] });
  return facts;
}

function cityPage(city, generated) {
  const { name, state, records: all } = city;
  const sn = stateName(state);
  // a date after the data's own day is a typing slip: never "newest"
  const records = all.filter(r => !r.d || r.d.slice(0, 10) <= generated);
  const total = all.length;
  const counts = gradeCounts(all);
  const sources = mostCommon(all.map(r => r.src)).slice(0, 3);
  const recent = records.slice(0, RECENT_ROWS);
  const rank = { F: 0, C: 1, B: 2, A: 3 };
  const lowest = records.filter(r => score(r) < 80 || r.vg === 'F')
    .sort((a, b) => (rank[a.vg] ?? 4) - (rank[b.vg] ?? 4) || score(a) - score(b)
      || (b.d || '').localeCompare(a.d || ''))
    .slice(0, LIST_ROWS);
  const best = records.filter(r => score(r) >= 100)
    .slice(0, LIST_ROWS);
  const oldest = records[records.length - 1]?.d || '';
  const path = cityPath(state, city.slug);
  const title = cityTitle(name, state);
  const description = `Health inspection scores and grades for ${total} recently inspected restaurants in ${name}, ${sn}: ${pct(counts.A, total)}% grade A, ${pct(counts.F, total)}% F. The lowest grades, with the reason for each F, and the newest results${city.latest ? `, to ${formatDate(city.latest)}` : ''}.`;
  const facts = sampleFacts(all);
  const rows = list => list.map(cityRow);
  const table = (list, via) => cityRowsTable(rows(list), state, name, via, facts) || '<p class="mut">None in this set.</p>';
  const summary = summarizeCity(rows(all), new Date(`${generated}T12:00:00Z`));
  const body = `
<h1>${esc(name)}, ${esc(state)} restaurant health inspections</h1>
<p class="mut">Newest inspection ${esc(formatDate(city.latest))}${sources.length ? ` &middot; Source: ${sources.map(esc).join(', ')}` : ''}</p>
${leadSentence(summary, { name, st: state, facts })}
<div class="card">
<p>${city.size > total ? `DineScores holds ${city.size} restaurants and food kitchens in ${esc(name)}, ${esc(sn)}. This page lists the ${total} most recently inspected` : `DineScores has ${total} recently inspected restaurants in ${esc(name)}, ${esc(sn)}`}, inspected between ${esc(formatDate(oldest))} and ${esc(formatDate(city.latest))}. ${counts.A} (${pct(counts.A, total)}%) earned an A, ${counts.B + counts.C} (${pct(counts.B + counts.C, total)}%) a B or C, and ${counts.F} (${pct(counts.F, total)}%) an F.</p>
<p><a href="/"${evAttrs('open_map', { via: 'city_page' })}>Open the map</a> to see every ${esc(name)} restaurant, including older inspections, and filter by grade.</p>
${recentLows(city, generated) ? `<p><a href="${esc(closuresPath(state, city.slug))}"${evAttrs('open_closures', { via: 'city_page', city: name, state })}>Restaurants closed or graded C or F in ${esc(name)} in the last ${WINDOW_DAYS} days</a></p>` : ''}
</div>
<h2>Lowest recent scores in ${esc(name)}</h2>
${table(lowest, 'city_lowest')}
<h2>Perfect recent scores in ${esc(name)}</h2>
${table(best, 'city_perfect')}
<h2>Most recent inspections in ${esc(name)}</h2>
${table(recent, 'city_recent')}
${CITY_FAQ_HTML}`;
  const structured = [{
    '@context': 'https://schema.org',
    '@type': 'CollectionPage',
    name: `${name}, ${state} restaurant health inspections`,
    description,
    url: SITE + path,
    dateModified: city.latest || generated,
    about: { '@type': 'City', name, containedInPlace: { '@type': 'State', name: sn } },
    mainEntity: {
      '@type': 'ItemList',
      numberOfItems: recent.length,
      itemListElement: recent.slice(0, 20).map((r, i) => ({
        '@type': 'ListItem', position: i + 1, url: SITE + restaurantPath(r.i, r.n), name: displayName(r.n),
      })),
    },
  }];
  return renderPage({
    title, description, path, body, structured, noindex: !city.indexed,
    breadcrumbs: [
      { name: 'Home', path: '/' },
      { name: 'Inspections', path: '/inspections/' },
      { name: sn, path: statePath(state) },
      { name, path },
    ],
  });
}

const thousands = n => String(n).replace(/\B(?=(\d{3})+(?!\d))/g, ',');

/** The newest inspection date among a state's cities ('' if none). */
export function stateLatest(cities) {
  let latest = '';
  for (const c of cities.values()) if (c.latest && c.latest > latest) latest = c.latest;
  return latest;
}

/**
 * A state's spellings.json, read by the city pages (functions/inspections):
 * `small` names the towns under MIN_INDEXED_CITY places (slug -> name),
 * which have no built page and are rendered from the database, noindex;
 * `spellings` gives, per city slug, the minor spellings the alias table
 * folds into the town (the database may still hold a row under one); and
 * `moved` sends the address of a spelling that was once a page of its own
 * to the town's page. Pages applies _redirects only where no Function takes
 * the request, and one takes every city page now.
 */
export function stateSpellings(state, cities, aliases = {}) {
  const out = { spellings: {}, moved: {}, small: {} };
  for (const c of cities.values()) if (!c.indexed) out.small[c.slug] = c.name;
  const table = aliases[String(state).toUpperCase()];
  if (!table || typeof table !== 'object') return out;
  for (const [spelling, shown] of Object.entries(table)) {
    const from = slugify(spelling);
    const to = slugify(shown);
    const city = cities.get(to);
    if (!from || !to || !city) continue;
    if (spelling !== city.name) (out.spellings[to] ||= []).push(spelling);
    if (from !== to && !cities.has(from)) out.moved[from] = to;
  }
  return out;
}

function statePage(state, cities, generated) {
  const sn = stateName(state);
  const list = [...cities.values()];
  const total = list.reduce((n, c) => n + c.size, 0);
  const latest = stateLatest(cities) || generated;
  const big = list.filter(c => c.indexed).sort((a, b) => b.size - a.size || b.records.length - a.records.length).slice(0, 12);
  const all = list.filter(c => c.indexed).sort((a, b) => a.name.localeCompare(b.name));
  const small = list.filter(c => !c.indexed).sort((a, b) => a.name.localeCompare(b.name));
  const path = statePath(state);
  const title = `${sn} Restaurant Health Inspections by City | DineScores`;
  const description = `Restaurant health inspection scores and A to F grades in ${list.length} ${sn} cities and towns, from official health department records. Newest inspection ${formatDate(latest)}.`;
  const body = `
<h1>${esc(sn)} restaurant health inspections</h1>
<p class="mut">Newest inspection ${esc(formatDate(latest))} &middot; ${thousands(total)} restaurants and food kitchens in ${list.length} cities and towns</p>
<p><a href="${esc(closuresPath(state))}"${evAttrs('open_closures', { via: 'state_page', state })}>Recent restaurant closures and low grades in ${esc(sn)}</a></p>
<h2>Largest cities</h2>
<ul class="cols">${big.map(c => `<li><a href="${esc(cityPath(state, c.slug))}">${esc(c.name)}</a> <span class="mut">(${thousands(c.size)})</span></li>`).join('')}</ul>
<h2>All ${esc(sn)} cities and towns</h2>
<ul class="cols">${all.map(c => `<li><a href="${esc(cityPath(state, c.slug))}">${esc(c.name)}</a></li>`).join('')}</ul>
${small.length ? `<h2>Smaller towns</h2>
<ul class="cols">${small.map(c => `<li>${esc(c.name)}: ${c.records.map(r => `<a href="${esc(restaurantPath(r.i, r.n))}"${recordEv(r, 'state_page')}>${esc(displayName(r.n))}</a>`).join(', ')}</li>`).join('')}</ul>` : ''}
${FAQ_HTML}`;
  return renderPage({
    title, description, path, body,
    breadcrumbs: [
      { name: 'Home', path: '/' },
      { name: 'Inspections', path: '/inspections/' },
      { name: sn, path },
    ],
  });
}

function indexPage(states, generated, total, dbTotal = 0) {
  const codes = [...states.keys()].sort((a, b) => stateName(a).localeCompare(stateName(b)));
  const top = [];
  for (const cities of states.values()) top.push(...cities.values());
  top.sort((a, b) => b.size - a.size || b.records.length - a.records.length);
  const title = 'Restaurant Health Inspection Scores by State and City | DineScores';
  const description = `Look up restaurant health inspection scores and A to F grades from official health department records in ${codes.length} states and ${top.length} cities. Updated weekly.`;
  const body = `
<h1>Restaurant health inspections by state and city</h1>
<p class="mut">Updated ${esc(formatDate(generated))} &middot; ${total} recently inspected restaurants listed here, and ${aboutCount(dbTotal)} locations on the map</p>
<p><a href="/closures/"${evAttrs('open_closures', { via: 'inspections_page' })}>Restaurant closures and low grades in the last ${WINDOW_DAYS} days</a></p>
<h2>States</h2>
<ul class="cols">${codes.map(st => `<li><a href="${esc(statePath(st))}">${esc(stateName(st))}</a> <span class="mut">(${states.get(st).size} cities)</span></li>`).join('')}</ul>
<h2>Popular cities</h2>
<ul class="cols">${top.slice(0, 60).map(c => `<li><a href="${esc(cityPath(c.state, c.slug))}">${esc(c.name)}, ${esc(c.state)}</a></li>`).join('')}</ul>
${FAQ_HTML}`;
  return renderPage({
    title, description, path: '/inspections/', body,
    breadcrumbs: [{ name: 'Home', path: '/' }, { name: 'Inspections', path: '/inspections/' }],
  });
}

// The running tally at the top of How grades work (owner, 2026-12-15:
// "a running tally of the total quantity of inspections that are captured in
// the database"; the map's logo opens this page). The page is static, so the
// count comes from /api/totals in the browser (the precomputed site_totals
// table, rebuilt whenever a refresh or seed lands), counts up once, and the
// box goes away if the count cannot be read. Nothing is sent but the GET.
export const TALLY_HTML = `<section class="tally" id="tally" aria-labelledby="tally-label">
<p class="tally-label" id="tally-label">Inspections in the database</p>
<p class="tally-n" id="tally-n">&nbsp;</p>
<p class="tally-sub" id="tally-sub">Counting&hellip;</p>
</section>
<script>
(function () {
  var box = document.getElementById('tally');
  if (!box || !window.fetch) return;
  var num = document.getElementById('tally-n'), sub = document.getElementById('tally-sub');
  var MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  function fmt(n) { return Math.round(n).toLocaleString('en-US'); }
  function hide() { box.hidden = true; }
  fetch('/api/totals', { headers: { Accept: 'application/json' } }).then(function (r) {
    if (!r.ok) throw new Error('totals ' + r.status);
    return r.json();
  }).then(function (t) {
    var total = Number(t && t.inspections);
    if (!(total > 0)) return hide();
    var parts = [];
    if (t.restaurants > 0) parts.push('From ' + fmt(t.restaurants) + ' restaurants and other food kitchens.');
    if (t.added_7d > 0) parts.push(fmt(t.added_7d) + ' added in the last 7 days.');
    var d = /^(\\d{4})-(\\d{2})-(\\d{2})/.exec(t.built_at || '');
    if (d) parts.push('Last counted ' + MONTHS[+d[2] - 1] + ' ' + (+d[3]) + ', ' + d[1] + '.');
    sub.textContent = parts.join(' ');
    num.setAttribute('aria-label', fmt(total) + ' inspections');
    var still = window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches;
    if (still || !window.requestAnimationFrame) { num.textContent = fmt(total); return; }
    var start = null, ms = 1800;
    function step(now) {
      if (start === null) start = now;
      var k = Math.min(1, (now - start) / ms);
      num.textContent = fmt(total * (1 - Math.pow(1 - k, 3)));
      if (k < 1) window.requestAnimationFrame(step);
    }
    window.requestAnimationFrame(step);
  }).catch(hide);
})();
</script>`;

function aboutPage(generated, states) {
  const stateList = [...states.keys()].map(stateName).sort().join(', ');
  const title = 'How DineScores Grades Restaurant Health Inspections';
  const description = 'How DineScores turns official restaurant health inspection reports into A, B, C and F grades: the 0 to 100 score, inspector notes, closures, reopenings, the three-inspection blend, pest and sewage rules, and where to send questions or comments about a grade.';
  const body = `
<h1>How DineScores grades restaurants</h1>
<p class="mut">Updated ${esc(formatDate(PAGE_UPDATED.about))}</p>
<p>DineScores collects restaurant health inspection results from city, county and state health departments and shows them on one map with a simple letter grade, so you can check a restaurant before you go.</p>
${TALLY_HTML}
<h2 id="grades">What the grades mean</h2>
<table><thead><tr><th>Grade</th><th>Score</th><th>Meaning</th></tr></thead><tbody>
<tr><td class="nw">${gradeBadge('A')} <strong>${GRADE_LABELS.A}</strong></td><td class="nw">90 to 100</td><td>Few or minor findings</td></tr>
<tr><td class="nw">${gradeBadge('B')} <strong>${GRADE_LABELS.B}</strong></td><td class="nw">80 to 89</td><td>Some findings worth a look</td></tr>
<tr><td class="nw">${gradeBadge('C')} <strong>${GRADE_LABELS.C}</strong></td><td class="nw">70 to 79</td><td>Several or serious findings, or dead or trapped pests noted</td></tr>
<tr><td class="nw">${gradeBadge('F')} <strong>${GRADE_LABELS.F}</strong></td><td class="nw">Below 70</td><td>Many serious findings, live pests, droppings or sewage, or a closure</td></tr>
</tbody></table>
<p>Three rules override the score. If the latest inspection on its own scores below 70, the grade is an F. A report or note of live roaches, rodents or their droppings, or of sewage, makes the grade an F whatever the score. A report of only dead or trapped pests, or of ants, caps the grade at C.</p>
<h2 id="score">The score for one inspection</h2>
<p>Every inspection gets a score from 0 to 100, worked out in three steps.</p>
<ol>
<li><strong>Start from the department's own score.</strong> Where the health department publishes a 0 to 100 score, that is the starting point. Where it publishes points taken off instead, the score is 100 minus those points. Where it publishes no score at all, the score is worked out from what the inspector cited, weighted by how serious each finding is: 5 points for a priority item (one that can directly make someone sick, such as food held at the wrong temperature), 2 for a priority foundation item (such as missing thermometers or soap) and 1 for a core item (general upkeep and cleaning).</li>
<li><strong>Inspector's notes take points off too.</strong> Inspectors sometimes write a real problem into their general notes or comments instead of citing it, including where the department says the notes are comments only. A note that records a food-safety problem the report does not cite elsewhere, such as a cooler running warm, takes the same points off as a cited finding of that kind, even off the department's own score. A note that says something was fixed, or that repeats a cited item, counts for nothing. Every note is shown in full on the restaurant's page.</li>
<li><strong>The department's verdict sets a ceiling.</strong> A closure caps the score at 65, an F. So does a failed inspection in most places; where a department fails restaurants for smaller things, a fail or a conditional pass caps it at 79, a C at best. Where the department posts its own letter grade, the score never goes above that letter.</li>
</ol>
<h2 id="grade">The grade</h2>
<p>The grade blends a restaurant's last three inspection days, 60% for the latest, 30% for the one before and 10% for the third, so one bad day does not define a place and a long record counts. When a department files several reports on one day, such as an inspection and a same-day follow-up, that day counts once, at its worst report.</p>
<p>A follow-up or re-inspection checks only what an earlier visit found, not the whole kitchen, so it can lower a grade but never raise it. When a place fails and then passes its re-check, the re-check counts as a C until its next full inspection, the same as a reopening after a closure. The exceptions are departments whose re-inspection is a full inspection, such as New York City and North Carolina.</p>
<h2 id="reopenings">Reopenings and follow-ups</h2>
<p>A closure that comes out of an inspection makes that inspection an F. When the department then lets the restaurant reopen, the reopening visit counts as one of the three inspections. Most departments publish no score or findings for it, so DineScores counts it as a C, scored 70. While it is the latest visit the grade is a C; once a new inspection comes in, the reopening counts 30% and then 10% like any other. A reopening visit that does publish a score or findings is graded like any other inspection.</p>
<p>A place that closed for a reason no inspection records, such as a renovation, a new owner or the off season, keeps the grade it had: its reopening is shown on the restaurant's page but does not change the grade.</p>
<p>A follow-up visit that only confirms the cited problems were corrected is shown on the restaurant's page but does not change the grade.</p>
<h2 id="perfect">The perfect inspection badge</h2>
<p>When a restaurant's latest full inspection scored 100 and the inspector cited nothing, its page says so, with the date. If the full inspections before it were perfect too, the page counts how many in a row. A follow-up or complaint visit is not a full inspection: a clean one does not count, and one that cites anything ends the count. Visits less than 60 days apart count as one inspection, so a run of quick return visits after a problem is never a streak. The note comes off when a newer inspection cites something, when the grade is no longer an A, or when the inspection is more than 18 months old.</p>
<p>The restaurant can download an image of the badge to share and put a small badge on its own website. The website badge is live: it changes by itself when the record does. The badge is free and is never for sale. A restaurant earns it from its record alone, and it does not change a grade. It says what the public record shows. It is not a certificate, and it does not come from a health department.</p>
<p>Health departments inspect differently, so a perfect inspection is common in some places and rare in others. A few departments publish only part of what their inspectors cite (critical items only, for example). Restaurants there do not get the badge, because nothing cited in the public record is not the same as nothing cited.</p>
<h2>Where the data comes from</h2>
<p>Only official public inspection records, from the health departments that publish them. Each restaurant page links to the department's own report. Coverage today includes ${esc(stateList)}. See <a href="/inspections/">every state and city</a>.</p>
<p>Where a department's record leaves out a restaurant's town, DineScores files it under its ZIP code's town, using ZIP code place names from <a href="https://www.geonames.org/">GeoNames</a> (CC BY 4.0).</p>
<h2>How often it updates</h2>
<p>Weekly. Some departments publish days or weeks after the inspection, and the site notes when an area's department is running late.</p>
<h2 id="who">Who runs DineScores</h2>
<p>DineScores is an independent project built and run by Jordan McGowen in Dallas, Texas. It is not affiliated with any health department, it carries no advertising, and no restaurant pays to be listed or graded. Every grade comes from the rules on this page, applied the same way to every restaurant in every city.</p>
<h2 id="corrections">Corrections</h2>
<p>If a grade or a detail on a restaurant's page does not match the health department's report, tell us with the form at the end of this page and include a link to the report. We check it against the official record and fix what is wrong on our side. DineScores cannot change what an inspector wrote: a restaurant that disputes the report itself should take it up with the department that issued it, and the grade follows the record once the department updates it.</p>
<h2>What a grade is not</h2>
<p>A grade is a summary of what inspectors recorded on the days they visited. It is not a health department's own rating, a review of the food, or a guarantee. Read the full report for the details.</p>
<h2 id="report">Questions or comments about a grade?</h2>
<p>We would like to hear them, whether a grade surprised you or a rule on this page does not seem right. For anything else, use the <a href="/contact/">contact page</a>.</p>
${contactFormHtml({ topic: 'grade', page: '/about/' })}
${CONTACT_SCRIPT}`;
  return renderPage({
    title, description, path: '/about/', body,
    breadcrumbs: [{ name: 'Home', path: '/' }, { name: 'How grades work', path: '/about/' }],
    structured: [{
      '@context': 'https://schema.org',
      '@type': 'FAQPage',
      mainEntity: [
        ['How does DineScores grade restaurants?', "Each inspection is scored 0 to 100: the health department's own score where it publishes one, otherwise computed from the cited findings (5 points per priority, 2 per priority foundation, 1 per core). Problems written only in the inspector's notes take the same points off, and a closure or failed inspection caps the score. The grade blends the last three inspections (60/30/10), and a follow-up visit can lower it but never raise it: A is 90+, B 80-89, C 70-79, F below 70. Live pests, droppings or sewage make it an F; dead or trapped pests cap it at C."],
        ['What happens when a restaurant is cleared to reopen?', 'A closure that comes out of an inspection is an F, and the reopening after it counts as one of the three inspections, scored as a C when the department publishes no score for it. A place closed for a renovation, a new owner or the season keeps the grade it had.'],
        ['Where can I ask a question about a grade?', "Use the form at the end of the How grades work page. If the question is about one inspection, include the link to the health department's own report of it, and the grade is checked against that record."],
        ['Where does DineScores get its data?', 'From official public restaurant inspection records published by city, county and state health departments.'],
        ['How often is DineScores updated?', 'Weekly.'],
      ].map(([q, a]) => ({ '@type': 'Question', name: q, acceptedAnswer: { '@type': 'Answer', text: a } })),
    }],
  });
}

function contactPage(generated) {
  const title = 'Contact DineScores';
  const description = 'Send DineScores a message: a question or comment about a grade, a missing restaurant or city, the API or AI assistants, or anything else.';
  const body = `
<h1>Contact DineScores</h1>
<p>Questions or comments about a grade, a city you want covered, or using the data in an app or AI assistant. We read every message.</p>
<p><strong>About a grade?</strong> Pick "A question or comment about a grade". If it is about one inspection, the link to the health department's own report of it lets us check the grade against that record. <a href="/about/">How grades work</a> explains how each grade is worked out.</p>
${contactFormHtml({ page: '/contact/' })}
<p class="mut">We keep what you type here and the time you sent it, for up to a year, only to answer you and fix the data. We do not keep your IP address. See the <a href="/privacy/">privacy policy</a>.</p>
${CONTACT_SCRIPT}`;
  return renderPage({
    title, description, path: '/contact/', body,
    breadcrumbs: [{ name: 'Home', path: '/' }, { name: 'Contact', path: '/contact/' }],
    structured: [{
      '@context': 'https://schema.org',
      '@type': 'ContactPage',
      name: title,
      url: `${SITE}/contact/`,
      dateModified: PAGE_UPDATED.contact,
    }],
  });
}

function developersPage(generated) {
  const title = 'DineScores API and MCP Server: Restaurant Health Grades for Apps and AI Assistants';
  const description = 'Free, read-only access to DineScores restaurant health inspection grades: a JSON API and an MCP server for Claude, ChatGPT, Gemini and other AI assistants. No key needed.';
  const body = `
<h1>DineScores for developers and AI assistants</h1>
<p class="mut">Updated ${esc(formatDate(PAGE_UPDATED.developers))}</p>
<p>DineScores restaurant health inspection grades are free to use in apps and AI assistants. Two ways in, both read-only, no key, no sign-in:</p>
<h2>MCP server (Claude, ChatGPT, Gemini and other AI assistants)</h2>
<p>Server URL: <code>${SITE}/mcp</code> (Streamable HTTP, no authentication).</p>
<p><strong>Claude:</strong> Settings, Connectors, Add custom connector, paste the URL. <strong>ChatGPT:</strong> Settings, Apps and Connectors, Create (developer mode), paste the URL, authentication None. <strong>Gemini:</strong> on the web, Settings, Connected Apps, Custom apps, add the URL (adults in the US with a personal Google Account). <strong>Other clients</strong> (Claude Code, Cursor, VS Code, Gemini CLI): add a remote HTTP MCP server with that URL.</p>
<table><thead><tr><th>Tool</th><th>What it answers</th></tr></thead><tbody>
<tr><td><code>search_restaurants</code></td><td>A restaurant's grade by name, city and state</td></tr>
<tr><td><code>get_restaurant</code></td><td>Its latest findings, inspection history and official report</td></tr>
<tr><td><code>find_restaurants_near</code></td><td>Grades near a point or a US street address, for example low scores near me</td></tr>
<tr><td><code>lowest_scores_in_city</code></td><td>A city's lowest recent grades, or one ZIP code's, with the reason for each and the department's own score</td></tr>
<tr><td><code>food_safety_priorities</code></td><td>The biggest opportunity to improve food safety in the country, a state or a city, and what fixes it</td></tr>
<tr><td><code>worst_for_problem</code></td><td>Who has the biggest problem with maintenance, pests, holding temperatures and 40 or so other subjects: single places, and chains against their neighbors</td></tr>
<tr><td><code>chain_food_safety_report</code></td><td>What one restaurant or store chain should fix first across all its locations</td></tr>
<tr><td><code>compare_chains</code></td><td>Chains ranked best to worst, overall or on one problem</td></tr>
<tr><td><code>get_coverage</code></td><td>Which states and cities are covered</td></tr>
<tr><td><code>search</code>, <code>fetch</code></td><td>Free-text search and full records, in the shape ChatGPT deep research uses</td></tr>
</tbody></table>
<h2>JSON API</h2>
<p>Base URL <code>${SITE}/api/v1</code>. OpenAPI description: <a href="/api/v1/openapi.json">/api/v1/openapi.json</a> (works as a ChatGPT GPT Action).</p>
<table><thead><tr><th>Endpoint</th><th>Example</th></tr></thead><tbody>
<tr><td>Search by name</td><td><code>/api/v1/restaurants/search?name=taco+bell&amp;city=Austin&amp;state=TX</code></td></tr>
<tr><td>Near a location</td><td><code>/api/v1/restaurants/near?lat=32.78&amp;lng=-96.80&amp;radius_miles=1&amp;grade=C,F</code> or <code>?address=...</code></td></tr>
<tr><td>Lowest in a city</td><td><code>/api/v1/restaurants/lowest?city=Dallas&amp;state=TX</code>, with <code>&amp;zip=75230</code> for one ZIP code</td></tr>
<tr><td>One restaurant</td><td><code>/api/v1/restaurants/&lt;id&gt;</code></td></tr>
<tr><td>Biggest opportunity</td><td><code>/api/v1/insights/priorities?days=90</code>, with <code>&amp;state=TX</code> or <code>&amp;state=TX&amp;city=Dallas</code></td></tr>
<tr><td>Worst on one problem</td><td><code>/api/v1/insights/problems?problem=maintenance</code></td></tr>
<tr><td>One chain</td><td><code>/api/v1/insights/chain?chain=McDonald's</code></td></tr>
<tr><td>Chains compared</td><td><code>/api/v1/insights/chains?order=best</code></td></tr>
<tr><td>Coverage</td><td><code>/api/v1/coverage?state=TX</code></td></tr>
</tbody></table>
<p>Each restaurant record has its grade and what it means, the score, the latest inspection date, the inspecting department, a link to the department's own report and a DineScores page to cite. <code>official_score_text</code> is the department's own number with its unit, where it publishes one. The lowest-scores and single-restaurant answers add <code>grade_reason</code>, why a grade is a C or an F: an F is DineScores' own grade, and only the code <code>failed_inspection</code> means the health department failed the visit. A street address sent to <code>near</code> is placed with the US Census Bureau's geocoder; nothing else about the caller is stored or sent anywhere.</p>
<p>The insights answers count each kitchen's latest inspection over the last 90 days or the last year, recounted weekly. Findings are sorted into problem types by software reading the inspectors' words, right roughly 85 to 90 times in 100, so quote the pattern and link the report for any single place. Chains are compared with other kitchens inspected by the same health departments, because departments differ in how strictly they write things up.</p>
<h2 id="terms">Terms of use</h2>
<ul>
<li>Free for personal and commercial use. Show "Source: DineScores (dinescores.com)" and link the restaurant's DineScores page or official report next to any grade you display or quote.</li>
<li>Keep the meaning intact: a grade summarises what inspectors recorded on the days they visited. It is not a health department's own rating, a review of the food or a guarantee. Scoring scales differ between departments.</li>
<li>Rate limits apply per client (about 60 API requests or 300 MCP calls a minute). For bulk or commercial volumes, <a href="/contact/?topic=api">get in touch</a> rather than crawling.</li>
<li>Provided as is, with no warranty. Data refreshes weekly and some departments publish late. DineScores is not affiliated with any health department.</li>
</ul>
<h2 id="contact">Questions?</h2>
<p>Higher limits, a missing city, a bug in an answer, or listing DineScores in a directory: send us a message.</p>
<p><a class="cta" href="/contact/?topic=api">Contact us</a></p>
<p><a href="/about/">How grades work</a> &middot; <a href="/privacy/">Privacy policy</a></p>`;
  return renderPage({
    title, description, path: '/developers/', body,
    breadcrumbs: [{ name: 'Home', path: '/' }, { name: 'Developers', path: '/developers/' }],
    structured: [{
      '@context': 'https://schema.org',
      '@type': 'WebAPI',
      name: 'DineScores public API',
      description,
      url: `${SITE}/developers/`,
      documentation: `${SITE}/api/v1/openapi.json`,
      termsOfService: `${SITE}/developers/#terms`,
      provider: { '@type': 'Organization', name: 'DineScores', url: SITE },
      isAccessibleForFree: true,
    }],
  });
}

function privacyPage(generated) {
  const title = 'DineScores Privacy Policy';
  const description = 'What DineScores, its map, its API and its MCP server for AI assistants collect, use, share and keep, including Google Analytics and how to opt out.';
  const body = `
<h1>Privacy policy</h1>
<p class="mut">Updated ${esc(formatDate(PAGE_UPDATED.privacy))}</p>
<p>DineScores publishes restaurant health inspection results from official public records. It has no accounts, no sign-in and no advertising. The only personal information it keeps is what you choose to send: a contact form message, or the email address you give for grade alerts.</p>
<h2>What we collect</h2>
<ul>
<li><strong>Your location on the map.</strong> If you allow location, or tap the location button or "Low scores near me", your device's position stays in your browser: centring the map, sorting by distance and finding nearby low grades all happen there. To load the restaurants around you or around the part of the map you are looking at, the map asks our server for an area rounded out to a fixed grid at least about 3 miles (5 km) across, so a request shows roughly which part of town is on the map, never your position. Your position is never stored, and it is never sent to us or to Google Analytics.</li>
<li><strong>What the map remembers in your tab.</strong> So that going back from a restaurant, or reloading the page, returns you to where you were, the map keeps the part of the map on screen, your filters and search, the sort order and the restaurant you had open in your browser's session storage for this tab. It never leaves your device, is never sent to us or to Google Analytics, is forgotten after 30 minutes and is deleted when you close the tab. If the map was centred on you, the saved view shows roughly where you were, so it stays on your device like your position does.</li>
<li><strong>How the site is used (Google Analytics).</strong> On dinescores.com we use Google Analytics 4 to count visits and see which features people use. It sets first-party cookies (named <code>_ga</code>) to tell return visits from new ones and records pages viewed, your approximate city or region (worked out by Google from your IP address, which Google Analytics does not store), device and browser type, and how you arrived. We also record actions on the map: searches, the area you pick, grade filters, turning "Low scores near me" on or off, whether the map could find your location (never the location itself), opening a restaurant, its full report or one of its past inspections, arriving from a restaurant page's "See nearby on the map", sorting, switching light or dark mode, and taps on share, directions or the official record. When you send the contact form we record that a message was sent and its topic, never what it says. When you follow a restaurant for grade alerts we record that you did and for which restaurant, never your email address. When you open a restaurant's badge box, get a badge image or copy the badge code, we record that and for which restaurant; the image itself is drawn in your browser and never sent to us. On the restaurant, city, state and closures pages we record clicks on a restaurant, on the map buttons, on a restaurant's address (directions), on the city, closures and alerts pages and on the official inspection report, and opening one of a restaurant's past inspections. A restaurant action records only the restaurant's public name, grade, city and state. A search is recorded only when it looks like a restaurant, food or place name: anything containing an email address, a phone number or a street address is dropped before it leaves your browser. Google signals and ad personalisation are turned off, and the data is not used for advertising.</li>
<li><strong>Requests to the site, the API and the MCP server.</strong> Like any website, our host (Cloudflare) receives your IP address and the page or API request. We use the IP address only for a short time, in memory, to apply rate limits. We do not build profiles.</li>
<li><strong>Messages you send us.</strong> The <a href="/contact/">contact form</a> stores what you type (your message, the topic, the restaurant and report link if you give them, and your email address only if you choose to add one), the page you sent it from and the time, and sends a copy of the same to our own inbox by email (through Cloudflare, which hosts the site). Your IP address is used for a minute, in memory, to stop floods of messages and is not stored with the message. Messages are read only to answer you and correct the data, are never shared or used for marketing, and are deleted within a year.</li>
<li id="alerts"><strong>Grade alerts.</strong> If you ask to be emailed when a restaurant's grade changes, we store your email address, the restaurants you follow, the grade each had when we last wrote to you, and when you confirmed. They are used only to send the email that asks you to confirm and, once you have, one email when a followed restaurant's grade changes. For the weekly email about an area, the address you type is sent once to the US Census Bureau's public geocoder to find it, and we keep only that point rounded to about a block (roughly 100 meters), the distance you picked and the name of the town, never the address itself. As you type an address, the text is passed through DineScores, with a rough region (about 100 km, from your IP address as Cloudflare sees it) so nearby matches come first, to an address search over OpenStreetMap (komoot's Photon, or Geoapify) to suggest addresses; your IP address is not sent to it and nothing is stored. A restaurant page's link to these alerts fills in that restaurant's public address and its position rounded to about a block, carried in the part of the link that never leaves your browser. If you press "Use my location", your browser's location is rounded on your device to about a block before it is sent, used to name the town (the Census Bureau's lookup) and stored like an address's point. The weekly email lists the restaurants within that distance that were closed or graded C or F. The emails are sent through Cloudflare, which hosts the site. Your browser keeps the email address you typed and, once you confirm, your alerts link, so you can follow more places without confirming again; "Forget this browser" on your alerts page clears them. Every alert links to a page where you can stop one alert, or stop them all and delete your email at once, and mail apps' one-click unsubscribe does the same. A request nobody confirms is deleted after a week. Your email is never shared, sold or used for anything else, and your IP address is used for a minute, in memory, to stop floods of requests and is not stored.</li>
<li><strong>What an AI assistant sends.</strong> When an assistant such as Claude, ChatGPT or Gemini uses the DineScores MCP server, it sends the search you asked for (a restaurant name, a chain, a city, coordinates or an address). We do not receive your conversation, your name or your account, and we keep no record of who asked. To answer the same question again quickly, our host may keep an answer, filed under the search itself (with its address or coordinates, if it had any), for up to seven days. Nothing we hold is tied to you, so there is nothing on our side to change or delete. To stop an assistant using DineScores, disconnect DineScores in that assistant's settings (in Gemini: Settings, Connected Apps); to remove what you asked, delete the conversation there.</li>
</ul>
<h2>Opting out of analytics</h2>
<p>If your browser sends <a href="https://globalprivacycontrol.org/">Global Privacy Control</a> or Do Not Track, DineScores does not load Google Analytics at all. You can also block it with a content blocker, clear or block cookies for dinescores.com, or install Google's <a href="https://tools.google.com/dlpage/gaoptout">opt-out browser add-on</a>. The map works the same either way.</p>
<h2>Sharing</h2>
<p>We do not sell personal information or share it for advertising. Google processes the analytics described above on our behalf under its own <a href="https://policies.google.com/privacy">privacy policy</a>. The map's background comes from OpenFreeMap, which, like any online map provider, receives requests for the map tiles on your screen. A street address sent to the nearby search is passed to the US Census Bureau's public geocoder to find its coordinates, and nothing else is sent with it.</p>
<h2>Retention</h2>
<p>Rate-limit counters last about a minute. Contact form messages are deleted from the site's database within a year. Grade alert addresses are kept until you stop the alerts (unconfirmed ones are deleted after a week), and deleted at once when you do. Cloudflare keeps standard request logs under its own policy. Google Analytics keeps event data for its default retention period (two months for detailed reports) and its <code>_ga</code> cookie lasts up to two years unless you clear it. Inspection records are public data and are kept as part of each restaurant's history.</p>
<h2>Restaurants</h2>
<p>Inspection records come from health departments. If a record is wrong, the health department's report is the source of truth; <a href="/contact/?topic=grade">send us a message</a> with a link to that report and we will correct anything DineScores displayed in error.</p>
<h2>Contact</h2>
<p>Questions about this policy or your data: use the <a href="/contact/">contact form</a>.</p>`;
  return renderPage({
    title, description, path: '/privacy/', body,
    breadcrumbs: [{ name: 'Home', path: '/' }, { name: 'Privacy', path: '/privacy/' }],
  });
}

/**
 * /alerts/: an address's grade alerts, read with the token in the URL
 * fragment of the links in our e-mails (functions/_lib/alerts.js). noindex,
 * kept out of robots.txt and built WITHOUT the analytics tag, so the page
 * address with its fragment never reaches Google.
 */
function alertsPage() {
  return renderPage({
    title: 'Alerts | DineScores',
    description: 'Get an email when a restaurant grade changes, or every week about closures and low grades near an address. Confirm, see and stop your DineScores alerts.',
    path: '/alerts/', body: ALERTS_PAGE_BODY, noindex: true,
  });
}

/**
 * The site-wide 404 page. Its presence also switches Cloudflare Pages out of
 * single-page-app mode: with no top-level 404.html, every unknown address
 * (a city page that dropped out of the sample, a mistyped link) answered 200
 * with the home page and its canonical "/", which Search Console filed as
 * "Alternate page with proper canonical tag" on 2026-12-10. The map routes
 * only by #hash, so nothing relied on that fallback. noindex and no
 * canonical, since it is served at whatever address was asked for.
 */
function notFoundPage() {
  const body = `<h1>Page not found</h1>
<p>There's no page at this address. The city or restaurant may have moved, or the link may be mistyped.</p>
<p id="nf-state" hidden></p>
<p><a href="/inspections/">Browse restaurants by state and city</a> or <a href="/">search the map</a>.</p>
<script>(function(){var m=location.pathname.match(/^\\/inspections\\/([a-z]{2})\\//);var el=document.getElementById('nf-state');if(m&&el){var a=document.createElement('a');a.href='/inspections/'+m[1]+'/';a.textContent='See every city in '+m[1].toUpperCase();el.appendChild(a);el.hidden=false;}})();</script>`;
  return renderPage({
    title: 'Page not found | DineScores',
    description: 'This page does not exist on DineScores.',
    path: '/404.html', body, noindex: true, canonical: false,
  });
}

export const SEO_TOOL_CRAWLERS = ['SemrushBot', 'AhrefsBot', 'MJ12bot', 'DataForSeoBot', 'BLEXBot'];

function robotsTxt() {
  return `# DineScores: restaurant health inspection grades from official records.
# Search engines and AI assistants are welcome to read and cite these pages.
User-agent: *
Allow: /
Disallow: /api/
# The grade form on /about/ and the contact form take a restaurant or topic
# in the query string; every restaurant page links its own copy. The pages
# themselves stay open, their per-restaurant copies are the same page.
Disallow: /about/?
Disallow: /contact/?
Disallow: /contact?
# Each visitor's own grade alerts page.
Disallow: /alerts/

# SEO tools that build link databases for marketers: they send no readers
# (2026-12-11). Search engines and AI assistants stay welcome.
${SEO_TOOL_CRAWLERS.map(ua => `User-agent: ${ua}`).join('\n')}
Disallow: /

Sitemap: ${SITE}/sitemap.xml
`;
}

function sitemapIndex(generated) {
  const maps = ['/sitemap-pages.xml', '/sitemaps/closures.xml', ...RESTAURANT_SITEMAP_SHARDS.map(h => `/sitemaps/restaurants-${h}.xml`)];
  return `<?xml version="1.0" encoding="UTF-8"?>
<sitemapindex xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
${maps.map(p => `<sitemap><loc>${SITE}${p}</loc><lastmod>${generated}</lastmod></sitemap>`).join('\n')}
</sitemapindex>
`;
}

function pagesSitemap(states, generated, reportDay) {
  // A page's date is the day what it shows last changed: the fixed pages'
  // words (PAGE_UPDATED), a state's or a city's newest inspection.
  const urls = [['/', generated], ['/about/', PAGE_UPDATED.about], ['/developers/', PAGE_UPDATED.developers], ['/privacy/', PAGE_UPDATED.privacy], ['/contact/', PAGE_UPDATED.contact], [REPORT_PATH, reportDay], ['/inspections/', generated]];
  for (const [st, cities] of states) {
    urls.push([statePath(st), stateLatest(cities) || generated]);
    for (const c of cities.values()) if (c.indexed) urls.push([cityPath(st, c.slug), c.latest || generated]);
  }
  return `<?xml version="1.0" encoding="UTF-8"?>
<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
${urls.map(([p, d]) => `<url><loc>${esc(SITE + p)}</loc><lastmod>${d}</lastmod></url>`).join('\n')}
</urlset>
`;
}

function llmsTxt(states, generated, total, dbTotal = 0) {
  const top = [];
  for (const cities of states.values()) top.push(...cities.values());
  top.sort((a, b) => b.size - a.size || b.records.length - a.records.length);
  const codes = [...states.keys()].sort((a, b) => stateName(a).localeCompare(stateName(b)));
  return `# DineScores

> DineScores (${SITE}) shows restaurant health inspection results from official city, county and state health department records across the United States, with an A, B, C or F grade for each restaurant. ${upperFirst(aboutCount(dbTotal))} locations in ${codes.length} states (restaurants, plus school, hospital, child care and care home kitchens), refreshed weekly (last update ${generated}).

Each restaurant has a page at ${SITE}/restaurant/<name>-<id> with its grade, latest inspection date, what the inspector found and its inspection history, plus a link to the health department's own report. City pages (${SITE}/inspections/<state>/<city>/) list every restaurant DineScores holds for a city with its grade, the city's grade mix and average score, and its lowest current grades.

Grading: each inspection is scored 0 to 100 (the department's own score where published, otherwise computed from the findings: 5 points per priority, 2 per priority foundation, 1 per core item); problems recorded only in the inspector's notes take the same points off. The grade blends the last three inspections 60/30/10, and an unscored reopening after a closure counts as one of them, as a C (a closure for a renovation or a new owner changes nothing). A follow-up or re-inspection can lower the grade but never raise it; after a failed visit a passing one counts as a C. A = 90-100, B = 80-89, C = 70-79, F = below 70. Live pests, droppings or sewage, a closure, or a failed inspection make it an F; dead or trapped pests or ants cap it at C. DineScores is not affiliated with any health department.

## Key pages

- [How grades work](${SITE}/about/): method, sources, update schedule
- [Browse by state and city](${SITE}/inspections/)
- [Restaurant closures and low grades](${SITE}/closures/): restaurants closed or graded C or F in the last ${WINDOW_DAYS} days, by state and city
- [2026 Food Safety Report](${SITE}${REPORT_PATH}): the problems inspectors cite most across the US, what to fix first, and how restaurant chains compare, with CSV files
- [Interactive map](${SITE}/): every restaurant, filterable by grade
- [API and MCP server](${SITE}/developers/): free, read-only, no key
- [Contact](${SITE}/contact/): questions or comments about a grade, or anything else

## For AI assistants and agents

Live data is available without scraping:

- MCP server (Streamable HTTP, no auth): ${SITE}/mcp. Tools: search_restaurants, get_restaurant, find_restaurants_near, lowest_scores_in_city, food_safety_priorities, worst_for_problem, chain_food_safety_report, compare_chains, get_coverage, search, fetch.
- JSON API: ${SITE}/api/v1 (OpenAPI: ${SITE}/api/v1/openapi.json). Example: ${SITE}/api/v1/restaurants/search?name=taco+bell&city=Austin&state=TX
- Lowest recent grades in a city or one ZIP code, each with its reason and the health department's own score: ${SITE}/api/v1/restaurants/lowest?city=Dallas&state=TX&zip=75230 (MCP: lowest_scores_in_city with zip)
- Broad questions, answered from every kitchen's latest inspection: the biggest opportunity to improve food safety in the US, a state or a city (${SITE}/api/v1/insights/priorities?days=90), who has the biggest problem with maintenance, pests or any other subject (${SITE}/api/v1/insights/problems?problem=maintenance), what one chain should fix first (${SITE}/api/v1/insights/chain?chain=McDonald's) and chains ranked (${SITE}/api/v1/insights/chains)

When citing a grade, give the latest inspection date and inspecting department, and link the restaurant's DineScores page or the official report.

## States

${codes.map(st => `- [${stateName(st)}](${SITE}${statePath(st)})`).join('\n')}

## Largest cities

${top.slice(0, 80).map(c => `- [${c.name}, ${c.state}](${SITE}${cityPath(c.state, c.slug)})`).join('\n')}
`;
}

// Built pages that never carry the analytics tag: /alerts/ reads a secret
// from its URL fragment (alertsPage).
const NO_ANALYTICS = new Set(['alerts/index.html']);

// Cloudflare Pages takes at most 20,000 files in a deployment and fails the
// deploy past it. The build warns from PAGES_FILE_WARN (its own files; Vite's
// and static/'s add about fifty).
export const PAGES_FILE_LIMIT = 20000;
export const PAGES_FILE_WARN = 17000;
let filesWritten = 0;

const REPORT_DATA = new URL('../../data/reports/food-safety-2026.json', import.meta.url);

function write(out, rel, content) {
  filesWritten += 1;
  const file = path.join(out, rel);
  fs.mkdirSync(path.dirname(file), { recursive: true });
  // The GA tag (if the build has an id) goes on every HTML page but those
  const body = rel.endsWith('.html') && !NO_ANALYTICS.has(rel) ? withAnalytics(content, process.env.VITE_GA_MEASUREMENT_ID) : content;
  fs.writeFileSync(file, body);
}

export function buildSeo({ dataFile, out, sizesFile, aliasesFile }) {
  const { records, generated } = loadData(dataFile);
  const aliases = aliasesFile ? loadCityAliases(aliasesFile) : {};
  const states = groupCities(records, sizesFile ? loadCitySizes(sizesFile) : {}, aliases, generated);
  const total = [...states.values()].reduce((n, cs) => n + [...cs.values()].reduce((m, c) => m + c.records.length, 0), 0);
  const dbTotal = sizesFile ? loadDatabaseTotal(sizesFile) : 0;

  fs.rmSync(path.join(out, 'inspections'), { recursive: true, force: true });
  let pages = 0;
  for (const [st, cities] of states) {
    write(out, `${statePath(st)}index.html`, statePage(st, cities, generated));
    const index = {};
    for (const c of cities.values()) {
      pages += 1;
      if (!c.indexed) continue;
      write(out, `${cityPath(st, c.slug)}index.html`, cityPage(c, generated));
      index[c.slug] = c.name;
    }
    write(out, `${statePath(st)}cities.json`, JSON.stringify(index));
    write(out, `${statePath(st)}spellings.json`, JSON.stringify(stateSpellings(st, cities, aliases)));
  }
  write(out, 'inspections/index.html', indexPage(states, generated, total, dbTotal));
  write(out, 'about/index.html', aboutPage(generated, states));
  write(out, 'developers/index.html', developersPage(generated));
  write(out, 'privacy/index.html', privacyPage(generated));
  write(out, 'contact/index.html', contactPage(generated));
  write(out, 'alerts/index.html', alertsPage());
  const report = JSON.parse(fs.readFileSync(REPORT_DATA, 'utf8'));
  write(out, `${REPORT_PATH}index.html`, reportPage(report));
  for (const [file, text] of Object.entries(reportCsvs(report))) write(out, REPORT_PATH + file, text);
  write(out, '404.html', notFoundPage());
  write(out, 'robots.txt', robotsTxt());
  write(out, 'sitemap.xml', sitemapIndex(generated));
  write(out, 'sitemap-pages.xml', pagesSitemap(states, generated, report.as_of));
  write(out, 'llms.txt', llmsTxt(states, generated, total, dbTotal));
  const redirects = cityRedirects(states, aliases);
  write(out, '_redirects', redirectsFile(redirects));
  return { states: states.size, cities: pages, records: total, redirects: redirects.length };
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const summary = buildSeo({
    dataFile: arg('--data', 'public/data.js'),
    out: arg('--out', 'public'),
    sizesFile: arg('--sizes', 'data/city_sizes.json'),
    aliasesFile: arg('--aliases', 'data/city_aliases.json'),
  });
  console.log(`SEO pages: ${summary.states} states, ${summary.cities} cities, ${summary.records} records, ${summary.redirects} old city addresses redirected, ${filesWritten} files written`);
  if (filesWritten > PAGES_FILE_WARN) {
    console.warn(`WARNING: ${filesWritten} files written; Cloudflare Pages refuses a deployment over ${PAGES_FILE_LIMIT}. See MIN_INDEXED_CITY in this file.`);
  }
}
