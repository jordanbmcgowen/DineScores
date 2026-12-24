/**
 * A city's page from the database: /inspections/<st>/<city-slug>/ listing
 * every place DineScores holds for the city, not the embedded sample.
 *
 * The static page (scripts/seo/build_seo.mjs, cityPage) is built from
 * public/data.js, which keeps each city's share of a 24 MB file: Suwanee GA
 * listed 7 of its 225 places and Clarksville TN 23 of 793 (2026-12-22), on
 * the pages people land on when they search a town's inspections. Google had
 * dropped both from its index. functions/inspections/[[path]].js renders
 * this page instead and keeps the static one as the fallback when D1 cannot
 * be read.
 *
 * One read per page: the city's rows through idx_restaurants_city (INDEXED
 * BY, so it can never become a scan), seven small columns, capped at
 * CITY_READ_MAX. Pure apart from readCityRows; node tests/test_city_page.mjs.
 */
import {
  SITE, esc, displayName, restaurantPath, statePath, cityPath, stateName,
  gradeBadge, formatDate, renderPage, evAttrs, restaurantEvParams,
} from './seo.js';
import { closuresPath, WINDOW_DAYS } from './closures.js';
import { facilityKind, FACILITY_KINDS } from '../../src/facilityKind.js';

// Fewer places than this and the city's page is noindex (build_seo.mjs's
// MIN_INDEXED_CITY: a page about one taco truck is thin).
export const MIN_CITY_PLACES = 3;
// The most rows one page reads (New York holds about 28,000).
export const CITY_READ_MAX = 30000;
// A city with at most this many places lists every one, A to Z; a bigger
// one lists its BIG_CITY_ROWS most recently inspected.
export const FULL_LIST_MAX = 500;
export const BIG_CITY_ROWS = 300;
export const LOWEST_ROWS = 30;
export const RECENT_ROWS = 30;
// "Lowest grades" lists a C or an F only while its inspection is this
// recent (src/nearMe.js uses the same 18 months for "Low scores near me").
export const LOW_GRADE_MONTHS = 18;
// The most spellings of one town a page asks for (data/city_aliases.json).
export const CITY_SPELLINGS_MAX = 8;

const GRADES = ['A', 'B', 'C', 'F'];
const RANK = { F: 0, C: 1, B: 2, A: 3 };

const pct = (n, total) => (total ? Math.round((100 * n) / total) : 0);
const num = n => String(n).replace(/\B(?=(\d{3})+(?!\d))/g, ',');
const isoDay = d => d.toISOString().slice(0, 10);

function monthsAgo(now, months) {
  const d = new Date(now.getTime());
  d.setUTCMonth(d.getUTCMonth() - months);
  return isoDay(d);
}

/**
 * The names to ask the database for: the one the town is shown under, then
 * the minor spellings the build folds into it (the state's spellings.json,
 * from data/city_aliases.json). Stored rows carry the shown spelling; a
 * refresh that started on older code can write an old one back.
 */
export function cityNames(shown, spellings) {
  const names = [shown];
  for (const s of Array.isArray(spellings) ? spellings : []) {
    if (typeof s === 'string' && s && !names.includes(s)) names.push(s);
    if (names.length >= CITY_SPELLINGS_MAX) break;
  }
  return names;
}

export function readCityRows(db, state, names) {
  const list = names.slice(0, CITY_SPELLINGS_MAX);
  const marks = list.map(() => '?').join(',');
  return db.prepare(
    `SELECT id, name, address, weighted_score, risk_score, vetted_grade, inspection_date, source, kind
       FROM restaurants INDEXED BY idx_restaurants_city
      WHERE city IN (${marks}) AND state = ?
      LIMIT ${CITY_READ_MAX}`
  ).bind(...list, String(state).toUpperCase()).all().then(res => res.results || []);
}

function scoreOf(r) {
  const w = Number(r.weighted_score);
  if (r.weighted_score !== null && r.weighted_score !== undefined && Number.isFinite(w)) return w;
  const s = Number(r.risk_score);
  return r.risk_score !== null && r.risk_score !== undefined && Number.isFinite(s) ? s : NaN;
}

const byName = (a, b) => displayName(a.name).localeCompare(displayName(b.name), 'en', { sensitivity: 'base' })
  || String(a.address || '').localeCompare(String(b.address || ''));
const byNewest = (a, b) => String(b.inspection_date || '').localeCompare(String(a.inspection_date || '')) || byName(a, b);

/** What the page says about the city, worked out from its rows. */
export function summarizeCity(rows, now = new Date()) {
  const places = (rows || []).filter(r => r && r.id && r.name);
  const counts = { A: 0, B: 0, C: 0, F: 0 };
  const kinds = {};
  const sources = new Map();
  let scored = 0;
  let sum = 0;
  let latest = '';
  let oldest = '';
  const yearAgo = monthsAgo(now, 12);
  let inYear = 0;
  for (const r of places) {
    if (counts[r.vetted_grade] !== undefined) counts[r.vetted_grade] += 1;
    const s = scoreOf(r);
    if (Number.isFinite(s)) { scored += 1; sum += s; }
    const d = /^\d{4}-\d{2}-\d{2}/.test(r.inspection_date || '') ? r.inspection_date.slice(0, 10) : '';
    if (d) {
      if (d > latest) latest = d;
      if (!oldest || d < oldest) oldest = d;
      if (d >= yearAgo) inYear += 1;
    }
    const kind = facilityKind({ k: r.kind, n: r.name, s: r.state });
    if (kind) kinds[kind] = (kinds[kind] || 0) + 1;
    if (r.source) sources.set(r.source, (sources.get(r.source) || 0) + 1);
  }
  const lowSince = monthsAgo(now, LOW_GRADE_MONTHS);
  const lowest = places
    .filter(r => (r.vetted_grade === 'F' || r.vetted_grade === 'C') && String(r.inspection_date || '') >= lowSince)
    .sort((a, b) => RANK[a.vetted_grade] - RANK[b.vetted_grade] || scoreOf(a) - scoreOf(b) || byNewest(a, b));
  const recent = [...places].sort(byNewest);
  const closuresSince = isoDay(new Date(now.getTime() - WINDOW_DAYS * 86400000));
  return {
    total: places.length,
    graded: GRADES.reduce((n, g) => n + counts[g], 0),
    counts,
    average: scored ? Math.round((10 * sum) / scored) / 10 : null,
    latest,
    oldest,
    inYear,
    kinds,
    sources: [...sources.entries()].sort((a, b) => b[1] - a[1]).map(([s]) => s).slice(0, 3),
    lowestTotal: lowest.length,
    lowest: lowest.slice(0, LOWEST_ROWS),
    recent: recent.slice(0, RECENT_ROWS),
    listed: places.length <= FULL_LIST_MAX ? [...places].sort(byName) : recent.slice(0, BIG_CITY_ROWS),
    full: places.length <= FULL_LIST_MAX,
    recentLows: places.some(r => (r.vetted_grade === 'C' || r.vetted_grade === 'F') && String(r.inspection_date || '') >= closuresSince),
  };
}

function rowLink(r, state, city, via) {
  const ev = via
    ? evAttrs('select_restaurant', { ...restaurantEvParams({ name: r.name, vetted_grade: r.vetted_grade, city, state }), via })
    : '';
  return `<a href="${esc(restaurantPath(r.id, r.name))}"${ev}>${esc(displayName(r.name))}</a>`;
}

function rowsTable(rows, state, city, via) {
  if (!rows.length) return '';
  const body = rows.map(r => {
    const kind = facilityKind({ k: r.kind, n: r.name, s: state });
    const tag = kind ? ` <span class="tag">${esc(FACILITY_KINDS[kind])}</span>` : '';
    const s = scoreOf(r);
    return `<tr><td>${rowLink(r, state, city, via)}${tag}<br><span class="mut">${esc(r.address || '')}</span></td><td>${gradeBadge(r.vetted_grade, Number.isFinite(s) ? s : undefined)}</td><td>${esc(formatDate(r.inspection_date, r.source))}</td></tr>`;
  }).join('\n');
  return `<table><thead><tr><th>Restaurant</th><th>Grade</th><th>Inspected</th></tr></thead><tbody>\n${body}\n</tbody></table>`;
}

function kindsSentence(kinds) {
  const words = { school: ['school kitchen', 'school kitchens'], childcare: ['child care kitchen', 'child care kitchens'], hospital: ['hospital kitchen', 'hospital kitchens'], care: ['care home kitchen', 'care home kitchens'], senior: ['senior meal site', 'senior meal sites'] };
  const parts = Object.keys(words).filter(k => kinds[k]).map(k => `${num(kinds[k])} ${words[k][kinds[k] === 1 ? 0 : 1]}`);
  if (!parts.length) return '';
  const list = parts.length > 1 ? `${parts.slice(0, -1).join(', ')} and ${parts[parts.length - 1]}` : parts[0];
  return ` That count includes ${list}, inspected on the same form as restaurants.`;
}

const FAQ_HTML = `
<h2>About these grades</h2>
<p><strong>How is the grade worked out?</strong> Each inspection is scored 0 to 100 from what the inspector found, or from the health department's own score where it publishes one. The grade blends the last three inspections (60%, 30%, 10%): A is 90 or above, B 80 to 89, C 70 to 79 and F below 70. A follow-up visit can lower a grade but never raise it. Live pests, droppings or sewage make it an F whatever the score, and dead or trapped pests cap it at C. <a href="/about/">More on the method</a>.</p>
<p><strong>Where does the data come from?</strong> Official inspection records published by the local health department, linked from every restaurant's page.</p>
<p><strong>How current is it?</strong> DineScores reads each department's records every week. Some departments post their reports days or weeks after the visit, and each restaurant's page gives the date of its last inspection.</p>`;

/**
 * The page. `rows` are the city's restaurants rows; fewer than
 * MIN_CITY_PLACES and the page is noindex.
 */
export function renderCityDbPage({ state, slug, name, rows, now = new Date() }) {
  const st = String(state).toUpperCase();
  const sn = stateName(st);
  const c = summarizeCity(rows, now);
  const path = cityPath(st, slug);
  const title = `${name}, ${st} Restaurant Health Inspections and Grades | DineScores`;
  const share = g => pct(c.counts[g], c.graded);
  const description = `Health inspection grades for all ${num(c.total)} restaurants and food kitchens in ${name}, ${sn}: ${share('A')}% hold an A, ${share('F')}% an F.${c.latest ? ` Newest inspection ${formatDate(c.latest)}.` : ''}`;
  const gradeRows = GRADES.map(g => `<tr><td>${gradeBadge(g)}</td><td>${num(c.counts[g])}</td><td>${share(g)}%</td></tr>`).join('');
  const lowestNote = c.lowestTotal > c.lowest.length
    ? `<p class="mut">The ${c.lowest.length} lowest of ${num(c.lowestTotal)} places graded C or F at an inspection in the last ${LOW_GRADE_MONTHS} months.</p>`
    : '';
  const heading = `
<h1>${esc(name)}, ${esc(st)} restaurant health inspections</h1>
<p class="mut">${c.latest ? `Newest inspection ${esc(formatDate(c.latest))}` : 'No dated inspection yet'}${c.sources.length ? ` &middot; Source: ${c.sources.map(esc).join(', ')}` : ''}</p>`;
  // A town under MIN_CITY_PLACES places: its places and nothing else (the
  // page is noindex; the state page lists them too).
  const small = c.total < MIN_CITY_PLACES;
  const body = small ? `${heading}
<div class="card">
<p>DineScores has health inspection grades for ${num(c.total)} ${c.total === 1 ? 'place' : 'places'} in ${esc(name)}, ${esc(sn)}. <a href="${esc(statePath(st))}">See every ${esc(sn)} city and town</a> or <a href="/"${evAttrs('open_map', { via: 'city_page' })}>open the map</a>.</p>
</div>
${rowsTable(c.listed, st, name, 'city_all')}
${FAQ_HTML}` : `${heading}
<div class="card">
<p>DineScores has health inspection grades for ${num(c.total)} restaurants and other food kitchens in ${esc(name)}, ${esc(sn)}. ${num(c.counts.A)} (${share('A')}%) hold an A, ${num(c.counts.B)} (${share('B')}%) a B, ${num(c.counts.C)} (${share('C')}%) a C and ${num(c.counts.F)} (${share('F')}%) an F${c.average !== null ? `, and the average score is ${c.average.toFixed(1)} out of 100` : ''}.${c.total ? ` ${num(c.inYear)} of them (${pct(c.inYear, c.total)}%) were inspected in the last 12 months.` : ''}${kindsSentence(c.kinds)}</p>
<table><thead><tr><th>Grade</th><th>Places</th><th>Share</th></tr></thead><tbody>${gradeRows}</tbody></table>
<p><a href="/"${evAttrs('open_map', { via: 'city_page' })}>Open the map</a> to see ${esc(name)} street by street and filter by grade.</p>
${c.recentLows ? `<p><a href="${esc(closuresPath(st, slug))}"${evAttrs('open_closures', { via: 'city_page', city: name, state: st })}>Restaurants closed or graded C or F in ${esc(name)} in the last ${WINDOW_DAYS} days</a></p>` : ''}
</div>
<h2>Lowest grades in ${esc(name)}</h2>
${c.lowest.length ? `${rowsTable(c.lowest, st, name, 'city_lowest')}${lowestNote}` : `<p class="mut">No place in ${esc(name)} was graded C or F at an inspection in the last ${LOW_GRADE_MONTHS} months.</p>`}
<h2>Most recent inspections in ${esc(name)}</h2>
${rowsTable(c.recent, st, name, 'city_recent') || '<p class="mut">None yet.</p>'}
<h2>${c.full ? `All ${num(c.total)} restaurants in ${esc(name)}, A to Z` : `The ${num(c.listed.length)} most recently inspected of ${num(c.total)} in ${esc(name)}`}</h2>
${c.full ? '' : `<p class="mut">${esc(name)} has more places than one page can list. <a href="/"${evAttrs('open_map', { via: 'city_page' })}>Search the map</a> for any of them by name.</p>`}
${rowsTable(c.listed, st, name, 'city_all') || '<p class="mut">None yet.</p>'}
${FAQ_HTML}`;
  const structured = [{
    '@context': 'https://schema.org',
    '@type': 'CollectionPage',
    name: `${name}, ${st} restaurant health inspections`,
    description,
    url: SITE + path,
    ...(c.latest ? { dateModified: c.latest } : {}),
    about: { '@type': 'City', name, containedInPlace: { '@type': 'State', name: sn } },
    mainEntity: {
      '@type': 'ItemList',
      numberOfItems: c.total,
      itemListElement: c.recent.slice(0, 20).map((r, i) => ({
        '@type': 'ListItem', position: i + 1, url: SITE + restaurantPath(r.id, r.name), name: displayName(r.name),
      })),
    },
  }];
  return renderPage({
    title, description, path, body, structured, noindex: c.total < MIN_CITY_PLACES,
    breadcrumbs: [
      { name: 'Home', path: '/' },
      { name: 'Inspections', path: '/inspections/' },
      { name: sn, path: statePath(st) },
      { name, path },
    ],
  });
}
