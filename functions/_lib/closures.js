/**
 * The closures pages (owner's ask, 2026-12-22): per city, the restaurants
 * the health department closed or graded C or F in the last month, newest
 * first, with what the inspector found, what is new this week and whether
 * the place has been inspected or reopened since. A page a person can share
 * ("Dallas restaurant closures this week") and that search engines find
 * fresh every week.
 *
 *   /closures/                  the whole country: cities with the most, and
 *                               the latest closures
 *   /closures/<st>/             a state's cities
 *   /closures/<st>/<city-slug>/ one city
 *
 * Read from recent_lows (dinescores_pipeline.py, D1_RECENT_LOWS_SCHEMA_SQL):
 * every C and F visit of the last two months, rebuilt for each refresh's
 * places. A page reads that table through its own indexes and joins each row
 * to its inspection and restaurant by primary key: no scan of restaurants or
 * inspections, whatever the city. Pure apart from the read* functions;
 * tests/test_closures.mjs.
 */
import {
  SITE, esc, displayName, restaurantPath, statePath, cityPath, stateName, slugify,
  gradeBadge, formatDate, renderPage, evAttrs, restaurantEvParams, STATE_NAMES,
} from './seo.js';
import { parseJson } from '../api/_utils.js';
import { recordTextCap, scoreLetter } from '../../src/visitGrade.js';
import { isReopening } from '../../src/inspectionTimeline.js';
import { inspectionFindings } from '../../src/findings.js';
import { findingTitle } from '../../src/findingText.js';
import { GRADE_LABELS } from '../../src/gradeLabels.js';
import { facilityKind, FACILITY_KINDS } from '../../src/facilityKind.js';
import { areaFormHtml } from './alerts_ui.js';
import { gradeReason, REASON_SCORE_MIN } from './grade_reason.js';

// What a page lists: visits of the last WINDOW_DAYS days; "new" = came in
// within NEW_DAYS. The table keeps two months (RECENT_LOW_DAYS).
export const WINDOW_DAYS = 30;
export const NEW_DAYS = 7;
// Fewer listed visits than this and the page is noindex (still shown).
export const MIN_INDEXED = 3;
export const CITY_ROWS = 200;
export const FINDINGS_SHOWN = 3;
export const HUB_CITIES = 60;
export const HUB_LATEST = 30;

const RANK = { A: 3, B: 2, C: 1, F: 0 };
const ID_RE = /^[a-f0-9]{16}$/;

export function closuresPath(state, slug) {
  if (!state) return '/closures/';
  const st = String(state).toLowerCase();
  return slug ? `/closures/${st}/${slug}/` : `/closures/${st}/`;
}

export function sinceDate(now = new Date(), days = WINDOW_DAYS) {
  return new Date(now.getTime() - days * 86400000).toISOString().slice(0, 10);
}

/**
 * The visit's own letter: its score's, and for the visit the place's grade
 * came from, the record's text cap (live pests, sewage) when that is worse
 * (src/visitGrade.js, the restaurant card's rule).
 */
export function visitLetter(row) {
  const score = Number(row.vs);
  let g = scoreLetter(Number.isFinite(score) ? score : 0);
  if (row.d && row.d === row.rd && Number(row.vs) === Number(row.rs)) {
    const cap = recordTextCap({ vg: row.vg, ws: row.ws, rs: row.rs });
    if (cap && RANK[cap] < RANK[g]) g = cap;
  }
  return g;
}

const CLOSURE_RE = /\b(?:closed|closure|close order|ordered to close|suspend(?:ed|sion)|shut ?down|emergency order|cease and desist|imminent health)/i;
const NOT_CLOSURE_RE = /\b(?:re-?open|not closed|no closure|without closure|closure:? ?no\b)/i;

/** A visit the department closed the place on (an F with a closure verdict). */
export function isClosureVisit(row, letter = visitLetter(row)) {
  if (letter !== 'F') return false;
  const text = `${row.vtype || ''} ${row.vres || ''}`;
  return CLOSURE_RE.test(text) && !NOT_CLOSURE_RE.test(text);
}

/** Up to `max` plain findings of a visit, most serious first. */
export function visitFindings(row, max = FINDINGS_SHOWN) {
  const lines = parseJson(row.vlines, []);
  const summaries = row.d === row.rd ? parseJson(row.summaries, []) : [];
  const items = inspectionFindings(Array.isArray(lines) ? lines : [], summaries);
  const out = [];
  const seen = new Set();
  for (const item of items) {
    const title = findingTitle(item);
    const key = title.toLowerCase();
    if (!title || seen.has(key)) continue;
    seen.add(key);
    out.push({ title, serious: item.severity === 'CRITICAL' });
    if (out.length >= max) break;
  }
  return { shown: out, total: items.length };
}

/**
 * The page's entries from the rows read: one per place and day (the worst
 * report of the day, as the grade counts it), each with its letter and
 * kind: 'closed', 'F', 'C' or 'reopened'. Rows that are not a C or an F are
 * dropped (a regraded visit the table has not caught up with).
 */
const KIND_ORDER = { closed: 0, F: 1, C: 2, reopened: 3 };

export function buildEntries(rows, { now = new Date(), followups = [] } = {}) {
  const newSince = new Date(now.getTime() - NEW_DAYS * 86400000).toISOString();
  const worse = (a, b) => KIND_ORDER[a.kind] - KIND_ORDER[b.kind] || Number(a.row.vs) - Number(b.row.vs);
  const byDay = new Map();
  for (const row of rows || []) {
    if (!row || !ID_RE.test(row.id || '') || !row.d) continue;
    const letter = visitLetter(row);
    if (letter !== 'C' && letter !== 'F') continue;
    const kind = isReopening({ inspection_type: row.vtype }) ? 'reopened'
      : isClosureVisit(row, letter) ? 'closed' : letter;
    const entry = { row, letter, kind, isNew: String(row.added_at || '') >= newSince };
    const key = `${row.id}|${row.d}`;
    const prev = byDay.get(key);
    if (!prev || worse(entry, prev) < 0) byDay.set(key, entry);
  }
  const reopenings = new Map();
  for (const f of followups || []) {
    if (f && f.status === 'cleared_to_reopen' && f.restaurant_id && f.inspection_date) {
      const list = reopenings.get(f.restaurant_id) || [];
      list.push(f.inspection_date);
      reopenings.set(f.restaurant_id, list);
    }
  }
  const entries = [...byDay.values()];
  for (const e of entries) {
    const later = (reopenings.get(e.row.id) || []).filter(d => d > e.row.d).sort();
    e.reopenedOn = e.kind === 'closed' && later.length ? later[0] : null;
    e.sinceGrade = e.row.rd && e.row.rd > e.row.d && RANK[e.row.vg] !== undefined
      ? { date: e.row.rd, grade: e.row.vg } : null;
  }
  // newest first; a closure before an F before a C on one day
  entries.sort((a, b) => String(b.row.d).localeCompare(String(a.row.d)) || KIND_ORDER[a.kind] - KIND_ORDER[b.kind]
    || displayName(a.row.name).localeCompare(displayName(b.row.name)));
  return entries;
}

export function countKinds(entries) {
  const c = { closed: 0, F: 0, C: 0, reopened: 0, new: 0, total: 0 };
  for (const e of entries) {
    c[e.kind] += 1;
    c.total += 1;
    if (e.isNew) c.new += 1;
  }
  return c;
}

const ROW_COLUMNS = `l.added_at AS added_at, i.inspection_date AS d, i.risk_score AS vs,
  i.original_score AS vos, i.inspection_type AS vtype, i.results AS vres, i.violations AS vlines,
  i.source_url AS vurl, r.id AS id, r.name AS name, r.address AS address, r.city AS city,
  r.state AS state, r.zip AS zip, r.kind AS kind, r.source AS source,
  r.inspection_date AS rd, r.risk_score AS rs, r.weighted_score AS ws, r.vetted_grade AS vg,
  r.summaries AS summaries`;

/** A city's low visits since `since`, newest first, capped. */
export async function readCityLows(db, state, city, since, limit = CITY_ROWS) {
  const { results } = await db.prepare(
    `SELECT ${ROW_COLUMNS}
       FROM recent_lows l INDEXED BY idx_recent_lows_place
       JOIN inspections i ON i.id = l.inspection_id
       JOIN restaurants r ON r.id = l.restaurant_id
      WHERE l.state = ? AND l.city = ? AND l.inspection_date >= ?
      ORDER BY l.inspection_date DESC LIMIT ${Number(limit) | 0}`
  ).bind(state, city, since).all();
  return results || [];
}

/** The newest F visits anywhere since `since` (the hub's latest closures). */
export async function readLatestFails(db, since, limit = 400) {
  const { results } = await db.prepare(
    `SELECT l.added_at AS added_at, i.inspection_date AS d, i.risk_score AS vs,
            i.inspection_type AS vtype, i.results AS vres, r.id AS id, r.name AS name,
            r.address AS address, r.city AS city, r.state AS state, r.inspection_date AS rd,
            r.risk_score AS rs, r.weighted_score AS ws, r.vetted_grade AS vg, r.source AS source
       FROM recent_lows l INDEXED BY idx_recent_lows_date
       JOIN inspections i ON i.id = l.inspection_id
       JOIN restaurants r ON r.id = l.restaurant_id
      WHERE l.inspection_date >= ? AND i.risk_score < 70
      ORDER BY l.inspection_date DESC LIMIT ${Number(limit) | 0}`
  ).bind(since).all();
  return results || [];
}

/** Low visits per city since `since` (whole country, or one state). */
export async function readCityCounts(db, since, state = null) {
  const sql = state
    ? `SELECT state, city, COUNT(*) AS n, MAX(inspection_date) AS latest
         FROM recent_lows INDEXED BY idx_recent_lows_place
        WHERE state = ? AND inspection_date >= ? GROUP BY state, city`
    : `SELECT state, city, COUNT(*) AS n, MAX(inspection_date) AS latest
         FROM recent_lows WHERE inspection_date >= ? GROUP BY state, city`;
  const q = db.prepare(sql);
  const { results } = await (state ? q.bind(state, since) : q.bind(since)).all();
  return (results || []).filter(r => r && r.city && STATE_NAMES[String(r.state || '').toUpperCase()]);
}

/** Reopening clearances of these places (inspection_followups), for "reopened since". */
export async function readReopenings(db, ids) {
  const clean = [...new Set((ids || []).filter(id => ID_RE.test(id)))];
  if (!clean.length) return [];
  const out = [];
  for (let i = 0; i < clean.length; i += 90) {
    const chunk = clean.slice(i, i + 90);
    try {
      const { results } = await db.prepare(
        `SELECT restaurant_id, inspection_date, status FROM inspection_followups
          WHERE restaurant_id IN (${chunk.map(() => '?').join(',')}) AND status = 'cleared_to_reopen'`
      ).bind(...chunk).all();
      out.push(...(results || []));
    } catch {
      return out; // a page without "reopened since" beats no page
    }
  }
  return out;
}

const KIND_TEXT = {
  closed: { tag: 'Closed', head: 'Closed by the health department' },
  F: { tag: 'F', head: `Failing grades (F, ${GRADE_LABELS.F})` },
  C: { tag: 'C', head: `Warning grades (C, ${GRADE_LABELS.C})` },
  reopened: { tag: 'Reopened', head: 'Reopened after a closure' },
};

const plural = (n, one, many = `${one}s`) => `${n.toLocaleString('en-US')} ${n === 1 ? one : many}`;

/**
 * Why a visit at 70 or more is an F (live pests, sewage, a closure or a
 * failed result in its own record), as the city pages say it; '' when the
 * record names no cause (2026-12-28: "F 93" with no word on why).
 */
export function visitReasonHtml(e) {
  const r = e.row;
  const vs = Number(r.vs);
  if (e.letter !== 'F' || r.vs === null || r.vs === undefined || !(vs >= REASON_SCORE_MIN)) return '';
  const lines = parseJson(r.vlines, []);
  const reason = gradeReason({
    grade: 'F', score: vs, latestScore: vs,
    summaries: r.d === r.rd ? parseJson(r.summaries, []) : [],
    results: [r.vres].filter(Boolean),
    lines: Array.isArray(lines) ? lines : [],
  });
  return reason ? `<span class="why">Why F: ${esc(reason.text)}</span>` : '';
}

function entryHtml(e, via) {
  const r = e.row;
  const name = displayName(r.name);
  const kind = facilityKind({ k: r.kind, n: r.name, s: r.state });
  const where = [r.address, r.city].filter(Boolean).join(', ');
  const ev = evAttrs('select_restaurant', { ...restaurantEvParams({ ...r, vetted_grade: e.letter }), via });
  const tags = [
    e.isNew ? '<span class="tag tag-new">New this week</span>' : '',
    kind ? `<span class="tag">${esc(FACILITY_KINDS[kind])}</span>` : '',
  ].filter(Boolean).join(' ');
  const { shown, total } = e.kind === 'reopened' ? { shown: [], total: 0 } : visitFindings(r);
  const findings = shown.length
    ? `<ul class="finds">${shown.map(f => `<li>${esc(f.title)}${f.serious ? ' <strong>(serious)</strong>' : ''}</li>`).join('')}${total > shown.length ? `<li class="mut">and ${plural(total - shown.length, 'more finding')}</li>` : ''}</ul>`
    : '';
  const since = [];
  if (e.reopenedOn) since.push(`Cleared to reopen ${esc(formatDate(e.reopenedOn, r.source))}.`);
  if (e.sinceGrade) since.push(`Inspected again ${esc(formatDate(e.sinceGrade.date, r.source))}: now graded ${esc(e.sinceGrade.grade)}.`);
  const what = e.kind === 'reopened'
    ? `Cleared to reopen ${esc(formatDate(r.d, r.source))} after a closure (graded C)`
    : `${e.kind === 'closed' ? 'Closed' : 'Inspected'} ${esc(formatDate(r.d, r.source))}${r.vtype && e.kind !== 'closed' ? ` &middot; ${esc(r.vtype)}` : ''}`;
  return `<article class="low">
<h3><a href="${esc(restaurantPath(r.id, r.name))}"${ev}>${esc(name)}</a></h3>
<p class="mut">${esc(where)}</p>
<p>${gradeBadge(e.letter, Number.isFinite(Number(r.vs)) ? Number(r.vs) : null)} ${what} ${tags}${visitReasonHtml(e)}</p>
${findings}${since.length ? `<p class="mut">Since then: ${since.join(' ')}</p>` : ''}
</article>`;
}

function sections(entries, via) {
  const out = [];
  for (const kind of ['closed', 'F', 'C', 'reopened']) {
    const list = entries.filter(e => e.kind === kind);
    if (!list.length) continue;
    out.push(`<h2 id="${kind === 'F' || kind === 'C' ? `grade-${kind.toLowerCase()}` : kind}">${esc(KIND_TEXT[kind].head)} <span class="mut">(${list.length})</span></h2>
${list.map(e => entryHtml(e, via)).join('\n')}`);
  }
  return out.join('\n');
}

const SHARE_HTML = `<p><button type="button" class="share-btn" id="share-page">Share this page</button> <span class="mut" id="share-done" hidden>Link copied</span></p>
<script>(function(){var b=document.getElementById('share-page');if(!b)return;b.addEventListener('click',function(){var u=location.href.split('#')[0],t=document.title;if(navigator.share){navigator.share({title:t,url:u}).catch(function(){});}else if(navigator.clipboard){navigator.clipboard.writeText(u).then(function(){var d=document.getElementById('share-done');d.hidden=false;setTimeout(function(){d.hidden=true;},2000);});}if(window.gtag)gtag('event','share',{method:navigator.share?'share_sheet':'copy_link',via:'closures_page'});});})();</script>`;

const ABOUT_HTML = `<h2>About this page</h2>
<p>It lists the inspections of the last ${WINDOW_DAYS} days that ended in a C or an F, from the health department's own reports, newest first. A visit marked "Closed" is one where the department closed the restaurant. "New this week" marks the reports DineScores received in the last ${NEW_DAYS} days: some departments post weeks after the visit. A place's grade blends its last three inspections, so its current grade can differ from the grade of the visit listed here; each restaurant's page shows its full history and a link to the official report. <a href="/about/">How grades work</a>.</p>`;

function intro(c, placeName) {
  if (!c.total) {
    return `<p>No inspection in ${esc(placeName)} ended in a C or an F, or a closure, in the last ${WINDOW_DAYS} days of reports DineScores holds.</p>`;
  }
  const parts = [
    c.closed ? plural(c.closed, 'closure') : '',
    c.F ? `${plural(c.F, 'inspection')} graded F` : '',
    c.C ? `${plural(c.C, 'inspection')} graded C` : '',
  ].filter(Boolean);
  const list = parts.length > 1 ? `${parts.slice(0, -1).join(', ')} and ${parts[parts.length - 1]}` : parts[0] || '';
  return `<p>In the last ${WINDOW_DAYS} days of health inspection reports for ${esc(placeName)}: ${list || 'no closures or failing grades'}${c.reopened ? `, and ${plural(c.reopened, 'restaurant')} cleared to reopen after a closure` : ''}. ${c.new ? `<strong>${plural(c.new, 'report')} came in this week.</strong>` : 'None came in this week.'}</p>`;
}

function latestAdded(entries) {
  return entries.reduce((m, e) => (String(e.row.added_at || '') > m ? String(e.row.added_at) : m), '').slice(0, 10);
}

function itemList(entries, name, path, description, updated) {
  return [{
    '@context': 'https://schema.org',
    '@type': 'CollectionPage',
    name, description, url: SITE + path,
    ...(updated ? { dateModified: updated } : {}),
    mainEntity: {
      '@type': 'ItemList',
      numberOfItems: entries.length,
      itemListElement: entries.slice(0, 30).map((e, i) => ({
        '@type': 'ListItem', position: i + 1, url: SITE + restaurantPath(e.row.id, e.row.name), name: displayName(e.row.name),
      })),
    },
  }];
}

export function renderCityPage({ state, slug, city, entries, generated, cityPageExists = true }) {
  const st = String(state).toUpperCase();
  const sn = stateName(st);
  const c = countKinds(entries);
  const path = closuresPath(st, slug);
  const updated = latestAdded(entries) || generated;
  const title = `${city}, ${st} Restaurant Closures and Failed Health Inspections | DineScores`;
  const description = c.total
    ? `${city} restaurants closed or graded C or F by the health department in the last ${WINDOW_DAYS} days: ${c.closed} closed, ${c.F} F, ${c.C} C. ${c.new} new this week. From official inspection reports.`
    : `Restaurant closures and failing health inspection grades in ${city}, ${sn}, from official inspection reports. None in the last ${WINDOW_DAYS} days.`;
  const body = `
<h1>${esc(city)} restaurant closures and low grades</h1>
<p class="mut">${esc(city)}, ${esc(sn)} &middot; Updated ${esc(formatDate(updated))}</p>
<div class="card">
${intro(c, city)}
<p>${cityPageExists ? `<a href="${esc(cityPath(st, slug))}">Every ${esc(city)} restaurant's grade</a> &middot; ` : ''}<a href="${esc(closuresPath(st))}">Closures elsewhere in ${esc(sn)}</a> &middot; <a href="/"${evAttrs('open_map', { via: 'closures_page' })}>Open the map</a></p>
${SHARE_HTML}
${areaFormHtml('closures_city')}
</div>
${sections(entries, 'closures_city')}
${ABOUT_HTML}`;
  return renderPage({
    title, description, path, body,
    structured: itemList(entries, `${city}, ${st} restaurant closures and low grades`, path, description, updated),
    noindex: c.total < MIN_INDEXED,
    breadcrumbs: [
      { name: 'Home', path: '/' },
      { name: 'Closures', path: '/closures/' },
      { name: sn, path: closuresPath(st) },
      { name: city, path },
    ],
  });
}

function cityLinks(counts, cities, { showState = false } = {}) {
  return counts.map(r => {
    const st = String(r.state).toUpperCase();
    const slug = slugify(r.city);
    const known = cities === null || (cities[st] && cities[st][slug]);
    const label = `${esc(r.city)}${showState ? `, ${esc(st)}` : ''}`;
    return `<li>${known ? `<a href="${esc(closuresPath(st, slug))}">${label}</a>` : label} <span class="mut">(${r.n})</span></li>`;
  }).join('');
}

export function renderStatePage({ state, counts, cities, generated }) {
  const st = String(state).toUpperCase();
  const sn = stateName(st);
  const path = closuresPath(st);
  const sorted = [...counts].sort((a, b) => b.n - a.n || String(a.city).localeCompare(String(b.city)));
  const total = sorted.reduce((n, r) => n + r.n, 0);
  const title = `${sn} Restaurant Closures and Failed Health Inspections by City | DineScores`;
  const description = `${sn} restaurants closed or graded C or F by health departments in the last ${WINDOW_DAYS} days, city by city, from official inspection reports.`;
  const body = `
<h1>${esc(sn)} restaurant closures and low grades</h1>
<p class="mut">Updated ${esc(formatDate(generated))}</p>
<div class="card">
<p>${total ? `${plural(total, 'inspection')} in ${plural(sorted.length, 'city', 'cities')} and towns of ${esc(sn)} ended in a C, an F or a closure in the last ${WINDOW_DAYS} days.` : `No inspection in ${esc(sn)} ended in a C, an F or a closure in the last ${WINDOW_DAYS} days of reports DineScores holds.`} Pick a city to see each restaurant and what the inspector found.</p>
<p><a href="${esc(statePath(st))}">Every ${esc(sn)} city's grades</a> &middot; <a href="/closures/">Closures across the US</a></p>
${areaFormHtml('closures_state')}
</div>
${sorted.length ? `<h2>Cities</h2>\n<ul class="cols">${cityLinks(sorted, cities)}</ul>` : ''}
${ABOUT_HTML}`;
  return renderPage({
    title, description, path, body,
    noindex: total < MIN_INDEXED,
    breadcrumbs: [
      { name: 'Home', path: '/' },
      { name: 'Closures', path: '/closures/' },
      { name: sn, path },
    ],
  });
}

export function renderHubPage({ counts, latest, cities, generated }) {
  const sorted = [...counts].sort((a, b) => b.n - a.n || String(a.city).localeCompare(String(b.city)));
  const byState = new Map();
  for (const r of counts) {
    const st = String(r.state).toUpperCase();
    byState.set(st, (byState.get(st) || 0) + r.n);
  }
  const states = [...byState.keys()].sort((a, b) => stateName(a).localeCompare(stateName(b)));
  const closures = latest.filter(e => e.kind === 'closed').slice(0, HUB_LATEST);
  const path = '/closures/';
  const title = 'Restaurant Closures and Failed Health Inspections This Week | DineScores';
  const description = `Restaurants closed or graded C or F by US health departments in the last ${WINDOW_DAYS} days, by state and city, from official inspection reports. Updated with every refresh.`;
  const body = `
<h1>Restaurant closures and low grades</h1>
<p class="mut">Updated ${esc(formatDate(generated))}</p>
<div class="card">
<p>Every week DineScores reads health inspection reports from city, county and state health departments across the country. These pages list the restaurants that were closed or graded C or F in the last ${WINDOW_DAYS} days, with what the inspector found.</p>
${SHARE_HTML}
${areaFormHtml('closures_hub')}
</div>
${closures.length ? `<h2>Latest closures</h2>
<table><thead><tr><th>Restaurant</th><th>Closed</th></tr></thead><tbody>${closures.map(e => {
    const r = e.row;
    const st = String(r.state || '').toUpperCase();
    const ev = evAttrs('select_restaurant', { ...restaurantEvParams({ ...r, vetted_grade: 'F' }), via: 'closures_hub' });
    return `<tr><td><a href="${esc(restaurantPath(r.id, r.name))}"${ev}>${esc(displayName(r.name))}</a><br><span class="mut">${esc([r.city, st].filter(Boolean).join(', '))}</span></td><td>${esc(formatDate(r.d, r.source))}</td></tr>`;
  }).join('')}</tbody></table>` : ''}
${sorted.length ? `<h2>Cities with the most</h2>\n<ul class="cols">${cityLinks(sorted.slice(0, HUB_CITIES), cities, { showState: true })}</ul>` : ''}
${states.length ? `<h2>By state</h2>\n<ul class="cols">${states.map(st => `<li><a href="${esc(closuresPath(st))}">${esc(stateName(st))}</a> <span class="mut">(${byState.get(st)})</span></li>`).join('')}</ul>` : ''}
${ABOUT_HTML}`;
  return renderPage({
    title, description, path, body,
    breadcrumbs: [{ name: 'Home', path: '/' }, { name: 'Closures', path }],
  });
}

/**
 * The closures pages in a sitemap: the hub, every state and every city with
 * at least MIN_INDEXED low visits whose city page exists (`cities`: state ->
 * slug -> name, from the built cities.json files; null = do not check).
 */
export function closuresSitemap(counts, cities, generated) {
  const urls = [['/closures/', generated]];
  const states = new Map();
  for (const r of counts) {
    const st = String(r.state).toUpperCase();
    const prev = states.get(st) || { n: 0, latest: '' };
    states.set(st, { n: prev.n + r.n, latest: r.latest > prev.latest ? r.latest : prev.latest });
  }
  for (const [st, s] of [...states.entries()].sort()) {
    if (s.n >= MIN_INDEXED) urls.push([closuresPath(st), s.latest || generated]);
  }
  for (const r of [...counts].sort((a, b) => `${a.state}|${a.city}`.localeCompare(`${b.state}|${b.city}`))) {
    const st = String(r.state).toUpperCase();
    const slug = slugify(r.city);
    if (r.n < MIN_INDEXED || !slug) continue;
    if (cities !== null && !(cities[st] && cities[st][slug])) continue;
    urls.push([closuresPath(st, slug), r.latest || generated]);
  }
  return `<?xml version="1.0" encoding="UTF-8"?>
<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
${urls.map(([p, d]) => `<url><loc>${esc(SITE + p)}</loc>${/^\d{4}-\d{2}-\d{2}$/.test(d || '') ? `<lastmod>${d}</lastmod>` : ''}</url>`).join('\n')}
</urlset>
`;
}

/** A state's built city index (slug -> name), or null. */
export async function stateCities(env, request, state) {
  if (!env.ASSETS || !state) return null;
  try {
    const res = await env.ASSETS.fetch(new URL(`${statePath(state)}cities.json`, request.url));
    if (!res.ok || !(res.headers.get('Content-Type') || '').includes('json')) return null;
    return await res.json();
  } catch {
    return null;
  }
}
