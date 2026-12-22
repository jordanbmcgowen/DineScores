/**
 * GET /restaurant/<name-slug>-<id> — a crawlable HTML page for one restaurant,
 * rendered from D1: grade, latest inspection, violations, history and a link
 * to the health department's own report. The map itself is a client-rendered
 * SPA that search engines and AI crawlers cannot read; these pages are what
 * they index (listed in /sitemaps/restaurants-<hh>.xml).
 *
 * A bare id, or a stale name slug, 301s to the canonical URL, and so does the
 * id of a record merged into another (restaurant_redirects: the NYC duplicate
 * merge of 2026-12-03 folded 1,212 records, and Google reported 14 of their
 * URLs as 404s within days). Edge cached like the API (edgeCached): two
 * indexed reads per miss, plus one or two small lat/lng boxes for the nearby
 * restaurants (or, for a place with no pin, one read of its city) and one
 * row of the city index for "How it compares".
 *
 * A D1 read that fails is tried again over about four seconds (retryRead: a
 * read queued behind a long scan fails until the scan ends); if every try
 * fails the page answers 503 with Retry-After, never an uncaught exception
 * (Cloudflare's 500), which Google reported as "Server error (5xx)" on five
 * pages that load fine. Google counts the 503 as a 5xx too, so where the
 * edge holds a last good copy of the page (up to a week old) that copy is
 * served instead (edgeCached's staleIfError).
 */
import { edgeCached, parseJson, retryRead, readDb } from '../api/_utils.js';
import {
  SITE, esc, displayName, restaurantPath, statePath, cityPath, stateName,
  slugify, gradeBadge, formatDate, renderPage, withAnalytics, GRADE_WORDS,
  evAttrs, restaurantEvParams, safeHref,
} from '../_lib/seo.js';
import { isThinPage } from '../_lib/thin_pages.js';

import { INSPECTION_HISTORY_ORDER } from '../_lib/inspection_order.js';
import { inspectionTimeline, isReopening } from '../../src/inspectionTimeline.js';
import { facilityKind, FACILITY_KINDS } from '../../src/facilityKind.js';
import { officialScoreKind, officialScoreText } from '../../src/officialScore.js';
import { isSearchPage } from '../../src/officialLink.js';
import { inspectorNotes, inspectionFindings } from '../../src/findings.js';
import { detailsSource, agencyStart } from '../../src/detailsRequest.js';
import { sourceNote } from '../../src/sourceNotes.js';
import { readFollowups } from '../_lib/followups.js';
import { distanceMiles } from '../_lib/public_api.js';
import { closuresPath, WINDOW_DAYS } from '../_lib/closures.js';
import { followFormHtml } from '../_lib/alerts_ui.js';
import { perfectRecord } from '../../src/perfectRecord.js';
import { perfectCardHtml } from '../_lib/perfect_badge.js';

const MAX_AGE = 21600; // six hours; data changes weekly
const RETRY_AFTER = '300';
const HISTORY_ROWS = 20;
const VIOLATION_ROWS = 25;
// "Nearby restaurants": the closest places with their grades, so a visitor
// from a search for one restaurant has a next click and every page links its
// neighbours (Google had crawled 49.7k of these pages and left them out of
// its index on 2026-11-29). A small box, widened while it holds too few;
// each box read is capped. The box is read through idx_restaurants_cell, a
// 0.005-degree grid (about 0.35 by 0.27 miles at 40 N; created by
// data/d1_seed_2026-12-11_restaurant_cells.sql.gz and D1_SCHEMA_SQL), one
// index seek per cell the box touches. On idx_restaurants_geo alone it
// narrowed on lat only and read the box's whole latitude band, coast to
// coast: about 1,040 rows a page, 532M rows a day on 2026-12-10, half of
// D1's reads. If the cell index is missing the read falls back to that.
export const NEARBY_COUNT = 10;
const NEARBY_RADII_MILES = [0.15, 0.6, 3];
const NEARBY_SCAN_ROWS = 400;
const MILES_PER_DEG_LAT = 69.0;
// The indexed expression, written exactly as in the CREATE INDEX: SQLite uses
// an index on an expression only when the query repeats that expression.
export const NEARBY_CELL_SQL = 'CAST((lat + 90.0) * 200 AS INTEGER) * 100000 + CAST((lng + 180.0) * 200 AS INTEGER)';
const NEARBY_CELLS_PER_DEG = 200;
const NEARBY_MAX_CELLS = 1500;
// A place with no pin has no nearby box: it lists the newest-inspected other
// places of its town instead, so no page is just a name and one inspection
// (Google filed two such thin pages as "Soft 404" on 2026-12-06). One read on
// idx_restaurants_city, capped like the nearby boxes.
export const SAME_CITY_COUNT = 10;
const SAME_CITY_SCAN_ROWS = 400;

export const onRequestGet = context => edgeCached(context, handleGet, { staleIfError: true, params: ['followup'] });

function html(body, status = 200, maxAge = MAX_AGE) {
  return new Response(body, {
    status,
    headers: {
      'Content-Type': 'text/html; charset=utf-8',
      'Cache-Control': maxAge > 0 ? `public, max-age=${maxAge}` : 'no-store',
    },
  });
}

function unavailable() {
  const res = html('<!DOCTYPE html><title>DineScores</title><p>Temporarily unavailable. Please try again shortly.</p>', 503, 0);
  res.headers.set('Retry-After', RETRY_AFTER);
  return res;
}

function notFound(message) {
  return html(renderPage({
    title: 'Restaurant not found | DineScores',
    description: message,
    path: '/inspections/',
    noindex: true,
    body: `<h1>Restaurant not found</h1><p>${esc(message)}</p><p><a href="/inspections/">Browse by state and city</a> or <a href="/">search the map</a>.</p>`,
  }), 404, 0);
}

/** The state's city index (built from data.js), to link the city page only if it exists. */
async function cityIndex(env, request, state) {
  if (!env.ASSETS || !state) return null;
  try {
    const res = await env.ASSETS.fetch(new URL(`${statePath(state)}cities.json`, request.url));
    if (!res.ok || !(res.headers.get('Content-Type') || '').includes('json')) return null;
    return await res.json();
  } catch {
    return null;
  }
}

/**
 * The record an old id was merged into ({ id, name }), or null. Fails soft:
 * a database without the table (or a failing read) means a plain 404.
 */
export async function redirectTarget(db, id) {
  try {
    return await db.prepare(
      `SELECT r.id AS id, r.name AS name FROM restaurant_redirects x
         JOIN restaurants r ON r.id = x.new_id WHERE x.old_id = ?`
    ).bind(id).first() || null;
  } catch {
    return null;
  }
}

export async function handleGet(context) {
  if (!context.env?.DB) return unavailable();
  try {
    return await renderGet(context);
  } catch {
    return unavailable();
  }
}

async function renderGet({ request, params, env }) {
  const slug = String(params.slug || '');
  const m = slug.match(/(?:^|-)([a-f0-9]{16})$/);
  if (!m) return notFound('That link does not point to a restaurant.');
  const id = m[1];

  const db = readDb(env);
  const row = await retryRead(() => db.prepare('SELECT * FROM restaurants WHERE id = ?').bind(id).first());
  if (!row) {
    const moved = await redirectTarget(db, id);
    if (moved && moved.id && moved.id !== id) {
      return new Response(null, {
        status: 301,
        headers: { Location: restaurantPath(moved.id, moved.name), 'Cache-Control': `public, max-age=${MAX_AGE}` },
      });
    }
    return notFound('We could not find that restaurant. It may have closed or been renamed.');
  }

  const canonical = restaurantPath(row.id, row.name);
  const url = new URL(request.url);
  const requestedFollowup = url.searchParams.get('followup');
  const focus = /^[a-f0-9]{24}$/.test(requestedFollowup || '') ? requestedFollowup : null;
  if (url.pathname !== canonical) {
    return new Response(null, {
      status: 301,
      headers: { Location: canonical + (focus ? '?followup=' + focus : ''), 'Cache-Control': `public, max-age=${MAX_AGE}` },
    });
  }

  const [{ results: history }, cities, followups, requested, nearby, town] = await Promise.all([
    retryRead(() => db.prepare(
      `SELECT id, inspection_date, risk_score, original_score, inspection_type, results, source_url, violations
         FROM inspections WHERE restaurant_id = ?
        ORDER BY ${INSPECTION_HISTORY_ORDER} LIMIT ${HISTORY_ROWS}`
    ).bind(id).all()),
    cityIndex(env, request, row.state),
    retryRead(() => readFollowups(db, id, canonical)),
    focus ? retryRead(() => readFollowups(db, id, canonical, 1, focus)) : [],
    nearbyRestaurants(db, row),
    townStats(db, row),
  ]);

  if (focus && !requested.length) return notFound('That inspection follow-up could not be found.');
  const entries = [...new Map([...followups, ...requested].map(f => [f.id, f])).values()];
  const sameCity = nearby.length ? [] : await sameCityRestaurants(db, row);
  return html(withAnalytics(
    renderRestaurant(row, history || [], cities, entries, nearby, sameCity, town), env.VITE_GA_MEASUREMENT_ID));
}

/**
 * The row's town in the precomputed city index (cities with 25+ pinned
 * places, rebuilt with every SQL file: D1_CITY_INDEX_SQL), or null. Read
 * through idx_city_index_city_state only: without the index the read fails
 * and the page goes without the comparison rather than scan 4,000 rows.
 * Fails soft like the nearby boxes.
 */
export async function townStats(db, row) {
  if (!db || !row?.city || !row?.state) return null;
  try {
    return await db.prepare(
      `SELECT city, state, restaurant_count, grade_a, grade_f, avg_score
         FROM city_index INDEXED BY idx_city_index_city_state
        WHERE city = ? AND state = ? LIMIT 1`
    ).bind(row.city, row.state).first() || null;
  } catch {
    return null;
  }
}

function sharePct(part, whole) {
  const pct = (100 * part) / whole;
  if (pct > 0 && pct < 1) return 'under 1%';
  return `${Math.round(pct)}%`;
}

/**
 * "How it compares" with its town: the town's share of A's and F's and its
 * average score, and where this place's score sits against that average.
 * '' when the town is not in the index or the numbers do not read.
 */
export function townComparison(town, { city, score, grade } = {}) {
  const num = v => (v === null || v === undefined || v === '' ? NaN : Number(v));
  const count = num(town?.restaurant_count);
  const a = num(town?.grade_a);
  const f = num(town?.grade_f);
  const avg = num(town?.avg_score);
  if (!town || !city || !(count >= 25) || ![a, f, avg].every(Number.isFinite)) return '';
  const where = `${count.toLocaleString('en-US')} places on the DineScores map in ${city}`;
  let line = `<p><strong>How it compares:</strong> of the ${esc(where)}, ${esc(sharePct(a, count))} hold an A and ${esc(sharePct(f, count))} an F, and the average score is ${esc(avg.toFixed(1))}.`;
  if (Number.isFinite(score) && grade) {
    const diff = score - avg;
    const side = Math.abs(diff) < 1 ? 'about the same as' : diff > 0 ? 'above' : 'below';
    line += ` Its score of ${esc(score)} is ${side} the ${esc(city)} average.`;
  }
  return `${line}</p>`;
}

/**
 * Up to SAME_CITY_COUNT other places of the row's city and state, newest
 * inspection first. Fails soft like the nearby boxes.
 */
export async function sameCityRestaurants(db, row) {
  if (!db || !row?.city || !row?.state) return [];
  try {
    const { results } = await db.prepare(
      `SELECT id, name, address, city, state, vetted_grade, weighted_score, risk_score, inspection_date, source
         FROM restaurants
        WHERE city = ? AND state = ? AND id != ?
        LIMIT ${SAME_CITY_SCAN_ROWS}`
    ).bind(row.city, row.state, row.id).all();
    return (results || [])
      .filter(x => x && x.id && x.id !== row.id && x.name)
      .sort((a, b) => String(b.inspection_date || '').localeCompare(String(a.inspection_date || '')))
      .slice(0, SAME_CITY_COUNT);
  } catch {
    return [];
  }
}

export function sameCitySection(places, city, state = '') {
  if (!places || !places.length || !city) return '';
  const rows = places.map(n => {
    const g = ['A', 'B', 'C', 'F'].includes(n.vetted_grade) ? n.vetted_grade : '';
    const s = Number.isFinite(n.weighted_score) ? n.weighted_score : n.risk_score;
    const ev = evAttrs('select_restaurant', { ...restaurantEvParams({ state, ...n }), via: 'same_city' });
    return `<tr><td><a href="${esc(restaurantPath(n.id, n.name))}"${ev}>${esc(displayName(n.name))}</a>${n.address ? `<br><span class="mut">${esc(n.address)}</span>` : ''}</td><td>${gradeBadge(g, s)}</td><td>${esc(formatDate(n.inspection_date, n.source))}</td></tr>`;
  }).join('');
  return `<h2>More restaurants in ${esc(city)}</h2>
<table><thead><tr><th>Restaurant</th><th>Grade</th><th>Inspected</th></tr></thead><tbody>${rows}</tbody></table>`;
}

/**
 * The grid cells (NEARBY_CELL_SQL values) a box touches, or null when it
 * leaves the grid's range or touches too many: the read then uses the box
 * alone. JavaScript and SQLite do the same double arithmetic and the cell is
 * monotonic in lat and lng, so every pin inside the box is in these cells.
 */
export function nearbyCells(lat0, lat1, lng0, lng1) {
  if (![lat0, lat1, lng0, lng1].every(Number.isFinite)) return null;
  if (lat0 < -90 || lat1 > 90 || lng0 < -180 || lng1 > 180 || lat0 > lat1 || lng0 > lng1) return null;
  const r0 = Math.trunc((lat0 + 90.0) * NEARBY_CELLS_PER_DEG);
  const r1 = Math.trunc((lat1 + 90.0) * NEARBY_CELLS_PER_DEG);
  const c0 = Math.trunc((lng0 + 180.0) * NEARBY_CELLS_PER_DEG);
  const c1 = Math.trunc((lng1 + 180.0) * NEARBY_CELLS_PER_DEG);
  if ((r1 - r0 + 1) * (c1 - c0 + 1) > NEARBY_MAX_CELLS) return null;
  const cells = [];
  for (let r = r0; r <= r1; r++) for (let c = c0; c <= c1; c++) cells.push(r * 100000 + c);
  return cells;
}

const NEARBY_COLUMNS = 'id, name, address, city, state, lat, lng, vetted_grade, weighted_score, risk_score';
const NEARBY_BOX = 'lat BETWEEN ? AND ? AND lng BETWEEN ? AND ? AND id != ?';

/**
 * The NEARBY_COUNT closest other restaurants, nearest first, each with its
 * distance in miles. Fails soft: a page without the section beats no page.
 */
export async function nearbyRestaurants(db, row) {
  const lat = Number(row?.lat);
  const lng = Number(row?.lng);
  if (!db || !Number.isFinite(lat) || !Number.isFinite(lng) || (lat === 0 && lng === 0)) return [];
  try {
    let near = [];
    let cellIndex = true;
    for (const r of NEARBY_RADII_MILES) {
      const dLat = r / MILES_PER_DEG_LAT;
      const dLng = r / (MILES_PER_DEG_LAT * Math.max(Math.cos((lat * Math.PI) / 180), 0.05));
      const box = [lat - dLat, lat + dLat, lng - dLng, lng + dLng];
      const read = sql => db.prepare(sql).bind(...box, row.id).all();
      const cells = cellIndex ? nearbyCells(...box) : null;
      let results;
      if (cells) {
        try {
          ({ results } = await read(
            `SELECT ${NEARBY_COLUMNS} FROM restaurants INDEXED BY idx_restaurants_cell
              WHERE (${NEARBY_CELL_SQL}) IN (${cells.join(',')}) AND ${NEARBY_BOX}
              LIMIT ${NEARBY_SCAN_ROWS}`));
        } catch {
          cellIndex = false; // no such index yet: read the box alone
        }
      }
      if (!results) {
        ({ results } = await read(
          `SELECT ${NEARBY_COLUMNS} FROM restaurants WHERE ${NEARBY_BOX} LIMIT ${NEARBY_SCAN_ROWS}`));
      }
      near = (results || [])
        .filter(x => x && x.id !== row.id && Number.isFinite(x.lat) && Number.isFinite(x.lng))
        .map(x => ({ ...x, miles: distanceMiles(lat, lng, x.lat, x.lng) }))
        .filter(x => x.miles <= r)
        .sort((a, b) => a.miles - b.miles)
        .slice(0, NEARBY_COUNT);
      if (near.length >= NEARBY_COUNT) break;
    }
    return near;
  } catch {
    return [];
  }
}

/**
 * The findings paragraph for a scored visit with no stored lines. A
 * department that publishes scores only says so, and how to ask for the
 * report (src/detailsRequest.js); one that posts findings elsewhere is
 * linked; the rest point at the official record.
 */
export function lostPointsNote(where, reportUrl, date, official) {
  if (where && where.how === 'request') {
    return `<p>This visit lost points, but the health department doesn't list what for online. To see what was cited, ask ${esc(where.agency)} for the inspection report through ${esc(where.channel)}, with the restaurant's name and address and the visit date (${esc(date)}): <a href="${esc(where.url)}" rel="nofollow noopener"${official('records_request')}>request the report</a>.</p>`;
  }
  if (where && where.how === 'online') {
    return `<p>Details for this inspection aren't on DineScores. ${esc(agencyStart(where))} posts each inspection's findings on its own site: <a href="${esc(where.url)}" rel="nofollow noopener"${official('department_search')}>search for this restaurant there</a>.</p>`;
  }
  if (reportUrl && isSearchPage(reportUrl)) {
    return `<p>Details for this inspection aren't on DineScores. The health department's site may show what was cited: <a href="${esc(reportUrl)}" rel="nofollow noopener"${official('page_findings')}>look it up on the health department's site</a>.</p>`;
  }
  return `<p>Details for this inspection aren't on DineScores. The health department's own record may show what was cited${reportUrl ? `: <a href="${esc(reportUrl)}" rel="nofollow noopener"${official('page_findings')}>open the official record</a>` : ''}.</p>`;
}

// The department's own number beside DineScores' score in the history
// table: "official: 94" for a 0-100 score, "6 demerits" for points
// against the place (src/officialScore.js).
export function officialPart(source, os) {
  return officialScoreKind(source) === 'score' ? `official: ${os}` : officialScoreText(source, os);
}

function formatMiles(miles) {
  if (!Number.isFinite(miles) || miles < 0.05) return 'Under 0.1 mi';
  return `${miles < 10 ? miles.toFixed(1) : Math.round(miles)} mi`;
}

export function nearbySection(nearby, city, state = '') {
  if (!nearby || !nearby.length) return '';
  const rows = nearby.map(n => {
    const g = ['A', 'B', 'C', 'F'].includes(n.vetted_grade) ? n.vetted_grade : '';
    const s = Number.isFinite(n.weighted_score) ? n.weighted_score : n.risk_score;
    const where = [n.address, n.city && n.city !== city ? n.city : ''].filter(Boolean).join(', ');
    const ev = evAttrs('select_restaurant', { ...restaurantEvParams({ state, ...n }), via: 'nearby' });
    return `<tr><td><a href="${esc(restaurantPath(n.id, n.name))}"${ev}>${esc(displayName(n.name))}</a>${where ? `<br><span class="mut">${esc(where)}</span>` : ''}</td><td>${gradeBadge(g, s)}</td><td>${esc(formatMiles(n.miles))}</td></tr>`;
  }).join('');
  return `<h2>Nearby restaurants</h2>
<table><thead><tr><th>Restaurant</th><th>Grade</th><th>Distance</th></tr></thead><tbody>${rows}</tbody></table>`;
}

// schema.org types for the kitchens that are not restaurants; a care home or
// senior meal site is a plain LocalBusiness.
const KIND_SCHEMA_TYPES = {
  school: 'School', childcare: 'ChildCare', hospital: 'Hospital', care: 'LocalBusiness', senior: 'LocalBusiness',
};

export function renderRestaurant(row, history, cities, followups = [], nearby = [], sameCity = [], town = null, today = undefined) {
  // The links come from the health departments' data: only http(s) ones are
  // rendered (safeHref), whatever a source portal sent.
  row = { ...row, source_url: safeHref(row.source_url) };
  history = (history || []).map(h => ({ ...h, source_url: safeHref(h.source_url) }));
  const name = displayName(row.name);
  const state = String(row.state || '').toUpperCase();
  const sn = stateName(state);
  const city = row.city || '';
  const grade = ['A', 'B', 'C', 'F'].includes(row.vetted_grade) ? row.vetted_grade : '';
  const score = Number.isFinite(row.weighted_score) ? row.weighted_score : row.risk_score;
  const date = formatDate(row.inspection_date, row.source);
  const summaries = parseJson(row.summaries, []).slice(0, VIOLATION_ROWS);
  // The newest visit is a reopening clearance with no score of its own,
  // graded as a C after the closure (2026-12-10).
  const reopened = (history || []).some(h => h.inspection_date === row.inspection_date && isReopening(h));
  const path = restaurantPath(row.id, row.name);
  const place = [city, state].filter(Boolean).join(', ');
  const citySlug = slugify(city);
  const cityLink = cities && cities[citySlug] ? cityPath(state, citySlug) : null;
  // A school's, hospital's or care home's kitchen (src/facilityKind.js).
  const kind = facilityKind({ k: row.kind, n: row.name, s: state });
  const kindLabel = kind ? FACILITY_KINDS[kind] : '';

  const title = `${name}${place ? `, ${place}` : ''} Health Inspection${grade ? `: Grade ${grade}` : ''} | DineScores`;
  // The last scored inspection's stored lines. With no summary phrases, its
  // own lines are listed; with neither, a score under 100 means it lost
  // points for findings DineScores does not hold (a score-only source, or
  // an older visit read before its lines were), which is not a clean report.
  const gradeReport = (history || []).find(h => h.inspection_date === row.inspection_date);
  const gradeLines = gradeReport ? parseJson(gradeReport.violations, []) : [];
  const lineFindings = summaries.length ? [] : inspectionFindings(gradeLines).slice(0, VIOLATION_ROWS);
  const shown = summaries.length ? summaries : lineFindings;
  const latestScore = Number.isFinite(row.risk_score) ? row.risk_score : gradeReport?.risk_score;
  const lostPoints = Number.isFinite(latestScore) && latestScore < 100;
  const reportUrl = (gradeReport && gradeReport.source_url) || row.source_url || '';
  const evp = restaurantEvParams(row);
  const official = via => evAttrs('official_record', { ...evp, via });
  const description = grade
    ? `${name} at ${row.address || place} has a DineScores grade of ${grade} (${score}/100) from official health inspection records. ${reopened ? `Cleared to reopen ${date}.` : `Last scored inspection ${date}${shown.length ? `, ${shown.length} violation${shown.length === 1 ? '' : 's'} noted` : lostPoints ? '' : ', no violations noted'}.`}`
    : `Health inspection history for ${name}${place ? ` in ${place}` : ''} from official health department records.`;

  const violations = reopened
    ? `<p>The health department cleared this place to reopen on ${esc(date)}. It published no score or findings for that visit, so DineScores counts it as a C, the grade a place reopens at after a closure (<a href="/about/#reopenings">how reopenings are graded</a>). The inspections before it are listed below.</p>`
    : shown.length
    ? `<ul>${shown.map(v => `<li>${esc(v.verbatim || v.text || '')}${v.severity === 'CRITICAL' ? ' <strong>(serious)</strong>' : ''}</li>`).join('')}</ul>`
    : lostPoints
    ? lostPointsNote(detailsSource({ source: row.source, source_url: reportUrl }), reportUrl, date, official)
    : '<p>A clean report: the inspector cited nothing at the last scored inspection.</p>';
  // The inspector's general notes on that inspection, in full (the stored
  // lines' 'note' tier; a note counted as a finding is in the summaries).
  const notes = inspectorNotes(gradeLines);
  const notesSection = notes.length
    ? `<h2>Inspector's notes</h2>\n<ul>${notes.map(n => `<li>${esc(n)}</li>`).join('')}</ul>`
    : '';


  const timeline = inspectionTimeline(history, followups);
  const historyTable = timeline.length
    ? `<table><thead><tr><th>Date</th><th>Score</th><th>Type</th><th>Result</th></tr></thead><tbody>${timeline.map(h => h.ungraded
      ? `<tr id="followup-${esc(h.id)}"><td>${esc(formatDate(h.date, row.source))}</td><td>Ungraded</td><td>Follow-up</td><td><strong>${esc(h.label)}</strong>
         <a href="${esc(h.report_url)}" rel="nofollow noopener"${official('page_followup')}>Official follow-up report</a>
         &middot; <a href="${esc(h.path)}">Link to this follow-up</a></td></tr>`
      : `<tr${h.id ? ` id="inspection-${esc(h.id)}"` : ''}><td>${esc(formatDate(h.date, row.source))}</td><td>${Number.isFinite(h.risk_score) ? esc(h.risk_score) : ''}${Number.isFinite(h.original_score) && h.original_score !== h.risk_score ? ` <span class="mut">(${esc(officialPart(row.source, h.original_score))})</span>` : ''}</td><td>${esc(h.inspection_type || '')}</td><td>${esc(h.results || '')}${h.source_url && !isSearchPage(h.source_url) ? ` <a href="${esc(h.source_url)}" rel="nofollow noopener"${official('page_history')}>report</a>` : ''}</td></tr>`).join('')}</tbody></table>`
    : '<p class="mut">No earlier inspections on file.</p>';

  const recentFollowup = timeline[0]?.ungraded && timeline[0].date >= (row.inspection_date || '') ? timeline[0] : null;
  // A C or F from the last month: point at the town's closures page, which
  // lists this place with the others (functions/_lib/closures.js).
  const recentLow = cityLink && (grade === 'C' || grade === 'F') && row.inspection_date
    && row.inspection_date >= new Date(Date.now() - WINDOW_DAYS * 86400000).toISOString().slice(0, 10);
  const closuresLink = recentLow
    ? `<p><a href="${esc(closuresPath(state, citySlug))}"${evAttrs('open_closures', { ...evp, via: 'restaurant_page' })}>Other restaurants closed or graded C or F in ${esc(city)} this month</a></p>`
    : '';

  // A latest full inspection at 100 with nothing cited, and how many in a
  // row: a dated note and a badge the restaurant can share
  // (src/perfectRecord.js, functions/_lib/perfect_badge.js).
  const perfect = reopened ? null : perfectRecord(row, history, today, { truncated: (history || []).length >= HISTORY_ROWS });
  const perfectCard = perfectCardHtml(row, perfect, { ev: evp, rowLimit: HISTORY_ROWS, historyRows: (history || []).length });

  const body = `
<h1>${esc(name)} health inspection</h1>
<p class="mut">${kindLabel ? `${esc(kindLabel)} kitchen &middot; ` : ''}${esc(row.address || '')}${row.address ? ', ' : ''}${esc(place)}${row.zip ? ` ${esc(row.zip)}` : ''}</p>
${recentFollowup ? `<aside class="card"><strong>${esc(recentFollowup.label)} on ${esc(formatDate(recentFollowup.date, row.source))}</strong>.
This follow-up did not issue a new score. <a href="${esc(recentFollowup.report_url)}" rel="nofollow noopener"${official('page_followup')}>View the official follow-up report</a>.</aside>` : ''}
<div class="card">
<div class="big">${gradeBadge(grade, score)}</div>
<p>${grade ? `DineScores grade <strong>${esc(GRADE_WORDS[grade])}</strong>, based on up to three recent inspection dates.` : 'Not yet graded.'}${grade === 'F' && score >= 70 ? ' The grade is an F despite the score because the report notes pests, sewage, a closure or a failed inspection.' : ''} ${reopened ? 'Cleared to reopen' : 'Last scored inspection'} ${esc(date) || 'date unknown'}${row.source ? ` by ${esc(row.source)}` : ''}.</p>
${townComparison(town, { city, score, grade })}
${sourceNote(row) ? `<p class="mut">${esc(sourceNote(row))}</p>
` : ''}<p><a href="/#r/${esc(row.id)}"${evAttrs('open_map', { ...evp, via: 'restaurant_page' })}>Open on the map</a>${row.source_url ? ` &middot; <a href="${esc(row.source_url)}" rel="nofollow noopener"${official('page')}>${isSearchPage(row.source_url) ? "Health department's site" : 'Official inspection report'}</a>` : ''}</p>
${followFormHtml(row.id, evp)}
</div>
${perfectCard}
<h2>${reopened ? 'Latest inspection: cleared to reopen' : 'Violations at the last scored inspection'}</h2>
${violations}
${notesSection}
${closuresLink}
<h2>Every inspection</h2>
${historyTable}
${nearbySection(nearby, city, state) || sameCitySection(sameCity, city, state)}
<p class="mut">Questions or comments about this grade? See <a href="/about/?restaurant=${esc(encodeURIComponent(SITE + path))}" rel="nofollow">how DineScores grades work</a>, and ask us with the form at the end of that page.${cityLink ? ` &middot; <a href="${esc(cityLink)}">More ${esc(city)} restaurants</a>` : ''}</p>`;

  const structured = [{
    '@context': 'https://schema.org',
    '@type': KIND_SCHEMA_TYPES[kind] || 'Restaurant',
    '@id': `${SITE}${path}#restaurant`,
    name,
    url: SITE + path,
    address: {
      '@type': 'PostalAddress',
      streetAddress: row.address || undefined,
      addressLocality: city || undefined,
      addressRegion: state || undefined,
      postalCode: row.zip || undefined,
      addressCountry: 'US',
    },
    ...(Number.isFinite(row.lat) && Number.isFinite(row.lng)
      ? { geo: { '@type': 'GeoCoordinates', latitude: row.lat, longitude: row.lng } }
      : {}),
    additionalProperty: [
      grade && { '@type': 'PropertyValue', name: 'DineScores health inspection grade', value: grade },
      Number.isFinite(score) && { '@type': 'PropertyValue', name: 'DineScores health inspection score', value: score, minValue: 0, maxValue: 100 },
      row.inspection_date && { '@type': 'PropertyValue', name: 'Latest scored health inspection date', value: row.inspection_date },
    ].filter(Boolean),
  }];

  const breadcrumbs = [
    { name: 'Home', path: '/' },
    { name: 'Inspections', path: '/inspections/' },
    ...(sn && state ? [{ name: sn, path: statePath(state) }] : []),
    ...(cityLink ? [{ name: city, path: cityLink }] : []),
    { name, path },
  ];

  // One score and nothing else: kept for people, hidden from search
  // engines (functions/_lib/thin_pages.js).
  return renderPage({
    title, description, path, body, structured, breadcrumbs, mapLink: `/#r/${row.id}`,
    noindex: isThinPage(row, history, followups),
  });
}
