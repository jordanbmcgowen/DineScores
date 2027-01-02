import { INSPECTION_HISTORY_ORDER } from './inspection_order.js';
import { readFollowups } from './followups.js';
import { isReopening, ungradedFollowups } from '../../src/inspectionTimeline.js';
/**
 * The public, read-only DineScores API (/api/v1/*) and the logic the MCP
 * server (/mcp) calls. One place for the queries and the public record shape,
 * so a REST call and an MCP tool call answer the same question the same way
 * and share the same edge-cache entries.
 *
 * Exports no onRequest handler, so Pages routes nothing here. Plain ES with no
 * Node APIs: tests/test_public_api.mjs runs it under Node with a fake D1.
 *
 * D1 reads are metered (CLAUDE.md), so every query is bounded: a city filter
 * uses idx_restaurants_city, a location search a small lat/lng box on
 * idx_restaurants_geo, an id the primary key. A name search with no city
 * reads the names that start with one of its words from
 * idx_restaurants_name_nocase (`seedRanges`): until 2026-12-22 it was a scan
 * of every restaurant, about a second of D1 each, and an MCP batch ran twenty
 * of them per request (security scan).
 */
import { SITE, STATE_NAMES, displayName, restaurantPath, safeHref } from './seo.js';
import { findingTitle, severityLabel } from '../../src/findingText.js';
import { facilityKind } from '../../src/facilityKind.js';
import { officialScoreKind, officialScoreText } from '../../src/officialScore.js';
import { isSearchPage } from '../../src/officialLink.js';
import { datePrecision } from '../../src/datePrecision.js';
import { sourceNote } from '../../src/sourceNotes.js';
import { GRADE_LABELS } from '../../src/gradeLabels.js';
import { parseJson } from '../api/_utils.js';
import { apiReason, readReasonFacts } from './grade_reason.js';
import { mergedInto } from './place_links.js';

// 1.1.0 (2026-12-25): zip on the lowest scores, grade_reason,
// official_score_text. 1.2.0 (2026-12-29): /insights/*. Additions only.
export const API_VERSION = '1.2.0';

export const ATTRIBUTION = {
  source: 'DineScores (https://dinescores.com), compiled from official city, county and state health department inspection records.',
  cite_as: 'DineScores, dinescores.com',
  disclaimer: 'Grades are DineScores\' summary of what inspectors recorded on the days they visited. They are not a health department\'s own rating, a review of the food, or a guarantee. Scoring scales differ between departments. Check official_report_url for the full record. DineScores is not affiliated with any health department.',
  how_grades_work: `${SITE}/about/`,
  terms: `${SITE}/developers/#terms`,
};

// Each grade's word (src/gradeLabels.js) is `grade_label` and leads the meaning.
export const GRADE_MEANINGS = {
  A: `A (90-100), ${GRADE_LABELS.A}: few or minor findings`,
  B: `B (80-89), ${GRADE_LABELS.B}: some findings worth a look`,
  C: `C (70-79), ${GRADE_LABELS.C}: several or serious findings, or dead or trapped pests noted`,
  F: `F, ${GRADE_LABELS.F}: a score below 70, or a latest inspection that scored below 70, found live pests, droppings or sewage, or ended in a closure or a failed result`,
};

const GRADES = ['A', 'B', 'C', 'F'];
const MILES_PER_DEG_LAT = 69.0;
export const LIMITS = {
  search: { def: 10, max: 25 },
  near: { def: 20, max: 50 },
  lowest: { def: 20, max: 50 },
  radiusMiles: { def: 1, max: 10 },
  history: 20,
  violations: 25,
};
const NEAR_SCAN_ROWS = 2000;     // rows pulled from the box before distance sort
const LOW_SCORE_MONTHS = 18;     // "lowest scores" counts recent inspections only

const LIST_COLUMNS =
  'id,name,address,city,state,zip,lat,lng,inspection_date,original_score,' +
  'risk_score,weighted_score,vetted_grade,infractions,inspection_count,' +
  'source,source_url,kind';

export class ApiError extends Error {
  constructor(status, code, message) {
    super(message);
    this.status = status;
    this.code = code;
  }
}

const bad = (code, message) => new ApiError(400, code, message);

// ---------------------------------------------------------------- inputs

export function clampInt(value, { def, max, min = 1 }) {
  const n = parseInt(value, 10);
  if (!Number.isFinite(n)) return def;
  return Math.max(min, Math.min(max, n));
}

/** 'TX', 'tx', 'Texas' -> 'TX'; '' -> ''; anything else -> null. */
export function normalizeState(value) {
  const s = String(value || '').trim();
  if (!s) return '';
  const up = s.toUpperCase();
  if (STATE_NAMES[up]) return up;
  const hit = Object.entries(STATE_NAMES).find(([, name]) => name.toLowerCase() === s.toLowerCase());
  return hit ? hit[0] : null;
}

/**
 * The spellings a stored city may have. The pipeline labels cities with
 * Python's str.title() ("Mckinney", "Lee'S Summit"), so try that, a plain
 * capitalize-each-word, and the text as typed: an IN over them keeps the
 * city index usable (a NOCASE compare would not).
 *
 * A town is stored under one spelling (data/city_aliases.json, 2026-12-12)
 * and asked for under any: "Saint Petersburg" and "St Petersburg" must find
 * St. Petersburg, "Winston Salem" Winston-Salem, "Mt Pleasant" Mount
 * Pleasant. So each casing is also tried with the other forms of Saint / St
 * / St., Mount / Mt / Mt., Fort / Ft / Ft., and with hyphens for spaces or
 * spaces for hyphens, CITY_VARIANTS_MAX at most.
 */
export const CITY_VARIANTS_MAX = 16;
const TOWN_WORD_FORMS = [['Saint', 'St.', 'St'], ['Mount', 'Mt.', 'Mt'], ['Fort', 'Ft.', 'Ft']];
const TOWN_WORD_RES = TOWN_WORD_FORMS.map(forms =>
  new RegExp(`(^|[\\s-])(?:${forms.map(f => f.replace('.', '\\.')).join('|')})(?=[\\s-])`, 'i'));

function townSpellings(name) {
  const out = [];
  TOWN_WORD_RES.forEach((re, k) => {
    if (!re.test(name)) return;
    for (const form of TOWN_WORD_FORMS[k]) out.push(name.replace(re, (_, pre) => pre + form));
  });
  if (name.includes('-')) out.push(name.replace(/-/g, ' '));
  else if (name.includes(' ')) out.push(name.replace(/ /g, '-'));
  return out;
}

export function cityVariants(value) {
  const raw = String(value || '').trim().replace(/\s+/g, ' ').replace(/[’‘]/g, "'");
  if (!raw) return [];
  const lower = raw.toLowerCase();
  const pyTitle = lower.replace(/(^|[^a-z])([a-z])/g, (_, pre, ch) => pre + ch.toUpperCase());
  const words = lower.replace(/(^|[\s\-/.])([a-z])/g, (_, pre, ch) => pre + ch.toUpperCase());
  // The casings first (what was always tried), then their other spellings
  const all = new Set([pyTitle, words, raw]);
  for (const name of [pyTitle, words]) for (const s of townSpellings(name)) all.add(s);
  return [...all].slice(0, CITY_VARIANTS_MAX);
}

// D1 refuses a LIKE pattern over 50 bytes ("LIKE or GLOB pattern too
// complex"): a 60-letter word made the search an internal error. A word or
// a typed name is cut to fit; the shorter pattern still matches the longer.
export const LIKE_MAX_BYTES = 48;
const utf8Length = v => new TextEncoder().encode(v).length;
/** `raw` cut until `wrap(escaped raw)` is at most LIKE_MAX_BYTES. */
export function fitLike(raw, wrap) {
  let v = String(raw);
  while (v && utf8Length(wrap(likeEscape(v))) > LIKE_MAX_BYTES) v = v.slice(0, -1);
  return v;
}

/**
 * Name words for a LIKE-per-word match ("pizza joe's" and "joes pizza" both
 * find "Joe'S Pizza"). Apostrophes are dropped on both sides (NAME_EXPR).
 */
export function nameTokens(value) {
  return String(value || '')
    .replace(/[’‘]/g, "'")
    .toLowerCase()
    .replace(/'/g, '')
    .split(/[^a-z0-9&]+/)
    .filter(t => t.length >= 2)
    .slice(0, 6)
    .map(t => fitLike(t, e => `%${e}%`));
}

const NAME_EXPR = "replace(lower(name), '''', '')";
const likeEscape = s => s.replace(/[\\%_]/g, c => `\\${c}`);

/**
 * A nationwide name search (no city) reads only names that START with the
 * name as typed or with one of its words, or with "the " and one: a range of
 * idx_restaurants_name_nocase for each, one statement a range sent as one
 * batch (SQLite's OR-of-ranges plan scans the whole index under INDEXED BY,
 * and D1 refused a UNION of six), each range at most SEED_ROWS matching rows. Every word must still appear anywhere in the
 * name, so "pizza joe" finds "Joe's Pizza" through its first word, and the
 * typed name finds "P.F. Chang's", "7-Eleven" and "El Pollo Loco", whose
 * first words are too short or not letters. A word's trailing s is dropped
 * ("joes" reads the "joe" range, "bjs" the "bj" range), which finds the
 * name with or without its apostrophe. "the" and "and" never seed a range.
 * Returns null when nothing can: the caller asks for a city.
 */
export const SEED_MAX = 4;
export const SEED_ROWS = 1000;
const SEED_SKIP = new Set(['the', 'and']);
// NOCASE folds ASCII letters only, so only those are lowered.
const asciiLower = v => v.replace(/[A-Z]/g, c => c.toLowerCase());

export function seedRanges(tokens, typed = '') {
  const seeds = [];
  const phrase = fitLike(asciiLower(String(typed || '').replace(/[’‘]/g, "'").replace(/\s+/g, ' ').trim()),
    e => `the ${e}%`).trimEnd();
  if (phrase.length >= 2 && phrase.charCodeAt(phrase.length - 1) < 0xd800 && !SEED_SKIP.has(phrase)) seeds.push(phrase);
  for (const t of tokens) {
    if (seeds.length >= SEED_MAX) break;
    if (SEED_SKIP.has(t)) continue;
    const seed = fitLike(t.length >= 3 && t.endsWith('s') ? t.slice(0, -1) : t, e => `the ${e}%`);
    if (seed.length >= 2 && !seeds.includes(seed)) seeds.push(seed);
  }
  if (!seeds.length) return null;
  const ranges = [];
  for (const seed of seeds) {
    for (const p of seed.startsWith('the ') ? [seed] : [seed, `the ${seed}`]) {
      const upper = p.slice(0, -1) + String.fromCharCode(p.charCodeAt(p.length - 1) + 1);
      ranges.push({
        where: "name >= ? COLLATE NOCASE AND name < ? COLLATE NOCASE AND name LIKE ? ESCAPE '\\'",
        binds: [p, upper, `${likeEscape(p)}%`],
      });
    }
  }
  return ranges;
}

function parseGrades(value) {
  if (!value) return [];
  const list = String(value).toUpperCase().split(/[\s,]+/).filter(Boolean);
  const bad_ = list.filter(g => !GRADES.includes(g));
  if (bad_.length) throw bad('invalid_grade', 'grade must be one or more of A, B, C, F');
  return [...new Set(list)];
}

function parseCoord(value, lo, hi, name) {
  const n = Number(value);
  if (value === null || value === undefined || value === '' || !Number.isFinite(n) || n < lo || n > hi) {
    throw bad('invalid_location', `${name} must be a number between ${lo} and ${hi}`);
  }
  return n;
}

// ---------------------------------------------------------------- shapes

export function distanceMiles(lat1, lng1, lat2, lng2) {
  const toRad = d => (d * Math.PI) / 180;
  const dLat = toRad(lat2 - lat1);
  const dLng = toRad(lng2 - lng1);
  const a = Math.sin(dLat / 2) ** 2 + Math.cos(toRad(lat1)) * Math.cos(toRad(lat2)) * Math.sin(dLng / 2) ** 2;
  return 3958.8 * 2 * Math.asin(Math.min(1, Math.sqrt(a)));
}

/** One D1 restaurants row as a self-explanatory public record. */
export function publicRestaurant(row, { history = null, distance = null, reason } = {}) {
  const grade = GRADES.includes(row.vetted_grade) ? row.vetted_grade : null;
  const score = Number.isFinite(row.weighted_score) ? row.weighted_score
    : Number.isFinite(row.risk_score) ? row.risk_score : null;
  const path = restaurantPath(row.id, row.name);
  const out = {
    id: row.id,
    name: displayName(row.name),
    address: row.address || null,
    city: row.city || null,
    state: row.state || null,
    zip: row.zip || null,
    // 'restaurant', or the kind of institutional kitchen: 'school',
    // 'childcare', 'hospital', 'care' (a care home) or 'senior' (a senior
    // meal site). They are inspected and graded the same way.
    facility_type: facilityKind({ k: row.kind, n: row.name, s: row.state }) || 'restaurant',
    latitude: Number.isFinite(row.lat) ? row.lat : null,
    longitude: Number.isFinite(row.lng) ? row.lng : null,
    grade,
    grade_label: grade ? GRADE_LABELS[grade] : null,
    grade_meaning: grade ? GRADE_MEANINGS[grade] : 'Not yet graded',
    score,
    latest_inspection_date: row.inspection_date || null,
    // 'month' where the department publishes only the month of an
    // inspection (the date is then the month's last day); else 'day'
    // (src/datePrecision.js)
    inspection_date_precision: datePrecision(row.source),
    latest_inspection_score: Number.isFinite(row.risk_score) ? row.risk_score : null,
    official_score: Number.isFinite(row.original_score) ? row.original_score : null,
    // What that number counts: a 0-100 score, or points against the place
    // (McKinney's 0 demerits is a perfect visit; src/officialScore.js).
    official_score_kind: officialScoreKind(row.source),
    // The same number in words, with its unit: "Official score 93",
    // "15 demerits", "12 penalty points"; null where none is published
    official_score_text: officialScoreText(row.source, row.original_score) || null,
    inspections_on_file: row.inspection_count || 1,
    issue_types: parseJson(row.infractions, []),
    inspected_by: row.source || null,
    official_report_url: safeHref(row.source_url) || null,
    // 'record': the inspection's report, the place's page or the agency's own
    // data record; 'search': only a department search page or dataset, where
    // the restaurant still has to be looked up (src/officialLink.js)
    official_report_kind: safeHref(row.source_url) ? (isSearchPage(row.source_url) ? 'search' : 'record') : null,
    // How the department publishes, where that changes how its grades read
    // (Suffolk County posts no clean visits; src/sourceNotes.js), else null
    source_note: sourceNote(row),
    dinescores_url: SITE + path,
    map_url: `${SITE}/#r/${row.id}`,
  };
  if (grade === 'F' && Number.isFinite(score) && score >= 70) {
    out.grade_note = 'Graded F despite the score because of its latest inspection: it scored under 70 on its own, found live pests, droppings or sewage, or ended in a closure or a failed result.';
  } else if (grade === 'C' && Number.isFinite(score) && score >= 80) {
    out.grade_note = 'Graded C despite the score because the report notes dead or trapped pests or ants, or the latest inspection was a conditional pass.';
  }
  if (history && history.some(h => h.inspection_date === row.inspection_date && isReopening(h))) {
    out.grade_note = 'The latest visit cleared the restaurant to reopen. The department published no score for it, so DineScores counts it as a C, the grade a place reopens at after a closure.';
  }
  // Why a C or an F, where the answer looked it up (the lowest scores and one
  // restaurant's record; a search or a nearby list leaves the field out)
  if (reason !== undefined) out.grade_reason = reason;
  if (distance !== null) out.distance_miles = Math.round(distance * 100) / 100;
  if (history) {
    out.violations = parseJson(row.summaries, []).slice(0, LIMITS.violations).map(v => ({
      severity: severityLabel(v.severity),
      finding: findingTitle(v),
      inspector_notes: v.verbatim || v.text || '',
    }));
    out.inspection_history = history.map(h => ({
      date: h.inspection_date,
      score: Number.isFinite(h.risk_score) ? h.risk_score : null,
      type: h.inspection_type || null,
      result: h.results || null,
      report_url: safeHref(h.source_url) || null,
      official_score: Number.isFinite(h.original_score) ? h.original_score : null,
    }));
  }
  return out;
}

// ---------------------------------------------------------------- queries

/** What each F's reason is read from (grade_reason.js): by id and index, and
 * an empty map when the read fails, so an answer never does. */
async function reasonFacts(db, rows) {
  try {
    return await readReasonFacts(db, rows);
  } catch {
    return new Map();
  }
}

export async function getRestaurant(db, id) {
  const clean = String(id || '').trim().toLowerCase().match(/([a-f0-9]{16})$/);
  if (!clean) throw bad('invalid_id', 'id is the 16-character DineScores restaurant id');
  // an id folded into another record since a caller saved it answers with that one
  const row = await db.prepare('SELECT * FROM restaurants WHERE id = ?').bind(clean[1]).first()
    || await mergedInto(db, clean[1]);
  if (!row) throw new ApiError(404, 'not_found', 'No restaurant with that id');
  const [{ results }, followups] = await Promise.all([db.prepare(
    `SELECT id, inspection_date, risk_score, original_score, inspection_type, results, source_url
       FROM inspections WHERE restaurant_id = ?
      ORDER BY ${INSPECTION_HISTORY_ORDER} LIMIT ${LIMITS.history}`
  ).bind(row.id).all(), readFollowups(db, row.id, restaurantPath(row.id, row.name))]);
  const facts = await reasonFacts(db, [row]);
  const restaurant = publicRestaurant(row, { history: results || [], reason: apiReason(row, facts) });
  restaurant.ungraded_followups = ungradedFollowups(results || [], followups).map(({ path, ...f }) => ({
    ...f, dinescores_url: SITE + path,
  }));
  return { restaurant };
}

export async function searchRestaurants(db, { name, city, state, limit }) {
  const tokens = nameTokens(name);
  if (!tokens.length) throw bad('missing_name', 'name needs at least two letters');
  const st = normalizeState(state);
  if (st === null) throw bad('invalid_state', 'state must be a US state name or two-letter code');
  const cities = cityVariants(city);
  const n = clampInt(limit, LIMITS.search);

  const where = [];
  const binds = [];
  for (const t of tokens) {
    where.push(`${NAME_EXPR} LIKE ? ESCAPE '\\'`);
    binds.push(`%${likeEscape(t)}%`);
  }
  if (cities.length) {
    where.push(`city IN (${cities.map(() => '?').join(',')})`);
    binds.push(...cities);
  }
  if (st) {
    where.push('state = ?');
    binds.push(st);
  }
  const phrase = String(name).trim().toLowerCase().replace(/['’‘]/g, '').replace(/\s+/g, ' ');
  const order = `ORDER BY (${NAME_EXPR} = ?) DESC, (${NAME_EXPR} LIKE ? ESCAPE '\\') DESC, inspection_date DESC
      LIMIT ?`;
  const orderBinds = [phrase, `${likeEscape(tokens[0])}%`, n];
  let results;
  if (cities.length) {
    ({ results } = await db.prepare(`SELECT ${LIST_COLUMNS} FROM restaurants WHERE ${where.join(' AND ')} ${order}`)
      .bind(...binds, ...orderBinds).all());
  } else {
    const ranges = seedRanges(tokens, name);
    if (!ranges) {
      throw bad('name_too_short', 'Without a city, give more of the name, or add city=');
    }
    // One statement a range, sent together (db.batch): D1 refused a UNION of
    // six ranges with an internal error, where SQLite takes it. Each returns
    // its best n; the merge below orders them as the SQL does.
    try {
      const stmts = ranges.map(r => db.prepare(
        `SELECT * FROM (SELECT ${LIST_COLUMNS} FROM restaurants INDEXED BY idx_restaurants_name_nocase
          WHERE ${[r.where, ...where].join(' AND ')} LIMIT ${SEED_ROWS}) ${order}`
      ).bind(...r.binds, ...binds, ...orderBinds));
      const answers = typeof db.batch === 'function'
        ? await db.batch(stmts)
        : await Promise.all(stmts.map(st => st.all()));
      const byId = new Map();
      for (const a of answers) for (const row of (a && a.results) || []) if (!byId.has(row.id)) byId.set(row.id, row);
      const key = v => String(v || '').replace(/[A-Z]/g, c => c.toLowerCase()).replace(/'/g, '');
      const rank = row => [key(row.name) === phrase ? 0 : 1, key(row.name).startsWith(tokens[0]) ? 0 : 1];
      results = [...byId.values()].sort((a, b) => {
        const [ra, rb] = [rank(a), rank(b)];
        return ra[0] - rb[0] || ra[1] - rb[1] || String(b.inspection_date || '').localeCompare(String(a.inspection_date || ''));
      }).slice(0, n);
    } catch (error) {
      // Never fall back to the scan: a busy database would get the slow plan.
      if (/no such index/i.test(String(error && error.message || error))) {
        throw bad('city_required', 'Add city= to search by name');
      }
      throw error;
    }
  }
  return {
    query: { name: String(name), city: city || null, state: st || null },
    count: results.length,
    results: results.map(r => publicRestaurant(r)),
  };
}

export async function restaurantsNear(db, { lat, lng, radiusMiles, grades, limit, sinceMonths }) {
  const la = parseCoord(lat, -90, 90, 'lat');
  const lo = parseCoord(lng, -180, 180, 'lng');
  const r = Math.min(Math.max(Number(radiusMiles) || LIMITS.radiusMiles.def, 0.05), LIMITS.radiusMiles.max);
  const gs = parseGrades(grades);
  const n = clampInt(limit, LIMITS.near);
  const dLat = r / MILES_PER_DEG_LAT;
  const dLng = r / (MILES_PER_DEG_LAT * Math.max(Math.cos((la * Math.PI) / 180), 0.05));

  const where = ['lat BETWEEN ? AND ?', 'lng BETWEEN ? AND ?'];
  const binds = [la - dLat, la + dLat, lo - dLng, lo + dLng];
  if (gs.length) {
    where.push(`vetted_grade IN (${gs.map(() => '?').join(',')})`);
    binds.push(...gs);
  }
  const since = sinceMonths ? monthsAgo(sinceMonths) : null;
  if (since) {
    where.push('inspection_date >= ?');
    binds.push(since);
  }
  const { results } = await db.prepare(
    `SELECT ${LIST_COLUMNS} FROM restaurants WHERE ${where.join(' AND ')} LIMIT ${NEAR_SCAN_ROWS}`
  ).bind(...binds).all();
  const placed = results
    .map(row => ({ row, d: distanceMiles(la, lo, row.lat, row.lng) }))
    .filter(x => x.d <= r)
    .sort((a, b) => a.d - b.d)
    .slice(0, n);
  return {
    query: { lat: la, lng: lo, radius_miles: r, grades: gs.length ? gs : null, since: since || null },
    count: placed.length,
    results: placed.map(x => publicRestaurant(x.row, { distance: x.d })),
  };
}

export function monthsAgo(months, now = new Date()) {
  const d = new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth() - months, now.getUTCDate()));
  return d.toISOString().slice(0, 10);
}

/** '75230', '75230-1234', ' 75230 ' -> '75230'; '' -> ''; else null. */
export function normalizeZip(value) {
  const s = String(value ?? '').trim();
  if (!s) return '';
  const m = s.match(/^(\d{5})(?:-?\d{4})?$/);
  return m ? m[1] : null;
}

export async function lowestInCity(db, { city, state, zip, limit, now = new Date() }) {
  const cities = cityVariants(city);
  if (!cities.length) throw bad('missing_city', 'city is required');
  const st = normalizeState(state);
  if (st === null) throw bad('invalid_state', 'state must be a US state name or two-letter code');
  const zip5 = normalizeZip(zip);
  if (zip5 === null) throw bad('invalid_zip', 'zip must be a five-digit US ZIP code');
  const n = clampInt(limit, LIMITS.lowest);
  const since = monthsAgo(LOW_SCORE_MONTHS, now);
  // An agency types a visit a year ahead now and then: such a date is a slip,
  // never a recent inspection (the city pages leave it out too).
  const binds = [...cities, since, now.toISOString().slice(0, 10)];
  let sql = `SELECT ${LIST_COLUMNS} FROM restaurants
     WHERE city IN (${cities.map(() => '?').join(',')})
       AND vetted_grade IN ('C','F') AND inspection_date >= ? AND inspection_date <= ?`;
  if (st) {
    sql += ' AND state = ?';
    binds.push(st);
  }
  if (zip5) {
    // stored as '75230' or '75230-2459'; still read through the city's index
    sql += ' AND substr(zip, 1, 5) = ?';
    binds.push(zip5);
  }
  sql += " ORDER BY (vetted_grade = 'F') DESC, weighted_score ASC, inspection_date DESC LIMIT ?";
  binds.push(n);
  const { results } = await db.prepare(sql).bind(...binds).all();
  const facts = await reasonFacts(db, results);
  return {
    query: { city: String(city), state: st || null, zip: zip5 || undefined, grades: ['C', 'F'], since },
    count: results.length,
    note: results.length ? undefined : zip5
      ? `No C or F grades from recent inspections in ${zip5}, or the ZIP is not in this city. Leave zip out for the whole city.`
      : 'No C or F grades from recent inspections here, or the city is not covered. See /api/v1/coverage.',
    results: results.map(r => publicRestaurant(r, { reason: apiReason(r, facts) })),
  };
}

/** Coverage from the /api/cities index (cities with 25+ mapped restaurants;
 * per-state totals from its `states`, which count every restaurant). */
export function coverageFrom(index, { state } = {}) {
  const st = normalizeState(state);
  if (st === null) throw bad('invalid_state', 'state must be a US state name or two-letter code');
  const cities = (index.cities || []).filter(c => !st || c.state === st);
  const byState = new Map();
  for (const c of index.cities || []) {
    const s = byState.get(c.state) || { state: c.state, state_name: STATE_NAMES[c.state] || c.state, restaurants: 0, cities: 0, latest_inspection: '' };
    s.restaurants += c.restaurant_count || 0;
    s.cities += 1;
    if ((c.latest_inspection || '') > s.latest_inspection) s.latest_inspection = c.latest_inspection;
    byState.set(c.state, s);
  }
  // The state index counts every restaurant, small towns included; the
  // per-city sums above are the fallback when it is missing.
  for (const s of index.states || []) {
    if (!s || !s.state) continue;
    byState.set(s.state, {
      state: s.state, state_name: STATE_NAMES[s.state] || s.state,
      restaurants: s.restaurants || 0, cities: s.cities || 0,
      latest_inspection: s.latest_inspection || '',
    });
  }
  const shown = st ? cities : cities.slice(0, 100);
  return {
    total_restaurants: index.total || 0,
    states: [...byState.values()].sort((a, b) => b.restaurants - a.restaurants),
    cities: shown.map(c => ({
      city: c.city, state: c.state, restaurants: c.restaurant_count,
      grade_a: c.grade_a, grade_f: c.grade_f, latest_inspection: c.latest_inspection,
    })),
    note: st ? undefined : 'The 100 largest cities. Pass state= for every city in one state. Cities with fewer than 25 mapped restaurants are covered but not listed.',
  };
}

// ---------------------------------------------------------------- geocoding

const CENSUS_GEOCODER = 'https://geocoding.geo.census.gov/geocoder/locations/onelineaddress';

/**
 * A US street address to coordinates with the Census Bureau's free geocoder
 * (no key, US addresses only). Only the address text is sent. Fails soft to
 * null so the caller can ask for coordinates instead.
 */
export async function geocodeAddress(address, fetchImpl = fetch) {
  const text = String(address || '').trim().slice(0, 200);
  if (text.length < 5) return null;
  const url = `${CENSUS_GEOCODER}?benchmark=Public_AR_Current&format=json&address=${encodeURIComponent(text)}`;
  try {
    const init = { cf: { cacheTtl: 86400, cacheEverything: true } };
    if (typeof AbortSignal !== 'undefined' && AbortSignal.timeout) init.signal = AbortSignal.timeout(8000);
    const res = await fetchImpl(url, init);
    if (!res.ok) return null;
    const data = await res.json();
    const m = data?.result?.addressMatches?.[0];
    if (!m || !Number.isFinite(m.coordinates?.y) || !Number.isFinite(m.coordinates?.x)) return null;
    return { lat: m.coordinates.y, lng: m.coordinates.x, matched_address: m.matchedAddress || text };
  } catch {
    return null;
  }
}
