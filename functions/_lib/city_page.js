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
import { sourceNote } from '../../src/sourceNotes.js';
import { needsReason, isF, rowReason, officialCell, officialSentence, readReasonFacts } from './grade_reason.js';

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
// The title Jordan set (2026-12-24, "lowest restaurant health inspection
// scores near ..." searches), and a shorter one for a town whose name would
// carry it past TITLE_MAX characters.
export const TITLE_MAX = 90;
export function cityTitle(name, st) {
  const full = `${name}, ${st} Restaurant Health Inspection Scores: Lowest Grades and Latest Results`;
  return full.length <= TITLE_MAX ? full : `${name}, ${st} Restaurant Health Inspection Scores: Lowest Grades`;
}

const GRADES = ['A', 'B', 'C', 'F'];
const RANK = { F: 0, C: 1, B: 2, A: 3 };

const pct = (n, total) => (total ? Math.round((100 * n) / total) : 0);
const num = n => String(n).replace(/\B(?=(\d{3})+(?!\d))/g, ',');
const isoDay = d => d.toISOString().slice(0, 10);

/**
 * A row's inspection day, or '' when it has none or it is after `today`:
 * agencies type a year ahead now and then (Oklahoma shipped 2026-12-23 on
 * 2026-12-13), and such a date must never be the city's "newest".
 */
export function validDay(r, today) {
  const d = /^\d{4}-\d{2}-\d{2}/.test((r && r.inspection_date) || '') ? r.inspection_date.slice(0, 10) : '';
  return d && d <= today ? d : '';
}

/** The ZIP to print: five digits, '' when there is none. */
export function zip5(z) {
  const m = String(z || '').match(/\d{5}/);
  return m ? m[0] : '';
}

/** "7927 Forest Ln Ste B, 75230": the street and its ZIP. */
export function streetZip(r) {
  const street = String((r && r.address) || '').trim();
  const z = zip5(r && r.zip);
  if (!z || street.endsWith(z)) return street;
  return street ? `${street}, ${z}` : z;
}

/** "7927 Forest Ln Ste B, Dallas, TX 75230": the full postal form. */
export function fullAddress(r, city, st) {
  const street = String((r && r.address) || '').trim();
  const z = zip5(r && r.zip);
  const town = [city, [st, street.endsWith(z) ? '' : z].filter(Boolean).join(' ')].filter(Boolean).join(', ');
  return street ? `${street}, ${town}` : town;
}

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
    `SELECT id, name, address, zip, weighted_score, risk_score, original_score, vetted_grade, inspection_date, source, kind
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
  const today = isoDay(now);
  let inYear = 0;
  for (const r of places) {
    if (counts[r.vetted_grade] !== undefined) counts[r.vetted_grade] += 1;
    const s = scoreOf(r);
    if (Number.isFinite(s)) { scored += 1; sum += s; }
    const d = validDay(r, today);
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
    .filter(r => (r.vetted_grade === 'F' || r.vetted_grade === 'C') && validDay(r, today) >= lowSince)
    .sort((a, b) => RANK[a.vetted_grade] - RANK[b.vetted_grade] || scoreOf(a) - scoreOf(b) || byNewest(a, b));
  // Newest first, and a date after today is no date at all here
  const recent = places.filter(r => validDay(r, today)).sort(byNewest);
  // The place the page opens with: the lowest grade of the last 18 months,
  // else the lowest score of the last 18 months (every place there is an A
  // or a B)
  const lead = lowest[0] || places
    .filter(r => validDay(r, today) >= lowSince && Number.isFinite(scoreOf(r)) && RANK[r.vetted_grade] !== undefined)
    .sort((a, b) => RANK[a.vetted_grade] - RANK[b.vetted_grade] || scoreOf(a) - scoreOf(b) || byNewest(a, b))[0] || null;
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
    recentLows: places.some(r => (r.vetted_grade === 'C' || r.vetted_grade === 'F') && validDay(r, today) >= closuresSince),
    lead,
    today,
  };
}

/** The F rows a page shows: the ones whose reason facts are read. */
export function shownRows(c) {
  return [c.lead, ...c.lowest, ...c.recent, ...c.listed].filter(r => r && isF(r));
}

/**
 * The facts behind each shown F's reason (grade_reason.js), read by id and
 * index; an empty map when the read fails, so the page never does.
 */
export async function readCityReasonFacts(db, c) {
  try {
    return await readReasonFacts(db, shownRows(c));
  } catch {
    return new Map();
  }
}

function rowLink(r, state, city, via) {
  const ev = via
    ? evAttrs('select_restaurant', { ...restaurantEvParams({ name: r.name, vetted_grade: r.vetted_grade, city, state }), via })
    : '';
  return `<a href="${esc(restaurantPath(r.id, r.name))}"${ev}>${esc(displayName(r.name))}</a>`;
}

// Under an F: why it is an F (grade_reason.js). One whose score is 70 or
// more with nothing on record to say why points to its page, never a guess.
function reasonHtml(r, facts) {
  const reason = rowReason(r, facts);
  if (reason) return `<span class="why">Why F: ${esc(reason.text)}</span>`;
  return needsReason(r)
    ? `<span class="why">Why F: <a href="${esc(restaurantPath(r.id, r.name))}">see its inspection</a></span>`
    : '';
}

/** The city tables: name and address with ZIP, grade (and why, for an F at
 * 70 or more), the department's own score, the inspection date. */
export function cityRowsTable(rows, state, city, via, facts) {
  if (!rows.length) return '';
  const body = rows.map(r => {
    const kind = facilityKind({ k: r.kind, n: r.name, s: state });
    const tag = kind ? ` <span class="tag">${esc(FACILITY_KINDS[kind])}</span>` : '';
    const s = scoreOf(r);
    const official = officialCell(r.source, r.original_score);
    // the static fallback's sample keeps no source label for most places,
    // and a number without its unit (score or penalty points) would mislead
    const officialTd = r.officialUnknown
      ? `<a class="mut" href="${esc(restaurantPath(r.id, r.name))}">On its page</a>`
      : official ? esc(official) : '<span class="mut">Not published</span>';
    return `<tr><td>${rowLink(r, state, city, via)}${tag}<br><span class="mut">${esc(streetZip(r))}</span></td><td>${gradeBadge(r.vetted_grade, Number.isFinite(s) ? s : undefined)}${reasonHtml(r, facts)}</td><td>${officialTd}</td><td>${esc(formatDate(r.inspection_date, r.source))}</td></tr>`;
  }).join('\n');
  return `<table class="places"><thead><tr><th>Restaurant</th><th>DineScores grade</th><th>Official score</th><th>Inspected</th></tr></thead><tbody>\n${body}\n</tbody></table>`;
}

function kindsSentence(kinds) {
  const words = { school: ['school kitchen', 'school kitchens'], childcare: ['child care kitchen', 'child care kitchens'], hospital: ['hospital kitchen', 'hospital kitchens'], care: ['care home kitchen', 'care home kitchens'], senior: ['senior meal site', 'senior meal sites'] };
  const parts = Object.keys(words).filter(k => kinds[k]).map(k => `${num(kinds[k])} ${words[k][kinds[k] === 1 ? 0 : 1]}`);
  if (!parts.length) return '';
  const list = parts.length > 1 ? `${parts.slice(0, -1).join(', ')} and ${parts[parts.length - 1]}` : parts[0];
  return ` That count includes ${list}, inspected on the same form as restaurants.`;
}

const ARTICLE = { A: 'an', F: 'an', B: 'a', C: 'a' };

/**
 * The page's first sentence: dated, and naming the lowest-graded place of
 * the last 18 months, its address, score and inspection date, with the
 * reason for an F at 70 or more and the department's own number. Facts
 * only; '' when no place has a dated inspection in that time.
 */
export function leadSentence(c, { name, st, facts }) {
  const r = c.lead;
  if (!r) return '';
  const s = scoreOf(r);
  const g = r.vetted_grade;
  const low = g === 'C' || g === 'F';
  const reason = rowReason(r, facts);
  const place = `<a href="${esc(restaurantPath(r.id, r.name))}"${evAttrs('select_restaurant', { ...restaurantEvParams({ name: r.name, vetted_grade: g, city: name, state: st }), via: 'city_lead' })}>${esc(displayName(r.name))}</a>, ${esc(fullAddress(r, name, st))}`;
  const what = `${ARTICLE[g] || 'a'} ${esc(g)}${Number.isFinite(s) ? ` with a DineScores score of ${esc(s)}` : ''}`;
  const opening = low
    ? `As of ${esc(formatDate(c.today))}, the lowest grade in ${esc(name)} belongs to ${place}: ${what}, from its inspection on ${esc(formatDate(r.inspection_date, r.source))}.`
    : `As of ${esc(formatDate(c.today))}, no place in ${esc(name)} holds a C or an F from an inspection in the last ${LOW_GRADE_MONTHS} months. The lowest score belongs to ${place}: ${what}, from its inspection on ${esc(formatDate(r.inspection_date, r.source))}.`;
  const why = reason ? ` Why it is an F: ${esc(reason.text.charAt(0).toLowerCase() + reason.text.slice(1))}.` : '';
  // "latest inspection scored 66" then "the department's own score was 66"
  // says one thing twice: the second goes
  const repeats = reason && reason.code === 'low' && officialCell(r.source, r.original_score) === String(Math.round(Number(r.risk_score)));
  const official = repeats ? '' : officialSentence(r.source, r.original_score);
  return `<p class="lead">${opening}${why}${official ? ` ${esc(official)}` : ''}</p>`;
}

// The grade questions, shared with the state and /inspections/ pages
// (scripts/seo/build_seo.mjs). An F is not only "below 70": a latest
// inspection under 70, live pests, droppings or sewage, a closure or a failed
// result make it an F whatever the blend, and the grade is never the health
// department's own result.
export const GRADE_FAQ_HTML = `<p><strong>How is the grade worked out?</strong> Each inspection is scored 0 to 100 from what the inspector found, or from the health department's own score where it publishes one. The grade blends the last three inspections (60%, 30%, 10%): A is 90 or above, B 80 to 89 and C 70 to 79. A follow-up visit can lower a grade but never raise it. A place is an F when that blend is under 70, and also when its latest inspection scored under 70, recorded live pests, droppings or sewage, or ended in a closure or a failed result. So an F can sit beside a score of 70 or more, and the city pages say why beside each one. Dead or trapped pests cap the grade at C. <a href="/about/">More on the method</a>.</p>
<p><strong>Is a DineScores F a failed inspection?</strong> No. The grade is DineScores' summary of what inspectors recorded, worked out the same way everywhere. Only the health department can fail or close a restaurant, and the reason beside an F says so when it did. The official score is the department's own number for the latest inspection, where it publishes one.</p>`;

export const CITY_FAQ_HTML = `
<h2>About these grades</h2>
${GRADE_FAQ_HTML}
<p><strong>Where does the data come from?</strong> Official inspection records published by the local health department, linked from every restaurant's page.</p>
<p><strong>How current is it?</strong> DineScores reads each department's records every week. Some departments post their reports days or weeks after the visit, and each restaurant's page gives the date of its last inspection.</p>`;

/**
 * The page. `rows` are the city's restaurants rows; fewer than
 * MIN_CITY_PLACES and the page is noindex. `facts` (readCityReasonFacts)
 * carries what the reasons beside an F need; without it an F at 70 or more
 * says why only when its latest inspection scored under 70.
 */
export function renderCityDbPage({ state, slug, name, rows, now = new Date(), summary = null, facts = null }) {
  const st = String(state).toUpperCase();
  const sn = stateName(st);
  const c = summary || summarizeCity(rows, now);
  const path = cityPath(st, slug);
  const title = cityTitle(name, st);
  const share = g => pct(c.counts[g], c.graded);
  const description = `Health inspection scores and grades for all ${num(c.total)} restaurants and food kitchens in ${name}, ${sn}: ${share('A')}% hold an A, ${share('F')}% an F. The lowest grades, with the reason for each F, and the newest results${c.latest ? `, to ${formatDate(c.latest)}` : ''}.`;
  const gradeRows = GRADES.map(g => `<tr><td>${gradeBadge(g)}</td><td>${num(c.counts[g])}</td><td>${share(g)}%</td></tr>`).join('');
  const lowestNote = c.lowestTotal > c.lowest.length
    ? `<p class="mut">The ${c.lowest.length} lowest of ${num(c.lowestTotal)} places graded C or F at an inspection in the last ${LOW_GRADE_MONTHS} months.</p>`
    : '';
  const table = (list, via) => cityRowsTable(list, st, name, via, facts);
  // How the city's main health department publishes, where that changes how
  // its grades read (src/sourceNotes.js: Riverside County posts failed
  // inspections and closures only, so a town there lists no A)
  const publishNote = c.sources.length ? sourceNote({ source: c.sources[0] }) : null;
  const heading = `
<h1>${esc(name)}, ${esc(st)} restaurant health inspections</h1>
<p class="mut">${c.latest ? `Newest inspection ${esc(formatDate(c.latest))}` : 'No dated inspection yet'}${c.sources.length ? ` &middot; Source: ${c.sources.map(esc).join(', ')}` : ''}</p>
${publishNote ? `<p class="mut">${esc(publishNote)}</p>\n` : ''}${leadSentence(c, { name, st, facts })}`;
  // A town under MIN_CITY_PLACES places: its places and nothing else (the
  // page is noindex; the state page lists them too).
  const small = c.total < MIN_CITY_PLACES;
  const body = small ? `${heading}
<div class="card">
<p>DineScores has health inspection grades for ${num(c.total)} ${c.total === 1 ? 'place' : 'places'} in ${esc(name)}, ${esc(sn)}. <a href="${esc(statePath(st))}">See every ${esc(sn)} city and town</a> or <a href="/"${evAttrs('open_map', { via: 'city_page' })}>open the map</a>.</p>
</div>
${table(c.listed, 'city_all')}
${CITY_FAQ_HTML}` : `${heading}
<div class="card">
<p>DineScores has health inspection grades for ${num(c.total)} restaurants and other food kitchens in ${esc(name)}, ${esc(sn)}. ${num(c.counts.A)} (${share('A')}%) hold an A, ${num(c.counts.B)} (${share('B')}%) a B, ${num(c.counts.C)} (${share('C')}%) a C and ${num(c.counts.F)} (${share('F')}%) an F${c.average !== null ? `, and the average score is ${c.average.toFixed(1)} out of 100` : ''}.${c.total ? ` ${num(c.inYear)} of them (${pct(c.inYear, c.total)}%) were inspected in the last 12 months.` : ''}${kindsSentence(c.kinds)}</p>
<table><thead><tr><th>Grade</th><th>Places</th><th>Share</th></tr></thead><tbody>${gradeRows}</tbody></table>
<p><a href="/"${evAttrs('open_map', { via: 'city_page' })}>Open the map</a> to see ${esc(name)} street by street and filter by grade.</p>
${c.recentLows ? `<p><a href="${esc(closuresPath(st, slug))}"${evAttrs('open_closures', { via: 'city_page', city: name, state: st })}>Restaurants closed or graded C or F in ${esc(name)} in the last ${WINDOW_DAYS} days</a></p>` : ''}
</div>
<h2>Lowest grades in ${esc(name)}</h2>
${c.lowest.length ? `${table(c.lowest, 'city_lowest')}${lowestNote}` : `<p class="mut">No place in ${esc(name)} was graded C or F at an inspection in the last ${LOW_GRADE_MONTHS} months.</p>`}
<h2>Most recent inspections in ${esc(name)}</h2>
${table(c.recent, 'city_recent') || '<p class="mut">None yet.</p>'}
<h2>${c.full ? `All ${num(c.total)} restaurants in ${esc(name)}, A to Z` : `The ${num(c.listed.length)} most recently inspected of ${num(c.total)} in ${esc(name)}`}</h2>
${c.full ? '' : `<p class="mut">${esc(name)} has more places than one page can list. <a href="/"${evAttrs('open_map', { via: 'city_page' })}>Search the map</a> for any of them by name.</p>`}
${table(c.listed, 'city_all') || '<p class="mut">None yet.</p>'}
${CITY_FAQ_HTML}`;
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
