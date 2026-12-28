/**
 * Area suggestions for the search box: cities, metro areas and places.
 *
 * Since 2026-12-11 (owner's ask) there is no city dropdown: an area is
 * picked by typing it. The dropdown only listed cities the browser happened
 * to hold 50 records of, by name alone, so "Arlington" mixed Texas and
 * Virginia. The search box offers every city in the database's city index
 * (`/api/cities`, cities with 25+ pinned places) with its state, plus any
 * city of the loaded records the index leaves out, the metro areas of the
 * loaded records, and the named places of places.js.
 *
 * Ranking: an exact name before a prefix (a place's alias and word matches
 * after both), then the index's cities before towns only the loaded records
 * name (some are a state typed wrong: "Arlington, OK" at a 76017 ZIP), then
 * areas within NEAR_AREA_MILES of the map's centre, then metro before city
 * before place, then the bigger one. A city's centre is the median of its
 * loaded pins where the browser holds any: the index's bounding box is
 * stretched by stray pins (Arlington TX's reaches 13.8 degrees north, so its
 * middle sat in Mexico). "dallas tx",
 * "dallas, tx" and "kansas city mo" narrow to that state; a query whose last
 * word only looks like a state ("fort wa") still matches as typed first.
 *
 * A town is typed the way people write it, not the way it is stored: "st
 * petersburg", "saint petersburg" and "st. pete" all find St. Petersburg,
 * "winston salem" finds Winston-Salem, "mt pleasant" Mount Pleasant and "ft
 * worth" Fort Worth (`foldTown`; the database keeps one spelling per town
 * since 2026-12-12, `data/city_aliases.json`).
 *
 * Pure: `node tests/test_area_search.mjs`.
 */
import { placeMatchRank } from './places.js';
import { milesBetween } from './searchRank.js';

export const NEAR_AREA_MILES = 100;
export const MAX_AREAS = 4;

const STATE_CODES = new Set([
  'AL', 'AK', 'AZ', 'AR', 'CA', 'CO', 'CT', 'DE', 'DC', 'FL', 'GA', 'HI', 'ID', 'IL',
  'IN', 'IA', 'KS', 'KY', 'LA', 'ME', 'MD', 'MA', 'MI', 'MN', 'MS', 'MO', 'MT', 'NE',
  'NV', 'NH', 'NJ', 'NM', 'NY', 'NC', 'ND', 'OH', 'OK', 'OR', 'PA', 'RI', 'SC', 'SD',
  'TN', 'TX', 'UT', 'VT', 'VA', 'WA', 'WV', 'WI', 'WY', 'PR',
]);

const KIND_ORDER = { metro: 0, city: 1, place: 2 };

/** What the area shows as: "Dallas, TX", a metro's or place's own label. */
export function areaLabel(city, state) {
  return state ? `${city}, ${state}` : city;
}

/** `/api/cities` rows as city options. Their counts are the database's. */
export function indexCities(rows) {
  const out = [];
  for (const row of Array.isArray(rows) ? rows : []) {
    if (!row || !row.city) continue;
    const state = row.state || null;
    const box = [row.south, row.north, row.west, row.east].every(Number.isFinite);
    out.push({
      kind: 'city',
      label: areaLabel(row.city, state),
      city: row.city,
      state,
      n: row.restaurant_count || 0,
      counted: true,
      lat: box ? (row.south + row.north) / 2 : null,
      lng: box ? (row.west + row.east) / 2 : null,
    });
  }
  return out;
}

/**
 * The index's cities, plus the loaded records' cities it does not list
 * (towns under its 25-place floor, or no index at all: local dev, API down).
 * Keyed by city and state, so Arlington TX and Arlington VA stay apart. An
 * index city takes the centre of its loaded pins when there is one.
 */
export function mergeCities(indexed, loaded) {
  const byKey = new Map();
  for (const o of loaded || []) byKey.set(`${o.city}|${o.state || ''}`, o);
  const out = [];
  const seen = new Set();
  for (const o of indexed || []) {
    const key = `${o.city}|${o.state || ''}`;
    seen.add(key);
    const l = byKey.get(key);
    out.push(l && Number.isFinite(l.lat) && Number.isFinite(l.lng) ? { ...o, lat: l.lat, lng: l.lng } : o);
  }
  for (const [key, o] of byKey) {
    if (seen.has(key)) continue;
    out.push({ ...o, kind: 'city', label: o.label || areaLabel(o.city, o.state), counted: false });
  }
  return out;
}

/** The middle value of a list of numbers (null when empty). */
export function median(values) {
  if (!values || !values.length) return null;
  const v = [...values].sort((a, b) => a - b);
  const mid = v.length >> 1;
  return v.length % 2 ? v[mid] : (v[mid - 1] + v[mid]) / 2;
}

/**
 * The ways to read a query: as typed, and, when its last word is a state
 * code, as a name in that state ("dallas tx" → "dallas" in TX).
 */
export function readAreaQuery(q) {
  const s = String(q || '').trim().toLowerCase().replace(/\s+/g, ' ');
  if (!s) return [];
  const reads = [{ name: s.replace(/,$/, '').trim(), state: null, asTyped: true }];
  const m = s.match(/^(.+?)[,\s]+([a-z]{2})$/);
  if (m && STATE_CODES.has(m[2].toUpperCase())) {
    reads.push({ name: m[1].replace(/,$/, '').trim(), state: m[2].toUpperCase(), asTyped: false });
  }
  return reads.filter(r => r.name.length > 0);
}

const SAME_WORDS = { saint: 'st', mount: 'mt', fort: 'ft' };

/**
 * A town's name without the differences people type it with: case, full
 * stops, apostrophes, hyphens, and Saint / St, Mount / Mt, Fort / Ft.
 * "St. Petersburg", "st petersburg" and "Saint Petersburg" fold alike.
 */
export function foldTown(name) {
  return String(name || '').toLowerCase()
    .replace(/[.'`\u2018\u2019]/g, '')
    .replace(/[^a-z0-9]+/g, ' ')
    .trim()
    .split(' ')
    .map(w => SAME_WORDS[w] || w)
    .join(' ');
}

// The search box matches every city on every keystroke (about 16,000 of
// them): each name's lower-cased and folded forms are kept, keyed by the
// name itself, so a key press no longer lower-cases and folds them all
// again (about 70 ms a key on a mid-range phone, 2026-12-27)
const FORMS = new Map();
function formsOf(label) {
  let f = FORMS.get(label);
  if (f === undefined) {
    if (FORMS.size > 60000) FORMS.clear();
    const lower = label.toLowerCase();
    f = { lower, folded: foldTown(lower) };
    FORMS.set(label, f);
  }
  return f;
}

function nameTier(label, name) {
  const { lower: l, folded: fl } = formsOf(label);
  if (l === name) return 0;
  if (l.startsWith(name)) return 1;
  const fn = formsOf(name).folded;
  if (!fn) return -1;
  if (fl === fn) return 0;
  if (fl.startsWith(fn)) return 1;
  return -1;
}

/**
 * The best match of one option over the query's readings: a tier (lower is
 * better; a reading that dropped a state-looking last word ranks after one
 * that took the query as typed) or -1.
 */
function matchTier(opt, reads) {
  let best = -1;
  for (const read of reads) {
    if (read.state && opt.state && opt.state !== read.state) continue;
    if (read.state && !opt.state && opt.kind !== 'place') continue;
    let t = -1;
    if (opt.kind === 'place') {
      const r = placeMatchRank(opt, read.name);
      if (r >= 0) t = opt.label.toLowerCase() === read.name ? 0 : r + 1;
    } else {
      t = nameTier(opt.kind === 'city' ? opt.city : opt.label, read.name);
    }
    if (t < 0) continue;
    if (!read.asTyped) t += 0.5;
    if (best < 0 || t < best) best = t;
  }
  return best;
}

/**
 * Area options matching `q`, best first: `{ cities, metros, places }` as
 * built by the app, `origin` ({ lat, lng }, the map's centre) or null.
 */
export function matchAreas(q, { cities = [], metros = [], places = [] } = {}, origin = null, limit = MAX_AREAS) {
  const reads = readAreaQuery(q);
  if (!reads.length || reads[0].name.length < 2) return [];
  const found = [];
  const consider = (opt) => {
    const tier = matchTier(opt, reads);
    if (tier < 0) return;
    const near = origin && Number.isFinite(opt.lat) && Number.isFinite(opt.lng)
      && milesBetween(origin.lat, origin.lng, opt.lat, opt.lng) <= NEAR_AREA_MILES;
    const weak = opt.kind === 'city' && opt.counted === false ? 1 : 0;
    found.push({ opt, tier, weak, near: near ? 0 : 1 });
  };
  for (const o of metros) consider({ ...o, kind: 'metro' });
  for (const o of cities) consider(o.kind ? o : { ...o, kind: 'city' });
  // A place that shares its name with a city (Destin) defers to the city
  let cityNames = null;
  for (const o of places) {
    if (!cityNames) cityNames = new Set(cities.map(c => String(c.city).toLowerCase()));
    if (cityNames.has(o.label.toLowerCase())) continue;
    consider({ ...o, kind: 'place' });
  }
  found.sort((a, b) =>
    a.tier - b.tier
    || a.weak - b.weak
    || a.near - b.near
    || KIND_ORDER[a.opt.kind] - KIND_ORDER[b.opt.kind]
    || (b.opt.n || 0) - (a.opt.n || 0)
    || a.opt.label.localeCompare(b.opt.label));
  return found.slice(0, limit).map(x => x.opt);
}

/**
 * Does `q` name this area outright ("dallas", "Dallas, TX", "south walton
 * (30a and nearby)")? Enter (a phone's Go key) then picks it.
 */
export function namesArea(q, opt) {
  if (!opt) return false;
  return readAreaQuery(q).some(read => {
    const name = opt.kind === 'city' ? String(opt.city).toLowerCase() : opt.label.toLowerCase();
    if (name !== read.name && (opt.kind !== 'city' || foldTown(name) !== foldTown(read.name))) return false;
    return !read.state || opt.state === read.state;
  });
}
