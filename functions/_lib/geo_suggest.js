/**
 * Address suggestions as people type, and the town at a point, for the area
 * alert form (functions/_lib/alerts_ui.js; owner, 2026-12-22: the address
 * should autofill "like most modern websites", and a button should use the
 * phone's or computer's location).
 *
 * Suggestions come from Photon (photon.komoot.io), komoot's free search over
 * OpenStreetMap, asked by this site's server (functions/api/geo/suggest.js),
 * so the visitor's own address and IP never reach it, only the text typed
 * and a rough region: Cloudflare's guess at the visitor's place from the IP,
 * rounded to a whole degree (about 100 km), so nearby matches come first.
 * US results only. Nothing is stored. The town at a point
 * (functions/api/geo/where.js, and the area signup with a location) is the
 * Census Bureau's, the geocoder that already places a typed address.
 * Pure apart from the functions that fetch; tests/test_geo_suggest.mjs.
 */
import { normalizeState } from './public_api.js';

export const PHOTON_URL = 'https://photon.komoot.io/api/';
export const CENSUS_COORDINATES = 'https://geocoding.geo.census.gov/geocoder/geographies/coordinates';
export const SUGGEST_MIN_CHARS = 3;
export const SUGGEST_MAX_CHARS = 120;
export const SUGGEST_LIMIT = 5;
// What Photon is asked for: more than shown, since non-US rows are dropped.
const PHOTON_LIMIT = 10;
// Photon's bbox: minLon,minLat,maxLon,maxLat, the 50 states with a margin.
const US_BBOX = '-179.9,18.5,-66.5,71.6';
const UA = 'DineScores/1.0 (+https://dinescores.com)';

// The 48 states, Hawaii and Alaska (the boxes of src/grading.js).
const US_BOXES = [
  [24.3, 49.5, -125.5, -66.5],
  [18.8, 22.35, -160.4, -154.7],
  [51.2, 71.5, -180, -129.9],
];

export function inUS(lat, lng) {
  const y = Number(lat), x = Number(lng);
  if (!Number.isFinite(y) || !Number.isFinite(x)) return false;
  return US_BOXES.some(([s, n, w, e]) => y >= s && y <= n && x >= w && x <= e);
}

/** The text as the form sends it and the cache keys it: spaces collapsed, lower case, cut. */
export function normalizeQuery(q) {
  return String(q || '').replace(/\s+/g, ' ').trim().toLowerCase().slice(0, SUGGEST_MAX_CHARS);
}

// A house number typed first: '1500 marilla' -> '1500'.
const TYPED_NUMBER_RE = /^(\d{1,6}[a-z]?)(?:-\d+)?\s+\S/i;
const KEEP_TYPES = new Set(['house', 'street', 'city', 'district', 'locality', 'other']);
const round4 = x => Math.round(Number(x) * 10000) / 10000;

/**
 * Photon's features as suggestions: { label, lat, lng } when the point is the
 * label's, { label } when it is only the street's (a house number typed on a
 * street OpenStreetMap has no numbers for: the server then places the label
 * with the Census geocoder). At most SUGGEST_LIMIT, no repeats.
 */
export function toSuggestions(features, typed = '') {
  const number = (String(typed).match(TYPED_NUMBER_RE) || [])[1] || '';
  const out = [];
  const seen = new Set();
  for (const f of Array.isArray(features) ? features : []) {
    const p = (f && f.properties) || {};
    const [lng, lat] = (f && f.geometry && f.geometry.coordinates) || [];
    if (String(p.countrycode || '').toUpperCase() !== 'US') continue;
    if (!KEEP_TYPES.has(p.type) || !inUS(lat, lng)) continue;
    const st = normalizeState(p.state);
    if (!st) continue;
    let line = '';
    let town = p.city || p.county || '';
    let exact = true;
    let zip = '';
    if (p.type === 'city') {
      line = '';
      town = p.name || town;
    } else if (p.type === 'district' || p.type === 'locality') {
      line = p.name || '';
    } else if (p.type === 'street') {
      line = p.name || '';
      if (number && line) { line = `${number} ${line}`; exact = false; }
    } else {
      // a house, or a named place (a shop, a park) at one
      const street = p.housenumber && p.street ? `${p.housenumber} ${p.street}` : (p.street || '');
      line = [p.name && p.name !== street ? p.name : '', street].filter(Boolean).join(', ');
      if (p.housenumber) zip = /^\d{5}$/.test(String(p.postcode || '')) ? String(p.postcode) : '';
    }
    if (!town && !line) continue;
    const label = [line, town, `${st}${zip ? ` ${zip}` : ''}`].filter(Boolean).join(', ');
    // a street with the typed number repeats a house already listed: the ZIP is all that differs
    const key = label.toLowerCase().replace(/ \d{5}$/, '');
    if (seen.has(key)) continue;
    seen.add(key);
    out.push(exact ? { label, lat: round4(lat), lng: round4(lng) } : { label });
    if (out.length >= SUGGEST_LIMIT) break;
  }
  return out;
}

/**
 * Photon's suggestions for the text, near `bias` ([lat, lng]) when given:
 * { suggestions, upstream } where upstream is Photon's HTTP status, or
 * 'error' when it did not answer. Asked twice at most (a busy answer or a
 * dropped connection is tried again after a moment); [] on any failure.
 */
export async function suggestAddresses(q, bias = null, fetchImpl = fetch, { retryMs = 250 } = {}) {
  const text = normalizeQuery(q);
  if (text.length < SUGGEST_MIN_CHARS) return { suggestions: [], upstream: 'skipped' };
  const params = new URLSearchParams({ q: text, limit: String(PHOTON_LIMIT), lang: 'en', bbox: US_BBOX });
  if (bias && inUS(bias[0], bias[1])) {
    params.set('lat', String(bias[0]));
    params.set('lon', String(bias[1]));
    // a region about 100 km across, and the words still count for most
    params.set('zoom', '9');
    params.set('location_bias_scale', '0.5');
  }
  let upstream = 'error';
  for (let attempt = 0; attempt < 2; attempt += 1) {
    if (attempt) await new Promise(r => setTimeout(r, retryMs));
    try {
      const init = { headers: { 'User-Agent': UA, Accept: 'application/json' } };
      if (typeof AbortSignal !== 'undefined' && AbortSignal.timeout) init.signal = AbortSignal.timeout(4000);
      const res = await fetchImpl(`${PHOTON_URL}?${params}`, init);
      upstream = res.status;
      if (res.ok) {
        const data = await res.json();
        return { suggestions: toSuggestions(data && data.features, text), upstream };
      }
      if (res.status !== 429 && res.status < 500) break;
    } catch {
      upstream = 'error';
    }
  }
  return { suggestions: [], upstream };
}

/** 'Dallas, TX' from the Census answer's geographies; '' when it names none. */
export function townFromGeographies(geo = {}) {
  const first = name => (Array.isArray(geo[name]) && geo[name][0]) || null;
  const state = first('States');
  const st = state && /^[A-Z]{2}$/.test(state.STUSAB || '') ? state.STUSAB : '';
  const place = first('Incorporated Places') || first('Census Designated Places');
  const county = first('Counties');
  const town = (place && (place.BASENAME || place.NAME)) || (county && county.NAME) || '';
  if (!town) return '';
  return st ? `${town}, ${st}` : town;
}

/** The town at a point from the Census Bureau, 'Dallas, TX'; '' on any failure or outside the US. */
export async function townAt(lat, lng, fetchImpl = fetch) {
  if (!inUS(lat, lng)) return '';
  const params = new URLSearchParams({
    x: String(lng), y: String(lat), benchmark: 'Public_AR_Current', vintage: 'Current_Current',
    layers: 'Incorporated Places,Census Designated Places,Counties,States', format: 'json',
  });
  try {
    const init = { cf: { cacheTtl: 86400 * 30, cacheEverything: true } };
    if (typeof AbortSignal !== 'undefined' && AbortSignal.timeout) init.signal = AbortSignal.timeout(8000);
    const res = await fetchImpl(`${CENSUS_COORDINATES}?${params}`, init);
    if (!res.ok) return '';
    const data = await res.json();
    return townFromGeographies(data && data.result && data.result.geographies);
  } catch {
    return '';
  }
}
