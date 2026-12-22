// What the map was showing, kept in this browser tab (sessionStorage), so
// going back to the map (a reload, Back from another page, Safari putting
// the tab to sleep) lands where the user left it instead of the default
// view (owner, 2026-12-14). Nothing here leaves the browser.
//
// Pure helpers: the storage is passed in, so `node tests/test_map_session.mjs`
// can run them without a browser.

export const MAP_SESSION_KEY = 'ds-map-view';
// Older than this, the user has moved on: start fresh (and on their location)
export const MAP_SESSION_TTL_MS = 30 * 60 * 1000;

const GRADES = new Set(['A', 'B', 'C', 'F']);
// 'distance' is left out: it needs a location fix, and it comes back on its
// own when the fix lands (unless the user picked another order)
const SORTS = new Set(['date-desc', 'score-asc', 'score-desc', 'name-asc']);

const str = (v, max = 120) => (typeof v === 'string' && v.length > 0 && v.length <= max ? v : null);
const num = (v, lo, hi) => (typeof v === 'number' && Number.isFinite(v) && v >= lo && v <= hi ? v : null);

/** A clean copy of a stored session, or null when it is unusable or stale. */
export function sanitizeMapSession(raw, now = Date.now()) {
  if (!raw || typeof raw !== 'object' || raw.v !== 1) return null;
  const t = num(raw.t, 0, Number.MAX_SAFE_INTEGER);
  if (t == null || now - t > MAP_SESSION_TTL_MS || t - now > 60 * 1000) return null;
  const lng = num(raw.center?.[0], -180, 180);
  const lat = num(raw.center?.[1], -85, 85);
  const zoom = num(raw.zoom, 0, 22);
  if (lng == null || lat == null || zoom == null) return null;
  const grades = Array.isArray(raw.grades) ? [...new Set(raw.grades.filter(g => GRADES.has(g)))] : [];
  // An `issues` list saved before the issue chips were removed (2026-12-22)
  // is ignored: nothing on the map reads it any more.
  const a = raw.area && typeof raw.area === 'object' ? raw.area : {};
  const area = {
    city: str(a.city),
    state: str(a.state, 4),
    metro: str(a.metro),
    place: str(a.place, 60),
  };
  const report = typeof raw.report === 'string' && /^[a-f0-9]{16}$/.test(raw.report) ? raw.report : null;
  return {
    v: 1,
    t,
    center: [lng, lat],
    zoom,
    grades,
    area,
    sort: SORTS.has(raw.sort) ? raw.sort : null,
    sortTouched: raw.sortTouched === true,
    q: str(raw.q, 100) || '',
    report,
  };
}

/** The tab's saved map view, or null (none, stale, unreadable, storage blocked). */
export function readMapSession(storage, now = Date.now()) {
  try {
    const text = storage?.getItem(MAP_SESSION_KEY);
    if (!text) return null;
    return sanitizeMapSession(JSON.parse(text), now);
  } catch {
    return null;
  }
}

/** Save the map view; a view that does not sanitize is not written. */
export function writeMapSession(storage, state, now = Date.now()) {
  const clean = sanitizeMapSession({ ...state, v: 1, t: now }, now);
  if (!clean) return false;
  try {
    storage?.setItem(MAP_SESSION_KEY, JSON.stringify(clean));
    return true;
  } catch {
    return false; // storage full or blocked (private mode): nothing to restore later
  }
}

/** The restaurant id of a `#r/<id>` report link, else null. */
export function reportIdFromHash(hash) {
  const m = /^#r\/([a-f0-9]{16})$/.exec(hash || '');
  return m ? m[1] : null;
}

// The zoom a "See nearby on the map" link opens at: street level, about
// 390 m across on a phone (the phone open's PHONE_LOCATE_ZOOM, 2026-12-22),
// so the place and its neighbours show with their letters and names.
export const NEAR_ZOOM = 16;

/**
 * A restaurant page's "See nearby on the map" link, `#near/<id>/<lat>,<lng>`
 * (the place's own public position; the map opens there, its pin marked,
 * the card closed), else null. The position is optional: `#near/<id>` waits
 * for the record to load. Read once on load and then cleared from the
 * address bar, so a reload or Back does not open it again.
 */
export function nearFromHash(hash) {
  const m = /^#near\/([a-f0-9]{16})(?:\/(-?\d{1,2}(?:\.\d{1,7})?),(-?\d{1,3}(?:\.\d{1,7})?))?$/.exec(hash || '');
  if (!m) return null;
  const lat = m[2] === undefined ? null : Number(m[2]);
  const lng = m[3] === undefined ? null : Number(m[3]);
  const placed = lat !== null && lng !== null && Math.abs(lat) <= 85 && Math.abs(lng) <= 180
    && !(lat === 0 && lng === 0);
  return { id: m[1], lat: placed ? lat : null, lng: placed ? lng : null };
}

/** The `#near/...` link for a record with a position, else null. */
export function nearHash(id, lat, lng) {
  if (!/^[a-f0-9]{16}$/.test(id || '')) return null;
  const ok = Number.isFinite(lat) && Number.isFinite(lng) && Math.abs(lat) <= 85 && Math.abs(lng) <= 180
    && !(lat === 0 && lng === 0);
  return ok ? `#near/${id}/${Number(lat.toFixed(6))},${Number(lng.toFixed(6))}` : null;
}
