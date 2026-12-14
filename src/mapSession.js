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
  const issues = Array.isArray(raw.issues)
    ? [...new Set(raw.issues.map(x => str(x, 40)).filter(Boolean))].slice(0, 12) : [];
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
    issues,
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
