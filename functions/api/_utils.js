/**
 * Shared helpers for DineScores API functions (Cloudflare Pages Functions + D1).
 */

export function jsonResponse(data, { status = 200, maxAge = 3600 } = {}) {
  return new Response(JSON.stringify(data), {
    status,
    headers: {
      'Content-Type': 'application/json; charset=utf-8',
      // Data refreshes weekly; browsers and the edge cache (see edgeCached)
      // may keep API responses for an hour.
      'Cache-Control': `public, max-age=${maxAge}`,
      'Access-Control-Allow-Origin': '*',
    },
  });
}

/**
 * Serve a GET from Cloudflare's edge cache when possible; otherwise run the
 * handler and store its response for repeat requests.
 *
 * Pages Functions responses are NOT cached by the CDN on their own: the
 * Cache-Control header only reaches browsers and the edge reports DYNAMIC.
 * So every visitor's whole-database sync (ten 30k-row pages) and cities
 * index (a scan of every restaurant) went to D1, roughly 560k rows read per
 * visit, which is what exhausted the free plan's daily read quota. The Cache
 * API keeps the response in the datacenter that served it for the max-age
 * jsonResponse already sets (an hour; data changes weekly).
 *
 * Only successful responses with a positive max-age are stored, so a 503
 * while D1 is down or a 400 for a bad query never gets pinned for an hour.
 * Responses carry X-Edge-Cache: HIT, MISS, SHARED or STALE for checking from
 * the outside.
 *
 * Built for a traffic spike (2026-12-15, docs/traffic-spike-runbook.md):
 *
 * - The cache key ignores ad-click and analytics tags (utm_*, fbclid,
 *   gclid ...; `cacheKeyUrl`) and the order of the query string. A link
 *   shared on Facebook or in a newsletter arrives with a different fbclid per
 *   visitor, and each one was a miss that went to D1. The handler still sees
 *   the request as sent.
 * - Requests for one key that arrive while its first copy is being built
 *   wait for that build instead of each asking D1 (X-Edge-Cache: SHARED).
 *   Only within one isolate, and a waiter that hears nothing in
 *   COALESCE_WAIT_MS builds its own.
 * - A handler that throws answers 503 with Retry-After instead of
 *   Cloudflare's error page (`guarded`).
 * - staleIfError is on by default: each stored response is also kept as a
 *   "last good copy" for STALE_MAX_AGE, and when the handler answers 5xx
 *   (D1 down or overloaded) that copy is served instead. A 503 with
 *   Retry-After is still a "Server error (5xx)" to Google: the 503s that
 *   replaced Cloudflare's 500s on 2026-12-07 failed Search Console's
 *   validation on 2026-12-10. A copy up to a week old beats an error page.
 *
 * The Cache API itself never turns a page into an error: a failing match
 * is a miss and a failing put is ignored.
 */
export const STALE_MAX_AGE = 7 * 86400;
const STALE_PARAM = '__stale';
export const COALESCE_WAIT_MS = 15000;

// Tags ad networks, mail tools and analytics add to a shared link. None of
// them changes what a page or API answer holds.
const TRACKING_PARAM_RE =
  /^(?:utm_.*|fbclid|gclid|gbraid|wbraid|dclid|msclkid|ttclid|twclid|igshid|igsh|mc_cid|mc_eid|li_fat_id|yclid|_hsenc|_hsmi|srsltid|_ga|_gl)$/i;

/**
 * The URL a request is cached under: tracking tags dropped, params sorted.
 * With `params` (the query parameters the route reads), every other
 * parameter is dropped too: until 2026-12-22 any made-up one (`?x=1`, `?x=2`
 * ...) was a new key and a fresh read of D1, so anyone could send a sitemap
 * shard's 50,000-row read or a restaurant page's six reads as often as they
 * liked (security scan). The handler still sees the URL as sent, and ignores
 * what it does not read, so the copy stored under the shorter key is the
 * same answer.
 */
export function cacheKeyUrl(url, params = null) {
  const u = new URL(url);
  const keep = params ? new Set(params) : null;
  for (const name of [...new Set(u.searchParams.keys())]) {
    if (TRACKING_PARAM_RE.test(name) || (keep && !keep.has(name))) u.searchParams.delete(name);
  }
  u.searchParams.sort();
  u.hash = '';
  return u.toString();
}

function staleKey(url) {
  const u = new URL(url);
  u.searchParams.set(STALE_PARAM, '1');
  return new Request(u.toString(), { method: 'GET' });
}

async function cachePut(cache, key, response) {
  try {
    await cache.put(key, response);
  } catch {
    // a cache that can't store is a miss next time, never an error now
  }
}

async function cacheMatch(cache, key) {
  try {
    return (await cache.match(key)) || null;
  } catch {
    return null;
  }
}

const NULL_BODY_STATUSES = new Set([101, 204, 205, 304]);

// A response held as plain bytes, so every waiter gets a Response of its own
// (a body can be read once, and is tied to the request that made it).
async function toSnapshot(response, headerChanges = {}) {
  const headers = new Headers(response.headers);
  for (const [name, value] of Object.entries(headerChanges)) headers.set(name, value);
  const body = NULL_BODY_STATUSES.has(response.status) ? null : await response.arrayBuffer();
  return { status: response.status, statusText: response.statusText, headers: [...headers], body };
}

function fromSnapshot(snap, edgeTag) {
  const headers = new Headers(snap.headers);
  if (edgeTag) headers.set('X-Edge-Cache', edgeTag);
  return new Response(snap.body === null ? null : snap.body.slice(0), {
    status: snap.status, statusText: snap.statusText, headers,
  });
}

function wantsHtml(request) {
  return /text\/html/i.test(request.headers.get('Accept') || '');
}

/**
 * Run a handler; if it throws, answer 503 with Retry-After (HTML for a
 * browser, JSON for the API) instead of Cloudflare's error 1101 page. Only
 * the error's first line is logged, never the request.
 */
export async function guarded(context, handler) {
  try {
    return await handler(context);
  } catch (error) {
    logFailure(error);
    return busyResponse(context.request);
  }
}

function logFailure(error) {
  console.error('handler failed:', String(error && error.message || error).split('\n')[0].slice(0, 200));
}

/** A 503 that says "try again shortly", in the form the client asked for. */
export function busyResponse(request) {
  const headers = { 'Cache-Control': 'no-store', 'Retry-After': '30' };
  if (wantsHtml(request)) {
    return new Response(
      '<!doctype html><meta charset="utf-8"><title>Busy</title>' +
      '<p>DineScores is very busy right now. Please try again in a minute.</p>',
      { status: 503, headers: { ...headers, 'Content-Type': 'text/html; charset=utf-8' } });
  }
  return new Response(JSON.stringify({ error: 'temporarily_unavailable' }), {
    status: 503,
    headers: { ...headers, 'Content-Type': 'application/json; charset=utf-8', 'Access-Control-Allow-Origin': '*' },
  });
}

// render() never rejects: a body that fails to read is a busy answer too.
function safeRender(context, handler, cache, key, url, staleIfError) {
  return render(context, handler, cache, key, url, staleIfError).catch(async error => {
    logFailure(error);
    return { snap: await toSnapshot(busyResponse(context.request)), tag: null };
  });
}

// Builds in progress in this isolate, by cache key: a promise of
// { snap, tag }. Never rejects (guarded answers every error).
const inflight = new Map();

async function render(context, handler, cache, key, url, staleIfError) {
  const response = await guarded(context, handler);
  const cacheControl = response.headers.get('Cache-Control') || '';
  if (response.ok && /max-age=[1-9]/.test(cacheControl)) {
    const snap = await toSnapshot(response, { 'X-Edge-Cache': 'MISS' });
    const writes = [cachePut(cache, key, fromSnapshot(snap))];
    if (staleIfError) {
      const lastGood = fromSnapshot(snap);
      lastGood.headers.set('Cache-Control', `public, max-age=${STALE_MAX_AGE}`);
      writes.push(cachePut(cache, staleKey(url), lastGood));
    }
    const stored = Promise.all(writes);
    if (typeof context.waitUntil === 'function') context.waitUntil(stored);
    else await stored;
    return { snap, tag: 'MISS' };
  }
  if (staleIfError && response.status >= 500) {
    const old = await cacheMatch(cache, staleKey(url));
    if (old) return { snap: await toSnapshot(old, { 'Cache-Control': 'no-store' }), tag: 'STALE' };
  }
  return { snap: await toSnapshot(response), tag: null };
}

export async function edgeCached(context, handler, { staleIfError = true, coalesceWaitMs = COALESCE_WAIT_MS, params = null } = {}) {
  const { request } = context;
  if (request.method !== 'GET' || typeof caches === 'undefined') {
    return guarded(context, handler);
  }
  const cache = caches.default;
  const url = cacheKeyUrl(request.url, params);
  const key = new Request(url, { method: 'GET' });
  const hit = await cacheMatch(cache, key);
  if (hit) {
    const served = new Response(hit.body, hit);
    served.headers.set('X-Edge-Cache', 'HIT');
    return served;
  }
  const pending = inflight.get(url);
  if (pending) {
    let timer;
    const timeout = new Promise(resolve => { timer = setTimeout(() => resolve(null), coalesceWaitMs); });
    const shared = await Promise.race([pending, timeout]);
    clearTimeout(timer);
    if (shared) return fromSnapshot(shared.snap, shared.tag === 'MISS' ? 'SHARED' : shared.tag);
    // the first build is stuck: build our own, uncoalesced
    const own = await safeRender(context, handler, cache, key, url, staleIfError);
    return fromSnapshot(own.snap, own.tag);
  }
  const build = safeRender(context, handler, cache, key, url, staleIfError)
    .finally(() => { if (inflight.get(url) === build) inflight.delete(url); });
  inflight.set(url, build);
  // Keep building if this visitor leaves: others may be waiting on it.
  if (typeof context.waitUntil === 'function') context.waitUntil(build);
  const { snap, tag } = await build;
  return fromSnapshot(snap, tag);
}

/**
 * The D1 binding for reads: a Sessions API session that may be answered by
 * a read replica (`first-unconstrained`), once read replication is turned on
 * for the database (D1 > database > Settings). Until then it reads the
 * primary exactly as env.DB does. Never use it for writes (contact.js keeps
 * env.DB). Falls back to env.DB where the binding has no sessions (tests).
 */
export function readDb(env) {
  const db = env && env.DB;
  if (db && typeof db.withSession === 'function') {
    try {
      return db.withSession('first-unconstrained');
    } catch {
      return db;
    }
  }
  return db;
}

// Waits before the second and third try of a restaurant card's reads
// (/api/restaurants/:id, /history, /followups). Shorter than a page's: the
// card waits on them, and it tries again itself (src/api.js).
export const CARD_DB_RETRY_WAITS_MS = [250, 1000];

/**
 * A read the restaurant card needs, tried again when D1 fails it: the tries
 * before the last go through a replica session (readDb), the last through
 * the primary binding (env.DB), so a replica that keeps failing is not the
 * only way in. `read` takes the database to read from. On 2026-12-18 all
 * three of one card's reads answered 503 at once (T Bar M Racquet Club,
 * Dallas: an A with "No history available" and no findings); they read
 * fine a minute later.
 */
export function readCardDb(env, read, waits = CARD_DB_RETRY_WAITS_MS) {
  return retryRead(attempt => read(attempt < waits.length ? readDb(env) : env.DB), waits);
}

/**
 * Waits between tries of a D1 read, in milliseconds: five tries over about
 * nine seconds. D1 runs one query at a time, so a read queued behind a
 * multi-second scan (a whole-table COUNT, a map-cells rebuild) fails, and a
 * single retry 250 ms later failed too: 144 restaurant pages answered 503 in
 * four hours on 2026-12-11, and Google's 5xx check failed on Dec 7 the same
 * way. Since 2026-12-18 refreshes write in small requests
 * (scripts/d1_apply.py), and the longest thing a read waits behind is one
 * rebuild statement, the map cells' 5 s: the last wait outlasts it.
 * Exported so a test can shorten them.
 */
export const DB_RETRY_WAITS_MS = [300, 1000, 3000, 5000];

// Errors no wait will fix: a missing table or column, a malformed statement.
const PERMANENT_DB_ERROR_RE = /no such (?:table|column)|syntax error/i;

/**
 * Run a D1 read; on an error wait and try again, once per entry of `waits`
 * (the last error throws). D1 drops the odd query ("Network connection
 * lost") and fails reads queued behind a long one, and an uncaught error
 * answers Cloudflare's 500, which crawlers count against a page. A missing
 * table or column throws at once, so a fallback for it is not delayed.
 */
export async function retryRead(read, waits = DB_RETRY_WAITS_MS) {
  for (let attempt = 0; ; attempt++) {
    try {
      return await read(attempt);
    } catch (error) {
      if (attempt >= waits.length || PERMANENT_DB_ERROR_RE.test(String(error))) throw error;
      await new Promise(resolve => setTimeout(resolve, waits[attempt]));
    }
  }
}

export function dbUnavailable() {
  const response = jsonResponse(
    { error: 'database_unavailable' },
    { status: 503, maxAge: 0 }
  );
  response.headers.set('Cache-Control', 'no-store');
  response.headers.set('Retry-After', '30');
  return response;
}

function parseJson(text, fallback) {
  if (!text) return fallback;
  try {
    return JSON.parse(text);
  } catch {
    return fallback;
  }
}

/**
 * Shape a D1 restaurants row into the compact record format used by
 * data.js / the frontend (same field names, so components are agnostic
 * about which source a record came from).
 */
export function toCompactRecord(row) {
  return {
    i: row.id,
    n: row.name,
    a: row.address,
    c: row.city,
    s: row.state,
    z: row.zip,
    lt: row.lat,
    ln: row.lng,
    m: row.metro,
    d: row.inspection_date,
    os: row.original_score,
    rs: row.risk_score,
    ws: row.weighted_score,
    vg: row.vetted_grade,
    inf: parseJson(row.infractions, []),
    vs: parseJson(row.summaries, []),
    ic: row.inspection_count,
    src: row.source,
    url: row.source_url,
    // A school's, hospital's or care home's kitchen (src/facilityKind.js);
    // absent for restaurants, so the payload does not grow.
    k: row.kind || undefined,
  };
}

/**
 * Lite variant for bulk transfers (whole-city loads): everything the map,
 * cards, and filters need, but WITHOUT the violation summaries — by far the
 * heaviest field. Records deliberately omit the `vs` key entirely (rather
 * than sending vs: []) so the client can tell "not loaded yet" apart from
 * "genuinely no violations" and fetch the detail record before display.
 */
export function toLiteRecord(row) {
  return {
    i: row.id,
    n: row.name,
    a: row.address,
    c: row.city,
    s: row.state,
    z: row.zip,
    lt: row.lat,
    ln: row.lng,
    m: row.metro,
    d: row.inspection_date,
    os: row.original_score,
    rs: row.risk_score,
    ws: row.weighted_score,
    vg: row.vetted_grade,
    inf: parseJson(row.infractions, []),
    ic: row.inspection_count,
    src: row.source,
    url: row.source_url,
    // A school's, hospital's or care home's kitchen (src/facilityKind.js);
    // absent for restaurants, so the payload does not grow.
    k: row.kind || undefined,
  };
}

export const LITE_COLUMNS =
  'id,name,address,city,state,zip,lat,lng,metro,inspection_date,' +
  'original_score,risk_score,weighted_score,vetted_grade,infractions,' +
  'inspection_count,source,source_url,kind';

export { parseJson };
