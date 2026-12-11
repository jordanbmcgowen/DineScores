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
 * Responses carry X-Edge-Cache: HIT, MISS or STALE for checking from the
 * outside.
 *
 * staleIfError (restaurant pages and sitemaps): each stored response is also
 * kept as a "last good copy" for STALE_MAX_AGE, and when the handler answers
 * 5xx (every D1 retry failed) that copy is served instead. A 503 with
 * Retry-After is still a "Server error (5xx)" to Google: the 503s that
 * replaced Cloudflare's 500s on 2026-12-07 failed Search Console's
 * validation on 2026-12-10. A copy up to a week old beats an error page.
 *
 * The Cache API itself never turns a page into an error: a failing match
 * is a miss and a failing put is ignored.
 */
export const STALE_MAX_AGE = 7 * 86400;
const STALE_PARAM = '__stale';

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

export async function edgeCached(context, handler, { staleIfError = false } = {}) {
  const { request } = context;
  if (request.method !== 'GET' || typeof caches === 'undefined') {
    return handler(context);
  }
  const cache = caches.default;
  const url = new URL(request.url).toString();
  const key = new Request(url, { method: 'GET' });
  const hit = await cacheMatch(cache, key);
  if (hit) {
    const served = new Response(hit.body, hit);
    served.headers.set('X-Edge-Cache', 'HIT');
    return served;
  }
  let response = await handler(context);
  const cacheControl = response.headers.get('Cache-Control') || '';
  if (response.ok && /max-age=[1-9]/.test(cacheControl)) {
    response = new Response(response.body, response);
    response.headers.set('X-Edge-Cache', 'MISS');
    const writes = [cachePut(cache, key, response.clone())];
    if (staleIfError) {
      const copy = response.clone();
      const lastGood = new Response(copy.body, copy);
      lastGood.headers.set('Cache-Control', `public, max-age=${STALE_MAX_AGE}`);
      writes.push(cachePut(cache, staleKey(url), lastGood));
    }
    const stored = Promise.all(writes);
    if (typeof context.waitUntil === 'function') context.waitUntil(stored);
    else await stored;
  } else if (staleIfError && response.status >= 500) {
    const old = await cacheMatch(cache, staleKey(url));
    if (old) {
      const served = new Response(old.body, old);
      served.headers.set('X-Edge-Cache', 'STALE');
      served.headers.set('Cache-Control', 'no-store');
      return served;
    }
  }
  return response;
}

/**
 * Waits between tries of a D1 read, in milliseconds: four tries over about
 * four seconds. D1 runs one query at a time, so a read queued behind a
 * multi-second scan (a whole-table COUNT, a map-cells rebuild) fails, and a
 * single retry 250 ms later failed too: 144 restaurant pages answered 503 in
 * four hours on 2026-12-11, and Google's 5xx check failed on Dec 7 the same
 * way. Exported so a test can shorten them.
 */
export const DB_RETRY_WAITS_MS = [300, 1000, 3000];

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
      return await read();
    } catch (error) {
      if (attempt >= waits.length || PERMANENT_DB_ERROR_RE.test(String(error))) throw error;
      await new Promise(resolve => setTimeout(resolve, waits[attempt]));
    }
  }
}

export function dbUnavailable() {
  return jsonResponse(
    { error: 'database_unavailable' },
    { status: 503, maxAge: 0 }
  );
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
