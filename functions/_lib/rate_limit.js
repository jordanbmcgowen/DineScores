/**
 * Per-client rate limiting for the public API and the MCP server.
 *
 * Two layers, both optional to configure:
 *   - a Workers Rate Limiting binding, if one is bound as env.API_RATE_LIMITER
 *     (shared across Cloudflare's network; see docs/public-api-and-mcp.md);
 *   - otherwise a fixed one-minute window per client in this isolate's
 *     memory, a client being its address, or for the contact form an IPv6
 *     sender's /64 (`clientKey`). Isolates are many and short-lived, so this is a brake on a
 *     runaway loop, not an exact quota. The edge cache already makes repeats
 *     cheap; this keeps a scraper from walking the database through misses.
 *
 * Limits per minute: PUBLIC_API_RATE_PER_MIN (default 60) for /api/v1 and
 * MCP_RATE_PER_MIN (default 300) for /mcp. The MCP default is higher because
 * ChatGPT's and Claude's connector traffic reaches us from a handful of their
 * own server addresses, shared by every one of their users.
 */

const WINDOW_MS = 60_000;
const MAX_TRACKED = 5000;
const windows = new Map(); // key -> { start, count }

/**
 * The network an IPv6 address belongs to: its first four groups (the /64).
 * One home or phone is handed a whole /64 and can pick any address in it, so
 * keyed on the full address one sender was an unlimited number of clients
 * (security scan, 2026-12-22). Returns null for anything that is not IPv6.
 */
export function ipv6Network(ip) {
  const s = String(ip || '').trim().toLowerCase().replace(/^\[|\]$/g, '').replace(/%.*$/, '');
  if (!s.includes(':') || !/^[0-9a-f:.]+$/.test(s)) return null;
  const halves = s.split('::');
  if (halves.length > 2) return null;
  const left = halves[0] ? halves[0].split(':') : [];
  const right = halves.length === 2 && halves[1] ? halves[1].split(':') : [];
  // An embedded IPv4 tail (::ffff:1.2.3.4) is two groups.
  const tail = right.length ? right : left;
  if (tail.length && tail[tail.length - 1].includes('.')) tail.splice(-1, 1, '0', '0');
  const missing = 8 - left.length - right.length;
  if (halves.length === 1 ? missing !== 0 : missing < 0) return null;
  const groups = [...left, ...Array(halves.length === 2 ? missing : 0).fill('0'), ...right];
  if (groups.length !== 8 || groups.some(g => !/^[0-9a-f]{1,4}$/.test(g))) return null;
  // ::ffff:a.b.c.d is an IPv4 sender: key it on the whole address.
  if (groups.slice(0, 5).every(g => /^0+$/.test(g)) && groups[5] === 'ffff') return null;
  return `${groups.slice(0, 4).map(g => g.replace(/^0+(?=.)/, '')).join(':')}::/64`;
}

/**
 * Who a request counts against: its address, or with `network` an IPv6
 * sender's /64. The contact form counts by network. The public API and the
 * MCP server count by address: ChatGPT's and Claude's connectors call from
 * a few shared server addresses for all their users, and one /64 of theirs
 * must not share one bucket (2026-12-22).
 */
export function clientKey(request, { network = false } = {}) {
  const ip = request.headers.get('cf-connecting-ip')
    || (request.headers.get('x-forwarded-for') || '').split(',')[0].trim();
  if (!ip) return 'unknown';
  return (network && ipv6Network(ip)) || ip;
}

/**
 * Returns null when the request may proceed, else { retryAfter } seconds.
 * `cost` counts one request as several: an MCP batch of tool calls is charged
 * one per call.
 */
export async function checkRateLimit(request, env, { scope, perMinute, cost = 1, network = false, now = Date.now() }) {
  const key = `${scope}:${clientKey(request, { network })}`;
  const n = Math.max(1, Math.floor(cost) || 1);
  if (env && env.API_RATE_LIMITER && typeof env.API_RATE_LIMITER.limit === 'function') {
    try {
      for (let i = 0; i < n; i += 1) {
        const { success } = await env.API_RATE_LIMITER.limit({ key });
        if (!success) return { retryAfter: 60 };
      }
      return null;
    } catch {
      // A binding failure must never take the API down; fall through.
    }
  }
  let w = windows.get(key);
  if (!w || now - w.start >= WINDOW_MS) {
    if (windows.size >= MAX_TRACKED) {
      for (const [k, v] of windows) if (now - v.start >= WINDOW_MS) windows.delete(k);
      if (windows.size >= MAX_TRACKED) windows.clear();
    }
    w = { start: now, count: 0 };
    windows.set(key, w);
  }
  w.count += n;
  if (w.count > perMinute) {
    return { retryAfter: Math.max(1, Math.ceil((w.start + WINDOW_MS - now) / 1000)) };
  }
  return null;
}

// Per-client counts of one UTC day, in this isolate's memory (a brake like
// the minute window, not an exact quota): day -> key -> count.
const days = new Map();

/**
 * Count one more for this client today and return today's count, this one
 * included. Nothing is kept past the day, and nothing leaves the isolate.
 */
export function countToday(request, scope, now = Date.now(), { network = true } = {}) {
  const day = new Date(now).toISOString().slice(0, 10);
  for (const d of days.keys()) if (d !== day) days.delete(d);
  let counts = days.get(day);
  if (!counts) days.set(day, counts = new Map());
  if (counts.size >= MAX_TRACKED) counts.clear();
  const key = `${scope}:${clientKey(request, { network })}`;
  const n = (counts.get(key) || 0) + 1;
  counts.set(key, n);
  return n;
}

export function limitFor(env, name, fallback) {
  const n = parseInt(env && env[name], 10);
  return Number.isFinite(n) && n > 0 ? n : fallback;
}

/** Test hook. */
export function resetRateLimits() {
  windows.clear();
  days.clear();
}
