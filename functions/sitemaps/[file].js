/**
 * GET /sitemaps/restaurants-<hh>.xml — every restaurant page whose id starts
 * with the two hex digits <hh>. Ids are hashes, so the 256 shards split the
 * database evenly (~2,900 each at 736k restaurants; room to grow sixteen-fold
 * under the sitemap protocol's 50,000 URLs). Listed by /sitemap.xml (built by
 * scripts/seo/build_seo.mjs). One primary-key range scan per shard, edge
 * cached for a day.
 *
 * Until 2026-12-07 there were 16 one-digit shards; at 736k restaurants each
 * held ~46,850 of its 50,000 URLs, and the 50,000-row LIMIT would soon have
 * dropped the highest ids of every shard without a word. The
 * one-digit form still answers (capped) for crawlers that remember it.
 * Since 2026-12-18 a thin page (one score, no finding, no second visit) is
 * left out, as its page carries noindex.
 */
import { edgeCached, retryRead, readDb } from '../api/_utils.js';
import { SITE, esc, restaurantPath } from '../_lib/seo.js';
import { thinSql } from '../_lib/thin_pages.js';
import { closuresSitemap, readCityCounts, sinceDate, stateCities } from '../_lib/closures.js';

const MAX_AGE = 86400;
const MAX_URLS = 50000;

export const onRequestGet = context => edgeCached(context, handleGet, { staleIfError: true, params: [] });

/** The exclusive upper bound of a hex prefix's id range: 'a' -> 'b', '0f' -> '10', 'ff' -> 'g'. */
export function shardEnd(prefix) {
  const next = parseInt(prefix, 16) + 1;
  return next >= 16 ** prefix.length ? 'g' : next.toString(16).padStart(prefix.length, '0');
}

const unavailable = () => new Response('Unavailable', { status: 503, headers: { 'Retry-After': '3600' } });

export async function handleGet({ params, env, request }) {
  if (String(params.file || '') === 'closures.xml') return closuresMap(env, request);
  const m = String(params.file || '').match(/^restaurants-([0-9a-f]{1,2})\.xml$/);
  if (!m) return new Response('Not found', { status: 404 });
  if (!env.DB) return unavailable();

  const lo = m[1];
  const hi = shardEnd(lo);
  const db = readDb(env);
  // Thin pages (one score, nothing else) carry noindex and stay out of the
  // sitemaps (functions/_lib/thin_pages.js).
  const thin = thinSql();
  const read = () => db.prepare(
    `SELECT r.id AS id, r.name AS name, r.inspection_date AS inspection_date FROM restaurants r
      WHERE r.id >= ? AND r.id < ?${thin ? ` AND NOT (${thin.sql})` : ''} ORDER BY r.id LIMIT ${MAX_URLS}`
  ).bind(lo, hi, ...(thin ? thin.args : [])).all();
  let results;
  try {
    ({ results } = await retryRead(read));
  } catch {
    return unavailable();
  }

  return new Response(renderSitemap(results || []), {
    headers: {
      'Content-Type': 'application/xml; charset=utf-8',
      'Cache-Control': `public, max-age=${MAX_AGE}`,
    },
  });
}

export function renderSitemap(rows) {
  const urls = rows
    .filter(r => r.id && r.name)
    .map(r => {
      const lastmod = /^\d{4}-\d{2}-\d{2}$/.test(r.inspection_date || '') ? `<lastmod>${r.inspection_date}</lastmod>` : '';
      return `<url><loc>${esc(SITE + restaurantPath(r.id, r.name))}</loc>${lastmod}</url>`;
    });
  return `<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n${urls.join('\n')}\n</urlset>\n`;
}

/**
 * GET /sitemaps/closures.xml: the closures pages (functions/_lib/closures.js)
 * with enough on them to be indexed: the country page, each state and each
 * city with a page. One grouped read of the small recent_lows table.
 */
async function closuresMap(env, request) {
  if (!env.DB) return unavailable();
  const now = new Date();
  let counts;
  try {
    counts = await retryRead(() => readCityCounts(readDb(env), sinceDate(now)));
  } catch {
    return unavailable();
  }
  const cities = {};
  await Promise.all([...new Set(counts.map(r => String(r.state).toUpperCase()))].map(async st => {
    cities[st] = (await stateCities(env, request, st)) || {};
  }));
  return new Response(closuresSitemap(counts, cities, now.toISOString().slice(0, 10)), {
    headers: {
      'Content-Type': 'application/xml; charset=utf-8',
      'Cache-Control': 'public, max-age=21600',
    },
  });
}
