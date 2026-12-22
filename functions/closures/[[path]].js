/**
 * GET /closures/, /closures/<st>/ and /closures/<st>/<city-slug>/: the
 * restaurants closed or graded C or F in the last month, for the country, a
 * state or a city (functions/_lib/closures.js has the page and the rules).
 *
 * Edge cached for three hours like the other pages (edgeCached, a last good
 * copy served when D1 fails). Each miss reads recent_lows through its own
 * indexes and joins at most CITY_ROWS rows to their inspection and
 * restaurant by primary key; the country and state pages group the small
 * table. A city page exists for the cities the built site has a page for
 * (the state's cities.json), so every closures page links a city page.
 */
import { edgeCached, retryRead, readDb } from '../api/_utils.js';
import { STATE_NAMES, esc, renderPage, withAnalytics } from '../_lib/seo.js';
import {
  buildEntries, closuresPath, readCityCounts, readCityLows, readLatestFails, readReopenings,
  renderCityPage, renderHubPage, renderStatePage, sinceDate, stateCities,
} from '../_lib/closures.js';

const MAX_AGE = 10800;

export const onRequestGet = context => edgeCached(context, handleGet, { staleIfError: true, params: [] });

function html(body, status = 200, maxAge = MAX_AGE) {
  return new Response(body, {
    status,
    headers: {
      'Content-Type': 'text/html; charset=utf-8',
      'Cache-Control': maxAge > 0 ? `public, max-age=${maxAge}` : 'no-store',
    },
  });
}

function unavailable() {
  const res = html('<!DOCTYPE html><title>DineScores</title><p>Temporarily unavailable. Please try again shortly.</p>', 503, 0);
  res.headers.set('Retry-After', '300');
  return res;
}

function notFound(message) {
  return html(renderPage({
    title: 'Page not found | DineScores',
    description: message,
    path: '/closures/',
    noindex: true,
    body: `<h1>Page not found</h1><p>${esc(message)}</p><p><a href="/closures/">Restaurant closures across the US</a> or <a href="/inspections/">browse by state and city</a>.</p>`,
  }), 404, 0);
}

async function citiesFor(env, request, states) {
  const out = {};
  await Promise.all([...new Set(states)].map(async st => {
    out[st] = (await stateCities(env, request, st)) || {};
  }));
  return out;
}

export async function handleGet(context) {
  if (!context.env?.DB) return unavailable();
  try {
    return await render(context);
  } catch {
    return unavailable();
  }
}

function segments(params) {
  const p = params && params.path;
  if (Array.isArray(p)) return p.filter(Boolean);
  return p ? String(p).split('/').filter(Boolean) : [];
}

async function render({ request, params, env }) {
  const url = new URL(request.url);
  const segs = segments(params).map(s => decodeURIComponent(s));
  if (segs.length > 2) return notFound('That page does not exist.');
  const [rawState = '', rawSlug = ''] = segs;
  const st = rawState.toUpperCase();
  if (rawState && !STATE_NAMES[st]) return notFound('That page does not exist.');
  const slug = rawSlug.toLowerCase();
  if (rawSlug && !/^[a-z0-9][a-z0-9-]{0,80}$/.test(slug)) return notFound('That page does not exist.');
  const canonical = closuresPath(st || null, slug || null);
  if (url.pathname !== canonical) {
    return new Response(null, { status: 301, headers: { Location: canonical, 'Cache-Control': `public, max-age=${MAX_AGE}` } });
  }

  const db = readDb(env);
  const now = new Date();
  const generated = now.toISOString().slice(0, 10);
  const since = sinceDate(now);
  const ga = env.VITE_GA_MEASUREMENT_ID;

  if (!st) {
    const [counts, latestRows] = await Promise.all([
      retryRead(() => readCityCounts(db, since)),
      retryRead(() => readLatestFails(db, since)),
    ]);
    const top = [...counts].sort((a, b) => b.n - a.n).slice(0, 80);
    const cities = await citiesFor(env, request, top.map(r => String(r.state).toUpperCase()));
    const latest = buildEntries(latestRows, { now });
    return html(withAnalytics(renderHubPage({ counts, latest, cities, generated }), ga));
  }

  if (!slug) {
    const [counts, cityMap] = await Promise.all([
      retryRead(() => readCityCounts(db, since, st)),
      stateCities(env, request, st),
    ]);
    return html(withAnalytics(renderStatePage({ state: st, counts, cities: { [st]: cityMap || {} }, generated }), ga));
  }

  const cityMap = await stateCities(env, request, st);
  const city = cityMap && cityMap[slug];
  if (!city) return notFound('DineScores has no page for that city.');
  const rows = await retryRead(() => readCityLows(db, st, city, since));
  const closedIds = rows.map(r => r.id);
  const followups = await readReopenings(db, closedIds);
  const entries = buildEntries(rows, { now, followups });
  return html(withAnalytics(renderCityPage({ state: st, slug, city, entries, generated }), ga));
}
