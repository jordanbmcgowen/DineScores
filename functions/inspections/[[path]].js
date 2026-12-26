/**
 * GET /inspections/<st>/<city-slug>/: a city's page from the database, every
 * place DineScores holds there (functions/_lib/city_page.js has the page and
 * why). Everything else under /inspections/ (the state pages, cities.json,
 * a small town's noindex page, an address with no page) is the built static
 * file, passed through untouched.
 *
 * A city has a page here when the built site has one (the state's
 * cities.json, slug -> name). An old spelling's address answers 301 to the
 * town's page (spellings.json `moved`; Pages applies the _redirects file
 * only to requests no Function takes). Edge cached six hours like the
 * restaurant pages, with a last good copy served when D1 fails; with no
 * copy, the built static page (the embedded sample) answers instead of an
 * error, so a busy database never costs a visitor or a crawler the page.
 *
 * A town under three places (spellings.json `small`) has no built page: it
 * is rendered here from the database, noindex, so its address still
 * resolves without a file in the deployment (the build's small-town pages
 * were a third of its files, against Pages' 20,000-file limit). With no
 * row it is a 404; with the database down and no stored copy, a 503.
 */
import { edgeCached, retryRead, readDb, busyResponse } from '../api/_utils.js';
import { STATE_NAMES, cityPath, statePath, withAnalytics } from '../_lib/seo.js';
import { stateCities } from '../_lib/closures.js';
import {
  cityNames, readCityRows, renderCityDbPage, summarizeCity, readCityReasonFacts, MIN_CITY_PLACES,
} from '../_lib/city_page.js';

const MAX_AGE = 21600;
const SLUG_RE = /^[a-z0-9][a-z0-9-]{0,80}$/;

/** { st, slug } for a city page address, else null (a static file's). */
export function cityTarget(pathname) {
  const m = String(pathname || '').match(/^\/inspections\/([A-Za-z]{2})\/([^/.]+)\/?$/);
  if (!m) return null;
  const st = m[1].toUpperCase();
  const slug = m[2].toLowerCase();
  if (!STATE_NAMES[st] || !SLUG_RE.test(slug)) return null;
  return { st, slug };
}

function assets(context) {
  const { env, request } = context;
  if (env && env.ASSETS && typeof env.ASSETS.fetch === 'function') return env.ASSETS.fetch(request);
  return typeof context.next === 'function' ? context.next() : new Response('Not found', { status: 404 });
}

async function stateSpellings(env, request, st) {
  if (!env.ASSETS) return null;
  try {
    const res = await env.ASSETS.fetch(new URL(`${statePath(st)}spellings.json`, request.url));
    if (!res.ok || !(res.headers.get('Content-Type') || '').includes('json')) return null;
    return await res.json();
  } catch {
    return null;
  }
}

function redirect(to) {
  return new Response(null, { status: 301, headers: { Location: to, 'Cache-Control': `public, max-age=${MAX_AGE}` } });
}

// Marks an answer the static page should replace (never sent to a visitor).
const USE_STATIC = 'X-City-Static';

function useStatic(status = 503) {
  return new Response(null, { status, headers: { [USE_STATIC]: '1', 'Cache-Control': 'no-store' } });
}

export async function handleGet(context) {
  const { request, env } = context;
  const url = new URL(request.url);
  const target = cityTarget(url.pathname);
  if (!target) return useStatic(404);
  const { st, slug } = target;
  const [cityMap, spellings] = await Promise.all([
    stateCities(env, request, st),
    stateSpellings(env, request, st),
  ]);
  const built = cityMap && typeof cityMap[slug] === 'string' ? cityMap[slug] : '';
  const smallTowns = (spellings && spellings.small) || {};
  const small = !built && typeof smallTowns[slug] === 'string' ? smallTowns[slug] : '';
  const name = built || small;
  if (!name) {
    const to = spellings && spellings.moved && spellings.moved[slug];
    if (to && ((cityMap && cityMap[to]) || smallTowns[to])) return redirect(cityPath(st, to));
    return useStatic(404);
  }
  const canonical = cityPath(st, slug);
  if (url.pathname !== canonical) return redirect(canonical);
  // A small town has no built page to fall back on: a real 503 when the
  // database cannot be read (edgeCached serves the last good copy first).
  const unreadable = () => (small ? busyResponse(request) : useStatic());
  if (!env.DB) return unreadable();
  let rows;
  try {
    const names = cityNames(name, spellings && spellings.spellings && spellings.spellings[slug]);
    rows = await retryRead(() => readCityRows(readDb(env), st, names));
  } catch {
    return unreadable();
  }
  // A built city the database holds fewer places for than a page needs:
  // the build and the database disagree (a town renamed since), so the
  // built page stands. A small town with no row at all has no page.
  if (small ? rows.length < 1 : rows.length < MIN_CITY_PLACES) return useStatic(404);
  // The reasons beside each shown F at 70 or more: a second, small read by
  // id and index (an empty map if it fails; the page stands without them).
  const now = new Date();
  const summary = summarizeCity(rows, now);
  const facts = await readCityReasonFacts(readDb(env), summary);
  const page = renderCityDbPage({ state: st, slug, name, rows, now, summary, facts });
  return new Response(withAnalytics(page, env.VITE_GA_MEASUREMENT_ID), {
    headers: { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': `public, max-age=${MAX_AGE}` },
  });
}

export async function onRequestGet(context) {
  const url = new URL(context.request.url);
  if (!cityTarget(url.pathname)) return assets(context);
  let res;
  try {
    res = await edgeCached(context, handleGet, { staleIfError: true, params: [] });
  } catch {
    return assets(context);
  }
  if (res.headers.get(USE_STATIC)) return assets(context);
  if (res.status >= 500) {
    // an error with no stored copy: the built page if the city has one
    try {
      const built = await assets(context);
      if (built.ok) return built;
    } catch { /* the error stands */ }
  }
  return res;
}
