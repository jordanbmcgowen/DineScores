#!/usr/bin/env node
/**
 * Tell search engines which DineScores pages changed, through IndexNow
 * (https://www.indexnow.org): one POST to api.indexnow.org reaches Bing,
 * Yandex, Seznam and Naver. Bing's index is what ChatGPT search reads, and in
 * the week to 2026-12-02 Bing showed the site 159 times against Google's
 * ~22,000, so waiting for Bing's own crawler to find 700k pages is slow.
 *
 * Run by refresh-data.yml after the D1 update: the restaurants the run
 * shipped (the pipeline's --output JSON, one record per restaurant with its
 * id) plus the state and city pages from sitemap-pages.xml, which every
 * refresh rewrites. Paths come from functions/_lib/seo.js, the same code
 * that serves the pages, so a URL is always the canonical one.
 *
 * The key is public by design: IndexNow proves the sender owns the host by
 * fetching https://dinescores.com/<key>.txt (static/<key>.txt). It is not a
 * secret and grants nothing.
 *
 * Never fails a run: a refused or failed POST is a warning annotation.
 *
 *   node scripts/indexnow.mjs --records /tmp/dinescores_data.json \
 *     [--pages-sitemap https://dinescores.com/sitemap-pages.xml] [--max 50000] [--dry-run]
 */
import fs from 'node:fs';
import { fileURLToPath } from 'node:url';
import { SITE, restaurantPath } from '../functions/_lib/seo.js';

export const INDEXNOW_KEY = '1478ed6280477880825cbc8d88b3dc19';
export const INDEXNOW_ENDPOINT = 'https://api.indexnow.org/indexnow';
export const BATCH = 10000;          // IndexNow's limit per POST
export const DEFAULT_MAX = 50000;    // per run; hub pages first, then newest inspections

const HOST = new URL(SITE).host;

/** Canonical restaurant URLs from the pipeline's --output records, newest inspection first. */
export function restaurantUrls(records) {
  const seen = new Set();
  return (Array.isArray(records) ? records : [])
    .filter(r => r && /^[a-f0-9]{16}$/.test(String(r._id || '')) && r.name)
    .sort((a, b) => String(b.inspection_date || '').localeCompare(String(a.inspection_date || '')))
    .map(r => SITE + restaurantPath(r._id, r.name))
    .filter(u => (seen.has(u) ? false : (seen.add(u), true)));
}

/** <loc> URLs of a sitemap, kept only when they are on this site. */
export function sitemapUrls(xml) {
  return [...String(xml || '').matchAll(/<loc>\s*([^<\s]+)\s*<\/loc>/g)]
    .map(m => m[1].replace(/&amp;/g, '&'))
    .filter(u => u.startsWith(SITE + '/'));
}

export function plan(hubUrls, restaurantUrlList, max = DEFAULT_MAX) {
  const seen = new Set();
  const all = [...hubUrls, ...restaurantUrlList].filter(u => (seen.has(u) ? false : (seen.add(u), true)));
  const urls = all.slice(0, max);
  const batches = [];
  for (let i = 0; i < urls.length; i += BATCH) batches.push(urls.slice(i, i + BATCH));
  return { total: all.length, sent: urls.length, batches };
}

export function payload(urlList, key = INDEXNOW_KEY) {
  return { host: HOST, key, keyLocation: `${SITE}/${key}.txt`, urlList };
}

/** POST each batch; returns [{ size, status, ok }]. fetchImpl is injectable for tests. */
export async function submit(batches, { fetchImpl = fetch, key = INDEXNOW_KEY } = {}) {
  const out = [];
  for (const urlList of batches) {
    let status = 0;
    try {
      const res = await fetchImpl(INDEXNOW_ENDPOINT, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json; charset=utf-8' },
        body: JSON.stringify(payload(urlList, key)),
      });
      status = res.status;
    } catch {
      status = 0;
    }
    // 200 OK and 202 Accepted (key check pending) are both success.
    out.push({ size: urlList.length, status, ok: status === 200 || status === 202 });
  }
  return out;
}

function arg(argv, name, fallback = null) {
  const i = argv.indexOf(name);
  return i >= 0 && i + 1 < argv.length ? argv[i + 1] : fallback;
}

async function main(argv) {
  const recordsPath = arg(argv, '--records');
  const pagesSitemap = arg(argv, '--pages-sitemap', `${SITE}/sitemap-pages.xml`);
  const max = Math.max(1, parseInt(arg(argv, '--max', String(DEFAULT_MAX)), 10) || DEFAULT_MAX);
  const dryRun = argv.includes('--dry-run');

  let records = [];
  if (recordsPath) {
    try {
      records = JSON.parse(fs.readFileSync(recordsPath, 'utf8'));
    } catch (e) {
      console.log(`::warning title=IndexNow::could not read ${recordsPath}: ${e.message}`);
    }
  }
  let hubs = [];
  if (pagesSitemap) {
    try {
      const res = await fetch(pagesSitemap);
      if (res.ok) hubs = sitemapUrls(await res.text());
      else console.log(`::warning title=IndexNow::${pagesSitemap} answered ${res.status}`);
    } catch (e) {
      console.log(`::warning title=IndexNow::could not fetch ${pagesSitemap}: ${e.message}`);
    }
  }

  const { total, sent, batches } = plan(hubs, restaurantUrls(records), max);
  console.log(`IndexNow: ${hubs.length} hub pages, ${records.length} restaurant records; sending ${sent} of ${total} URLs in ${batches.length} POST(s)`);
  if (dryRun || !batches.length) {
    if (batches.length) console.log(batches[0].slice(0, 5).join('\n'));
    return;
  }
  const results = await submit(batches);
  for (const r of results) console.log(`  ${r.size} URLs -> HTTP ${r.status || 'network error'}`);
  const failed = results.filter(r => !r.ok);
  if (failed.length) {
    console.log(`::warning title=IndexNow::${failed.length} of ${results.length} submissions refused (HTTP ${failed.map(r => r.status).join(', ')}); search engines will find the pages by crawling instead.`);
  }
}

if (process.argv[1] && fileURLToPath(import.meta.url) === fs.realpathSync(process.argv[1])) {
  main(process.argv.slice(2)).catch(e => {
    console.log(`::warning title=IndexNow::${e.message}`);
  });
}
