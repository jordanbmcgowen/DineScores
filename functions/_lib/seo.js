/**
 * Shared HTML for the crawlable pages (search engines and AI answer engines
 * cannot run the map, which is a client-rendered SPA).
 *
 * Used by two callers, so it must stay plain ES with no Workers or Node APIs:
 *   - scripts/seo/build_seo.mjs (Node, at build time): the static about,
 *     state and city pages, robots.txt, llms.txt and the page sitemap
 *   - functions/restaurant/[slug].js and functions/sitemaps/[file].js
 *     (Pages Functions, from D1): one page per restaurant and its sitemaps
 *
 * Exports no onRequest handler, so Pages routes nothing here.
 */

import { DEFAULT_GA_ID, LIVE_HOSTS } from './analytics_id.js';
import { formatInspectionDate } from '../../src/datePrecision.js';
import { GRADE_LABELS } from '../../src/gradeLabels.js';

export const SITE = 'https://dinescores.com';
export const SITE_NAME = 'DineScores';

export const STATE_NAMES = {
  AL: 'Alabama', AK: 'Alaska', AZ: 'Arizona', AR: 'Arkansas', CA: 'California',
  CO: 'Colorado', CT: 'Connecticut', DE: 'Delaware', DC: 'District of Columbia',
  FL: 'Florida', GA: 'Georgia', HI: 'Hawaii', ID: 'Idaho', IL: 'Illinois',
  IN: 'Indiana', IA: 'Iowa', KS: 'Kansas', KY: 'Kentucky', LA: 'Louisiana',
  ME: 'Maine', MD: 'Maryland', MA: 'Massachusetts', MI: 'Michigan',
  MN: 'Minnesota', MS: 'Mississippi', MO: 'Missouri', MT: 'Montana',
  NE: 'Nebraska', NV: 'Nevada', NH: 'New Hampshire', NJ: 'New Jersey',
  NM: 'New Mexico', NY: 'New York', NC: 'North Carolina', ND: 'North Dakota',
  OH: 'Ohio', OK: 'Oklahoma', OR: 'Oregon', PA: 'Pennsylvania',
  RI: 'Rhode Island', SC: 'South Carolina', SD: 'South Dakota', TN: 'Tennessee',
  TX: 'Texas', UT: 'Utah', VT: 'Vermont', VA: 'Virginia', WA: 'Washington',
  WV: 'West Virginia', WI: 'Wisconsin', WY: 'Wyoming',
};

export function stateName(code) {
  return STATE_NAMES[(code || '').toUpperCase()] || code || '';
}

export function esc(value) {
  return String(value ?? '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');
}

/**
 * A link from a health department's data, fit for an href: an http(s) URL,
 * else ''. esc() keeps a value inside its attribute but would let a
 * `javascript:` or `data:` URL from a scraped portal run on dinescores.com
 * when clicked (security scan, 2026-12-22).
 */
export function safeHref(value) {
  const s = String(value ?? '').trim();
  return /^https?:\/\/[^\s/?#]+/i.test(s) && !/[\u0000-\u001f\u007f]/.test(s) ? s : '';
}

/** JSON for a <script type="application/ld+json"> block: '<' can never close it. */
export function jsonLd(data) {
  return JSON.stringify(data).replace(/</g, '\\u003c');
}

export function slugify(text) {
  return String(text || '')
    .normalize('NFD').replace(/[̀-ͯ]/g, '')
    .toLowerCase()
    .replace(/&/g, ' and ')
    .replace(/['’]/g, '')
    .replace(/[^a-z0-9]+/g, '-')
    .replace(/^-+|-+$/g, '')
    .slice(0, 80)
    .replace(/-+$/g, '');
}

/** Source names arrive upper-cased and .title()d ("Mcdonald'S"); tidy for display. */
export function displayName(name) {
  return String(name || '').replace(/([A-Za-z])'S\b/g, "$1's").replace(/\s{2,}/g, ' ').trim();
}

export function restaurantPath(id, name) {
  const slug = slugify(displayName(name));
  return `/restaurant/${slug ? slug + '-' : ''}${id}`;
}

export function statePath(state) {
  return `/inspections/${String(state).toLowerCase()}/`;
}

export function cityPath(state, city) {
  return `${statePath(state)}${slugify(city)}/`;
}

// 'A (Safe, 90-100)': the letter, its word (src/gradeLabels.js) and its band.
const GRADE_BANDS = { A: '90-100', B: '80-89', C: '70-79', F: 'below 70' };
export const GRADE_WORDS = Object.fromEntries(
  Object.entries(GRADE_BANDS).map(([g, band]) => [g, `${g} (${GRADE_LABELS[g]}, ${band})`]),
);

export function gradeBadge(grade, score) {
  const g = ['A', 'B', 'C', 'F'].includes(grade) ? grade : '';
  const label = g ? `Grade ${g}: ${GRADE_LABELS[g]}` : 'Unrated';
  const num = Number.isFinite(score) ? `<span class="sc">${esc(score)}</span>` : '';
  // The letter in a box trimmed to its capital (.gl), so the tile centres
  // the letter itself, not the font's line box (it sat 1.5 px high).
  return `<span class="g g-${g || 'x'}" title="${esc(label)}"><span class="gl">${g || '?'}</span></span>${num}`;
}

// 'Nov 30, 2026'; with a source label that publishes only the month of an
// inspection, 'Nov 2026' (src/datePrecision.js). '' for anything else.
export function formatDate(iso, source) {
  if (!iso || !/^\d{4}-\d{2}-\d{2}/.test(iso)) return '';
  return formatInspectionDate(iso, source);
}

// The DineScores mark (shield + fork-check), the same drawing as
// src/components/BrandMark.jsx and static/favicon.svg.
const BRAND_MARK = '<svg viewBox="5 6.2 90 90" aria-hidden="true"><path d="M50 12.6 L80.4 22.8 L80.4 47 C80.4 68.6 67.6 82.4 50 89.8 C32.4 82.4 19.6 68.6 19.6 47 L19.6 22.8 Z" fill="currentColor" stroke="currentColor" stroke-width="12" stroke-linejoin="round"/><g transform="translate(2.2 -1.5)"><path d="M27.5 53 L42 67.5 L55.38 52.64" fill="none" stroke="#fff" stroke-width="12.5" stroke-linecap="round" stroke-linejoin="round"/><path transform="translate(60.07 47.44) rotate(42)" d="M-6.25 9 C-6.25 3.15 -7.2 3 -7.2 0 L-7.2 -2.4 L-6.85 -11.3 Q-6.85 -12.5 -5.65 -12.5 L-5.35 -12.5 Q-4.15 -12.5 -4.15 -11.3 L-3.8 -2.4 A1.05 1.05 0 0 0 -1.7 -2.4 L-1.35 -11.3 Q-1.35 -12.5 -0.15 -12.5 L0.15 -12.5 Q1.35 -12.5 1.35 -11.3 L1.7 -2.4 A1.05 1.05 0 0 0 3.8 -2.4 L4.15 -11.3 Q4.15 -12.5 5.35 -12.5 L5.65 -12.5 Q6.85 -12.5 6.85 -11.3 L7.2 -2.4 L7.2 0 C7.2 3 6.25 3.15 6.25 9 Z" fill="#fff"/></g></svg>';

const CSS = `
:root{color-scheme:light dark;--fg:#0f172a;--mut:#475569;--bg:#fff;--card:#f8fafc;--line:#e2e8f0;--acc:#0d9488}
@media (prefers-color-scheme:dark){:root{--fg:#f1f5f9;--mut:#94a3b8;--bg:#0f172a;--card:#1e293b;--line:#334155;--acc:#2dd4bf}}
*{box-sizing:border-box}body{margin:0;font:16px/1.55 system-ui,-apple-system,"Segoe UI",sans-serif;color:var(--fg);background:var(--bg)}
a{color:var(--acc)}header,main,footer{max-width:960px;margin:0 auto;padding:16px 20px}
header{display:flex;align-items:center;justify-content:space-between;gap:12px;border-bottom:1px solid var(--line)}
.brand{display:inline-flex;align-items:center;gap:8px;font-weight:800;font-size:20px;color:var(--fg);text-decoration:none;letter-spacing:-.02em}.brand svg{width:28px;height:28px;flex:none;color:#0d9488}.brand em{font-style:normal;color:var(--acc)}@media (prefers-color-scheme:dark){.brand svg{color:#14b8a6}}
.cta{background:#0f766e;color:#fff;padding:8px 14px;border-radius:999px;text-decoration:none;font-weight:600;font-size:14px;white-space:nowrap}
h1{font-size:28px;line-height:1.2;margin:18px 0 6px}h2{font-size:20px;margin:28px 0 10px}
.mut{color:var(--mut)}.crumbs{font-size:14px;color:var(--mut);margin-top:8px}.crumbs a{color:var(--mut)}
.card{background:var(--card);border:1px solid var(--line);border-radius:12px;padding:4px 16px;margin:12px 0}
table{width:100%;border-collapse:collapse;font-size:15px}th,td{text-align:left;padding:8px 6px;border-bottom:1px solid var(--line);vertical-align:top}
th{font-size:13px;color:var(--mut);font-weight:600}
.g{display:inline-flex;align-items:center;justify-content:center;width:26px;height:26px;border-radius:7px;color:#fff;font-weight:800;font-size:14px}
.g-A{background:#059669}.g-B{background:#facc15;color:#0f172a}.g-C{background:#f97316}.g-F{background:#dc2626}.g-x{background:#94a3b8}
.gl{display:block;line-height:1;text-box:trim-both cap alphabetic}
.lt{line-height:1;text-box:trim-both cap alphabetic}
.btn-2,details.follow-d>summary.share-btn{min-height:40px;padding:0 16px}
.sc{margin-left:6px;font-weight:600}.big{display:flex;align-items:center}.big .g{width:56px;height:56px;font-size:30px;border-radius:14px}.big .sc{font-size:22px;line-height:1;text-box:trim-both cap alphabetic;margin-left:10px}
ul.cols{columns:3 200px;padding-left:18px}ul.cols li{margin:2px 0}
footer{border-top:1px solid var(--line);font-size:14px;color:var(--mut);margin-top:32px}
form.contact{display:grid;gap:14px;max-width:640px;margin:12px 0 8px}
form.contact label,form.contact .grade-only{display:grid;gap:5px}form.contact label{font-weight:600;font-size:15px}
form.contact input,form.contact select,form.contact textarea{font:inherit;font-weight:400;padding:9px 11px;border:1px solid var(--line);border-radius:8px;background:var(--bg);color:var(--fg);width:100%}
form.contact textarea{resize:vertical}form.contact p{margin:0;font-size:14px}form.contact [hidden]{display:none}
form.contact button{border:0;cursor:pointer;font-size:15px;justify-self:start;padding:10px 20px}form.contact button:disabled{opacity:.6;cursor:default}
form.contact .req{color:var(--acc);font-weight:700}form.contact .status{font-weight:600}
form.contact .status.err{color:#b42318;background:#fef3f2;border:1px solid #fda29b;border-radius:8px;padding:10px 12px}
form.contact [aria-invalid=true]{border-color:#d92d20;box-shadow:0 0 0 3px rgba(217,45,32,.15)}
.hp{position:absolute;left:-9999px;width:1px;height:1px;overflow:hidden}
.tally{background:var(--card);border:1px solid var(--line);border-radius:16px;padding:18px 20px;margin:18px 0 8px}.tally[hidden]{display:none}.tally p{margin:0}
.tally-label{font-size:13px;font-weight:700;letter-spacing:.06em;text-transform:uppercase;color:var(--mut)}
.tally .tally-n{font-size:clamp(38px,10vw,60px);font-weight:800;line-height:1.1;letter-spacing:-.02em;color:var(--acc);font-variant-numeric:tabular-nums;margin:6px 0 4px;min-height:1.1em}
.tally-sub{font-size:15px;color:var(--mut)}
.low{border-top:1px solid var(--line);padding:12px 0 4px}.low h3{font-size:17px;margin:0}.low p{margin:4px 0}.low .g{width:24px;height:24px;font-size:13px;vertical-align:middle;margin-right:4px}
.finds{margin:4px 0 6px;padding-left:20px;font-size:15px}.tag{display:inline-block;font-size:12px;font-weight:700;padding:1px 8px;border-radius:999px;background:var(--card);border:1px solid var(--line);color:var(--mut);vertical-align:middle}
.tag-new{background:#0d9488;border-color:#0d9488;color:#fff}
.share-btn{font:inherit;font-weight:600;font-size:14px;cursor:pointer;border:1px solid var(--acc);color:var(--acc);background:transparent;border-radius:999px;padding:6px 14px}
details.follow-d{margin:4px 0 10px}form.follow .area-in{font:inherit;font-size:16px;padding:9px 11px;border:1px solid var(--line);border-radius:8px;background:var(--bg);color:var(--fg);width:100%;max-width:420px}details.follow-d summary{list-style:none;display:inline-flex;align-items:center;gap:6px}details.follow-d summary::-webkit-details-marker{display:none}form.follow{display:grid;gap:6px;margin:12px 0 6px}.follow-row{display:flex;gap:8px;flex-wrap:wrap}
.follow-row input{flex:1 1 160px;min-width:0;font:inherit;font-size:16px;padding:9px 11px;border:1px solid var(--line);border-radius:8px;background:var(--bg);color:var(--fg)}
.follow-row button,button.cta{font:inherit;font-weight:700;border:0;border-radius:999px;background:var(--acc);color:#fff;padding:9px 18px;cursor:pointer}.follow-row button:disabled,button.cta:disabled{opacity:.6}
.follow-status{font-size:14px;margin:0}.follow-more{font-size:14px;margin:2px 0 0;padding-top:8px;border-top:1px solid var(--line)}
.addr-wrap{position:relative;max-width:420px}form.follow .addr-in{max-width:none;padding-right:46px}form.follow .area-in:focus,.follow-row input:focus{outline:2px solid var(--acc);outline-offset:1px;border-color:var(--acc)}.loc-btn{position:absolute;top:50%;right:5px;transform:translateY(-50%);width:36px;height:36px;display:flex;align-items:center;justify-content:center;border:0;border-radius:8px;background:transparent;color:var(--acc);cursor:pointer}.loc-btn:hover{background:var(--card)}.loc-btn:disabled{opacity:.5;cursor:progress}.loc-btn[hidden]{display:none}
ul.sugg{position:absolute;z-index:30;left:0;right:0;top:100%;margin:4px 0 0;padding:4px 0;list-style:none;background:var(--bg);border:1px solid var(--line);border-radius:10px;box-shadow:0 10px 28px rgba(15,23,42,.14);max-height:300px;overflow:auto}ul.sugg[hidden]{display:none}ul.sugg li{padding:9px 12px;cursor:pointer;font-size:15px;line-height:1.3}ul.sugg li[aria-selected=true],ul.sugg li:hover{background:var(--card)}ul.sugg li.gps{display:flex;align-items:center;gap:6px;color:var(--acc);font-weight:600}ul.sugg li.src{cursor:default;font-size:12px;color:var(--mut);padding:4px 12px}ul.sugg li.src:hover{background:none}
.perfect{background:#f0fdfa;border-color:#5eead4}.pf-ic{display:inline-flex;align-items:center;justify-content:center;width:22px;height:22px;border-radius:50%;background:#0d9488;color:#fff;font-weight:800;font-size:13px;vertical-align:-3px;margin-right:2px}
.pf-kit{border-top:1px solid var(--line);margin-top:10px}.pf-kit p{margin:10px 0}.pf-row{display:flex;gap:8px;flex-wrap:wrap;align-items:center}.pf-prev{border-radius:12px;max-width:100%;height:auto;display:block}.pf-prev[hidden]{display:none}
.pf-code{width:100%;max-width:520px;font:13px/1.45 ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;padding:9px 11px;border:1px solid var(--line);border-radius:8px;background:var(--bg);color:var(--fg);resize:vertical}
@media (prefers-color-scheme:dark){.perfect{background:#0b2b2a;border-color:#0f766e}}
.err{color:#b42318}@media (prefers-color-scheme:dark){.err{color:#fda29b}}
a.addr{color:inherit;text-decoration:underline;text-decoration-color:var(--acc);text-underline-offset:3px}a.addr:hover{color:var(--acc)}
.hero-top{display:flex;align-items:center;gap:14px;margin-top:12px}.hero-word{margin:0;font-weight:800;font-size:22px;letter-spacing:-.01em;line-height:1;text-box:trim-both cap alphabetic}
.acts{display:flex;flex-wrap:wrap;gap:10px;align-items:center;margin:14px 0 6px}.acts details.follow-d{margin:0}.acts details[open]{flex:1 1 100%;order:3}
.btn-map{flex:1 1 100%;display:flex;align-items:center;justify-content:center;gap:8px;background:#0f766e;color:#fff;text-decoration:none;font-weight:700;font-size:17px;line-height:1.2;padding:14px 18px;border-radius:12px;box-shadow:0 1px 2px rgba(15,23,42,.14)}.btn-map:hover{background:#115e59}.btn-map svg{flex:none}
@media (min-width:640px){.btn-map{flex:0 0 auto}}
.btn-2{display:inline-flex;align-items:center;gap:6px;font-weight:600;font-size:14px;line-height:1.3;color:var(--acc);border:1px solid var(--acc);border-radius:999px;padding:6px 14px;text-decoration:none}.btn-2 svg{width:16px;height:16px;flex:none}
ul.fl{list-style:none;padding:0;margin:6px 0 10px}ul.fl li{padding:9px 0;border-top:1px solid var(--line)}ul.fl li:first-child{border-top:0}
.sev{display:inline-block;font-size:12px;font-weight:700;line-height:1.5;padding:0 8px;border-radius:999px;margin-right:4px;vertical-align:1px}
.sev-s{background:#fee2e2;color:#991b1b}.sev-m{background:#fef3c7;color:#92400e}.sev-n{background:#e2e8f0;color:#334155}
@media (prefers-color-scheme:dark){.sev-s{background:#450a0a;color:#fecaca}.sev-m{background:#422006;color:#fde68a}.sev-n{background:#334155;color:#e2e8f0}}
.fw{display:block;color:var(--mut);font-size:14px;margin-top:3px;overflow-wrap:anywhere}
ul.notes{padding-left:20px}ul.notes li{margin:4px 0;overflow-wrap:anywhere}ul.more{padding-left:20px}ul.more li{margin:7px 0}
.visits{border-top:1px solid var(--line)}.visit{border-bottom:1px solid var(--line)}
.vs{display:flex;flex-wrap:wrap;align-items:center;gap:4px 10px;padding:10px 2px}.vs .g{width:24px;height:24px;font-size:13px}.vs .sc{margin-left:0}
details.visit>summary{cursor:pointer;list-style:none}details.visit>summary::-webkit-details-marker{display:none}
.vd{font-weight:600;min-width:7em}.vt{color:var(--mut);font-size:14px;flex:1 1 140px}
.vn{margin-left:auto;font-size:14px;font-weight:600;color:var(--acc);white-space:nowrap;text-decoration:none}
details.visit>summary .vn::after{content:" ▾"}details.visit[open]>summary .vn::after{content:" ▴"}
.vbody{padding:0 2px 10px}.vb{margin:4px 0 10px;font-size:14px}.vh{font-weight:700;margin:8px 0 2px;font-size:15px}
.sent{font-size:17px;max-width:640px;background:#ecfdf3;color:#05603a;border:1px solid #6ce9a6;border-radius:12px;padding:16px 18px;margin:12px 0}
.sent strong::before{content:"✓  "}.sent:focus{outline:none}
@media (prefers-color-scheme:dark){form.contact .status.err{color:#fecdca;background:#55160c;border-color:#912018}.sent{background:#053321;color:#a6f4c5;border-color:#085d3a}}
`;

/**
 * Attributes that make a link send a GA4 event when it is clicked (the
 * listener is in withAnalytics's tag, so nothing is sent where the tag does
 * not load). Parameters are public facts only, as on the map: a restaurant's
 * name, grade, city and state and where on the page the link sits. Never a
 * position or a distance.
 */
export function evAttrs(event, params = {}) {
  if (!/^[a-z_]{1,40}$/.test(event || '')) return '';
  const p = {};
  for (const [k, v] of Object.entries(params || {})) {
    if (!/^[a-z_]{1,40}$/.test(k)) continue;
    if (typeof v === 'string' && v) p[k] = v.slice(0, 100);
    else if (typeof v === 'number' && Number.isFinite(v)) p[k] = v;
  }
  return ` data-ev="${event}" data-evp="${esc(JSON.stringify(p))}"`;
}

/** A restaurant row's public facts as event parameters (the map's restaurantParams). */
export function restaurantEvParams(r) {
  if (!r) return {};
  return {
    restaurant_name: r.name || '',
    grade: ['A', 'B', 'C', 'F'].includes(r.vetted_grade) ? r.vetted_grade : '',
    city: r.city || '',
    state: String(r.state || '').toUpperCase(),
  };
}

/**
 * Google Analytics 4 tag for a server-rendered or static page, inserted
 * before </head>. `id` overrides the default stream (VITE_GA_MEASUREMENT_ID,
 * as for the map in src/analytics.js); anything that is not a G- id adds
 * nothing. The tag loads only on the live hosts, so a Pages preview reports
 * nothing. Same settings as the map: no Google signals, no ad
 * personalisation. Links marked with evAttrs send their event on click, and
 * a <details> marked with them sends it when it is opened.
 */
export function withAnalytics(html, id = DEFAULT_GA_ID) {
  const ga = String(id || DEFAULT_GA_ID).trim();
  if (!/^G-[A-Z0-9]{4,}$/.test(ga)) return html;
  const tag = `<script>(function(){if(${JSON.stringify(LIVE_HOSTS)}.indexOf(location.hostname)<0)return;var n=navigator;if(n.globalPrivacyControl===true||n.doNotTrack==='1'||n.doNotTrack==='yes')return;window.dataLayer=window.dataLayer||[];window.gtag=function(){dataLayer.push(arguments);};gtag('js',new Date());gtag('config','${ga}',{allow_google_signals:false,allow_ad_personalization_signals:false});var s=document.createElement('script');s.async=true;s.src='https://www.googletagmanager.com/gtag/js?id=${ga}';document.head.appendChild(s);document.addEventListener('click',function(e){var a=e.target&&e.target.closest?e.target.closest('a[data-ev]'):null;if(!a)return;var v=a.getAttribute('data-ev');if(!/^[a-z_]{1,40}$/.test(v))return;var p={};try{p=JSON.parse(a.getAttribute('data-evp')||'{}')||{};}catch(x){}gtag('event',v,p);},true);document.addEventListener('toggle',function(e){var d=e.target;if(!d||!d.open||!d.getAttribute)return;var v=d.getAttribute('data-ev');if(!v||!/^[a-z_]{1,40}$/.test(v))return;var p={};try{p=JSON.parse(d.getAttribute('data-evp')||'{}')||{};}catch(x){}gtag('event',v,p);},true);})();</script>
`;
  return html.replace('</head>', `${tag}</head>`);
}

/**
 * A complete HTML document. `breadcrumbs` is [{name, path}] from the root;
 * it renders visibly and as BreadcrumbList structured data. canonical: false
 * leaves out the canonical link and og:url, for the 404 page, which is served
 * at whatever address was asked for.
 */
export function renderPage({
  title, description, path, body, structured = [], breadcrumbs = [],
  noindex = false, mapLink = '/', canonical = true,
}) {
  const url = SITE + path;
  const ld = [...structured];
  if (breadcrumbs.length) {
    ld.push({
      '@context': 'https://schema.org',
      '@type': 'BreadcrumbList',
      itemListElement: breadcrumbs.map((b, i) => ({
        '@type': 'ListItem', position: i + 1, name: b.name, item: SITE + b.path,
      })),
    });
  }
  const crumbs = breadcrumbs.length
    ? `<nav class="crumbs" aria-label="Breadcrumb">${breadcrumbs
      .map((b, i) => (i === breadcrumbs.length - 1
        ? esc(b.name)
        : `<a href="${esc(b.path)}">${esc(b.name)}</a>`))
      .join(' &rsaquo; ')}</nav>`
    : '';
  return `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>${esc(title)}</title>
<meta name="description" content="${esc(description)}">
${canonical ? `<link rel="canonical" href="${esc(url)}">\n` : ''}${noindex ? '<meta name="robots" content="noindex, follow">\n' : ''}<meta property="og:type" content="website">
<meta property="og:site_name" content="${SITE_NAME}">
<meta property="og:title" content="${esc(title)}">
<meta property="og:description" content="${esc(description)}">
${canonical ? `<meta property="og:url" content="${esc(url)}">\n` : ''}<meta property="og:image" content="${SITE}/og-image.png?v=5">
<meta property="og:image:width" content="1200">
<meta property="og:image:height" content="630">
<meta name="twitter:card" content="summary_large_image">
<link rel="icon" href="/favicon.ico" sizes="48x48">
<link rel="icon" href="/favicon.svg" type="image/svg+xml">
<link rel="apple-touch-icon" href="/apple-touch-icon.png">
<link rel="manifest" href="/site.webmanifest">
<style>${CSS}</style>
${ld.map(d => `<script type="application/ld+json">${jsonLd(d)}</script>`).join('\n')}
</head>
<body>
<header><a class="brand" href="/about/" title="How DineScores grades restaurants">${BRAND_MARK}<span>Dine<em>Scores</em></span></a><a class="cta" href="${esc(mapLink)}"${evAttrs('open_map', { via: 'header' })}>Open the map</a></header>
<main>
${crumbs}
${body}
</main>
<footer>
<p>DineScores shows restaurant health inspection results from official city, county and state health department records, with a simple A, B, C or F grade. Not affiliated with any health department; always check the official report for the full record.</p>
<p><a href="/">Map</a> &middot; <a href="/inspections/">Browse by state and city</a> &middot; <a href="/about/">How grades work</a> &middot; <a href="/developers/">API and AI assistants</a> &middot; <a href="/alerts/">Alerts</a> &middot; <a href="/privacy/">Privacy</a> &middot; <a href="/contact/">Contact</a></p>
</footer>
</body>
</html>
`;
}
