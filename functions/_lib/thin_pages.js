/**
 * Thin restaurant pages: kept for people, hidden from search engines.
 *
 * Google stopped showing dinescores.com in its results between 2026-12-10 and
 * 12-13 (no manual action; its December spam and core updates ran then), two
 * weeks after the indexed pages went from 19K to 143K. A fifth of the
 * restaurant pages (171,191 of 881,517 on 2026-12-18, from an export-d1.yml
 * export) hold one inspection and nothing else: no finding, no summary, no
 * second visit, so the page is a name, an address and one score. Those pages
 * carry `noindex, follow` and stay out of the restaurant sitemaps; the map,
 * the card and every link to them are unchanged, and a page comes back to
 * the index on its own once a second inspection or a finding is stored.
 *
 * Measured over Google's top 1,000 pages of Dec 1-9: thin pages drew 198 of
 * the 1,220 clicks that restaurant pages drew, about a sixth.
 */

// The switch. minAgeDays: days a thin page's one inspection must be older
// than before the page is hidden; 0 hides every thin page, 365 only those
// inspected over a year ago, null none. Off until the owner picks (decision
// card of 2026-12-18: all 171K, the 26K over a year old, or none). Read at
// call time, so a test can turn it on.
export const THIN_NOINDEX = { minAgeDays: null };

const EMPTY_JSON = ['', '[]', 'null', '{}'];

function emptyJson(value) {
  if (value == null) return true;
  if (Array.isArray(value)) return value.length === 0;
  return EMPTY_JSON.includes(String(value).trim());
}

/** The inspection date before which a thin page is hidden, or null for any date. */
export function thinCutoff(minAgeDays = THIN_NOINDEX.minAgeDays, today = new Date()) {
  if (!Number.isFinite(minAgeDays) || minAgeDays <= 0) return null;
  const d = new Date(Date.UTC(today.getUTCFullYear(), today.getUTCMonth(), today.getUTCDate()));
  d.setUTCDate(d.getUTCDate() - minAgeDays);
  return d.toISOString().slice(0, 10);
}

function lineCount(inspection) {
  const v = inspection?.violations;
  if (Array.isArray(v)) return v.length;
  if (emptyJson(v)) return 0;
  try {
    const parsed = JSON.parse(v);
    return Array.isArray(parsed) ? parsed.length : 1;
  } catch {
    return 1;
  }
}

/**
 * True when a restaurant's page should be hidden from search engines: at most
 * one stored inspection, no summary phrase or issue chip, no stored line on
 * any inspection, no ungraded follow-up, and (with an age set) an inspection
 * older than the cutoff. `history` and `followups` are what the page shows;
 * leave them out to judge the row alone.
 */
export function isThinPage(row, history = [], followups = [], {
  minAgeDays = THIN_NOINDEX.minAgeDays, today = new Date(),
} = {}) {
  if (!row || minAgeDays == null) return false;
  if ((Number(row.inspection_count) || 0) > 1) return false;
  if (!emptyJson(row.summaries) || !emptyJson(row.infractions)) return false;
  const visits = Array.isArray(history) ? history : [];
  if (visits.length > 1 || visits.some(h => lineCount(h) > 0)) return false;
  if (Array.isArray(followups) && followups.length) return false;
  const cutoff = thinCutoff(minAgeDays, today);
  if (cutoff && /^\d{4}-\d{2}-\d{2}/.test(row.inspection_date || '') && row.inspection_date >= cutoff) return false;
  return true;
}

/**
 * The same test as SQL over `restaurants r`, for the sitemap shards: the
 * stored follow-ups are not read there (a page with one is still indexed, it
 * is only missing from the sitemap). Returns null when the switch is off.
 * The NOT EXISTS reads idx_inspections_restaurant, and only for the rows the
 * cheaper terms leave.
 */
export function thinSql({ minAgeDays = THIN_NOINDEX.minAgeDays, today = new Date() } = {}) {
  if (minAgeDays == null) return null;
  const cutoff = thinCutoff(minAgeDays, today);
  const empty = col => `COALESCE(TRIM(${col}), '') IN ('', '[]', 'null', '{}')`;
  const sql = [
    'COALESCE(r.inspection_count, 0) <= 1',
    empty('r.summaries'),
    empty('r.infractions'),
    `NOT EXISTS (SELECT 1 FROM inspections i WHERE i.restaurant_id = r.id AND NOT ${empty('i.violations')})`,
    ...(cutoff ? ['(r.inspection_date IS NULL OR r.inspection_date < ?)'] : []),
  ].join(' AND ');
  return { sql, args: cutoff ? [cutoff] : [] };
}
