/**
 * A restaurant's name as people write it.
 *
 * Many departments publish names in capitals, and the pipeline turns them
 * into words with Python's str.title(), which capitalizes after every
 * apostrophe and knows no abbreviations: "Wolfgang Puck'S", "Domino'S
 * Pizza", "Mcdonald'S", "Gorilla Nutz Llc", "Smokey'S Bbq". On 2026-12-27
 * about 2,500 of the map's embedded names had the "'S" and 3,000 an "Llc",
 * "Bbq" or the like, on pins, in the list, the card and the built pages.
 *
 * Display only: the stored name, the record's id and every URL slug (which
 * are lower-cased) stay as they are. A name typed with its own capitals
 * ("LLC", "McDonald's", "O'Brien's") comes through unchanged, since each
 * rule only matches the one form .title() writes.
 *
 * Shared by the map (src/grading.js ensureVettedFields, the search box) and
 * the built pages (functions/_lib/seo.js displayName). Tests:
 * `node tests/test_display_name.mjs`.
 */

// Words .title() writes in a form nobody uses for them. Whole words only,
// and only the exact title-cased form ("Llc", never "LLC" or "llc").
const ABBREVIATIONS = {
  Llc: 'LLC', Bbq: 'BBQ', Kfc: 'KFC', Cvs: 'CVS', Vfw: 'VFW', Ihop: 'IHOP',
  Ymca: 'YMCA', Ywca: 'YWCA', Usa: 'USA', Amc: 'AMC', Dfw: 'DFW',
  Ii: 'II', Iii: 'III',
};
const ABBREVIATION_RE = new RegExp(`\\b(${Object.keys(ABBREVIATIONS).join('|')})\\b`, 'g');

// The endings of a contraction or possessive after an apostrophe, which
// .title() capitalizes: Puck'S, Don'T, Rock'N, We'Ll. A capital after an
// apostrophe that starts a name (O'Brien, D'Angelo) is left alone.
const CONTRACTION_RE = /([A-Za-z])(['’])(S|T|D|M|N|Ll|Re|Ve)\b/g;

// Mcdonald's, Mcalister's: the letter after Mc is a capital.
const MC_RE = /\bMc([a-z])(?=[a-z])/g;

export function displayName(name) {
  return String(name ?? '')
    .replace(CONTRACTION_RE, (_, a, q, end) => a + q + end.toLowerCase())
    .replace(MC_RE, (_, c) => 'Mc' + c.toUpperCase())
    .replace(ABBREVIATION_RE, w => ABBREVIATIONS[w])
    .replace(/\s{2,}/g, ' ')
    .trim();
}
