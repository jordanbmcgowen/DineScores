// Plain-language wording for a violation summary (`vs` item) on the
// restaurant card. Pure presentation: grading never reads this.
//
// Many sources carry no plain phrase, so the summary text is the start of
// the code citation ("15: 3717-1-03.2(J) Food in contact with an un...").
// For those, take the description from the full verbatim with the item
// number and code citations stripped, up to the first sentence.
//
// A finding is never blank: inspectors often cite an item and a code with
// no words ("5: 2-501.11"), which strips to nothing. Such a row takes the
// plain title of the section cited (`foodCodeTitle`), else the citation
// itself ("Code 11-50-20(c)"), else says no description was given
// (2026-12-18: Palladino's, Dallas, showed eight blank findings).

import { foodCodeTitle } from './foodCodeTitles.js';

export const SEVERITY_LABEL = {
  CRITICAL: 'Serious',
  WARNING: 'Moderate',
  INFO: 'Minor',
};

export function severityLabel(sev) {
  return SEVERITY_LABEL[sev] || 'Minor';
}

const ITEM_NO_RE = /^\s*(?:item\s*)?\d{1,3}[a-z]?\s*[:.)-]\s+/i;
// One leading citation token: a section number (3717-1-03.2(J), 228.31(d),
// 5-205.11, 4-601.11(A)), a bracketed tag ((Repeat), (Pf), (P), [C]) or a
// "Repeat"/"Corrected" marker, or the commas and "and" between
// several of them ("(A),(B), and (C)(1),(4)-(16)"). Applied repeatedly.
const CITE_RE = /^\s*(?:\d+[A-Za-z]?(?:[-.]\d+[A-Za-z]?)+(?:\s*\([A-Za-z0-9.]{1,6}\))*|\([^)]{1,14}\)(?:\s*-\s*\([^)]{1,14}\))?|\[[^\]]{1,14}\]|(?:and|or)(?=\s*\()|(?:MFC|JCC|FC|TFER|CRFC)\s+\d[\d.-]*(?:\s*\([^)]{1,14}\))*|\d{1,2}\.(?=\s)|corrective actions:|[,;]|repeat|corrected on site|cos)\s*[:,;-]?\s*/i;
const MAX_LEN = 80;

function stripCodes(s) {
  let out = s.replace(ITEM_NO_RE, '');
  for (let i = 0; i < 16; i++) {
    const next = out.replace(CITE_RE, '');
    if (next === out) break;
    out = next;
  }
  return out.trim();
}

// A code citation or "Corrective Actions:" after the title starts the
// citation text; keep the title before it.
const MID_CITE_RE = /\s*(?:corrective actions:|:?\s+\d+-\d+\.\d+)/i;

function firstSentence(s) {
  // The inspector's comment usually follows "**"; the code title comes first.
  let t = s.split('**')[0].trim() || s.replace(/\*\*/g, '').trim();
  const mid = t.search(MID_CITE_RE);
  if (mid >= 12) t = t.slice(0, mid);
  const m = t.match(/^(.+?[a-z0-9)%])\s*\.(\s|$)/);
  if (m && m[1].length >= 12) t = m[1];
  return t
    .replace(/\s*\((?:OUT|IN|N\/O|N\/A)\)/g, '')
    .replace(/:\s*\d{1,2}$/, '')
    .replace(/[.;:,\s]+$/, '');
}

function clip(s) {
  if (s.length <= MAX_LEN) return s;
  const cut = s.slice(0, MAX_LEN);
  const sp = cut.lastIndexOf(' ');
  return `${(sp > 40 ? cut.slice(0, sp) : cut).replace(/[.,;:\s]+$/, '')}…`;
}

function capitalize(s) {
  if (!s) return s;
  // All-caps titles (Chicago, some Texas forms) read as shouting.
  const letters = s.replace(/[^A-Za-z]/g, '');
  if (letters.length > 8 && letters === letters.toUpperCase()) s = s.toLowerCase();
  return s[0].toUpperCase() + s.slice(1);
}

const looksRaw = t =>
  /(\.\.\.|…)\s*$/.test(t) || ITEM_NO_RE.test(t) || CITE_RE.test(t);

export const NO_DESCRIPTION = 'Item cited, no description given';

// The row for a citation with no words: the section's plain title, the
// citation itself, or NO_DESCRIPTION.
function citationTitle(source) {
  const title = foodCodeTitle(source);
  if (title) return title;
  const cite = source.replace(ITEM_NO_RE, '').replace(/[\s.,;:*-]+$/, '').trim();
  if (/\d+[A-Za-z]?(?:[-.]\d+)+/.test(cite)) {
    return clip(/^(?:\d+[-.]){1,2}\d/.test(cite) ? `Code ${cite}` : cite);
  }
  if (/corrected on[\s-]*site|\bcos\b/i.test(source)) return 'Corrected on site';
  return NO_DESCRIPTION;
}

export function findingTitle(item) {
  const text = String(item?.text || '').trim();
  const verbatim = String(item?.verbatim || '').trim();
  if (text && !looksRaw(text)) return text;
  const source = verbatim || text.replace(/(\.\.\.|…)\s*$/, '');
  if (!source) return '';
  const cleaned = clip(capitalize(firstSentence(stripCodes(source))));
  return cleaned || citationTitle(source);
}

// Sentence case for an all-caps line: every sentence starts with a capital.
function sentenceCase(s) {
  const letters = s.replace(/[^A-Za-z]/g, '');
  if (!(letters.length > 8 && letters === letters.toUpperCase())) return s ? s[0].toUpperCase() + s.slice(1) : s;
  return s.toLowerCase().replace(/(^|[.!?]\s+)([a-z])/g, (m, a, b) => a + b.toUpperCase());
}

/**
 * A finding laid out for a page that shows everything (the restaurant
 * page): `title`, the plain phrase, else the first part of the inspector's
 * line (the form item's title before a code, or its first sentence);
 * `words`, the rest of the line in full, never cut; `cite`, what was cited
 * ("Item 43 · 3-304.12"). The item number and code citations come off the
 * front of the words into `cite`; nothing the line says is dropped.
 */
export function findingParts(item) {
  const text = String(item?.text || '').trim();
  const phrase = text && !looksRaw(text) ? text : '';
  const verbatim = String(item?.verbatim || '').trim() || text.replace(/(\.\.\.|…)\s*$/, '');
  const rest = stripCodes(verbatim);
  const prefix = verbatim.slice(0, verbatim.length - rest.length).replace(/[\s.,;:*-]+$/, '').trim();
  const m = /^(?:item\s*)?(\d{1,3}[a-z]?)(?:\s*[:.)-](?:\s+(.*))?)?$/i.exec(prefix);
  const cites = m ? [`Item ${m[1]}`, m[2] || ''] : [prefix];
  const cite = () => cites.filter(Boolean).join(' · ');
  const full = rest && /[a-z]/i.test(rest) ? sentenceCase(rest) : '';
  const clean = t => t.replace(/\s*\*\*\s*/g, ' ').replace(/\s+/g, ' ').trim();
  if (phrase) {
    const words = clean(full);
    const same = words.replace(/[.\s]+$/, '').toLowerCase() === phrase.replace(/[.\s]+$/, '').toLowerCase();
    return { title: phrase, words: same ? '' : words, cite: cite() };
  }
  if (!full) return { title: verbatim ? citationTitle(verbatim) : '', words: '', cite: cite() || verbatim };
  // Ohio's form: the code's own text, then the inspector's words after '**'
  const star = full.indexOf('**');
  if (star >= 8) {
    const tail = clean(full.slice(star));
    if (tail) return { title: clean(full.slice(0, star)).replace(/[\s.]+$/, ''), words: sentenceCase(tail), cite: cite() };
  }
  const line = clean(full);
  // The form item's title, then a code and the inspector's words (Chicago:
  // "Thermometers provided & accurate: 6-301.14 observed ...")
  const mid = line.search(MID_CITE_RE);
  if (mid >= 12) {
    let tail = line.slice(mid).trim();
    if (/^corrective actions:/i.test(tail)) return { title: line.slice(0, mid).replace(/[\s.:]+$/, ''), words: tail, cite: cite() };
    tail = tail.replace(/^:\s*/, '');
    const code = /^(\d+-\d+\.\d+[A-Za-z0-9()]*)\s*[:.,-]?\s*/.exec(tail);
    if (code) { cites.push(code[1]); tail = tail.slice(code[0].length); }
    if (/[a-z]/i.test(tail)) {
      return { title: line.slice(0, mid).replace(/[\s.:]+$/, ''), words: sentenceCase(tail), cite: cite() };
    }
  }
  // A form item's title, a colon and what was seen (Chicago before codes:
  // "Adequate handwashing sinks properly supplied and accessible: observed ...")
  const colon = /^([^:\d]{8,80}):\s+(\S+(?:\s+\S+){2,}.*)$/.exec(line);
  if (colon) return { title: colon[1].trim(), words: colon[2][0].toUpperCase() + colon[2].slice(1), cite: cite() };
  // Else the first sentence leads and the rest follows
  const s1 = /^(.{12,}?[a-z0-9)%])\.\s+([A-Z].*)$/.exec(line);
  if (s1) return { title: s1[1], words: s1[2], cite: cite() };
  return { title: line, words: '', cite: cite() };
}
