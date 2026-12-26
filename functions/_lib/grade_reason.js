/**
 * Why a place is an F when its DineScores score is 70 or more.
 *
 * The grade is an F when the blend of the last three inspections is under 70,
 * and also, whatever the blend, when the latest inspection scored under 70
 * on its own (a closure or a failed result is capped at 65 there) or when it
 * recorded live pests, droppings or sewage (the text rule). On 2026-12-24
 * about two thirds of the embedded F's had a blended score of 70 or more
 * (Dallas: 62 of 66), so a list that showed "F 91" with nothing beside it
 * read as a mistake, or as an official failed inspection it never was.
 *
 * `gradeReason` names the one cause the record supports, most serious first:
 * a closure, live pests or droppings, sewage, a failed result the health
 * department itself recorded, then a latest inspection that scored under 70.
 * It never calls a DineScores F a failed inspection unless the department's
 * own result says so. With nothing to go on it answers null and the page
 * says nothing rather than guess.
 *
 * Pure apart from readReasonFacts, which reads the restaurants' summaries and
 * their latest day's inspections by primary key and index (never a scan).
 * Shared by the city pages (functions/_lib/city_page.js, the static fallback
 * in scripts/seo/build_seo.mjs) and the public API and MCP server
 * (functions/_lib/public_api.js, `apiReason`). Tests: node
 * tests/test_city_page.mjs, node tests/test_public_api.mjs.
 */
import { hasActivePestOrSewage, pestFindingIsMinor, noteHazardText, findingsOnly } from '../../src/grading.js';
import { officialScoreKind, officialScoreText } from '../../src/officialScore.js';

// From this score up an F owes a reason. Under it the score says why, so a
// reason is shown there only when the record names a closure, a failed
// result, live pests or sewage: Waco fails a visit at 15 demerits, and an F
// at 66 beside "15 demerits" read as a contradiction.
export const REASON_SCORE_MIN = 70;

export const REASON_TEXT = {
  closure: 'Closure recorded at its latest inspection',
  pests: 'Live pests or droppings recorded',
  sewage: 'Sewage problem recorded',
  failed: "Failed inspection (the health department's own result)",
};
const lowText = score => `Latest inspection scored ${score}`;

// The summary phrases the text rule's F stands on (jev_reader
// HAZARD_REQUIRED_BY_PHRASE: shown only when the hazard question saw vermin
// or sewage). "Pests found" is a cited pest item with nothing seen and never
// forces an F, so it is not here.
const PEST_PHRASES = new Set(['Roaches found', 'Live roaches found', 'Rodents or droppings found', 'Rodent activity detected']);
const SEWAGE_PHRASES = new Set(['Sewage backup/issue']);

// A department's own result. A closure: "Closed", "Closure", "Closed by
// COA", "Establishment Closed by DOHMH", "Ordered to Close", a suspended
// permit, a red placard. Not "Fail without Closure", a reopening or a
// clearance.
const CLOSURE_RE = /\bclos(?:ed|ure)\b|\bsuspen(?:ded|sion)\b|\bimminent\b|\bordered\s+to\s+close\b|\bcease\b|^\s*red\b|\bred\s+placard\b/i;
const NOT_CLOSURE_RE = /\bwithout\s+closure\b|\bre-?open|\breinstat|\bcleared\b|\bnot\s+closed\b|\bout\s+of\s+business\b/i;
// A failed result: the department's own word is "Fail" or "Failed", nothing
// softer. "Unsatisfactory" is not one: King County gives it to 28% of routine
// inspections (4,379 of 15,446 in 2026), and for a few hours on 2026-12-25
// Seattle's page called those failed inspections. Nor are "Unacceptable" (a
// rating) or "Not Pass" (a re-inspection is due).
const FAILED_RE = /\bfail(?:ed|s|ure)?\b/i;
const SEWAGE_WORD_RE = /sewage|sewer|septic/i;

const num = x => (x === null || x === undefined || x === '' ? NaN : Number(x));

/** The score a list shows beside the grade: the blend, else the latest. */
export function shownScore(row) {
  const w = num(row && (row.weighted_score ?? row.ws));
  if (Number.isFinite(w)) return w;
  const s = num(row && (row.risk_score ?? row.rs));
  return Number.isFinite(s) ? s : NaN;
}

/** True when an F's shown score is 70 or more, so the page owes a reason. */
export function needsReason(row) {
  const grade = row && (row.vetted_grade ?? row.vg);
  return grade === 'F' && shownScore(row) >= REASON_SCORE_MIN;
}

/** True for every F: the rows whose reason facts are read. */
export function isF(row) {
  return (row && (row.vetted_grade ?? row.vg)) === 'F';
}

function phraseTexts(summaries) {
  const list = Array.isArray(summaries) ? summaries : [];
  return list.map(v => (typeof v === 'string' ? v : (v && v.text) || '')).filter(Boolean);
}

function lineText(v) {
  if (Array.isArray(v)) {
    const text = String(v[2] ?? '');
    return String(v[1] ?? '').startsWith('note') ? noteHazardText(text) : text;
  }
  return typeof v === 'string' ? v : '';
}

/** 'pests', 'sewage' or null: what the lines' text rule would force an F on. */
export function hazardOfLines(lines) {
  let pests = false;
  for (const v of Array.isArray(lines) ? lines : []) {
    const text = lineText(v);
    if (!text || !hasActivePestOrSewage(text) || pestFindingIsMinor(text)) continue;
    if (SEWAGE_WORD_RE.test(findingsOnly(text))) return 'sewage';
    pests = true;
  }
  return pests ? 'pests' : null;
}

/** 'closure', 'failed' or null for a department's results text(s). */
export function verdictOf(results) {
  let failed = false;
  for (const r of Array.isArray(results) ? results : [results]) {
    const t = String(r || '');
    if (!t) continue;
    if (CLOSURE_RE.test(t) && !NOT_CLOSURE_RE.test(t)) return 'closure';
    if (FAILED_RE.test(t)) failed = true;
  }
  return failed ? 'failed' : null;
}

/**
 * The reason an F at 70 or more is an F, or null.
 *   grade, score   the record's letter and the score a list shows beside it
 *   latestScore    the latest inspection's own score (restaurants.risk_score)
 *   summaries      its summary phrases (restaurants.summaries, data.js vs)
 *   results        the latest day's results text, one per report
 *   lines          the latest day's stored lines ([category, tier, text])
 * Returns { code, text } with code closure | pests | sewage | failed | low;
 * under a score of 70 only the first four (the score already says the rest).
 */
export function gradeReason({ grade, score, latestScore, summaries, results, lines } = {}) {
  if (grade !== 'F') return null;
  const owed = num(score) >= REASON_SCORE_MIN;
  const verdict = verdictOf(results);
  const reason = code => ({ code, text: REASON_TEXT[code] });
  if (verdict === 'closure') return reason('closure');
  const phrases = phraseTexts(summaries);
  const hazard = phrases.some(p => PEST_PHRASES.has(p)) ? 'pests'
    : phrases.some(p => SEWAGE_PHRASES.has(p)) ? 'sewage'
      : hazardOfLines(lines);
  if (hazard) return reason(hazard);
  if (verdict === 'failed') return reason('failed');
  // under 70 the score itself says this much
  const latest = num(latestScore);
  if (owed && Number.isFinite(latest) && latest < REASON_SCORE_MIN) return { code: 'low', text: lowText(Math.round(latest)) };
  return null;
}

// The codes /api/v1 and the MCP tools give a reason (`grade_reason.code`):
// API values, so they stay as they are.
export const API_REASON_CODES = {
  closure: 'closure',
  pests: 'live_pests',
  sewage: 'sewage',
  failed: 'failed_inspection',
  low: 'low_latest_inspection',
  score: 'score',
};

/**
 * `grade_reason` for the public API: { code, text } for a C or an F, null for
 * any other grade. The reason a page shows beside an F, else the plain one,
 * its score; null when the record says neither (an F at 70 or more with
 * nothing on file, a C capped below its score: `grade_note` covers those).
 */
export function apiReason(row, facts) {
  const grade = row && (row.vetted_grade ?? row.vg);
  const score = shownScore(row);
  const reason = rowReason(row, facts);
  if (reason) return { code: API_REASON_CODES[reason.code], text: reason.text };
  if (!Number.isFinite(score)) return null;
  if (grade === 'F' && score < REASON_SCORE_MIN) {
    return { code: API_REASON_CODES.score, text: `Its score of ${score} is under 70` };
  }
  if (grade === 'C' && score >= REASON_SCORE_MIN && score < 80) {
    return { code: API_REASON_CODES.score, text: `Its score of ${score} is between 70 and 79` };
  }
  return null;
}

/**
 * The department's own number for the latest inspection, for a table cell:
 * '94' for a 0-100 score, '12 penalty points', '0 demerits'; '' when it
 * published none (src/officialScore.js has the units).
 */
export function officialCell(source, os) {
  const text = officialScoreText(source, os);
  if (!text) return '';
  return officialScoreKind(source) === 'score' ? text.replace(/^Official score\s+/, '') : text;
}

/** "The health department's own score for that inspection was 61." / "The
 * health department recorded 12 penalty points." ('' with no number). */
export function officialSentence(source, os) {
  const cell = officialCell(source, os);
  if (!cell) return '';
  return officialScoreKind(source) === 'score'
    ? `The health department's own score for that inspection was ${cell}.`
    : `The health department recorded ${cell} for that inspection.`;
}

// D1 refuses a statement with more than 100 bound parameters: an id and a
// date each, 40 rows a statement.
export const REASON_CHUNK = 40;
// The most F rows one page reads reasons for (the lowest, newest and A-Z
// lists of a big city together hold about 360 rows).
export const REASON_ROWS_MAX = 400;

const isoDay = d => (/^\d{4}-\d{2}-\d{2}/.test(d || '') ? String(d).slice(0, 10) : '');

/**
 * What gradeReason needs for each row that owes a reason, keyed by id:
 * { summaries, results: [...], lines: [...] }. Reads by primary key and
 * through idx_inspections_restaurant only, REASON_CHUNK rows a statement,
 * one batch.
 */
export async function readReasonFacts(db, rows) {
  const want = [];
  const seen = new Set();
  for (const r of rows || []) {
    if (!r || !r.id || seen.has(r.id) || !isF(r)) continue;
    seen.add(r.id);
    want.push(r);
    if (want.length >= REASON_ROWS_MAX) break;
  }
  const facts = new Map();
  if (!want.length) return facts;
  const statements = [];
  const chunks = [];
  for (let i = 0; i < want.length; i += REASON_CHUNK) {
    const chunk = want.slice(i, i + REASON_CHUNK);
    chunks.push(chunk);
    const ids = chunk.map(r => r.id);
    const days = [...new Set(chunk.map(r => isoDay(r.inspection_date)).filter(Boolean))];
    const idMarks = ids.map(() => '?').join(',');
    statements.push(db.prepare(`SELECT id, summaries FROM restaurants WHERE id IN (${idMarks})`).bind(...ids));
    statements.push(days.length
      ? db.prepare(
        `SELECT restaurant_id, inspection_date, results, violations
           FROM inspections INDEXED BY idx_inspections_restaurant
          WHERE restaurant_id IN (${idMarks}) AND inspection_date IN (${days.map(() => '?').join(',')})`
      ).bind(...ids, ...days)
      : null);
  }
  const answers = await db.batch(statements.filter(Boolean));
  let k = 0;
  const parse = (text, fallback) => {
    if (typeof text !== 'string' || !text) return fallback;
    try { return JSON.parse(text); } catch { return fallback; }
  };
  chunks.forEach((chunk, n) => {
    const day = new Map(chunk.map(r => [r.id, isoDay(r.inspection_date)]));
    for (const r of chunk) facts.set(r.id, { summaries: [], results: [], lines: [] });
    const summaryRows = (answers[k++] || {}).results || [];
    for (const row of summaryRows) {
      const f = facts.get(row.id);
      if (f) f.summaries = parse(row.summaries, []);
    }
    if (!statements[2 * n + 1]) return;
    const visitRows = (answers[k++] || {}).results || [];
    for (const row of visitRows) {
      const f = facts.get(row.restaurant_id);
      if (!f || isoDay(row.inspection_date) !== day.get(row.restaurant_id)) continue;
      if (row.results) f.results.push(String(row.results));
      const lines = parse(row.violations, []);
      if (Array.isArray(lines)) f.lines.push(...lines);
    }
  });
  return facts;
}

/** The reason for a database row, from readReasonFacts's map. */
export function rowReason(row, facts) {
  if (!isF(row)) return null;
  const f = (facts && facts.get(row.id)) || {};
  return gradeReason({
    grade: row.vetted_grade,
    score: shownScore(row),
    latestScore: row.risk_score,
    summaries: f.summaries,
    results: f.results,
    lines: f.lines,
  });
}
