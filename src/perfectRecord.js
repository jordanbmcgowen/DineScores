// "Perfect inspection": a restaurant whose latest full inspection scored
// 100 with nothing cited, and how many such inspections it has had in a row
// (owner's ask, 2026-12-22: a badge a restaurant can share when it has "a
// health inspection with no deviations", and something more for three in a
// row). Pure, shared by the restaurant page, the badge image endpoint and
// their tests. It states a fact from the stored record and is never a
// grade: nothing here feeds scoring.
//
// About one restaurant in three holds a perfect latest inspection
// (2026-12-22, data.js sample: 19,409 of 59,698) and 11% of those with
// three visits on file have three in a row, so "perfect" is a badge on the
// page and the streak is what is rare. Departments differ widely (Mississippi
// 84% perfect, Dallas 12%, New York City none), which is why the badge says
// what the record shows and never ranks one city's places against another's.

import { isNoteLine, isCountedNote } from './findings.js';

// The latest inspection must be this recent for the page to call it out.
export const PERFECT_MAX_AGE_DAYS = 548; // 18 months, as "Low scores near me"

// Visits closer together than this are one inspection: the routine visit
// and its return visits. Routine inspections come months apart; follow-ups
// come within days or weeks.
export const PERFECT_CYCLE_GAP_DAYS = 60;

// Departments whose public record leaves out part of what an inspector
// cites, so "nothing cited" there does not mean a clean visit. Keyed by
// source label; add a source here when its fetcher's note says the same.
export const PARTIAL_RECORD_SOURCES = new Set([
  'Anne Arundel County Department of Health', // Maryland's critical items only
  'NH DHHS Food Protection',                  // priority violations only
  'Macomb County Health Department',          // priority and priority foundation only
  'Arkansas Department of Health',            // risk factor items only
  'City of Berkeley Environmental Health',    // ten yes/no flags, no findings
]);

// The findings of one stored inspection counted in SQL, so a reader that
// only needs the streak (the badge image) does not pull every line's text:
// cited lines and counted notes, 0 for none, -1 for text that is not JSON.
// The same rule as findingCount in src/findings.js.
export const PERFECT_CITED_SQL = `CASE
  WHEN violations IS NULL OR violations = '' THEN 0
  WHEN NOT json_valid(violations) THEN -1
  ELSE (SELECT COUNT(*) FROM json_each(inspections.violations) j
         WHERE COALESCE(json_extract(j.value, '$[1]'), '') NOT LIKE 'note%'
            OR json_extract(j.value, '$[1]') IN ('note-priority', 'note-priority_foundation', 'note-core'))
  END`;

// A visit that is not a full inspection: it looks at what an earlier visit
// cited, at one complaint, or at a kitchen before it opens. A clean one is
// not a perfect inspection, and one that cites something still ends a
// streak. Read off the stored inspection_type, which every source words its
// own way ('Routine (Follow-up)', 'Re-inspection', 'Complaint Partial').
const PARTIAL_VISIT_RE = /follow[\s-]*up|re[\s-]*insp|re[\s-]*check|re[\s-]*score|complaint|pre[\s-]*op|licensing|\bopening\b|^reopening$/i;

// The other words the grading rule reads as a follow-up (FOLLOWUP_TYPE_WORDS
// in the pipeline: "a follow-up or re-inspection can lower a grade but never
// raise it", 2026-12-24), with its exception for a type that names a routine
// or standard visit. A visit that cannot lift a grade cannot earn a badge.
const FOLLOWUP_WORDS_RE = /re[\s-]*visit|compliance|^compl$/i;
const ROUTINE_WORDS_RE = /routine|standard/i;

const typeOf = h => String(h?.inspection_type ?? h?.type ?? '').trim();
const dateOf = h => String(h?.inspection_date ?? h?.date ?? '').slice(0, 10);
const scoreOf = h => (Number.isFinite(h?.risk_score) ? h.risk_score : h?.rs);

function linesOf(h) {
  const v = h?.violations ?? h?.v;
  if (Array.isArray(v)) return v;
  if (typeof v !== 'string' || !v) return [];
  try {
    const parsed = JSON.parse(v);
    return Array.isArray(parsed) ? parsed : null;
  } catch {
    return null; // unreadable lines are never read as "nothing cited"
  }
}

/**
 * True when one stored report scored 100 and cites nothing (notes aside).
 * A row may carry `cited`, the count of its findings worked out in SQL
 * (PERFECT_CITED_SQL), in place of the lines themselves.
 */
export function reportIsPerfect(h) {
  if (scoreOf(h) !== 100) return false;
  if (h && h.cited !== undefined && h.cited !== null) return h.cited === 0;
  const lines = linesOf(h);
  if (!lines) return false;
  return !lines.some(v => !isNoteLine(v) || isCountedNote(v));
}

/** True for a full inspection (not a follow-up, recheck or complaint visit). */
export function isFullInspection(h) {
  const t = typeOf(h);
  if (PARTIAL_VISIT_RE.test(t)) return false;
  return !(FOLLOWUP_WORDS_RE.test(t) && !ROUTINE_WORDS_RE.test(t));
}

function daysBetween(a, b) {
  return Math.round((Date.parse(b + 'T00:00:00Z') - Date.parse(a + 'T00:00:00Z')) / 86400000);
}

/**
 * The restaurant's perfect-inspection record, or null when it has none to
 * show: { streak, date, since, ranOut }.
 *
 * `row` is the restaurants row (vetted_grade, risk_score, inspection_date,
 * source); `history` its stored inspections (any order), each with
 * inspection_date, risk_score, inspection_type and violations. `today` is
 * 'YYYY-MM-DD'.
 *
 * Visits are grouped into inspections first: a visit less than
 * PERFECT_CYCLE_GAP_DAYS after the one before it belongs to the same
 * inspection. Many departments file a return visit under the routine form's
 * own type (Plano: an 88 on Oct 19, then five clean visits by Dec 14, all
 * "Retail Food Establishment 2025"), so a run of quick clean rechecks after
 * a finding would otherwise read as "5 perfect inspections in a row". An
 * inspection is perfect only when every visit in it is, and it counts
 * toward the streak when at least one of its visits is a full inspection by
 * its type. A clean follow-up on its own is skipped; an inspection with a
 * finding or a score under 100 anywhere in it ends the streak.
 *
 * `truncated` says the history was cut at a row limit: the oldest
 * inspection in it may be missing its first visit, so it is never counted.
 * `ranOut` is true when the streak runs to the end of what was given.
 */
export function perfectRecord(row, history, today = new Date().toISOString().slice(0, 10), { truncated = false } = {}) {
  if (!row || row.vetted_grade !== 'A' || row.risk_score !== 100) return null;
  if (PARTIAL_RECORD_SOURCES.has(String(row.source ?? row.src ?? '').trim())) return null;
  const latest = dateOf(row);
  if (!/^\d{4}-\d{2}-\d{2}$/.test(latest)) return null;
  const age = daysBetween(latest, today);
  if (!(age >= -1 && age <= PERFECT_MAX_AGE_DAYS)) return null;

  const days = new Map();
  for (const h of Array.isArray(history) ? history : []) {
    const d = dateOf(h);
    if (!/^\d{4}-\d{2}-\d{2}$/.test(d) || d > latest) continue;
    const day = days.get(d) || { perfect: true, full: false };
    if (!reportIsPerfect(h)) day.perfect = false;
    if (isFullInspection(h)) day.full = true;
    days.set(d, day);
  }
  if (!days.has(latest)) return null;

  // Oldest first: a gap of PERFECT_CYCLE_GAP_DAYS or more starts a new inspection.
  const cycles = [];
  let prev = null;
  for (const d of [...days.keys()].sort()) {
    const day = days.get(d);
    if (prev === null || daysBetween(prev, d) >= PERFECT_CYCLE_GAP_DAYS) {
      cycles.push({ start: d, perfect: true, full: false });
    }
    const cycle = cycles[cycles.length - 1];
    if (!day.perfect) cycle.perfect = false;
    if (day.full) cycle.full = true;
    prev = d;
  }
  if (truncated) cycles.shift();
  const newest = cycles[cycles.length - 1];
  if (!newest || !newest.perfect || !newest.full) return null;

  let streak = 0;
  let since = latest;
  let ranOut = true;
  for (let i = cycles.length - 1; i >= 0; i--) {
    const cycle = cycles[i];
    if (!cycle.perfect) { ranOut = false; break; }
    if (!cycle.full) continue;
    streak += 1;
    since = cycle.start;
  }
  return { streak, date: latest, since, ranOut };
}

/** 'Perfect inspection' or '3 perfect inspections in a row'. */
export function perfectLabel(record) {
  if (!record) return '';
  return record.streak >= 2 ? `${record.streak} perfect inspections in a row` : 'Perfect inspection';
}
