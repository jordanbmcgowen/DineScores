// The letter of each scored visit on the restaurant card: the bars, the
// "Every inspection" rows and the trend label ("Consistently clean").
// Pure presentation: the record's grade (`vg`) is decided by the pipeline.
//
// Until 2026-12-11 the card lettered every visit by its score alone, so a
// place the text rule made an F (East China, Louisville: a roach in the
// sugar bin at 92) showed an A bar, an A row and "Consistently clean" under
// an F header. A visit's letter now follows the same rules as the grade:
//   - the visit the grade came from takes the record's own text cap, which
//     is Jev's reading of the full lines (the browser's regex can differ
//     from Jev both ways, so it is not asked about that visit);
//   - any other visit is its score's letter capped by the text rule on its
//     stored lines (`calculateGrade`, the mirror of the pipeline's regex):
//     pests or sewage an F, a dead or trapped pest only a C.

import { calculateGrade, buildViolationText } from './grading.js';

const RANK = { A: 3, B: 2, C: 1, F: 0 };

export const scoreLetter = s => (s >= 90 ? 'A' : s >= 80 ? 'B' : s >= 70 ? 'C' : 'F');

const num = x => (x == null || x === '' ? NaN : Number(x));

/** The cap the record's text rule put on its graded visit: the record's
 *  grade when it is worse than its weighted score's letter, else null.
 *  (`vg` = the weighted score's letter capped by the latest visit's text
 *  rule, `_apply_grades` in the pipeline.) */
export function recordTextCap(r) {
  if (!r || !(r.vg in RANK)) return null;
  const base = Number.isFinite(num(r.ws)) ? num(r.ws) : num(r.rs);
  if (!Number.isFinite(base)) return null;
  return RANK[r.vg] < RANK[scoreLetter(base)] ? r.vg : null;
}

/** The scored visit the record's grade came from: the given report, else
 *  the visit on the record's date with its score, else any on that date. */
export function gradeVisitOf(scored, r, gradeReport = null) {
  if (gradeReport) return gradeReport;
  if (!r || !r.d) return null;
  const sameDay = (scored || []).filter(s => s.date === r.d);
  return sameDay.find(s => num(s.rs) === num(r.rs)) || sameDay[0] || null;
}

/** Map from each scored visit (by object) to its letter. */
export function visitLetters(scored, r, gradeReport = null) {
  const gradeVisit = gradeVisitOf(scored, r, gradeReport);
  const cap = recordTextCap(r);
  const letters = new Map();
  for (const s of scored || []) {
    const score = Number.isFinite(num(s.rs)) ? num(s.rs) : 0;
    let g = scoreLetter(score);
    if (s === gradeVisit) {
      if (cap && RANK[cap] < RANK[g]) g = cap;
    } else if (Array.isArray(s.v) && s.v.length) {
      g = calculateGrade(score, buildViolationText(s.v));
    }
    letters.set(s, g);
  }
  return letters;
}

/** The trend label over the scored visits, newest first. "Consistently
 *  clean" only when every visit's letter is an A. */
export function trendInfo(scored, letters) {
  const grades = (scored || []).map(h => (letters && letters.get(h)) || scoreLetter(num(h.rs) || 0));
  const latest = grades[0];
  const prior = grades.slice(1);

  if (grades.every(g => g === 'A')) {
    return { label: 'Consistently clean', tone: 'A' };
  }
  if (latest === 'F') {
    return { label: 'Failed last scored inspection', tone: 'F' };
  }
  if (latest === 'A' && prior.length > 0 && prior[0] !== 'A') {
    return { label: 'Improving', tone: 'A' };
  }
  if (prior.length > 0 && RANK[latest] < RANK[prior[0]]) {
    return { label: 'Declining', tone: latest };
  }
  if (latest === 'A') {
    return { label: 'Mostly clean', tone: 'A' };
  }
  return { label: 'Mixed record', tone: latest };
}
