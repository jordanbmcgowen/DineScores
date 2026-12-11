// node tests/test_visit_grade.mjs
import assert from 'node:assert/strict';
import { visitLetters, trendInfo, recordTextCap, gradeVisitOf, scoreLetter } from '../src/visitGrade.js';

// East China, Louisville (2026-12-11): a roach in the sugar bin at 92 made
// the place an F (Jev's reading; the browser's regex does not see it), and
// the card showed three A bars and "Consistently clean" under "F Avoid".
const record = { d: '2026-12-01', rs: 92, ws: 94, vg: 'F' };
const eastChina = [
  { id: 'e_20261201', date: '2026-12-01', rs: 92, v: [['pest_control', 'priority', 'Presence of insects. Roach observed inside sugar storage bin.']] },
  { id: 'e_20260407', date: '2026-04-07', rs: 98, v: [] },
  { id: 'e_20250902', date: '2025-09-02', rs: 98, v: [] },
];
assert.equal(recordTextCap(record), 'F');
let letters = visitLetters(eastChina, record, eastChina[0]);
assert.deepEqual(eastChina.map(s => letters.get(s)), ['F', 'A', 'A']);
assert.equal(trendInfo(eastChina, letters).label, 'Failed last scored inspection');
// The graded visit is found without the report too (embedded history).
letters = visitLetters(eastChina.map(({ v, ...s }) => s), record);
assert.deepEqual([...letters.values()], ['F', 'A', 'A']);

// A clean record keeps its score letters and its label.
const clean = { d: '2026-12-01', rs: 96, ws: 97, vg: 'A' };
const cleanHist = [
  { id: 'c1', date: '2026-12-01', rs: 96, v: [['x', 'core', 'Floor dirty under the fryer.']] },
  { id: 'c2', date: '2026-05-01', rs: 98, v: [] },
];
assert.equal(recordTextCap(clean), null);
letters = visitLetters(cleanHist, clean);
assert.deepEqual([...letters.values()], ['A', 'A']);
assert.equal(trendInfo(cleanHist, letters).label, 'Consistently clean');

// The graded visit follows the record both ways: a regex F that Jev
// cleared (the record is an A) is not an F bar.
const cleared = { d: '2026-12-01', rs: 95, ws: 95, vg: 'A' };
const clearedHist = [{ id: 'k1', date: '2026-12-01', rs: 95, v: [['pest', 'priority', 'Live roaches observed in the dry storage area.']] }];
assert.equal(visitLetters(clearedHist, cleared).get(clearedHist[0]), 'A');

// An earlier visit keeps its score's letter: no text decision is stored
// per visit, and the regex alone made false F's of lines Jev had cleared.
const now = { d: '2026-12-01', rs: 95, ws: 93, vg: 'A' };
const hist = [
  { id: 'n1', date: '2026-12-01', rs: 95, v: [] },
  { id: 'n2', date: '2026-06-03', rs: 94, v: [['pest', 'priority', 'INSECTS, RODENTS, & ANIMALS NOT PRESENT: OUTER OPENINGS NOT PROTECTED. OBSERVED REAR EXIT DOOR NOT RODENT PROOF.']] },
  { id: 'n3', date: '2026-01-01', rs: 84, v: [] },
];
letters = visitLetters(hist, now);
assert.deepEqual(hist.map(s => letters.get(s)), ['A', 'A', 'B']);
assert.equal(trendInfo(hist, letters).label, 'Mostly clean');

// A C cap (a minor pest finding, `tc`) lowers the graded visit to a C.
const capped = { d: '2026-12-01', rs: 97, ws: 96, vg: 'C', tc: 1 };
const cappedHist = [{ id: 'm1', date: '2026-12-01', rs: 97 }, { id: 'm2', date: '2026-02-01', rs: 99 }];
letters = visitLetters(cappedHist, capped);
assert.deepEqual([...letters.values()], ['C', 'A']);
assert.equal(trendInfo(cappedHist, letters).label, 'Declining');

// A low weighted score explains the record's letter: no cap on the visit.
const low = { d: '2026-12-01', rs: 95, ws: 78, vg: 'C' };
assert.equal(recordTextCap(low), null);
const lowHist = [{ id: 'l1', date: '2026-12-01', rs: 95 }, { id: 'l2', date: '2026-03-01', rs: 60 }];
letters = visitLetters(lowHist, low);
assert.deepEqual([...letters.values()], ['A', 'F']);

// No weighted score: the record's own score stands in; neither: no cap.
assert.equal(recordTextCap({ vg: 'F', rs: 93 }), 'F');
assert.equal(recordTextCap({ vg: 'F' }), null);
assert.equal(recordTextCap(null), null);

// Same-day reports: the one with the record's score is the graded visit.
const twoReports = [
  { id: 'a', date: '2026-12-01', rs: 100 },
  { id: 'b', date: '2026-12-01', rs: 91 },
];
assert.equal(gradeVisitOf(twoReports, { d: '2026-12-01', rs: 91 }), twoReports[1]);
assert.equal(gradeVisitOf(twoReports, { d: '2026-11-01', rs: 91 }), null);
letters = visitLetters(twoReports, { d: '2026-12-01', rs: 91, ws: 92, vg: 'F' });
assert.deepEqual(twoReports.map(s => letters.get(s)), ['A', 'F']);

assert.equal(scoreLetter(89.5), 'B');
assert.equal(scoreLetter(70), 'C');
console.log('test_visit_grade: ok');
