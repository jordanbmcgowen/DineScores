// node tests/test_findings.mjs
import assert from 'node:assert/strict';
import { inspectionFindings, lineSeverity, defaultInspectionId, emptyFindingsNote, inspectorNotes, findingCount, isNoteLine } from '../src/findings.js';

// The Charlotte Pizza Hut report of 2026-09-18: eight lines, every one shown
// (the record's summaries hold at most five).
const lines = [
  ['general', 'priority_foundation', 'Management, food & conditional employee; knowledge, responsibilities & reporting: 2-103.11(O) Observed an incomplete employee health policy.'],
  ['sanitation', 'priority', 'Food-contact surfaces: cleaned & sanitized: 4-501.114 Observed sanitizer at 0ppm at sink and dish machine.'],
  ['pest', 'core', 'Insects & rodents not present; no unauthorized animals: 6-501.111 Observed flies around the kitchen area during inspection.'],
  ['hygiene', 'core', 'Personal cleanliness: 2-402.11 Observed employees working with food without hair covers.'],
  ['sanitation', 'core', 'Wiping cloths: properly used & stored: 3-304.14(B) Observed in use wet wiping cloths held in solution at 0ppm quat.'],
  ['cleanliness', 'core', 'Non-food contact surfaces clean: 4-601.11(C) Observed oil buildup/debris on shelving units throughout the facility.'],
  ['plumbing', 'core', 'Plumbing installed; proper backflow devices: 5-205.15 Observed small water leak.'],
  ['cleanliness', 'core', 'Physical facilities installed, maintained & clean: 6-501.12 Observed heavy dust buildup on floors under equipment.'],
];
const summaries = [
  { text: 'Flies/Gnats present', verbatim: lines[2][2].slice(0, 200), severity: 'CRITICAL' },
  { text: 'Sanitizer too weak', verbatim: lines[1][2].slice(0, 200), severity: 'WARNING' },
];
const items = inspectionFindings(lines, summaries);
assert.equal(items.length, 8, 'every cited line is shown');
assert.equal(items[0].text, 'Flies/Gnats present');
assert.equal(items[0].severity, 'CRITICAL');
assert.ok(items.some(i => i.text === 'Sanitizer too weak' && i.severity === 'WARNING'));
assert.ok(items.every((it, k) => k === 0 || ({ CRITICAL: 3, WARNING: 2, INFO: 1 }[items[k - 1].severity] >= { CRITICAL: 3, WARNING: 2, INFO: 1 }[it.severity])),
  'worst first');
assert.ok(items.some(i => /hair covers/.test(i.verbatim)), 'lines without a summary keep their text');
// An earlier visit gets no summaries: the keyword rule labels every line.
const older = inspectionFindings(lines.slice(3, 5));
assert.deepEqual(older.map(i => i.severity), ['WARNING', 'INFO']);
assert.ok(/wiping cloths/.test(older[0].verbatim));
assert.equal(older[0].text, '');
assert.deepEqual(inspectionFindings([]), []);
assert.deepEqual(inspectionFindings(null), []);
assert.equal(lineSeverity('Observed rodent droppings under the fryer'), 'CRITICAL');
assert.equal(lineSeverity('Gap under the back door'), 'INFO');
assert.equal(lineSeverity('Raw chicken at 47F in a warm reach-in'), 'WARNING');
assert.equal(lineSeverity('Floors soiled under equipment'), 'INFO');
// The default visit is the latest scored one, never an ungraded follow-up.
assert.equal(defaultInspectionId([{ id: 'f', ungraded: true }, { id: 'a' }, { id: 'b' }]), 'a');
assert.equal(defaultInspectionId([]), null);
assert.equal(emptyFindingsNote({ rs: 100 }), 'clean');
assert.equal(emptyFindingsNote({ rs: 94 }), 'unpublished');
assert.equal(emptyFindingsNote({ rs: 65, os: 100 }), 'unpublished');
// The inspector's notes (tier 'note'): shown in full under their own
// heading, never as findings, unless the pipeline counted one as a problem
// no cited line names ('note-<tier>').
const withNotes = [
  ['temp', 'priority', 'Chicken at 50F, too warm, in the prep cooler.'],
  ['note', 'note', 'Coolers <45F: OK. Discussed cooling of rice with the manager.'],
  ['note', 'note-on-cited', 'Photo of the prep cooler'],
  ['note', 'note-priority_foundation', 'Sanitizer bucket at 0 ppm behind the bar.'],
];
const shown = inspectionFindings(withNotes);
assert.deepEqual(shown.map(i => [i.verbatim, i.severity, !!i.fromNote]), [
  ['Chicken at 50F, too warm, in the prep cooler.', 'WARNING', false],
  ['Sanitizer bucket at 0 ppm behind the bar.', 'WARNING', true],
]);
assert.deepEqual(inspectorNotes(withNotes), ['Coolers <45F: OK. Discussed cooling of rice with the manager.', 'Photo of the prep cooler']);
assert.equal(findingCount(withNotes), 2);
assert.equal(findingCount(withNotes.slice(1, 3)), 0);
assert.ok(isNoteLine(withNotes[1]) && !isNoteLine(withNotes[0]));
assert.deepEqual(inspectorNotes(null), []);
console.log('findings: ok');
