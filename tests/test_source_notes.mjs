// node tests/test_source_notes.mjs
// A note on how a health department publishes (src/sourceNotes.js), shown on
// the card, the restaurant page and /api/v1.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { SOURCE_NOTES, sourceNote } from '../src/sourceNotes.js';

let failed = 0;
function test(name, fn) {
  try { fn(); console.log(`ok - ${name}`); }
  catch (e) { failed++; console.error(`not ok - ${name}\n  ${e.stack}`); }
}

const read = p => readFileSync(new URL(p, import.meta.url), 'utf8');

test('Suffolk County says it posts no clean visits, in either record shape', () => {
  const note = sourceNote({ src: 'Suffolk County Department of Health Services' });
  assert.match(note, /only the inspections that found a problem/);
  assert.equal(sourceNote({ source: ' Suffolk County Department of Health Services ' }), note);
});

test('Monmouth County says its scanned reports are graded on the county rating', () => {
  const note = sourceNote({ src: 'Monmouth County NJ Health Department' });
  assert.match(note, /scanned image/);
  assert.match(note, /Satisfactory reads as an A, Conditionally Satisfactory as a C/);
});

test('Solano County says it posts major findings only', () => {
  const note = sourceNote({ src: 'Solano County Environmental Health' });
  assert.match(note, /only the major findings/);
  assert.doesNotMatch(note, /violation/i);
});

test('Spokane says its report lists items without points and can be a year old', () => {
  const note = sourceNote({ src: 'Spokane Regional Health District' });
  assert.match(note, /without points/);
  assert.match(note, /up to a year old/);
  assert.doesNotMatch(note, /violation|rating/i);
});

test('Riverside County says it posts only failed inspections and closures', () => {
  const note = sourceNote({ src: 'Riverside County Department of Environmental Health' });
  assert.match(note, /only the inspections that scored under 90 and the places it closed/);
  assert.match(note, /a later passing inspection does not show here/);
  assert.doesNotMatch(note, /violation|rating/i);
});

test('New York Agriculture and Markets says an A lists no findings', () => {
  const note = sourceNote({ src: 'New York State Department of Agriculture and Markets' });
  assert.match(note, /grocery stores, delis and bakeries/);
  assert.match(note, /only for a B or a C, so an A here shows no findings/);
  assert.doesNotMatch(note, /violation|rating/i);
});

test('other sources, and nothing, have no note', () => {
  assert.equal(sourceNote({ src: 'NYC Open Data' }), null);
  assert.equal(sourceNote({ src: 'toString' }), null);
  assert.equal(sourceNote({}), null);
  assert.equal(sourceNote(null), null);
});

test('every label is the pipeline source label, and every note is plain text', () => {
  const pipeline = read('../dinescores_pipeline.py');
  for (const [label, note] of Object.entries(SOURCE_NOTES)) {
    assert.ok(pipeline.includes(`'${label}'`), label);
    assert.doesNotMatch(note, /[<>—]/, label);
  }
});

test('the card, the restaurant page and the public API show it', () => {
  assert.match(read('../src/components/InspectionModal.jsx'), /sourceNote\(/);
  assert.match(read('../functions/restaurant/[slug].js'), /sourceNote\(/);
  assert.match(read('../functions/_lib/public_api.js'), /source_note: sourceNote\(/);
  assert.match(read('../functions/_lib/openapi.js'), /source_note:/);
});

if (failed) { console.error(`${failed} failed`); process.exit(1); }
