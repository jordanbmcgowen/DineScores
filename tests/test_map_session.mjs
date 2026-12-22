// node tests/test_map_session.mjs
// The map view kept in the tab (src/mapSession.js): what is kept, what is
// refused, and that it expires.
import assert from 'node:assert/strict';
import {
  MAP_SESSION_KEY, MAP_SESSION_TTL_MS, sanitizeMapSession, readMapSession,
  writeMapSession, reportIdFromHash,
} from '../src/mapSession.js';

let tests = 0;
const test = (name, fn) => { try { fn(); tests++; } catch (e) { console.error(`FAIL ${name}`); throw e; } };
const memory = () => {
  const m = new Map();
  return { getItem: k => (m.has(k) ? m.get(k) : null), setItem: (k, v) => m.set(k, String(v)), m };
};
const NOW = 1_800_000_000_000;
const view = {
  center: [-96.8, 32.78], zoom: 13.4, grades: ['C', 'F'],
  area: { city: 'Dallas', state: 'TX', metro: null, place: null },
  sort: 'score-asc', sortTouched: true, q: 'pizza', report: '0123456789abcdef',
};

test('a written view reads back the same', () => {
  const s = memory();
  assert.equal(writeMapSession(s, view, NOW), true);
  const r = readMapSession(s, NOW + 1000);
  assert.deepEqual(r.center, view.center);
  assert.equal(r.zoom, 13.4);
  assert.deepEqual(r.grades, ['C', 'F']);
  assert.deepEqual(r.area, { city: 'Dallas', state: 'TX', metro: null, place: null });
  assert.equal(r.sort, 'score-asc');
  assert.equal(r.sortTouched, true);
  assert.equal(r.q, 'pizza');
  assert.equal(r.report, '0123456789abcdef');
  assert.ok(s.m.has(MAP_SESSION_KEY));
});

test('a view older than the time limit is forgotten', () => {
  const s = memory();
  writeMapSession(s, view, NOW);
  assert.equal(readMapSession(s, NOW + MAP_SESSION_TTL_MS + 1), null);
  assert.ok(readMapSession(s, NOW + MAP_SESSION_TTL_MS - 1));
});

test('a view stamped far in the future is refused', () => {
  assert.equal(sanitizeMapSession({ ...view, v: 1, t: NOW + 5 * 60 * 1000 }, NOW), null);
});

test('bad camera values are refused whole', () => {
  for (const bad of [
    { center: [200, 30] }, { center: [-96, 95] }, { center: null },
    { zoom: 40 }, { zoom: NaN }, { zoom: '12' },
  ]) {
    assert.equal(sanitizeMapSession({ ...view, ...bad, v: 1, t: NOW }, NOW), null, JSON.stringify(bad));
  }
  assert.equal(sanitizeMapSession({ ...view, t: NOW }, NOW), null); // no version
  assert.equal(sanitizeMapSession(null, NOW), null);
});

test('unknown grades, sorts and odd values are dropped, not kept', () => {
  const r = sanitizeMapSession({
    ...view, v: 1, t: NOW, grades: ['A', 'Z', 'A', 3],
    sort: 'distance', q: 'q'.repeat(101), report: 'not-an-id',
    area: { city: 7, state: 'TEXAS', metro: 'DFW', place: '' },
  }, NOW);
  assert.deepEqual(r.grades, ['A']);
  assert.equal(r.sort, null); // 'distance' needs a fresh fix
  assert.equal(r.q, '');
  assert.equal(r.report, null);
  assert.deepEqual(r.area, { city: null, state: null, metro: 'DFW', place: null });
});

test('a view saved with the old issue chips restores without them', () => {
  const r = sanitizeMapSession({ ...view, v: 1, t: NOW, issues: ['pests', 'temp'] }, NOW);
  assert.deepEqual(r.grades, ['C', 'F']);
  assert.equal('issues' in r, false);
});

test('unreadable or blocked storage reads as nothing and never throws', () => {
  assert.equal(readMapSession({ getItem: () => '{not json' }, NOW), null);
  assert.equal(readMapSession({ getItem: () => { throw new Error('blocked'); } }, NOW), null);
  assert.equal(readMapSession(null, NOW), null);
  assert.equal(writeMapSession({ setItem: () => { throw new Error('full'); } }, view, NOW), false);
  assert.equal(writeMapSession(memory(), { ...view, zoom: 99 }, NOW), false);
});

test('report links', () => {
  assert.equal(reportIdFromHash('#r/0123456789abcdef'), '0123456789abcdef');
  assert.equal(reportIdFromHash('#r/0123456789ABCDEF'), null);
  assert.equal(reportIdFromHash('#r/0123'), null);
  assert.equal(reportIdFromHash(''), null);
  assert.equal(reportIdFromHash(undefined), null);
});

console.log(`test_map_session: ${tests} passed`);
