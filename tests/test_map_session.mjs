// node tests/test_map_session.mjs
// The map view kept in the tab (src/mapSession.js): what is kept, what is
// refused, and that it expires.
import assert from 'node:assert/strict';
import {
  MAP_SESSION_KEY, MAP_SESSION_TTL_MS, sanitizeMapSession, readMapSession,
  writeMapSession, reportIdFromHash, nearFromHash, nearHash, NEAR_ZOOM,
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

test('"See nearby on the map" links', () => {
  assert.deepEqual(nearFromHash('#near/0123456789abcdef/32.894962,-96.806136'),
    { id: '0123456789abcdef', lat: 32.894962, lng: -96.806136 });
  assert.deepEqual(nearFromHash('#near/0123456789abcdef'), { id: '0123456789abcdef', lat: null, lng: null });
  assert.deepEqual(nearFromHash('#near/0123456789abcdef/0,0'), { id: '0123456789abcdef', lat: null, lng: null },
    'no pin is no position');
  assert.deepEqual(nearFromHash('#near/0123456789abcdef/89.5,10'), { id: '0123456789abcdef', lat: null, lng: null },
    'beyond the map: wait for the record');
  for (const bad of ['#near/0123', '#near/0123456789ABCDEF', '#r/0123456789abcdef', '#near/0123456789abcdef/x,y',
    '#near/0123456789abcdef/1,2,3', '', undefined]) {
    assert.equal(nearFromHash(bad), null, String(bad));
  }
  assert.equal(nearHash('0123456789abcdef', 32.8949615371, -96.806136254554), '#near/0123456789abcdef/32.894962,-96.806136');
  assert.equal(nearHash('0123456789abcdef', 0, 0), null);
  assert.equal(nearHash('0123456789abcdef', null, -96.8), null);
  assert.equal(nearHash('nope', 32.8, -96.8), null);
  const h = nearHash('0123456789abcdef', 61.2181, -149.9003);
  assert.deepEqual(nearFromHash(h), { id: '0123456789abcdef', lat: 61.2181, lng: -149.9003 }, 'round trip');
  assert.equal(NEAR_ZOOM, 16);
});

console.log(`test_map_session: ${tests} passed`);
