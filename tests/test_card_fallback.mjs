// The restaurant card's reads try again when the server is busy, and a card
// whose history could not load still lists the visit its grade came from
// (2026-12-18: T Bar M Racquet Club, Dallas, showed an A with "No history
// available" after one 503 on each of its three requests).
// Run: node --test tests/test_card_fallback.mjs
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { getJsonRetry, fetchHistoryFromApi, fetchRestaurantDetail } from '../src/api.js';
import { recordHistory, inspectionForGrade } from '../src/inspectionTimeline.js';
import { readCardDb } from '../functions/api/_utils.js';

function stubFetch(answers) {
  const calls = [];
  globalThis.fetch = async path => {
    calls.push(path);
    const next = answers.shift();
    if (next instanceof Error) throw next;
    const [status, body] = next;
    return { ok: status >= 200 && status < 300, status, json: async () => body };
  };
  return calls;
}

test('getJsonRetry tries again after a 503, a 429 and a network error', async () => {
  const calls = stubFetch([[503, {}], [429, {}], [200, { ok: 1 }]]);
  assert.deepEqual(await getJsonRetry('/x', [0, 0]), { ok: 1 });
  assert.equal(calls.length, 3);
  const again = stubFetch([new TypeError('Failed to fetch'), [200, [1]]]);
  assert.deepEqual(await getJsonRetry('/y', [0, 0]), [1]);
  assert.equal(again.length, 2);
});

test('getJsonRetry does not retry a 404 and gives up after its waits', async () => {
  const calls = stubFetch([[404, {}]]);
  await assert.rejects(getJsonRetry('/x', [0, 0]), error => error.status === 404);
  assert.equal(calls.length, 1);
  const busy = stubFetch([[503, {}], [503, {}], [503, {}]]);
  await assert.rejects(getJsonRetry('/x', [0, 0]), error => error.status === 503);
  assert.equal(busy.length, 3);
});

test('fetchHistoryFromApi: [] for none, null when it could not be read', async () => {
  stubFetch([[200, []]]);
  assert.deepEqual(await fetchHistoryFromApi('abc'), []);
  stubFetch([[404, { error: 'not_found' }]]);
  assert.equal(await fetchHistoryFromApi('abc'), null);
});

test('fetchRestaurantDetail reads through one 503', async () => {
  // the real waits are short enough for a test: 0.7 s
  stubFetch([[503, {}], [200, { i: 'abc', n: 'Place' }]]);
  assert.equal((await fetchRestaurantDetail('abc')).n, 'Place');
});

test('recordHistory: the embedded score history first', () => {
  const r = { i: 'abc', d: '2026-11-09', rs: 95, h: [['2026-11-09', 95], ['2026-05-01', 88, 'r']] };
  assert.deepEqual(recordHistory(r), [
    { id: 'abc_2026-11-09', date: '2026-11-09', rs: 95, type: '' },
    { id: 'abc_2026-05-01_reopen', date: '2026-05-01', rs: 88, type: 'Reopening' },
  ]);
});

test('recordHistory: a follow-up is named as one', () => {
  const r = { i: 'abc', d: '2026-11-12', rs: 100, h: [['2026-11-12', 100, 'f'], ['2026-11-05', 84]] };
  assert.deepEqual(recordHistory(r).map(v => v.type), ['Follow-up', '']);
});

test('recordHistory: else the latest visit, which the grade report matches', () => {
  const r = { i: 'd6352a51d0ac3dcf', d: '2026-11-09', rs: 95, os: 95, vg: 'A', ic: 5 };
  const history = recordHistory(r);
  assert.deepEqual(history, [{ id: 'd6352a51d0ac3dcf_2026-11-09', date: '2026-11-09', rs: 95, os: 95, type: '' }]);
  assert.equal(inspectionForGrade(history, r.d, r.rs, null)?.id, history[0].id);
  assert.deepEqual(recordHistory({ i: 'x' }), []);
  assert.deepEqual(recordHistory(null), []);
});

test('readCardDb tries the replica session, then the primary', async () => {
  const replica = { name: 'replica' };
  const primary = { name: 'primary', withSession: () => replica };
  const seen = [];
  const answer = await readCardDb({ DB: primary }, async db => {
    seen.push(db.name);
    if (seen.length < 3) throw new Error('D1_ERROR: overloaded');
    return 'row';
  }, [0, 0]);
  assert.equal(answer, 'row');
  assert.deepEqual(seen, ['replica', 'replica', 'primary']);
});

test('readCardDb does not retry a missing table', async () => {
  const db = { withSession: () => db };
  let tries = 0;
  await assert.rejects(readCardDb({ DB: db }, async () => {
    tries++;
    throw new Error('D1_ERROR: no such table: inspections');
  }, [0, 0]));
  assert.equal(tries, 1);
});
