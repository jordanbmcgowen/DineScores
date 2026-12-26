import assert from 'node:assert/strict';
import { test } from 'node:test';
import { handleGet as restaurantPage } from '../functions/restaurant/[slug].js';
import { onRequestGet as historyApi } from '../functions/api/restaurants/[id]/history.js';
import { handleGet as followupApi } from '../functions/api/restaurants/[id]/followups.js';
import { getRestaurant } from '../functions/_lib/public_api.js';
import { attachReopened } from '../functions/_lib/followups.js';
import { inspectionForGrade, inspectionTimeline, ungradedFollowups } from '../src/inspectionTimeline.js';
import { emptyFindingsNote } from '../src/findings.js';
import { restaurantPath } from '../functions/_lib/seo.js';

const id = '14b5d092c3831980';
const followup = 'a'.repeat(24);
const report = 'https://inspections.myhealthdepartment.com/orangecotx/inspection/?inspectionID=8C182CE3-DA66-47BE-87B9-1EC6CC4D254A';
const row = { id, name: 'Mongolian Grill And Sushi', state: 'TX', city: 'Orange',
  address: '3104 Edgar Brown Dr', inspection_date: '2026-11-10', original_score: 61,
  risk_score: 61, weighted_score: 61, vetted_grade: 'F', inspection_count: 1 };
const path = restaurantPath(id, row.name);
const entry = { id: followup, inspection_date: '2026-11-16',
  status: 'cleared_to_reopen', source_url: report };
const routine = { inspection_date: '2026-11-10', risk_score: 61, inspection_type: 'Routine' };

function database({ list = [entry], missing = false, history = [routine], place = row } = {}) {
  return { prepare: sql => ({ bind: (...args) => ({
    first: async () => args[0] === id ? place : null,
    all: async () => {
      if (sql.includes('inspection_followups')) {
        if (missing) throw new Error('D1_ERROR: no such table: inspection_followups');
        return { results: args.length === 3 ? [entry].filter(f => f.id === args[1]) : list };
      }
      if (sql.includes('FROM inspections')) return { results: history };
      throw new Error('Unexpected query: ' + sql);
    },
  }) }) };
}

async function open(query = '', db = database(), pathname = path) {
  return restaurantPage({ request: new Request('https://dinescores.com' + pathname + query),
    params: { slug: pathname.split('/')[2] }, env: { DB: db } });
}

test('public HTML preserves grade, shows ungraded clearance and links to original', async () => {
  const res = await open();
  assert.equal(res.status, 200);
  const html = await res.text();
  assert.match(html, /Cleared to reopen on Nov(?:ember)? 16, 2026/);
  assert.match(html, /Last scored inspection Nov(?:ember)? 10, 2026/);
  assert.match(html, /id="followup-aaaaaaaaaaaaaaaaaaaaaaaa"/);
  const table = html.split('<h2>Every inspection</h2>')[1].split('<h2>')[0];
  assert.ok(table.includes(report));
  assert.match(table, /Ungraded follow-up: <strong>Cleared to reopen<\/strong>/);
  const latest = table.indexOf('Nov 16, 2026');
  const earlier = table.indexOf('Nov 10, 2026');
  assert.ok(latest >= 0 && earlier > latest);
  assert.ok(html.includes(report));
  assert.ok(html.includes('Grade F'));
  assert.ok(html.includes('?followup=' + followup));
});

test('deep link renders records outside recent list, rejects wrong ID and preserves redirect query', async () => {
  const explicit = await open('?followup=' + followup, database({ list: [] }));
  assert.equal(explicit.status, 200);
  assert.ok((await explicit.text()).includes(report));
  assert.equal((await open('?followup=' + 'b'.repeat(24))).status, 404);
  const redirect = await open('?followup=' + followup, database(), '/restaurant/' + id);
  assert.equal(redirect.status, 301);
  assert.ok(redirect.headers.get('Location').endsWith('?followup=' + followup));
});

test('the public and map APIs label the follow-up without changing scored history', async () => {
  const { restaurant } = await getRestaurant(database(), id);
  assert.equal(restaurant.latest_inspection_score, 61);
  assert.equal(restaurant.inspection_history.length, 1);
  assert.equal(restaurant.ungraded_followups[0].score, null);
  assert.equal(restaurant.ungraded_followups[0].report_url, report);
  const res = await followupApi({ params: { id }, env: { DB: database() } });
  const [f] = await res.json();
  assert.equal(f.report_url, report);
  assert.equal(f.path, path + '?followup=' + followup + '#followup-' + followup);
});

test('pre-migration schema and foreign or unsafe entries do not reset restaurant pages', async () => {
  const noTable = await open('', database({ missing: true }));
  assert.equal(noTable.status, 200);
  assert.doesNotMatch(await noTable.text(), /Cleared to reopen/);
  const unsafe = await open('', database({ list: [{ ...entry, source_url: 'javascript:alert(1)' }] }));
  assert.doesNotMatch(await unsafe.text(), /Cleared to reopen|javascript:alert/);
});

test('map timeline sorts ungraded rows with scored visits without changing the inputs', () => {
  const scored = [{ date: '2026-11-10', rs: 61 }, { date: '2026-11-18', rs: 96 }];
  const ungraded = [{ id: followup, date: '2026-11-16', score: null, report_url: report }];
  const timeline = inspectionTimeline(scored, ungraded);
  assert.deepEqual(timeline.map(e => [e.date, e.ungraded]), [
    ['2026-11-18', false], ['2026-11-16', true], ['2026-11-10', false],
  ]);
  assert.equal(timeline[1].report_url, report);
  assert.equal(timeline[1].rs, undefined);
  assert.equal(scored[0].ungraded, undefined);
});

test('a dataset-linked clearance (Arlington) is shown; another dataset page is not', async () => {
  const dataset = 'https://opendata.arlingtontx.gov/datasets/arlingtontx::food-establishments/about';
  const ok = await open('', database({ list: [{ ...entry, source_url: dataset }] }));
  const html = await ok.text();
  assert.match(html, /Cleared to reopen/);
  assert.ok(html.includes(dataset));
  const other = await open('', database({ list: [{ ...entry, source_url: 'https://example.com/data' }] }));
  assert.doesNotMatch(await other.text(), /Cleared to reopen/);
});

test('a corrected follow-up (Michigan) is a history row only and tags area records with fx', async () => {
  const portal = 'https://swordsolutions.com/inspections/';
  const fixed = { ...entry, status: 'violations_corrected', source_url: portal };
  const html = await (await open('', database({ list: [fixed] }))).text();
  // A row of "Every inspection", never the box over the grade (2026-12-24),
  // and in the site's words: a finding, never a violation.
  assert.match(html, /Ungraded follow-up: <strong>Findings corrected<\/strong>/);
  assert.doesNotMatch(html, /Findings corrected on Nov/);
  assert.doesNotMatch(html, /Violations corrected/);
  assert.doesNotMatch(html, /Cleared to reopen/);
  const rows = [{ restaurant_id: id, status: 'violations_corrected', d: '2026-11-16' },
    { restaurant_id: 'other', status: 'cleared_to_reopen', d: '2026-11-16' },
    { restaurant_id: id, status: 'something_else', d: '2026-11-20' }];
  const db = { prepare: () => ({ all: async () => ({ results: rows }) }) };
  const [tagged, untouched, newer] = await attachReopened(db, [
    { i: id, d: '2026-11-10' }, { i: 'none', d: '2026-11-10' }, { i: id, d: '2026-11-20' }]);
  assert.equal(tagged.fx, '2026-11-16');
  assert.equal(tagged.ro, undefined);
  assert.equal(untouched.fx, undefined);
  assert.equal(newer.fx, undefined);
});

test('a search-page follow-up (Madison / Dane County) is shown: its site has no page per visit', async () => {
  const page = 'https://publichealthmdc.com/HealthInspections/Default.aspx';
  const reopened = await (await open('', database({ list: [{ ...entry, source_url: page }] }))).text();
  assert.match(reopened, /Cleared to reopen/);
  const fixed = { ...entry, status: 'violations_corrected', source_url: page };
  assert.match(await (await open('', database({ list: [fixed] }))).text(), /Findings corrected/);
});

test('two scored reports on one day remain distinct in the site and both APIs', async () => {
  const date = '2026-10-29';
  const morning = { id: id + '_20261029', inspection_date: date, original_score: 86,
    risk_score: 86, inspection_type: 'Routine', source_url: 'https://example.test/routine' };
  const later = { id: id + '_20261029_1234', inspection_date: date, original_score: 95,
    risk_score: 95, inspection_type: 'Follow-Up', source_url: 'https://example.test/recheck' };
  const db = database({ list: [], history: [morning, later] });
  const html = await (await open('', db)).text();
  const table = html.split('<h2>Every inspection</h2>')[1].split('<h2>')[0];
  assert.ok(table.includes('inspection-' + morning.id));
  assert.ok(table.includes('inspection-' + later.id));
  assert.match(table, /<span class="sc">95<\/span><span class="vt">Follow-Up/);
  assert.match(table, /<span class="sc">86<\/span><span class="vt">Routine/);
  assert.ok(table.indexOf(later.source_url) < table.indexOf(morning.source_url));

  const response = await historyApi({ request: new Request('https://dinescores.com/api/restaurants/' +
    id + '/history'), params: { id }, env: { DB: db } });
  const visits = await response.json();
  const sorted = inspectionTimeline(visits, []);
  assert.deepEqual(sorted.map(x => [x.id, x.os, x.url]),
    [[later.id, 95, later.source_url], [morning.id, 86, morning.source_url]]);
  assert.equal(inspectionForGrade(sorted, date, 86, morning.source_url).id, morning.id);

  const { restaurant } = await getRestaurant(db, id);
  assert.deepEqual(restaurant.inspection_history.map(x => x.official_score), [86, 95]);
});

test('a counted reopening (2026-12-10) is the latest graded visit and is listed once', async () => {
  const place = { ...row, inspection_date: '2026-11-16', risk_score: 70, original_score: null,
    weighted_score: 70, vetted_grade: 'C', inspection_count: 2, summaries: '[]' };
  const reopening = { id: `${id}_20261116_reopen`, inspection_date: '2026-11-16', risk_score: 70,
    original_score: null, inspection_type: 'Reopening', results: 'Cleared to reopen', source_url: report };
  const db = database({ history: [reopening, routine], place });
  const html = await (await open('', db)).text();
  assert.match(html, /<h2 id="findings">Latest inspection: cleared to reopen<\/h2>/);
  assert.match(html, /counts it as a C, the grade a place reopens at after a closure/);
  assert.match(html, /Cleared to reopen Nov(?:ember)? 16, 2026/);
  assert.doesNotMatch(html, /did not issue a new score/);
  assert.ok(html.includes('Grade C'));
  const table = html.split('<h2>Every inspection</h2>')[1].split('<h2>')[0];
  assert.doesNotMatch(table, /Ungraded/);
  assert.equal(table.split('Nov 16, 2026').length - 1, 1);
  assert.match(table, /<span class="g g-C"[^>]*><span class="gl">C<\/span><\/span><span class="sc">70<\/span><span class="vt">Reopening/);

  const { restaurant } = await getRestaurant(db, id);
  assert.deepEqual(restaurant.ungraded_followups, []);
  assert.match(restaurant.grade_note, /counts it as a C/);
  assert.equal(restaurant.inspection_history[0].type, 'Reopening');

  const scored = [{ date: '2026-11-16', rs: 70, type: 'Reopening' }, { date: '2026-11-10', rs: 61 }];
  const clearance = { id: followup, status: 'cleared_to_reopen', date: '2026-11-16' };
  assert.deepEqual(inspectionTimeline(scored, [clearance]).map(e => [e.date, e.ungraded]),
    [['2026-11-16', false], ['2026-11-10', false]]);
  // before history loads, the card names the counted day itself
  assert.deepEqual(ungradedFollowups([], [clearance], ['2026-11-16']), []);
  assert.deepEqual(ungradedFollowups([], [clearance]), [clearance]);
  // a corrected follow-up the same day is never folded in
  const fixed = { ...clearance, status: 'violations_corrected' };
  assert.deepEqual(ungradedFollowups(scored, [fixed]), [fixed]);
  assert.equal(emptyFindingsNote(scored[0]), 'reopened');
  assert.equal(emptyFindingsNote({ rs: 100 }), 'clean');
});
