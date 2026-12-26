// node tests/test_perfect_record.mjs
// The perfect-inspection badge: the rule (src/perfectRecord.js), the card,
// the share kit and the website badge (functions/_lib/perfect_badge.js,
// functions/badge/[file].js).
import assert from 'node:assert/strict';
import { DatabaseSync } from 'node:sqlite';
import {
  perfectRecord, reportIsPerfect, isFullInspection, perfectLabel,
  PARTIAL_RECORD_SOURCES, PERFECT_MAX_AGE_DAYS, PERFECT_CITED_SQL, PERFECT_CYCLE_GAP_DAYS,
} from '../src/perfectRecord.js';
import { findingCount } from '../src/findings.js';
import { badgeSvg, embedCode, perfectCardHtml, perfectFact, monthLabel, BADGE_WIDTH, BADGE_HEIGHT } from '../functions/_lib/perfect_badge.js';
import { LIGHT, DARK } from '../src/designTokens.js';
import { GRADE_GLYPHS, WORDMARK } from '../functions/_lib/badge_glyphs.js';
import { renderRestaurant } from '../functions/restaurant/[slug].js';
import { handleGet as badgeGet, BADGE_HISTORY_ROWS } from '../functions/badge/[file].js';

let passed = 0;
async function test(name, fn) {
  try { await fn(); passed += 1; } catch (e) { console.error(`FAIL ${name}`); throw e; }
}

const TODAY = '2026-12-22';
const ROW = {
  id: 'a000000000000001', name: "Sample Kitchen'S", address: '1 Main St', city: 'Dallas', state: 'TX',
  inspection_date: '2026-12-14', risk_score: 100, weighted_score: 98, vetted_grade: 'A',
  inspection_count: 4, summaries: '[]', infractions: '[]', source: 'Dallas Health Dept',
};
const visit = (date, score, lines = null, type = 'Routine') => ({
  id: `i-${date}-${type}`, inspection_date: date, risk_score: score, inspection_type: type,
  violations: lines === null ? null : JSON.stringify(lines),
});
const CITED = [['temperature', 'priority', 'Cold holding at 47F']];
const NOTE = [['note', 'note', 'Walk-in cooler at 38F']];
const COUNTED_NOTE = [['note', 'note-core', 'Floor drain backing up near the mop sink']];

await test('a report is perfect at 100 with nothing cited; notes alone do not count against it', () => {
  assert.equal(reportIsPerfect(visit('2026-12-14', 100)), true);
  assert.equal(reportIsPerfect(visit('2026-12-14', 100, [])), true);
  assert.equal(reportIsPerfect(visit('2026-12-14', 100, NOTE)), true);
  assert.equal(reportIsPerfect(visit('2026-12-14', 100, COUNTED_NOTE)), false, 'a note counted as a finding');
  assert.equal(reportIsPerfect(visit('2026-12-14', 100, CITED)), false, 'a 100 that lists an item');
  assert.equal(reportIsPerfect(visit('2026-12-14', 99)), false);
  assert.equal(reportIsPerfect(visit('2026-12-14', null)), false);
  assert.equal(reportIsPerfect({ ...visit('2026-12-14', 100), violations: '{not json' }), false, 'unreadable lines are never clean');
  assert.equal(reportIsPerfect({ inspection_date: '2026-12-14', risk_score: 100, cited: 0 }), true);
  assert.equal(reportIsPerfect({ inspection_date: '2026-12-14', risk_score: 100, cited: 2 }), false);
  assert.equal(reportIsPerfect({ inspection_date: '2026-12-14', risk_score: 100, cited: -1 }), false);
});

await test('follow-ups, rechecks and complaint visits are not full inspections', () => {
  for (const t of ['Routine', 'Routine Inspection', 'Standard', 'Inspection', '', 'Comprehensive', 'Regular', 'Permitting', 'Retail Food 2025', 'Scheduled', 'Routine Compliance Inspection']) {
    assert.equal(isFullInspection({ inspection_type: t }), true, t);
  }
  for (const t of ['Follow-Up', 'Follow up', 'Routine (Follow-up)', 'Re-Inspection', 'Reinspection', 'Recheck', 'Re-score Grade Inspection', 'Complaint', 'Complaint Partial', 'Reopening', 'Pre-Opening', 'Preoperational', 'Food-Licensing Inspection', 'Opening Inspection']) {
    assert.equal(isFullInspection({ inspection_type: t }), false, t);
  }
  // The grading rule's other follow-up words (the pipeline's FOLLOWUP_TYPE_WORDS).
  for (const t of ['Compliance', 'Compliance Inspection', 'COMPL', 'Revisit', 'Re-Visit', 'Re-Insp', 'Reinsp.']) {
    assert.equal(isFullInspection({ inspection_type: t }), false, t);
  }
});

await test('a clean follow-up months after a finding earns nothing', () => {
  // The never-lift rule keeps the row's date and score on the follow-up while
  // the grade comes from the visits before it: an A at 100 with a finding behind it.
  const row = { ...ROW, inspection_date: '2026-12-14', risk_score: 100, vetted_grade: 'A' };
  for (const type of ['Follow-Up', 'Compliance', 'Revisit']) {
    const history = [visit('2026-12-14', 100, [], type), visit('2026-09-01', 96, CITED), visit('2026-03-01', 100)];
    assert.equal(perfectRecord(row, history, TODAY), null, type);
  }
});

await test('one perfect inspection: a streak of one', () => {
  const r = perfectRecord(ROW, [visit('2026-12-14', 100), visit('2026-06-02', 96, CITED)], TODAY);
  assert.deepEqual(r, { streak: 1, date: '2026-12-14', since: '2026-12-14', ranOut: false });
  assert.equal(perfectLabel(r), 'Perfect inspection');
});

await test('a streak counts full inspections, skips clean follow-ups and stops at any finding', () => {
  const history = [
    visit('2026-12-14', 100),
    visit('2026-08-01', 100, NOTE, 'Follow-Up'),   // skipped: not a full inspection
    visit('2026-06-02', 100, []),
    visit('2025-11-20', 100),
    visit('2025-05-05', 92, CITED),                // ends the streak
    visit('2024-12-01', 100),
  ];
  const r = perfectRecord(ROW, history, TODAY);
  assert.deepEqual(r, { streak: 3, date: '2026-12-14', since: '2025-11-20', ranOut: false });
  assert.equal(perfectLabel(r), '3 perfect inspections in a row');
  // order of the rows does not matter
  assert.deepEqual(perfectRecord(ROW, [...history].reverse(), TODAY), r);
});

await test('a follow-up that cites something ends the streak', () => {
  const r = perfectRecord(ROW, [
    visit('2026-12-14', 100), visit('2026-09-01', 95, CITED, 'Complaint'), visit('2026-06-02', 100),
  ], TODAY);
  assert.equal(r.streak, 1);
});

await test('a day counts once, and every report of the day has to be clean', () => {
  const twoClean = perfectRecord(ROW, [
    visit('2026-12-14', 100), { ...visit('2026-12-14', 100, [], 'Follow-Up'), id: 'second' }, visit('2026-06-02', 100),
  ], TODAY);
  assert.equal(twoClean.streak, 2);
  const mixed = perfectRecord(ROW, [
    visit('2026-12-14', 100), { ...visit('2026-12-14', 100, CITED), id: 'second' },
  ], TODAY);
  assert.equal(mixed, null, 'a second report of the day cites an item');
});

await test('quick return visits are one inspection, never a streak (Plano files rechecks as routine)', () => {
  // An 88, then five clean visits in eight weeks, all under the routine form's type.
  const rechecks = [
    visit('2026-12-14', 100), visit('2026-12-03', 100), visit('2026-12-01', 100), visit('2026-11-23', 100),
    visit('2026-11-12', 100), visit('2026-10-19', 88, CITED), visit('2026-08-19', 100),
  ];
  assert.equal(perfectRecord(ROW, rechecks, TODAY), null, 'the newest visit is a recheck of the 88');
  // Three clean visits close together with nothing wrong before them: one inspection.
  const close = [visit('2026-12-14', 100), visit('2026-11-30', 100), visit('2026-10-16', 100), visit('2026-03-01', 100)];
  assert.deepEqual(perfectRecord(ROW, close, TODAY), { streak: 2, date: '2026-12-14', since: '2026-03-01', ranOut: true });
  // 59 days apart is one inspection, 60 is two.
  assert.equal(perfectRecord(ROW, [visit('2026-12-14', 100), visit('2026-10-16', 100)], TODAY).streak, 1);
  assert.equal(perfectRecord(ROW, [visit('2026-12-14', 100), visit('2026-10-15', 100)], TODAY).streak, 2);
  assert.equal(PERFECT_CYCLE_GAP_DAYS, 60);
});

await test('a history cut at the row limit: its oldest inspection is never counted', () => {
  const history = [visit('2026-12-14', 100), visit('2026-06-02', 100), visit('2025-11-20', 100)];
  assert.equal(perfectRecord(ROW, history, TODAY).streak, 3);
  const cut = perfectRecord(ROW, history, TODAY, { truncated: true });
  assert.deepEqual(cut, { streak: 2, date: '2026-12-14', since: '2026-06-02', ranOut: true });
  assert.equal(perfectRecord(ROW, [visit('2026-12-14', 100), visit('2026-12-01', 100)], TODAY, { truncated: true }), null,
    'the only inspection in view may be missing its first visit');
});

await test('a streak that runs to the end of the history given says so', () => {
  const r = perfectRecord(ROW, [visit('2026-12-14', 100), visit('2026-06-02', 100)], TODAY);
  assert.deepEqual(r, { streak: 2, date: '2026-12-14', since: '2026-06-02', ranOut: true });
});

await test('no record without an A at 100 on a recent full inspection the history shows', () => {
  const history = [visit('2026-12-14', 100)];
  assert.equal(perfectRecord({ ...ROW, vetted_grade: 'B' }, history, TODAY), null);
  assert.equal(perfectRecord({ ...ROW, vetted_grade: 'F' }, history, TODAY), null, 'a text F at 100');
  assert.equal(perfectRecord({ ...ROW, risk_score: 98 }, history, TODAY), null);
  assert.equal(perfectRecord(ROW, [], TODAY), null, 'no history read');
  assert.equal(perfectRecord(ROW, null, TODAY), null);
  assert.equal(perfectRecord(ROW, [visit('2026-12-14', 100, CITED)], TODAY), null, 'the 100 lists an item');
  assert.equal(perfectRecord(ROW, [visit('2026-12-14', 100, [], 'Follow-Up'), visit('2026-12-01', 90, CITED)], TODAY), null,
    'the newest visit is a clean follow-up');
  assert.equal(perfectRecord(ROW, [visit('2026-11-30', 100)], TODAY), null, 'the row and its history disagree');
  assert.equal(perfectRecord({ ...ROW, inspection_date: '' }, history, TODAY), null);
});

await test('an old inspection is not called out', () => {
  const old = { ...ROW, inspection_date: '2025-06-01' };
  const days = Math.round((Date.parse(TODAY) - Date.parse('2025-06-01')) / 86400000);
  assert.ok(days > PERFECT_MAX_AGE_DAYS);
  assert.equal(perfectRecord(old, [visit('2025-06-01', 100)], TODAY), null);
  const edge = { ...ROW, inspection_date: '2025-06-23' }; // 547 days
  assert.ok(perfectRecord(edge, [visit('2025-06-23', 100)], TODAY));
});

await test('departments that publish only part of their findings never earn it', () => {
  for (const source of PARTIAL_RECORD_SOURCES) {
    assert.equal(perfectRecord({ ...ROW, source }, [visit('2026-12-14', 100)], TODAY), null, source);
  }
  assert.ok(PARTIAL_RECORD_SOURCES.has('NH DHHS Food Protection'));
});

await test('the SQL finding count agrees with the card rule', () => {
  const db = new DatabaseSync(':memory:');
  db.exec('CREATE TABLE inspections (id TEXT PRIMARY KEY, violations TEXT)');
  const cases = [null, '', '[]', JSON.stringify(NOTE), JSON.stringify(COUNTED_NOTE), JSON.stringify(CITED),
    JSON.stringify([...NOTE, ...CITED, ['note', 'note-on-cited', 'photo of the cooler']]),
    JSON.stringify([['pests', 'core'], ['', '', 'no tier']])];
  const add = db.prepare('INSERT INTO inspections VALUES (?, ?)');
  cases.forEach((v, i) => add.run(`i${i}`, v));
  add.run('bad', '{not json');
  const rows = db.prepare(`SELECT id, violations, ${PERFECT_CITED_SQL} AS cited FROM inspections ORDER BY rowid`).all();
  cases.forEach((v, i) => {
    assert.equal(rows[i].cited, findingCount(v ? JSON.parse(v) : []), `case ${i}`);
  });
  assert.equal(rows.at(-1).cited, -1);
});

await test('the website badge: perfect with its month and streak, plain otherwise', () => {
  const record = { streak: 3, date: '2026-12-14', since: '2025-11-20', ranOut: false };
  const svg = badgeSvg(ROW, record);
  assert.ok(svg.startsWith('<svg xmlns="http://www.w3.org/2000/svg"'));
  assert.ok(svg.includes(`width="${BADGE_WIDTH}" height="${BADGE_HEIGHT}"`));
  assert.ok(svg.includes('>Perfect inspection<'));
  assert.ok(svg.includes('3 in a row · December 2026'));
  assert.ok(svg.includes('>See the record<'));
  assert.ok(svg.includes('See the record on DineScores'), 'the spoken label names the site');
  assert.ok(!/official|certif|rating|violation/i.test(svg), 'never official or certified; a grade is not a rating, a finding not a violation');
  // The brand book: every color is a token, the grade's green is on the
  // tile, the grade letter and the wordmark are the display face's own
  // outlines (an <img> cannot load a font), teal is the logo's alone.
  const tokens = new Set([...Object.values(LIGHT), ...Object.values(DARK)]);
  for (const hex of svg.match(/#[0-9a-f]{6}\b/gi)) assert.ok(tokens.has(hex.toLowerCase()), `${hex} is not a color of the book`);
  assert.ok(svg.includes(`fill="${LIGHT['grade-a']}"`) && svg.includes(GRADE_GLYPHS.A.d));
  assert.ok(svg.includes(WORDMARK.dine) && svg.includes(WORDMARK.scores));
  assert.ok(!new RegExp(`<text[^>]*fill="${LIGHT.brand}"`).test(svg), 'no teal words');
  const one = badgeSvg(ROW, { streak: 1, date: '2026-12-14', since: '2026-12-14', ranOut: false });
  assert.ok(one.includes('>December 2026<'));
  const plain = badgeSvg(ROW, null);
  assert.ok(plain.includes('>Health inspection record<'));
  assert.ok(!plain.includes('Perfect'));
  assert.ok(!plain.includes(LIGHT['grade-a']), 'no grade color without the record');
  assert.equal(monthLabel('2026-01-09'), 'January 2026');
  assert.equal(monthLabel('nope'), '');
});

await test('the embed code links the restaurant page with nofollow and a plain image', () => {
  const code = embedCode(ROW);
  assert.ok(code.includes('href="https://dinescores.com/restaurant/sample-kitchens-a000000000000001"'));
  assert.ok(code.includes('rel="nofollow noopener"'));
  assert.ok(code.includes('src="https://dinescores.com/badge/a000000000000001.svg"'));
  assert.ok(!/<a[^>]*>[^<]*[a-z]/i.test(code), 'no anchor text, only the image');
});

await test('the card states the fact, the streak and what the kit is', () => {
  const record = { streak: 3, date: '2026-12-14', since: '2025-11-20', ranOut: false };
  const card = perfectCardHtml(ROW, record, { ev: { city: 'Dallas' }, rowLimit: 20, historyRows: 6 });
  assert.ok(card.includes('<strong>Perfect inspection.</strong> Nothing cited on Dec 14, 2026.'));
  assert.ok(card.includes('That makes 3 perfect inspections in a row, going back to Nov 20, 2025.'));
  assert.ok(card.includes('Run this restaurant? Get the free badge'));
  assert.ok(card.includes('/badge/a000000000000001.svg'));
  assert.ok(card.includes('never for sale'));
  assert.ok(card.includes('DineScores is independent and is not affiliated with any health department.'));
  assert.ok(!/\brating\b/i.test(card), 'a grade, never a rating');
  assert.ok(!/violation/i.test(card), 'a finding, never a violation');
  assert.ok(card.includes('rel=&quot;nofollow noopener&quot;'), 'the code to paste is shown escaped');
  const data = JSON.parse(card.match(/data-badge="([^"]*)"/)[1].replace(/&quot;/g, '"').replace(/&#39;/g, "'").replace(/&amp;/g, '&'));
  assert.deepEqual(data, { name: "Sample Kitchen's", place: 'Dallas, TX',
    fact: 'Nothing cited on Dec 14, 2026', streak: 3, since: 'November 2025', source: 'Dallas Health Dept' });
  // The share image is drawn from the book's tokens too: no color of its
  // own, no gradient, no glow.
  const script = card.match(/<script>([\s\S]*?)<\/script>/)[1];
  const tokens = new Set([...Object.values(LIGHT), ...Object.values(DARK)]);
  const wash = JSON.parse(script.match(/var C = (\{[^}]*\});/)[1]).wash;
  for (const hex of script.match(/#[0-9a-f]{3,8}\b/gi)) assert.ok(tokens.has(hex.toLowerCase()) || hex === wash, `${hex} is not a color of the book`);
  assert.ok(!/Gradient|rgba\(/.test(script), 'flat color only');
  assert.ok(script.includes('"Bricolage Grotesque Variable"') && script.includes('"Inter Variable"'));
  assert.equal(perfectCardHtml(ROW, null), '');
  const capped = perfectCardHtml(ROW, { streak: 20, date: '2026-12-14', since: '2015-01-01', ranOut: true }, { rowLimit: 20, historyRows: 20 });
  assert.ok(capped.includes('at least 20 perfect inspections in a row'));
  const exact = perfectCardHtml(ROW, { streak: 2, date: '2026-12-14', since: '2026-06-02', ranOut: true }, { rowLimit: 20, historyRows: 2 });
  assert.ok(exact.includes('That makes 2 perfect inspections in a row'));
  assert.ok(!exact.includes('at least'));
});

await test('a score-only department: "scored 100 out of 100", never "nothing cited"', () => {
  const row = { ...ROW, source: 'Arlington Open Data' };
  const record = { streak: 1, date: '2026-12-14', since: '2026-12-14', ranOut: false };
  assert.equal(perfectFact(row, record), 'Scored 100 out of 100 on Dec 14, 2026');
  const card = perfectCardHtml(row, record);
  assert.ok(card.includes('It scored 100 out of 100 on Dec 14, 2026.'));
  assert.ok(!/nothing cited/i.test(card));
});

await test('the restaurant page shows the card only for a perfect record', () => {
  const history = [visit('2026-12-14', 100), visit('2026-06-02', 100), visit('2025-11-20', 94, CITED)];
  const page = renderRestaurant(ROW, history, null, [], [], [], null, [], TODAY);
  assert.ok(page.includes('id="perfect"'));
  assert.ok(page.includes('That makes 2 perfect inspections in a row'));
  assert.ok(page.includes('.pf-kit{'), 'styles ship with the page');
  const cited = renderRestaurant({ ...ROW, risk_score: 96, weighted_score: 96 }, [visit('2026-12-14', 96, CITED)], null, [], [], [], null, [], TODAY);
  assert.ok(!cited.includes('id="perfect"'));
  const reopened = renderRestaurant({ ...ROW, risk_score: 70, weighted_score: 70, vetted_grade: 'C' },
    [visit('2026-12-14', 70, [], 'Reopening')], null, [], [], [], null, [], TODAY);
  assert.ok(!reopened.includes('id="perfect"'));
});

// D1's prepare/bind/first/all over node's SQLite, with the columns the badge reads.
function sqliteDb() {
  const db = new DatabaseSync(':memory:');
  db.exec(`
    CREATE TABLE restaurants (id TEXT PRIMARY KEY, name TEXT, city TEXT, state TEXT, inspection_date TEXT,
      risk_score INTEGER, vetted_grade TEXT, source TEXT, source_url TEXT);
    CREATE TABLE inspections (id TEXT PRIMARY KEY, restaurant_id TEXT NOT NULL, inspection_date TEXT,
      risk_score INTEGER, inspection_type TEXT, violations TEXT);
    CREATE INDEX idx_inspections_restaurant ON inspections(restaurant_id, inspection_date DESC);
    CREATE TABLE restaurant_redirects (old_id TEXT PRIMARY KEY, new_id TEXT NOT NULL, reason TEXT, created_at TEXT);`);
  const queries = [];
  return {
    raw: db,
    queries,
    prepare(sql) {
      queries.push(sql);
      return {
        bind: (...args) => ({
          all: async () => ({ results: db.prepare(sql).all(...args) }),
          first: async () => db.prepare(sql).get(...args) || null,
        }),
      };
    },
    withSession() { return this; },
  };
}

await test('GET /badge/<id>.svg: live badge, plain badge, redirect, 404', async () => {
  const db = sqliteDb();
  const today = new Date().toISOString().slice(0, 10);
  const add = db.raw.prepare('INSERT INTO restaurants VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)');
  const ins = db.raw.prepare('INSERT INTO inspections VALUES (?, ?, ?, ?, ?, ?)');
  add.run('a000000000000001', 'Clean Cafe', 'Dallas', 'TX', today, 100, 'A', 'Dallas Health Dept', '');
  ins.run('i1', 'a000000000000001', today, 100, 'Routine', '[["note","note","Walk-in at 38F"]]');
  ins.run('i2', 'a000000000000001', '2020-01-02', 100, 'Routine', null);
  add.run('a000000000000002', 'Cited Cafe', 'Dallas', 'TX', today, 100, 'A', 'Dallas Health Dept', '');
  ins.run('i3', 'a000000000000002', today, 100, 'Routine', JSON.stringify(CITED));
  add.run('a000000000000003', 'B Cafe', 'Dallas', 'TX', today, 85, 'B', 'Dallas Health Dept', '');
  db.raw.prepare('INSERT INTO restaurant_redirects VALUES (?, ?, ?, ?)').run('a00000000000000f', 'a000000000000001', 'merge', today);

  const get = file => badgeGet({ params: { file }, env: { DB: db } });
  const perfect = await get('a000000000000001.svg');
  assert.equal(perfect.status, 200);
  assert.equal(perfect.headers.get('Content-Type'), 'image/svg+xml; charset=utf-8');
  assert.equal(perfect.headers.get('X-Robots-Tag'), 'noindex');
  assert.ok(perfect.headers.get('Cache-Control').includes('max-age=21600'));
  const body = await perfect.text();
  assert.ok(body.includes('>Perfect inspection<'));
  assert.ok(body.includes('2 in a row'));

  assert.ok((await (await get('a000000000000002.svg')).text()).includes('>Health inspection record<'));
  const before = db.queries.length;
  assert.ok((await (await get('a000000000000003.svg')).text()).includes('>Health inspection record<'));
  assert.equal(db.queries.length - before, 1, 'a B never reads its inspections');
  assert.ok((await (await get('a00000000000000f.svg')).text()).includes('>Perfect inspection<'), 'a merged record keeps its badge');

  assert.equal((await get('a0000000000000aa.svg')).status, 404);
  assert.equal((await get('nope.svg')).status, 404);
  assert.equal((await get('a000000000000001.png')).status, 404);
  assert.equal((await badgeGet({ params: { file: 'a000000000000001.svg' }, env: {} })).status, 503);
  assert.ok(db.queries.some(q => q.includes(`LIMIT ${BADGE_HISTORY_ROWS}`) && !/SELECT[^F]*\bviolations\b\s*,/i.test(q)),
    'the lines are counted in SQL, not read');
});

console.log(`perfect record: ${passed} tests passed`);
