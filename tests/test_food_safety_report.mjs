// The report page and its CSV files (scripts/seo/food_safety_report.mjs):
// node tests/test_food_safety_report.mjs
import assert from 'node:assert/strict';
import fs from 'node:fs';
import { REPORT_PATH, chainSays, heat, reportCsvs, reportPage, timesAsMany } from '../scripts/seo/food_safety_report.mjs';

const d = JSON.parse(fs.readFileSync(new URL('../data/reports/food-safety-2026.json', import.meta.url), 'utf8'));
const html = reportPage(d);
const text = html.slice(html.indexOf('<main>'), html.indexOf('</main>')).replace(/<style>[\s\S]*?<\/style>/g, '').replace(/<[^>]+>/g, ' ').replace(/\s+/g, ' ');

assert.ok(!/undefined|NaN|\[object/.test(html.replace(/<script[\s\S]*?<\/script>/g, '')), 'a number is missing');
assert.ok(html.includes(`<link rel="canonical" href="https://dinescores.com${REPORT_PATH}">`));
// the brand book's words, and nobody's name
for (const bad of [/violation/i, /\brating/i, /\bworst\b/i, /\bfilthy\b/i, /—/, /!/, /McGowen|Jordan/]) assert.ok(!bad.test(text), String(bad));
// every number a reader could quote is the file's own
assert.ok(text.includes(d.kitchens.toLocaleString('en-US')));
// every chain has a row, by name, and each printed difference is one that passed
const names = d.chains.list.map(c => c.name);
assert.deepEqual(names, names.slice().sort((a, b) => a.toLowerCase().localeCompare(b.toLowerCase())));
const rows = html.match(/<tr class="chain">[\s\S]*?<\/tr>/g);
assert.equal(rows.length, d.chains.list.length);
// a cell is colored only for a difference that passed, darker for a bigger one
assert.deepEqual([[null, 2.4], ['more', 1.34], ['more', 1.61], ['fewer', 0.74], ['fewer', 0.33]].map(([says, ratio]) => heat({ says, ratio })), ['same', 'more1', 'more2', 'less1', 'less2']);
let over = 0;
d.chains.list.forEach((c, i) => {
  assert.ok(rows[i].includes(c.name.replace(/'/g, '&#39;')), c.name);
  const passed = Object.values(c.checks).filter(v => v.says).length;
  assert.equal((rows[i].match(/ times as often/g) || []).length, passed, c.name);
  assert.equal((rows[i].match(/class="h more[12]"/g) || []).length, Object.values(c.checks).filter(v => v.says === 'more').length, c.name);
  assert.equal(chainSays(c, 'more').length + chainSays(c, 'fewer').length + (c.checks.low?.says ? 1 : 0), passed);
  over += chainSays(c, 'more').length;
});
// and every chain cited more often is explained in the table after it
assert.equal((html.match(/<tr class="over">/g) || []).length, over);
// the count adds up from the kitchens on file to the kitchens in the report
const f = d.on_file;
assert.equal(f.kitchens - f.institution - f.older - f.ungraded - f.followup - d.left_out.kitchens, d.kitchens);
assert.ok(text.includes(f.kitchens.toLocaleString('en-US')));
// the contents and the footnotes lead somewhere, and exhibits count up
for (const [, id] of html.matchAll(/href="#([\w-]+)"/g)) assert.ok(html.includes(`id="${id}"`), id);
for (const kind of ['Figure', 'Table']) {
  const seen = [...html.matchAll(new RegExp(`<figcaption><b>${kind} (\\d+)</b>`, 'g'))].map(m => Number(m[1]));
  assert.deepEqual(seen, seen.map((_, i) => i + 1), kind);
}
// the gaps are compared with the pests in words that fit the numbers
const gaps = d.us.problems.find(p => p.problem === 'pest_entry');
assert.ok(text.includes(`${timesAsMany(gaps.cited / d.us.rodents_or_roaches)} as common`));
for (const [v, words] of [[2, 'about twice'], [2.4, 'more than twice'], [2.65, 'more than twice'], [2.76, 'nearly three times'], [2.97, 'about three times'], [3.04, 'about three times'], [3.3, 'more than three times']]) assert.equal(timesAsMany(v), words);
// one calendar year, and the day it was last counted
const whole = d.as_of >= `${d.year}-12-31`;
assert.equal(text.includes(`Inspections from Jan 1 to Dec 31, ${d.year} Last updated`), whole);
if (!whole) assert.ok(text.includes('Inspections from Jan 1 to Dec') && !text.includes('to Dec 31,'));
assert.equal(text.includes(`The full year follows in January ${d.year + 1}.`), !whole);
const late = reportPage({ ...d, as_of: `${d.year + 1}-01-08` }).replace(/<[^>]+>/g, ' ').replace(/\s+/g, ' ');
assert.ok(late.includes(`Inspections from Jan 1 to Dec 31, ${d.year} Last updated Jan 8, ${d.year + 1}`) && !/full year follows/.test(late));
assert.ok(!/12 months|past year/i.test(text));
// every source is cited, in the order it is first used
const cited = [...new Set([...html.matchAll(/<sup>.*?<\/sup>/g)].flatMap(m => [...m[0].matchAll(/#ref-(\d)/g)]).map(m => m[1]))];
assert.deepEqual(cited, [...html.matchAll(/<li id="ref-(\d)">/g)].map(m => m[1]));
assert.ok(/74% of full-service restaurants\.<sup>/.test(html.slice(0, html.indexOf('id="grades"'))));
assert.equal(d.us.problems[0].problem, 'holding_temps');

// the map shows every state and DC once, filled as the table says, and its panel holds the same shares
const map = html.slice(html.indexOf('<svg class="us"'), html.indexOf('</svg>', html.indexOf('<svg class="us"')));
const drawn = [...map.matchAll(/<g data-s="(\w\w)"><title>([^<]*)<\/title><path class="(\w+)"/g)];
assert.equal(new Set(drawn.map(m => m[1])).size, 51);
const colorOf = {};
for (const [, code, , cls] of drawn) {
  const s = d.states.find(x => x.state === code);
  assert.equal(cls === 'nodata', !s, code);
  if (s && cls !== 'm0') assert.equal(colorOf[s.top[0][0]] ||= cls, cls, code);
}
assert.equal(new Set(Object.values(colorOf)).size, Object.keys(colorOf).length);
const picks = JSON.parse(html.match(/var D=(\{.*?\}),m=/)[1]);
for (const s of d.states) assert.deepEqual(picks[s.state][2].map(t => t[1]), s.top.map(([, v]) => `${(100 * v).toFixed(0)}%`), s.state);
const counts = [...html.slice(html.indexOf('<div class="map">'), html.indexOf('<div class="pick"')).matchAll(/\((\d+)\)<\/li>/g)].map(m => Number(m[1]));
assert.equal(counts.reduce((x, y) => x + y, 0), 51);

// the page opens on the CDC's total for all food, and says it is not only restaurants
assert.ok(/id="summary">[^<]*<\/h2>\s*<p>About 1 in 6 Americans, or 48 million people/.test(html) && text.includes('not only restaurant meals'));
assert.equal(text.split('48 million').length, 2);
// a figure's plain footnote numbers name the FDA studies it draws on
assert.deepEqual([html.match(/analysis of public inspection records; FDA\.<sup>(\d), (\d)<\/sup>/)].flatMap(m => [m[1], m[2]]).map(n => html.match(new RegExp(`id="ref-${n}">([^<]*)`))[1].trim()), Array(2).fill('US Food and Drug Administration.'));

const files = reportCsvs(d);
for (const [name, body] of Object.entries(files)) {
  assert.ok(html.includes(`${REPORT_PATH}${name}`), name);
  assert.ok(body.split('\n').length > 10 && !/undefined|NaN/.test(body), name);
}
assert.equal(files['states.csv'].trim().split('\n').length, d.states.length + 1);
console.log('test_food_safety_report: ok');
