import assert from 'node:assert/strict';
import { displayName } from '../src/displayName.js';
import { ensureVettedFields } from '../src/grading.js';

// What str.title() writes, as people write it
const cases = [
  ["Wolfgang Puck'S", "Wolfgang Puck's"],
  ["Domino'S Pizza #6968", "Domino's Pizza #6968"],
  ["Mcdonald'S #5117", "McDonald's #5117"],
  ['Mcalister’S Deli', 'McAlister’s Deli'],
  ['Gorilla Nutz Llc', 'Gorilla Nutz LLC'],
  ["Smokey'S Bbq, Llc", "Smokey's BBQ, LLC"],
  ['Kfc #123', 'KFC #123'],
  ['Ihop', 'IHOP'],
  ['Ymca Camp Kitchen', 'YMCA Camp Kitchen'],
  ['Vfw Post 8919', 'VFW Post 8919'],
  ['Louie Ii Pizza', 'Louie II Pizza'],
  ["Don'T Tell Mama", "Don't Tell Mama"],
  ["Rock'N Roll Sushi", "Rock'n Roll Sushi"],
  ["Chili'S  Grill", "Chili's Grill"],
];
for (const [raw, want] of cases) assert.equal(displayName(raw), want, raw);

// Names written with their own capitals come through as they are
for (const name of ["O'Brien's Pub", "D'Angelo Grinders", 'MCDONALDS', "McDonald's", 'LLC Cafe',
  'Inc Bistro', 'Llama Cafe', 'Bbqueen', 'Mc Grill', 'Lucky Iii-Star', 'IHOP #42', "Ma'Z Kitchen"]) {
  const out = displayName(name);
  if (name === 'Lucky Iii-Star') assert.equal(out, 'Lucky III-Star');
  else assert.equal(out, name, name);
}
assert.equal(displayName(undefined), '');
assert.equal(displayName(null), '');

// Every record the map holds is tidied once, as it comes in
const rec = ensureVettedFields({ i: 'x', n: "Jimmy John'S", vg: 'A', lt: 0, ln: 0 });
assert.equal(rec.n, "Jimmy John's");
const same = { i: 'y', n: 'Taco Bell', vg: 'A' };
assert.equal(ensureVettedFields(same), same); // untouched names keep the object
assert.equal(ensureVettedFields({ i: 'z', vg: 'A' }).n, undefined);

console.log('display name tests passed');
