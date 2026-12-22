// node tests/test_finding_text.mjs
import assert from 'node:assert/strict';
import { findingTitle, findingParts, severityLabel, NO_DESCRIPTION } from '../src/findingText.js';

const cases = [
  [{ text: 'Food not kept cold enough', verbatim: '22: 3717-1-03.4(F)(1)(b)(Repeat) TCS foods ...' }, 'Food not kept cold enough'],
  [{ text: '15: 3717-1-03.2(J) Food in contact with an un...', verbatim: '15: 3717-1-03.2(J) Food in contact with an unclean surface or linens. **Observed cut broccoli stored in the original produce container.' }, 'Food in contact with an unclean surface or linens'],
  [{ text: '66: 3701-21-25(K)(Repeat) FSO/RFE did not hav...', verbatim: '66: 3701-21-25(K)(Repeat) FSO/RFE did not have a person in charge per shift with the person in charge certification in food protection. **Observed no employee' }, 'FSO/RFE did not have a person in charge per shift with the person in charge…'],
  [{ text: '2: 228.31(d) Observed expired food handler of...', verbatim: '2: 228.31(d) Observed expired food handler certificate for 1 employee.' }, 'Observed expired food handler certificate for 1 employee'],
  [{ text: '5-205.11 Hand sink blocked by sheet pans', verbatim: '' }, 'Hand sink blocked by sheet pans'],
  [{ text: 'Dented/Damaged cans', verbatim: 'Dented/Damaged cans' }, 'Dented/Damaged cans'],
  [{ text: '23: Proper date marking and disposition . Thi...', verbatim: '23: Proper date marking and disposition . This is a Priority Foundation item 3-501.17.' }, 'Proper date marking and disposition'],
  [{ text: 'Food separated and protected (OUT): 1. Observ...', verbatim: 'Food separated and protected (OUT): 1. Observed raw eggs above lettuce.' }, 'Food separated and protected'],
  [{ text: '1: 2-102.11 (A),(B), and (C)(1),(4)-(16) Pers...', verbatim: '1: 2-102.11 (A),(B), and (C)(1),(4)-(16) Person-in-charge is not assuring oversight. **Observed' }, 'Person-in-charge is not assuring oversight'],
  [{ text: 'Item 51: MFC 6-501.16 Mop was stored with mop...', verbatim: 'Item 51: MFC 6-501.16 Mop was stored with mop head in mop bucket.' }, 'Mop was stored with mop head in mop bucket'],
  [{ text: '2: 2-102.12(A) Corrective Actions: 2-102.12: ...', verbatim: '2: 2-102.12(A) Corrective Actions: 2-102.12: At least one employee that has supervisory duty.' }, 'At least one employee that has supervisory duty'],
  [{ text: '6: 2-401.11 Eating while prepping food Correc...', verbatim: '6: 2-401.11 Eating while prepping food Corrective Actions: 2-401.11: An employee shall eat elsewhere.' }, 'Eating while prepping food'],
  [{ text: 'ALL FOOD EMPLOYEES HAVE FOOD HANDLER TRAINING...', verbatim: 'ALL FOOD EMPLOYEES HAVE FOOD HANDLER TRAINING: 2-102.13: AT TIME OF INSPECTION' }, 'All food employees have food handler training'],
  [{ text: '', verbatim: '' }, ''],
  // A citation with no words never shows as a blank row (Palladino's,
  // Dallas, 2026-12-18): the section's plain title, else the citation.
  [{ text: '', verbatim: '5: 2-501.11' }, 'No plan for cleaning up vomit or diarrhea'],
  [{ text: '', verbatim: '14: 3-203.12(B)' }, 'Shellfish tags not kept'],
  [{ text: '', verbatim: '53: 5-501.17' }, 'No covered trash can in a toilet room'],
  [{ text: '5: 2-501.11', verbatim: '' }, 'No plan for cleaning up vomit or diarrhea'],
  [{ text: '', verbatim: '2: 228.31(b)' }, 'Food manager or food handler certification not in order'],
  [{ text: '', verbatim: '2: 11-50-20(c)' }, 'Code 11-50-20(c)'],
  [{ text: '', verbatim: '52: 19-126.5(c)' }, 'No grease trap service records on site'],
  [{ text: '', verbatim: '28: 228.211' }, 'Chemicals not identified, stored or used properly'],
  [{ text: '', verbatim: 'CORRECTED ON SITE.' }, 'Corrected on site'],
  [{ text: '', verbatim: '.' }, NO_DESCRIPTION],
  [{ text: '', verbatim: '(improvement)' }, NO_DESCRIPTION],
];
for (const [item, want] of cases) assert.equal(findingTitle(item), want, JSON.stringify(item));

// The restaurant page shows every finding whole: a title, the rest of the
// line and what was cited. Nothing the line says may be lost.
const parts = [
  [{ text: 'Hand sink blocked/dirty', verbatim: '10: 5-205.11(A) PRIVATE BAR HAND SINK MUST BE ACCESSIBLE' },
    { title: 'Hand sink blocked/dirty', words: 'Private bar hand sink must be accessible', cite: 'Item 10 · 5-205.11(A)' }],
  [{ text: '43: 3-304.12 KEEP THE ICE SCOOP HANDLE OUT OF...', verbatim: '43: 3-304.12 KEEP THE ICE SCOOP HANDLE OUT OF THE ICE IN THE BAR ICE BIN. DO NOT STORE BENCH SCRAPER IN THE CRACK BETWEEN EQUIPMENT' },
    { title: 'Keep the ice scoop handle out of the ice in the bar ice bin', words: 'Do not store bench scraper in the crack between equipment', cite: 'Item 43 · 3-304.12' }],
  [{ text: '', verbatim: '5: 2-501.11' }, { title: 'No plan for cleaning up vomit or diarrhea', words: '', cite: 'Item 5 · 2-501.11' }],
  [{ text: '', verbatim: 'Raw chicken stored over lettuce' }, { title: 'Raw chicken stored over lettuce', words: '', cite: '' }],
  [{ text: '15: 3717-1-03.2(J) Food in contact with an un...', verbatim: '15: 3717-1-03.2(J) Food in contact with an unclean surface or linens. **Observed cut broccoli stored in the original produce container.' },
    { title: 'Food in contact with an unclean surface or linens', words: 'Observed cut broccoli stored in the original produce container.', cite: 'Item 15 · 3717-1-03.2(J)' }],
  [{ text: '', verbatim: '36. THERMOMETERS PROVIDED & ACCURATE: 6-301.14 OBSERVED NO THERMOMETER IN THE REACH-IN. INSTRUCTED TO PROVIDE.' },
    { title: 'Thermometers provided & accurate', words: 'Observed no thermometer in the reach-in. Instructed to provide.', cite: 'Item 36 · 6-301.14' }],
  [{ text: '', verbatim: 'ADEQUATE VENTILATION & LIGHTING: OBSERVED DIRT ON THE EXHAUST VENT. INSTRUCTED TO CLEAN.' },
    { title: 'Adequate ventilation & lighting', words: 'Observed dirt on the exhaust vent. Instructed to clean.', cite: '' }],
  [{ text: '', verbatim: 'Observed approx. 20 mouse droppings under the prep table' },
    { title: 'Observed approx. 20 mouse droppings under the prep table', words: '', cite: '' }],
  [{ text: '', verbatim: '2: 11-50-20(c)' }, { title: 'Code 11-50-20(c)', words: '', cite: 'Item 2 · 11-50-20(c)' }],
];
for (const [item, want] of parts) {
  const got = findingParts(item);
  assert.deepEqual(got, want, JSON.stringify(item));
  // every word of the line is on the page: in the title, the words or the citation
  const shown = `${got.title} ${got.words} ${got.cite}`.toLowerCase().replace(/[^a-z0-9]+/g, ' ');
  for (const w of item.verbatim.toLowerCase().replace(/[^a-z0-9]+/g, ' ').trim().split(' ')) {
    if (w !== 'item') assert.ok(shown.includes(w), `"${w}" kept from ${item.verbatim}`);
  }
}
assert.equal(severityLabel('CRITICAL'), 'Serious');
assert.equal(severityLabel('WARNING'), 'Moderate');
assert.equal(severityLabel(undefined), 'Minor');
console.log('finding text: ok');
