/**
 * Client-side grading utilities for fallback data (window.DATA) that may not
 * have pre-computed vetted fields. Also used for display helpers.
 */

import { displayName } from './displayName.js';

// Automatic-F trigger: ACTIVE pest evidence or sewage problems. A port of
// the pipeline's has_active_pest_or_sewage (dinescores_pipeline.py, the
// source of truth: change both together). An evidence word must precede the
// pest word so titles like "RODENTS NOT PRESENT" don't misfire; code titles
// that list every kind of pest ("Dead or trapped birds, insects, rodents and
// other pests", "Presence of live insects, rodents, and other pests") are
// removed first; "rodent droppings" written pest-first counts unless a
// negation precedes it in the same clause.
const PEST_EVIDENCE_RE = /(?:evidence of|live|dead|observed|found|fresh|infestation|activity of|crawling|droppings?|excreta|feces)[^.]{0,60}?\b(?:rats?|mice|mouse|roach(?:es)?|cockroach(?:es)?|rodents?|vermin|ants?|maggots?|larvae?)\b|\b(?:ants?|roach(?:es)?|maggots?)\b[^.]{0,40}?(?:crawling|in(?:side)? (?:the |of )?(?:food|ice|soda|drink|prep|machine|container))/i;
// "Non-sewage liquids" (the Food Code's 5-403.12) are not sewage: the pipeline's lookbehinds.
const SEWAGE_ISSUE_RE = /(?<!non-)(?<!non )(?<!non)sewage[^.]{0,40}(?:back|overflow|leak|expos|floor|discharg)|(?:back|overflow|leak)[^.]{0,40}(?<!non-)(?<!non )(?<!non)sewage/i;
const DEAD_PEST_TITLE_RE = /\b(?:remov(?:e|ing)\s+)?dead(?:\s*(?:or|\/)\s*trapped)?\s+(?:(?:flies|insects?|rodents?|birds?|animals?)\s*(?:,|;|\/|&|\band\b|\bor\b)\s*(?:(?:and|or)\s+)?){2,}(?:other\s+(?:pests?|animals?|vermin)|pests?\b)/gi;
const LISTED_PEST_TITLE_RE = /\b(?:no\s+)?(?:evidence\s+of|presence\s+of)(?:\s+live)?\s+(?:(?:insects?(?:\s+contamination)?|rodents?|birds?|animals?|flies)\s*(?:,|;|\/|&|\band\b|\bor\b)\s*(?:(?:and|or)\s+)?){2,}other\s+(?:pests?|animals?|vermin)\b/gi;
const PEST_AFTER_RE = /\b(?:rats?|mice|mouse|rodents?|roach(?:es)?|cockroach(?:es)?)\s+(?:droppings?|feces|fecal\s+matter|excreta)\b/gi;
const PEST_ACTIVITY_INSTRUCTION_RE = /\b(?:eliminat\w*|prevent\w*|control\w*|ensure)\b/i;
const PEST_NEGATION_RE = /(?:\bno\b|\bnot\b|\bnor\b|\bnever\b|\bfree\s+of\b|\bwithout\b|\babsence\s+of\b|\bprevent\w*|\bcheck\w*\s+for\b)[^.;|:]{0,40}$/i;

export function hasActivePestOrSewage(text) {
  const t = findingsOnly(text).replace(DEAD_PEST_TITLE_RE, ' ').replace(LISTED_PEST_TITLE_RE, ' ');
  if (PEST_EVIDENCE_RE.test(t) || SEWAGE_ISSUE_RE.test(t)) return true;
  for (const m of t.matchAll(PEST_AFTER_RE)) {
    if (!PEST_NEGATION_RE.test(t.slice(Math.max(0, m.index - 60), m.index))) return true;
  }
  return false;
}

// How far a pest or sewage finding pulls the grade (mirrors the pipeline's
// pest_finding_is_minor / regex_text_cap): a line showing only dead or
// trapped pests, or naming no pest but ants, caps the grade at C; live
// pests, droppings and sewage force the F.
const PEST_DEAD_OR_TRAPPED_RE = /\bdead\b|\bdeceased\b|\bcarcass(?:es)?\b|\btrap(?:s|ped)?\b|\bglue\s*(?:boards?|traps?)\b|\bsticky\b|\bmonitor(?:ing)?\s+(?:devices?|stations?|boards?)\b/i;
const PEST_LIVE_EVIDENCE_RE = /\bli+ve\b|\balive\b|\bliving\b|\bcrawl\w*|\brunning\b|\bran\b|\bscurr\w*|\bdroppings?\b|\bfeces\b|\bfecal\b|\bexcreta\b|\bexcrement\b|\burine\b|\bgnaw\w*|\bnest(?:s|ing)?\b|\bburrows?\b|\binfest\w*|\b(?:rodent|mouse|mice|rat|roach|cockroach)\s+waste\b|\beggs?\s+(?:cases?|sacs?)\b|\bootheca\w*/i;
const PEST_OTHER_THAN_ANTS_RE = /\b(?:rats?|mice|mouse|rodents?|roach(?:es)?|cockroach(?:es)?|vermin|maggots?|larvae?)\b/i;
const PEST_ACTIVITY_RE = /\bactiv(?:e|ity|ities)\b/gi;
const PEST_ACTIVITY_NEGATION_RE = /\b(?:no|not|none|without|never|free\s+of|absence\s+of|didn'?t|inspect\w*\s+for|check\w*\s+for|monitor\w*\s+for)\b/i;
function unnegatedActivity(t) {
  for (const m of t.matchAll(PEST_ACTIVITY_RE)) {
    const before = t.slice(0, m.index).split(/[.;:!?]/).pop();
    const sentence = before + t.slice(m.index).split(/[.;:!?]/)[0];
    if (!PEST_ACTIVITY_NEGATION_RE.test(sentence) && !PEST_ACTIVITY_INSTRUCTION_RE.test(before)) return true;
  }
  return false;
}
const PEST_ANTS_RE = /\bants?\b/i;
const PEST_GENERIC_RE = /\b(?:insects?|pests?|bugs?|beetles?|weevils?|moths?)\b/i;
const GRADE_ORDER = 'ABCF';

// The finding, without the department's advice (mirrors the pipeline's
// finding_text / findings_only): after "Corrective Action(s):" the sentences
// that say what the code wants and report nothing seen ("Clean the surface
// ... that attract insects and rodents") are not a finding; the inspector's
// own words there ("PIC removed the dead roach", "A dead mouse was observed")
// stay. A line with no words of its own keeps advice that names no pest or
// sewage.
const ADVICE_LABEL_RE = /\s*\*?\bCorrective\s+Actions?(?:\s+Required)?\s*:\s*/i;
const ADVICE_LABEL_SPLIT_RE = /\s*\*?\bCorrective\s+Actions?(?:\s+Required)?\s*:\s*/ig;
const ADVICE_HAZARD_RE = /pest|insect|rodent|roach|vermin|mice\b|mouse|\brats?\b|\bfl(?:y|ies)\b|dropping|sewage|animal/i;
const ADVICE_SENTENCE_SPLIT_RE = /(?<=[.!?;])\s+|\s+-(?=[A-Za-z])/;
const ADVICE_RULE_RE = /\b(?:shall|must|should|needs?\s+to|required?|requirements?|preclude|prevent(?:s|ing)?|to\s+(?:avoid|minimi[sz]e|eliminate|exclude|reduce|protect|keep|ensure|control|deter)|in\s+order\s+to|so\s+as\s+to|so\s+that|attract(?:s|ing)?|harbou?r(?:age|ing|s)?|(?:is|are)\s+to\s+be|will\s+(?:be|need|ensure|also)|recommend(?:ed|s)?|ensure|please)\b/i;
const ADVICE_IMPERATIVE_RE = /^\W*(?:REQUIRED\s+CORRECTION\s*:\s*)?(?:clean|remove|repair|seal|store|keep|maintain|provide|ensure|eliminate|discard|install|replace|contact|make|use|cover|label|place|protect|do\s+not|don'?t|wash|sanitize|properly|routinely|regularly|monitor|inspect|educate|train|obtain|correct|close|fill|caulk|exclude|dispose|empty|relocate|apply|hire|schedule|continue|discontinue|call|always|never|deep\s+clean|(?:rodent|pest|vermin)[\s-]?proof)\b/i;
const ADVICE_SEEN_RE = /\b(?:observed|observation|found|noted|seen|saw|was|were|discovered|droppings?|feces|nests?|carcass(?:es)?)\b|\b(?:the|a|an|one|two|three|four|five|\d+|several|multiple|many|numerous|some)\s+(?:(?:dead|live|alive|small|large|adult|baby|squashed|crushed|german|american|fruit|house|drain|sugar)\s+){0,2}(?:mouse|mice|rats?|rodents?|roach(?:es)?|cockroach(?:es)?|flies|fly|gnats?|ants?|insects?|bugs?|beetles?|moths?|weevils?)\b/i;

function hasOwnWords(head) {
  const t = (head || '').replace(/\([^)]{0,14}\)|\[[^\]]{0,14}\]/g, ' ');
  return t.split(/\s+/).some(w => w && !/[\d§]/.test(w) && w.replace(/[^A-Za-z]/g, '').length >= 3);
}

const ADVICE_CONDITION_RE = /\b(?:if|unless|whether)\b[^.;,]*/gi;

export function adviceSentence(sentence) {
  return (ADVICE_RULE_RE.test(sentence) || ADVICE_IMPERATIVE_RE.test(sentence))
    && !ADVICE_SEEN_RE.test(sentence.replace(ADVICE_CONDITION_RE, ' '));
}

export function findingText(text) {
  const s = text || '';
  const m = ADVICE_LABEL_RE.exec(s);
  if (!m) return s;
  const head = s.slice(0, m.index);
  const tail = s.slice(m.index + m[0].length);
  if (!hasOwnWords(head) && !ADVICE_HAZARD_RE.test(tail)) return s;
  const kept = [];
  for (const part of tail.split(ADVICE_LABEL_SPLIT_RE)) {
    for (let sentence of part.split(ADVICE_SENTENCE_SPLIT_RE)) {
      sentence = sentence.trim().replace(/^[-*\u2022 ]+/, '').trim();
      if (sentence && !adviceSentence(sentence)) kept.push(sentence);
    }
  }
  return [head.trimEnd(), ...kept].join(' ').trim();
}

export function findingsOnly(text) {
  if (!text || !/orrective|ORRECTIVE/.test(text)) return text || '';
  return text.split('|||').map(findingText).join('|||');
}

// A live-evidence word the inspector denies is not evidence (mirrors the
// pipeline's _pest_word_denied / _found_only_dead_or_trapped, where the rule
// and its count are written up): "2 dead cockroaches on a glue board. No live
// activity observed." is the dead-roach finding, a C. A word is denied only by
// a denial in its own sentence that sits on it; "and", "but" or a comma that
// opens a new clause end what a denial covers; "no less than 20 live roaches"
// is a count; "not" denies only on a verb of seeing; for a live-evidence word
// (strict) only the vocabulary of "no other evidence of an active ..." may
// stand between the denial and the word.
const PEST_LIVE_EVIDENCE_ALL_RE = new RegExp(PEST_LIVE_EVIDENCE_RE.source, 'gi');
const PEST_DEAD_OR_TRAPPED_ALL_RE = new RegExp(PEST_DEAD_OR_TRAPPED_RE.source, 'gi');
const PEST_OTHER_THAN_ANTS_ALL_RE = new RegExp(PEST_OTHER_THAN_ANTS_RE.source, 'gi');
const PEST_DENIAL_RE = /\b(?:no|none|zero|without|free\s+of|absence\s+of|negative\s+for|not|never)\b|n't\b/gi;
const PEST_DENIAL_PLAIN_RE = /^(?:no|none|zero|without|free\s+of|absence\s+of|negative\s+for)$/i;
const PEST_DENIAL_COUNT_RE = /^\s*(?:less|fewer|more|greater)\s+than\b|^\s*only\b|^\s*longer\b/i;
const PEST_DENIAL_TURN_RE = /\b(?:but|however|although|though|except|while|yet|and|besides|other\s+than|aside\s+from|apart\s+from|save\s+for|with\s+the\s+exception)\b|&/i;
const PEST_DENIAL_OR_RE = /\b(?:or|nor)\b/i;
// a denial of a denial, in the same clause: "none of the traps were free of live roaches"
const PEST_DENIAL_OF_RE = /^(?:without|free\s+of|absence\s+of|negative\s+for)$/i;
const PEST_DENIAL_DOUBLE_RE = /(?:\b(?:no|none|not|never|neither)\b|n't\b)[^,]{0,40}$/i;
// "... no live mice or droppings observed, gnaw marks on boxes": the clause closed at its verb
const PEST_DENIAL_CLOSED_RE = /\b(?:observed|seen|found|noted|detected|present|evident)(?:\s+(?:at|during|in|on|throughout|today|anywhere|elsewhere)\b[^,]{0,40})?\s*,/i;
// "No live roaches seen except under the dishwasher"
const PEST_DENIAL_EXCEPT_RE = /\b(?:except|besides|other\s+than|aside\s+from|apart\s+from|save\s+for|with\s+the\s+exception)\b/i;
// between a denial and the word it denies: only the vocabulary of "no <other> <evidence of> <an active> <pest>"
const PEST_DENIAL_GAP_RE = /^(?:[\s,()/-]*\b(?:other|further|additional|any|more|signs?|evidence|indications?|traces?|presence|visible|apparent|obvious|active|recent|fresh|new|current|of|an?|the|such|as|or|nor|whether|it|is|are|was|were|has|have|had|been|live|alive|living|dead|observed|noted|seen|pests?|vermin|rodents?|mice|mouse|rats?|roach(?:es)?|cockroach(?:es)?|insects?|activity|infestations?|droppings|feces|harbou?rage|adult|nymphs?|german|american)\b)*[\s,()/-]*$/i;
const PEST_DENIAL_VERB_RE = /^\s*(?:been\s+|able\s+to\s+)?(?:observ\w*|see|seen|saw|find|found|not(?:e|ed|iced?)|detect\w*|appear(?:s|ed)?(?:\s+to\s+be)?|present|evident)\b/i;
const PEST_DENIAL_BARE_RE = /^\s*(?:any\s+)?$/i;
const PEST_DENIAL_SEEN_AFTER_RE = /^[^.;:!?,]{0,50}?\b(?:observed|seen|found|noted|detected|present)\b/i;
const PEST_DENIED_AFTER_RE = /^([^.;:!?]{0,60}?)\b(?:(?:(?:was|were|is|are|been)\s+)?(?:not|never)\s+(?:been\s+)?(?:observed|seen|found|noted|detected|present|evident)|none\s+(?:observed|seen|found|noted))\b/i;
const PEST_SENTENCE_END_RE = /[.;:!?]/;
const PEST_SENTENCE_END_ALL_RE = /[.;:!?]/g;
// Guards, read only where a denial would otherwise lift the F.
const PEST_OTHER_EVIDENCE_RE = /\beggs?\b|\bootheca\w*|\bchew\w*|\bpellets?\b/gi;
const PEST_MODIFIER_RE = /^[\s-]*(?:inspections?|checks?|control\w*|treatments?|monitoring|proof\w*|free|activit\w+|infestations?|issues?|problems?|services?|reports?|management|harbou?rage|entry|entrance|bait\w*|stations?|exclusion|prevention|traps?|pads?|boards?)\b/i;
const PEST_SIGHTING_VERB_RE = /\b(?:observ\w*|found|noted|seen|saw|discovered|located|present)\b/i;
const PEST_COUNTED_RE = /\b(?:a|an|one|two|three|four|five|six|seven|eight|nine|ten|\d+\+?|several|multiple|many|numerous|some|few|couple(?:\s+of)?)\s+(?:\(\d+\)\s+)?(?:(?:dead|live|alive|small|large|big|tiny|medium(?:\s+sized)?|adult|baby|juvenile|young|old|german|american|oriental|turkestan|brown|black|nymph|squashed|crushed)\s+){0,3}$/i;
const PEST_LIST_ITEM_RE = /^\s*(?:[-\u2022*]|\d{1,2}\))\s*/;

function pestWordDenied(t, start, end, strict = true) {
  const before = t.slice(0, start).split(PEST_SENTENCE_END_RE).pop().slice(-90);
  const after = t.slice(end).split(PEST_SENTENCE_END_RE)[0];
  if (PEST_DENIAL_EXCEPT_RE.test(after)) return false;      // "... except under the dishwasher"
  const denials = [...before.matchAll(PEST_DENIAL_RE)].reverse();
  for (const n of denials) {
    const gap = before.slice(n.index + n[0].length);
    if (PEST_DENIAL_COUNT_RE.test(gap)) continue;          // "no less than 20 live roaches": a count
    if (PEST_DENIAL_TURN_RE.test(gap) || PEST_DENIAL_CLOSED_RE.test(gap)) break;
    if (gap.includes(',') && !PEST_DENIAL_OR_RE.test(gap + ' ' + after)) break;   // a new clause
    if (PEST_DENIAL_PLAIN_RE.test(n[0].trim())) {
      // "none of the traps were free of live roaches"
      if (PEST_DENIAL_OF_RE.test(n[0]) && PEST_DENIAL_DOUBLE_RE.test(before.slice(0, n.index))) break;
      if (!strict || PEST_DENIAL_GAP_RE.test(gap)) return true;
      break;
    }
    const verb = PEST_DENIAL_VERB_RE.exec(gap);
    if (verb && (!strict || PEST_DENIAL_GAP_RE.test(gap.slice(verb[0].length)))) return true;   // "did not observe any live ..."
    if (PEST_DENIAL_BARE_RE.test(gap) && PEST_DENIAL_SEEN_AFTER_RE.test(after)) return true;   // "(not live pests observed)"
    break;
  }
  const later = PEST_DENIED_AFTER_RE.exec(after);
  return Boolean(later && (!strict || PEST_DENIAL_GAP_RE.test(later[1])));   // "live activity was not observed"
}

function pestSentences(t) {
  const out = [];
  let pos = 0;
  for (const m of t.matchAll(PEST_SENTENCE_END_ALL_RE)) {
    out.push([pos, m.index]);
    pos = m.index + m[0].length;
  }
  out.push([pos, t.length]);
  return out.filter(([a, b]) => t.slice(a, b).trim());
}

const allDenied = (t, re, strict) => [...t.matchAll(re)].every(m => pestWordDenied(t, m.index, m.index + m[0].length, strict));

// What the line reports found, its denials set aside, is dead or trapped
// pests and nothing else.
function foundOnlyDeadOrTrapped(t) {
  if (allDenied(t, PEST_DEAD_OR_TRAPPED_ALL_RE, false)) return false;
  if (!allDenied(t, PEST_OTHER_EVIDENCE_RE, false)) return false;
  const spans = pestSentences(t);
  let headerDead = false;
  for (let i = 0; i < spans.length; i++) {
    const [a, b] = spans[i];
    const s = t.slice(a, b);
    const isItem = PEST_LIST_ITEM_RE.test(s);
    const hasDead = PEST_DEAD_OR_TRAPPED_RE.test(s);
    if (!isItem) headerDead = hasDead;
    if (hasDead || (isItem && headerDead)) continue;
    const sighting = PEST_SIGHTING_VERB_RE.test(s) && !ADVICE_IMPERATIVE_RE.test(s);
    let seen = false;
    for (const m of s.matchAll(PEST_OTHER_THAN_ANTS_ALL_RE)) {
      const stop = m.index + m[0].length;
      if (PEST_MODIFIER_RE.test(s.slice(stop)) || pestWordDenied(t, a + m.index, a + stop, false)) continue;
      if (sighting || PEST_COUNTED_RE.test(s.slice(0, m.index))) { seen = true; break; }
    }
    if (!seen) continue;
    if (!isItem) {
      const items = [];
      for (const [c, d] of spans.slice(i + 1)) {
        if (!PEST_LIST_ITEM_RE.test(t.slice(c, d))) break;
        items.push(t.slice(c, d));
      }
      if (items.length && items.every(x => PEST_DEAD_OR_TRAPPED_RE.test(x))) continue;
    }
    return false;
  }
  return true;
}

export function pestFindingIsMinor(line) {
  const t = findingsOnly(line).replace(DEAD_PEST_TITLE_RE, ' ').replace(LISTED_PEST_TITLE_RE, ' ');
  if (SEWAGE_ISSUE_RE.test(t)) return false;
  // ants only; a finding that names no pest at all stays an F
  if (!PEST_OTHER_THAN_ANTS_RE.test(t)) {
    if (PEST_ANTS_RE.test(t)) return true;
    if (!PEST_GENERIC_RE.test(t)) return false;
  }
  if (unnegatedActivity(t)) return false;
  if (!PEST_LIVE_EVIDENCE_RE.test(t)) return PEST_DEAD_OR_TRAPPED_RE.test(t);
  // every live-evidence word is one the inspector denied, and what the line
  // reports found is dead or trapped pests alone
  return allDenied(t, PEST_LIVE_EVIDENCE_ALL_RE, true) && foundOnlyDeadOrTrapped(t);
}

// 'F', 'C' or null for '|||'-joined violation text.
export function textCap(text) {
  const found = (text || '').split('|||').filter(l => l.trim() && hasActivePestOrSewage(l));
  if (!found.length) return hasActivePestOrSewage(text) ? 'F' : null;
  return found.every(pestFindingIsMinor) ? 'C' : 'F';
}

export function calculateGrade(score, violationDesc = '') {
  const grade = score >= 90 ? 'A' : score >= 80 ? 'B' : score >= 70 ? 'C' : 'F';
  const cap = violationDesc ? textCap(violationDesc) : null;
  return cap && GRADE_ORDER.indexOf(grade) < GRADE_ORDER.indexOf(cap) ? cap : grade;
}

export function detectInfractions(text) {
  const lower = findingsOnly(text).toLowerCase();
  const infractions = [];
  if (/\b(vermin|(?:cock)?roach(?:es)?|rodents?|rats?|mice|mouse|insects?|fly|flies|gnats?|pests?|ants?|maggots?|droppings?)\b/.test(lower)) infractions.push('pests');
  if (/(temp|cool|heat|thaw|thermometer|refrigerat|hot|cold|hold)/.test(lower)) infractions.push('temp');
  if (/(hand|glove|hair|eat|drink|tobacco|fingernail|hygiene|wash)/.test(lower)) infractions.push('hygiene');
  if (/(sink|plumbing|water|equipment|warewash|surface|repair|door|wall|ceiling|floor|light|vent|clean)/.test(lower)) infractions.push('equipment');
  if (/(permit|sign|post|certified|manager|knowledge|certificate)/.test(lower)) infractions.push('docs');
  return infractions;
}

// notes = false leaves the inspector's notes out (tier 'note...'): the
// keyword chips read only cited lines, the text rules read both (mirrors
// build_violation_text in the pipeline).
// An inspector's note sentence that reports a problem fixed since an earlier
// visit is not read by the pest / sewage rule (mirrors NOTE_FIXED_RE,
// NOTE_STILL_OPEN_RE and note_hazard_text in the pipeline).
const NOTE_FIXED_RE = new RegExp(
  "\\bno longer\\b"
  + "|\\bpreviously (?:noted|cited|observed|reported|sighted|seen|found)\\b"
  + "|\\b(?:since|from|at|during|on) (?:the|my|our) (?:last|previous|prior|initial|original) (?:inspection|visit)\\b"
  + "|\\b(?:has|have|had) been (?:corrected|repaired|resolved|fixed|replaced|installed|removed|"
  + "cleaned|discarded|addressed|abated|eliminated|patched|painted|sealed|caulked|filled|restored|"
  + "serviced|relocated|labell?ed|covered|organized|reorganized|sanitized|completed|successful|effective)\\b"
  + "|\\b(?:is|are|was|were) (?:now )?(?:corrected|resolved|fixed|repaired|cleaned)\\b"
  + "|\\bcleaned up\\b"
  + "|\\b(?:corrected|resolved)\\b", 'i');
const NOTE_STILL_OPEN_RE = new RegExp(
  "(?:\\b(?:not|never|yet to be|un)|n't)[ -]?(?:been |be |yet )?(?:corrected|resolved|fixed|repaired|cleaned)\\b"
  + "|\\bstill\\b|\\bremain(?:s|ed|ing)?\\b|\\brepeat(?:ed)?\\b|\\bagain\\b|\\bcontinu(?:e|es|ed|ing)\\b"
  + "|\\bcorrected on[- ]?site\\b|\\bCOS\\b"
  + "|\\b(?:cleaned|corrected|removed|discarded|fixed) (?:up )?(?:during|at the time of) "
  + "(?:the |this |my )?inspection\\b", 'i');
const NOTE_SENTENCE_RE = /(?<=[.!?])\s+|\s*\|\s*/;

export function noteSentenceFixed(sentence) {
  return NOTE_FIXED_RE.test(sentence) && !NOTE_STILL_OPEN_RE.test(sentence);
}

export function noteHazardText(text) {
  return String(text ?? '').split(NOTE_SENTENCE_RE)
    .filter(x => x && !noteSentenceFixed(x))
    .join(' ');
}

export function buildViolationText(violations, notes = true) {
  if (!violations || !Array.isArray(violations)) return '';
  return violations
    .filter(v => notes || !(Array.isArray(v) && String(v[1] ?? '').startsWith('note')))
    .map(v => {
      if (!Array.isArray(v) || v.length < 3) return '';
      return String(v[1] ?? '').startsWith('note') ? noteHazardText(v[2]) : v[2];
    })
    .filter(Boolean)
    .join('|||');
}

// Coordinate sanity (mirrors the pipeline's coords_plausible): a wrong point
// is worse than none — a record with scrubbed coords stays in the list but
// off the map, instead of appearing in the ocean. Boxes are generous
// (±0.6° slack) so metro suburbs and state borders never misfire.
const CONUS_BOUNDS = [24.3, 49.5, -125.5, -66.5]; // s, n, w, e
const STATE_BOUNDS = {
  NY: [40.45, 45.05, -79.85, -71.75],
  TX: [25.75, 36.55, -106.70, -93.45],
  WA: [45.50, 49.05, -124.90, -116.85],
  NV: [34.95, 42.05, -120.10, -113.95],
  NC: [33.75, 36.65, -84.40, -75.35],
  CA: [32.45, 42.05, -124.55, -114.05],
  MA: [41.15, 42.95, -73.60, -69.85],
  IL: [36.90, 42.55, -91.60, -87.00],
  DC: [38.75, 39.05, -77.15, -76.85],
  FL: [24.35, 31.05, -87.70, -79.95],
  // 2026-11 expansion states; mirrors STATE_BOUNDS in dinescores_pipeline.py.
  GA: [30.35, 35.00, -85.65, -80.80],
  LA: [28.90, 33.05, -94.05, -88.80],
  AZ: [31.30, 37.00, -114.85, -109.00],
  VA: [36.50, 39.50, -83.70, -75.20],
  OH: [38.40, 42.00, -84.85, -80.50],
  CO: [36.95, 41.05, -109.10, -102.00],
  // 2026-11-22 expansion states (Montana, Wyoming, North Dakota, Missouri).
  MT: [44.35, 49.00, -116.05, -104.04],
  WY: [40.99, 45.01, -111.06, -104.05],
  ND: [45.93, 49.00, -104.05, -96.55],
  MO: [35.99, 40.62, -95.78, -89.10],
};
const COORD_MARGIN = 0.6;
// Hawaii and Alaska are outside CONUS: a point inside a state's box is
// plausible for that state's records and for nothing else (mirrors OUTSIDE_CONUS_BOUNDS in the pipeline).
const OUTSIDE_CONUS_BOUNDS = {
  HI: [18.80, 22.35, -160.40, -154.70],
  AK: [51.20, 71.50, -180.00, -129.90],
};

export function coordsPlausible(lat, lng, state) {
  let st = (state || '').trim().toUpperCase();
  if (st === 'TEXAS') st = 'TX';
  if (st === 'HAWAII') st = 'HI';
  if (st === 'ALASKA') st = 'AK';
  const outside = OUTSIDE_CONUS_BOUNDS[st];
  if (outside) {
    const [os, on, ow, oe] = outside;
    return lat >= os && lat <= on && lng >= ow && lng <= oe;
  }
  const [s, n, w, e] = CONUS_BOUNDS;
  if (!(lat >= s && lat <= n && lng >= w && lng <= e)) return false;
  const box = STATE_BOUNDS[st];
  if (!box) return true;
  const [bs, bn, bw, be] = box;
  const m = COORD_MARGIN;
  return lat >= bs - m && lat <= bn + m && lng >= bw - m && lng <= be + m;
}

/**
 * Ensure a restaurant record from window.DATA has vetted fields, and scrub
 * obviously-wrong coordinates. If the pipeline already computed the vetted
 * fields (ws, vg, inf, vs), use those; otherwise compute from risk_score
 * and violations.
 */
export function ensureVettedFields(rec) {
  // The name as people write it ("Puck's", not .title()'s "Puck'S")
  const name = rec.n ? displayName(rec.n) : rec.n;
  if (name !== rec.n) rec = { ...rec, n: name };
  if (rec.lt && rec.ln && !coordsPlausible(rec.lt, rec.ln, rec.s)) {
    rec = { ...rec, lt: 0, ln: 0 };
  }
  if (rec.vg) return rec; // already has vetted grade

  const violationText = buildViolationText(rec.v);
  const score = rec.rs || 0;
  const grade = calculateGrade(score, violationText);
  const infractions = detectInfractions(buildViolationText(rec.v, false));

  return {
    ...rec,
    ws: rec.ws || score,
    vg: grade,
    inf: rec.inf || infractions,
    vs: rec.vs || [],
    it: rec.it || '',
  };
}
