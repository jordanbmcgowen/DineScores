// "What they found" for one inspection: every line the health department
// cited on that visit, from the history API's stored lines (`v`, up to 100
// a visit, [category, tier, text]), and the inspector's notes. Pure
// presentation: grading never reads it.
//
// The record's summaries (`vs`) cover the LATEST inspection only, at most
// five, one per phrase (two dirty-equipment lines become one), so they
// cannot show a full report and say nothing about earlier visits. They are
// still the best wording for the lines they match (Jev's plain phrase), so
// a line whose text starts the same as a summary's verbatim takes that
// summary's phrase and severity; every other line is labelled by the same
// keyword rule the pipeline's summaries use (`summarize_violations`).

const SEVERITY_ORDER = { CRITICAL: 3, WARNING: 2, INFO: 1 };

// An inspector's general notes ship as lines of their own, tier 'note'
// (dinescores_pipeline.note_lines). A note is not a citation: it shows in
// full under "Inspector's notes", not as a finding, unless the pipeline
// counted it as a problem no cited line names ('note-<tier>'), when it is a
// finding at that tier. 'note-on-cited' is a note about a cited item (a
// photo's caption) and stays a note.
const COUNTED_NOTE_SEVERITY = {
  'note-priority': 'CRITICAL',
  'note-priority_foundation': 'WARNING',
  'note-core': 'INFO',
};

function lineTier(v) {
  return Array.isArray(v) ? String(v[1] ?? '') : String(v?.tier ?? v?.severity ?? '');
}

function lineText(v) {
  return (Array.isArray(v) ? String(v[2] ?? '') : String(v?.text ?? v ?? '')).trim();
}

/** True for an inspector's note line, counted or not. */
export function isNoteLine(v) {
  return lineTier(v).startsWith('note');
}

/** True for a note the pipeline counted as a finding. */
export function isCountedNote(v) {
  return Object.prototype.hasOwnProperty.call(COUNTED_NOTE_SEVERITY, lineTier(v));
}

/** The inspector's notes of one visit that are not findings, in full, in
 *  the report's order. */
export function inspectorNotes(lines) {
  return (Array.isArray(lines) ? lines : [])
    .filter(v => isNoteLine(v) && !isCountedNote(v))
    .map(lineText)
    .filter(Boolean);
}

/** How many findings a visit's lines hold: cited lines and counted notes. */
export function findingCount(lines) {
  return (Array.isArray(lines) ? lines : []).filter(v => !isNoteLine(v) || isCountedNote(v)).length;
}

// Mirrors summarize_violations' severity block in dinescores_pipeline.py.
export function lineSeverity(text) {
  const lower = String(text || '').toLowerCase();
  if (/(outer opening|gap|seal|tight fitting|weather strip|door sweep|threshold)/.test(lower)) return 'INFO';
  if (/\b(vermin|roach|rodent|rats?|mice|sewage|toxic|adulterated|spoiled|pink mold|slime|droppings|feces|live|dead)\b/.test(lower)
      || /cross contaminat/.test(lower)) return 'CRITICAL';
  if (/\b(pest|fly|flies|gnat|insect)\b/.test(lower)) return 'CRITICAL';
  if (/\b(warm|cool|temp|thermometer|refrigerat|thaw|dented|damaged)\b/.test(lower)) return 'WARNING';
  if (/(hand|wash|hygiene|glove|touch|eat|drink|tobacco)/.test(lower)) return 'WARNING';
  if (/(sanitiz|bleach|quat|dish machine|warewash)/.test(lower)) return 'WARNING';
  return 'INFO';
}

const norm = s => String(s || '').replace(/\s+/g, ' ').trim().toLowerCase();

/**
 * Display items for one inspection's stored lines, worst first (stable
 * within a severity). `summaries` are the record's `vs`, passed only for
 * the latest inspection. Returns [{ text, verbatim, severity }].
 */
export function inspectionFindings(lines, summaries = []) {
  const pool = (summaries || []).map(s => ({ s, key: norm(s.verbatim).slice(0, 120) })).filter(x => x.key);
  const items = (Array.isArray(lines) ? lines : [])
    .filter(v => !isNoteLine(v) || isCountedNote(v))
    .map(v => ({ text: lineText(v), note: COUNTED_NOTE_SEVERITY[lineTier(v)] || null }))
    .filter(x => x.text)
    .map(({ text, note }) => {
      const key = norm(text);
      const hit = pool.find(x => key.startsWith(x.key));
      const item = hit
        ? { text: hit.s.text, verbatim: text, severity: note || hit.s.severity || lineSeverity(text) }
        : { text: '', verbatim: text, severity: note || lineSeverity(text) };
      if (note) item.fromNote = true;
      return item;
    });
  return items
    .map((item, i) => ({ item, i }))
    .sort((a, b) => (SEVERITY_ORDER[b.item.severity] || 0) - (SEVERITY_ORDER[a.item.severity] || 0) || a.i - b.i)
    .map(x => x.item);
}

/** The inspection "What they found" opens on: the latest scored visit. */
export function defaultInspectionId(timeline) {
  const latest = (timeline || []).find(insp => !insp.ungraded);
  return latest ? latest.id ?? null : null;
}

/**
 * What to say for a visit with no stored lines. A visit that lost no points
 * cited nothing; one that lost points had findings DineScores does not hold
 * (a score-only source, or an older visit read before its lines were), so
 * the card points to the health department's record without claiming the
 * department leaves them out ('unpublished').
 * A reopening clearance carries no lines and no score of the agency's own
 * ('reopened': DineScores counts it one letter above the grade before it).
 */
export function emptyFindingsNote(insp) {
  if (/^reopening$/i.test(String(insp?.type ?? insp?.inspection_type ?? '').trim())) return 'reopened';
  return Number(insp?.rs) >= 100 ? 'clean' : 'unpublished';
}
