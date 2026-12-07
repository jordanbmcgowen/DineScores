// "What they found" for one inspection: every line the health department
// cited on that visit, from the history API's stored lines (`v`, up to 20 a
// visit, [category, tier, text]). Pure presentation: grading never reads it.
//
// The record's summaries (`vs`) cover the LATEST inspection only, at most
// five, one per phrase (two dirty-equipment lines become one), so they
// cannot show a full report and say nothing about earlier visits. They are
// still the best wording for the lines they match (Jev's plain phrase), so
// a line whose text starts the same as a summary's verbatim takes that
// summary's phrase and severity; every other line is labelled by the same
// keyword rule the pipeline's summaries use (`summarize_violations`).

const SEVERITY_ORDER = { CRITICAL: 3, WARNING: 2, INFO: 1 };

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
    .map(v => (Array.isArray(v) ? String(v[2] ?? '') : String(v?.text ?? v ?? '')).trim())
    .filter(Boolean)
    .map(text => {
      const key = norm(text);
      const hit = pool.find(x => key.startsWith(x.key));
      return hit
        ? { text: hit.s.text, verbatim: text, severity: hit.s.severity || lineSeverity(text) }
        : { text: '', verbatim: text, severity: lineSeverity(text) };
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
 * cited nothing; one that lost points had findings this source does not
 * publish in a form we read (score-only sources), so point to the record.
 */
export function emptyFindingsNote(insp) {
  return Number(insp?.rs) >= 100 ? 'clean' : 'unpublished';
}
