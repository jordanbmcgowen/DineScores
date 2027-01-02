# Jev violation reader

Read before touching `jev_reader.py`, its questions, its cache or its cost.

`jev_reader.py` hands the READING of each violation line to TypeSafe's Jev
model (category, hazard, summary phrase, all picked from fixed lists) and
leaves the SCORING in code: `SEVERITY_MAP`, the 5/2/1 points, the A/B/C/F
cutoffs and `F_FORCING_HAZARDS` never move because of an answer. The
weekly workflow runs it with `JEV_MODE=decide` and `JEV_DECIDE=hazard,summary`:
Jev decides the text-forced F and the public summary phrases; category
(which moves points on the computed-score sources) is not decided and, since
2026-12-06, not asked either. `docs/jev-shadow-report.md` has the measured
impact and the open policy decisions; `scripts/jev_shadow.py` reproduces it.

- **Ask only what is decided; the price is per input token.** TypeSafe bills
  $0.042 per million input tokens and nothing for output, and every question
  in a request carries its criteria and option list, so a request's cost is
  roughly the questions in it times the lines. On 2026-12-06 a line cost
  about 3,500 input tokens ($0.000149) with all three questions; most of the
  month's spend was backfills (about 600k new lines Nov 29 to Dec 6), not
  weekly runs (about 10k new lines a week). Since then a decide-mode run asks
  only `JEV_DECIDE`'s questions, and the hazard question only of a line that
  matches `hazard_question_applies` (`HAZARD_GATE_RE`: pest and animal words,
  pest-control products, sewage, drain and plumbing words, entry points, or
  a regex F); on the other 77% of lines decide() reads the hazard as `none`
  (`used` 'not_asked'), never removing an F. `JEV_HAZARD_GATE=off` asks every
  line. Together about 60% less input per line; grades did not move on 1M
  cached lines (`docs/jev-cost-2026-12.md`). A cache record lists the
  questions it was asked in `n` (a record without `n` holds all three); a
  line missing a question a run needs is asked only that question and the
  answers are merged into a new record. Before changing which questions are
  asked or which model is pinned, run `jev-probe.yml` (manual,
  `scripts/jev_probe.py`): it asks a sample of cached lines with all three
  questions, with two and with all three again, and reports agreement next
  to Jev's own run-to-run noise. Bigger batches save nothing: the questions
  repeat per line. Cheaper models were weighed (Claude Haiku would cost
  less per line but gives no calibrated confidence and would break
  consistency with a million Jev-read lines); see the doc.

- **One pass, after the fetch phase.** `_run_jev_pass` in `main()` calls
  `jev_reader.apply_to_inspections` over every fetched record on its own
  `--jev-deadline-minutes` budget (20 in CI, inside the 350-minute job), then
  the output paths read the per-record `_jev` result (forces_f, chips,
  summaries). Nothing in the fetchers changed. A data.js record kept from an
  earlier run keeps the text F decision of the run that last read its full
  text (`_apply_grades`): re-reading its 200-character verbatims with the
  regex undid Jev's F's a week later. Score rules still re-apply to it.
- **Fail open.** Any error, timeout, 429/529 after retries, malformed answer
  or a top answer below `CONFIDENCE_FLOORS` (0.6) means today's regex answers
  that line; a record that raises inside the pass is left as the regex read
  it; a failure of the whole pass is logged and the run continues. The
  refresh must never fail or ship less because of Jev.
- **Policy lives in code.** `F_FORCING_HAZARDS` (vermin, sewage; not flies,
  not `pests_unspecified`), `SCORE_FROM_TIERS_SOURCES` / `SOURCE_TIER_SCORE_SOURCES`
  (score computed from tiers the source states: Boston, Detroit, Louisiana,
  Maricopa, Pima, the four Paragon portals, the ten Colorado portals,
  Oklahoma and Mississippi (form items at their usual tier), the eight
  Michigan counties, Clay County MO, Lake County IL (the county's P / PF /
  C), Camden County NJ and Madison County IN (form items at their usual
  tier), Cambridge MA (the designation the city prints), Berkeley CA
  (major / minor flags), Boulder County CO (Colorado's library), Anne
  Arundel County MD (critical items), Mendocino County CA (the Severity
  its reports print), Columbia / Boone County MO (the Food Code tier of
  the section cited), the second Hedgerow group (District 10 MI, Monroe
  County MI, Bloomington MN: the severity each citation states) and
  Nevada County CA (the Major / Minor mark by form item) and the Ohio
  health districts, West Virginia departments, Wisconsin DATCP, Yavapai
  County AZ, DeKalb County IL, the three Illinois departments of
  2026-11-30, Taney County MO, the 33 Virginia VDH districts, Utah County,
  Montana, Casper-Natrona, Cheyenne-Laramie, Teton County WY and Hawaii
  (form items, Food Code sections and the printed Illinois tier, read from
  the config)) /
  `SOURCE_TIER_SOURCES`
  / `BOUNDED_TIER_SOURCES` (which sources may be re-scored or re-tiered), the
  chip and summary-severity maps. A source-stated tier never moves (Omaha,
  Santa Clara, San Diego, Orange County, McKinney, Georgia, Louisiana,
  Snohomish County, Benton-Franklin and the six other Washington portal
  counties, San Luis Obispo County, Anchorage, Sioux Falls and Alameda County (the agency's own points or
  score),
  Maricopa County, Harris County (P/F/C violation groups), the Hedgerow
  portals (Pima County, Lubbock, Mesquite, Wichita Falls, District 10 MI,
  Monroe County MI, Bloomington MN, Nevada County CA), Garland, Corpus
  Christi and Abilene (Texas-form item points or stated groups), Napa
  County (the county's points per CalCode item), Sonoma County (MAJ/MIN
  by CalCode item, scored by the fetcher), Mendocino County (Major / Minor
  by CalCode item, the same way), Columbia / Boone County MO (the Food
  Code section cited), the Paragon
  portals (tier fixed by `_io_shipped_rows`) and the ten Colorado portals
  (the state library's designation, or the form item's usual tier where a
  line states none: `_co_tier`) included: their agencies state it;
  McKinney's TX-form item
  points are the city's tiers and its `risk_score` is the form score 100 −
  demerits, never recomputed; Georgia's (p)/(pf)/(c) designations carry its
  official score; Louisiana's Critical/Non-Critical and Maricopa's
  Priority/Priority Foundation/Core citations are scored `100 − 5P − 2PF − C`
  by the fetcher, never re-tiered).
- **An F needs a named vermin and a firm answer.** A `vermin_observed` answer
  counts only when the line names one (`NAMED_VERMIN_RE`, after removing the
  negated titles counties print on every pest item and generic code-title
  lists like "flies, insects, rodents and other pests"); otherwise the regex
  answers that line. Jev had read crickets, bees, spiders, pill bugs,
  grasshoppers and a WD-40 can as vermin. An answer that would ADD an F the
  regex does not give must clear `F_ADDING_HAZARD_FLOOR` (0.7); removing one
  needs only the 0.6 floor. Measured 2026-10-10: Jev's added F's between 0.6
  and 0.7 were mostly drains read as sewage, its removed F's mostly right.
- **Public wording and form titles live in code too.** `SUMMARY_DISPLAY_NAMES`
  (pipeline) renames two phrases on output only ("Roaches found", "Rodents or
  droppings found"); Jev's option list keeps the old wording so the cache
  stays valid, and `data/d1_seed_2026-10-10_summary_display_names.sql.gz`
  renamed the stored rows. `FORM_TITLE_PHRASES` gives a plain phrase to the
  bare item titles some forms cite with no observation (San Diego, Omaha, LA
  County), only when Jev declines and only for exact title wordings; pest,
  flies and sewage titles are deliberately not in it. A cited pest item printed
  without an observation is a finding of unnamed kind (`CITED_PEST_ITEM_TITLES`,
  `CITED_PEST_ITEM_PREFIXES`): pest chip and "Pests found" (NYC's flies item:
  "Flies/Gnats present"), no F, like Montgomery County's item. That covers San
  Francisco's and NYC's standard descriptions (their feeds never carry the
  observation), the "No rodents, insects, birds or animals" title (LA County,
  San Diego, Santa Clara) and the Food Code pest sections Houston, Delaware,
  Detroit and Cincinnati print. Titles match the whole line only: a title
  followed by an observation stays with Jev, so a named roach keeps its F.
- **Two summary phrases are checked against the line** (2026-12-18, owner's
  example: T Bar M Racquet Club, Dallas, showed "No pest control records" for
  "MISSING GREASE REPORT"). Jev and the regex both read "No pest control
  records" as any missing record and "Gaps/Openings" as any torn seal or open
  lid. `summary_phrase_fix` (pipeline, run by `decide()` and
  `_paraphrase_violation`, `used['summary']` 'phrase_guard') keeps the pest
  phrase only when the finding names pests, pest control or traps, else names
  the record (grease trap, certified food manager, food handler cards,
  parasite destruction, time as control, employee health, vomit cleanup plan,
  or "Required records missing"), and turns a gap that is a door gasket, a
  trash bin or a floor drain cover into its own phrase. The new phrases live
  in code (`SUMMARY_FIX_LEVELS`, `CHIP_BY_SUMMARY`), never in Jev's options,
  so the question set and cache stay as they are; chips, scores and grades do
  not move. Measured on 3M cached lines: about 260 records lines and 7,700
  gap lines renamed. Stored rows were healed by `scripts/summary_phrase_heal.py`
  on a full export (seed `data/d1_seed_2026-12-18_summary_phrases.sql.gz`,
  guarded on id and the stored summaries text; a cut verbatim is read whole
  from the Jev cache). Tests: `tests/test_summary_phrase_fix.py`,
  `tests/test_summary_phrase_heal.py`.
- **Pinned model + versioned questions.** `JEV_MODEL` and
  `QUESTION_SET_VERSION` are part of every cache key; a wording change must
  bump the version (a fingerprint test enforces it). Cache files under
  `data/jev_judgments/` are append-only gzipped JSONL, loaded in name order,
  later file wins per key; never edit one. The weekly run commits its new
  file with data.js.
- **No F from a batched answer.** A pest/sewage hazard (or a `none` on a
  text naming one) returned inside a multi-line request is re-asked alone
  and the single-line answer is cached. Jev mixed up neighbouring lines in
  ~0.05% of batched texts, once on a line stored 1,088 times.
- **Only the violation line is sent** (no name, address, id, city, date).
  The key lives in `TYPESAFE_API_KEY` only (an Actions secret; unset = the
  reader switches itself off); it is scrubbed from logs and exceptions, and
  request bodies are never logged. Stdlib only (`urllib`).
- **Coverage is in the run summary.** The pass writes a `jev` block into
  `data/source_freshness.json` (lines judged, cached, fell back and why,
  decisions per question, F against the regex, re-tiered/re-scored counts)
  and the "Report source outcomes" step renders it; a failed pass or a run
  that fell back on most lines raises a warning annotation.
- **Regrade from stored text** (`scripts/jev_regrade.py`, run 2026-10-11).
  Rows written before decide mode carried the regex's reading; the regrade
  re-read every restaurant's stored latest inspection (exported from D1 by
  `export-d1.yml`) with the weekly decide rules and shipped the result as a
  seed of guarded UPDATEs (`id` + `inspection_date` + `updated_at` must still
  match the export, so a row the weekly rewrote since is skipped and a reload
  changes nothing more) plus the same decision for embedded data.js records
  holding the same inspection. Scores never move. D1 kept 20 lines per
  inspection, 400 characters each, then, so an F changes only where today's regex
  reproduces the stored F decision from the stored lines and no line was cut
  (San Francisco, NYC and Houston print only standard wording, so a cut there
  hides nothing); chips and summaries follow the same completeness rule.
  Re-run it the same way if a rule change ever needs to reach old rows:
  export, `--judge` for the uncached lines, then `--seed` and `--data-js`.
  `docs/jev-regrade-2026-10-11.md` has the run's numbers and checks.
- Tests: `python3 -m unittest tests.test_jev_reader` (no network).
