# Source QA: does the site show what the inspection file says?

A green refresh proves a source answered. It does not prove that the site
shows everything the agency recorded. Misses that reached the site before
this existed, each found by a person reading the agency's page next to ours:

- Tennessee items marked OUT with no comment never shipped (2026-12-09).
- North Carolina shipped scores with none of the cited items (2026-12-07).
- Every inspector note was cut at 400 characters in storage, and fetchers cut
  at 500 or 600, so a long note lost its end (27,171 lines in November).
- Reports with more than 20 lines lost the rest (565 November inspections).
- Open-data feeds read their window with `>`, so a row posted late for the
  day before the latest shipped one was never read (NYC, 2026-12-09).
- NYC re-spells an address ("Main Street" to "Main St") and the place splits
  into two records.

Found by the first runs of the audit itself (2026-12-09):

- Cambridge shipped one comment per Food Code provision: a second or third
  comment the inspector wrote under the same code was dropped.
- Florida dropped the Warning, Time Extended and Admin Complaint marks on
  cited rows (it kept Corrected On-Site and Repeat Violation).
- Vermont's "Inspection Published Comment" (the inspector's general notes:
  "walk-in cooler was 46 F", "staff unable to locate interior pest traps"),
  Sioux Falls' inspector remarks (C codes) and Florida's fire-safety rows were
  not shown on the card at all; so were New York State's comments and South
  Carolina's footnotes. Jordan decided the same day that notes ship whole and
  are graded (CLAUDE.md, "An inspector's general notes ship whole"): New York
  State, Vermont, South Carolina and Sioux Falls do since then.

`scripts/source_qa.py` does that reading on a rotating sample every week and
before a source change merges. `.github/workflows/source-qa.yml` runs it.

## What one audit of a unit does

A unit is one fetch slug, or one MyHealthDepartment tenant (its table key is a
`--cities` slug of its own): about 300 of them (`python3 scripts/source_qa.py
inventory`).

1. **Re-read** the unit's settled days with the pipeline itself
   (`scripts/source_qa_capture.py` wraps `requests` and keeps every response:
   pages, JSON rows, CSVs, PDFs). A day is *settled* when no refresh will
   read it again: for each source label, the earlier of the day before its
   latest shipped inspection and today minus the unit's re-read margin
   (`settled_days`). The margin is the weekly default (8 days), a
   late-posting group's 45, or the largest `*_REREAD_DAYS`-like constant the
   unit's fetchers (two calls deep) or its block in `main()` name, or a
   portal entry's `lag_days` / `reread_days` / `lag_margin_days`
   (`unit_margin`: Chicago and NYC 45, Cambridge 90, Anchorage and
   Williamson 180, most units 8). The window ends the day before the latest
   settled day and is long enough for about 30 inspections: 3 days for a
   big source, up to 28 for a small town. It reads a day early, since some
   feeds treat the start as exclusive. Nothing tracked is written: a
   scratch freshness file, no data.js, no D1, no geocoding, Jev off.
   Request headers (the relay's token) are never kept.
2. **Link** each record to the document(s) it came from, best first: the
   page at its `source_url`; a page at that address with fewer parameters (a
   facility page for an inspection link); a page or row holding one of its
   ids as a whole token (its `source_id` and the ids in its own URL; of
   several, the one naming fewest rows, so a callback gets its own visit's
   row and not the first visit's); a page holding its name and date; last,
   a page holding its street address and date (dropped when another record
   names that page more firmly: a store's deli and its grocery licence share
   an address); and when nothing that names the record holds its lines, a
   report-sized document printing its date and nearly all of its line words
   (Vermont's report can print the licence holder and no name or street). A page at the record's own address with the same parameters
   set to other values is another record's and never linked. Of each kind
   the document holding most of the record's line words wins, and up to two
   more are added when they hold words the first lacks (a site row in one
   layer, its violations in another, a table paged in two). On a facility
   page listing several visits only the record's day is compared. A page
   found by name that lists other places (Arkansas's search page answers
   every postback with the day's whole grid and, below it, the findings
   panel of the row asked for) gives the record only its own row: from its
   name to the next name of the run, or to the unit's `rows` end in the
   allowlist (the panel heading, which can name a place the fetcher leaves
   out). A body of comma-separated rows is read as a CSV whatever its
   content type (LA County's hub serves its CSVs as octet-stream).
3. **Record against document.**
   - `line_not_in_source` (review): a shipped line whose words are not in the
     document. A parser that mixed up two reports, or a rewrite that invented
     wording. The marks the site writes itself at the end of a line
     ("Corrected on site.", "Corrected during inspection.", "Repeat
     violation.", `SITE_MARK_RE`) are taken off first: they stand for a box or
     a value the source words its own way ('Corrected Onsite').
   - `source_text_not_shown` (review): a sentence of the document that reads
     like a finding (an observation, a violation, a temperature, a pest word)
     and is on no shipped line. Sentences printed on 30% or more of the
     unit's documents (five or more) are the form, not a finding, and are
     skipped; so is anything in `data/qa/allowlist.json`.
   - `known_unshown` (note): such a sentence the allowlist marks `known`, a
     finding the site leaves out on purpose.
   - `notes_not_shown` (review, one per record): the inspector's general
     notes (a comments field or box, footnotes) that the site does not show,
     kept apart from text that may be a missed finding. Jordan decided on
     2026-12-09 that notes ship in full and are graded like any finding
     (inspectors can write a problem in the notes and keep the score high),
     so this flag is a gap to close in the fetcher, not a known state. The
     allowlist's `notes` entries say where a unit's notes are. Notes the
     fetcher ships are 'note' lines and count as shown; a source's standard
     sentences that its fetcher strips are allowlist `patterns`.
   - `unlinked` (note), `mostly_unlinked` (review): no document names the
     record; for most of a unit's records, the linker needs work.
   - `out_marks_exceed_lines`, `stated_count_exceeds_lines` (review): the
     document marks more items OUT, or states more violations, than lines
     shipped. This is the check that would have caught Tennessee's OUT items.
   - `line_cut_by_fetcher` (fail): a line as long as the fetchers' cap
     (`LINE_TEXT_MAX`).
4. **Record against the site** (about 30 records a unit: the ones with the
   most lines, clean ones, follow-ups, the longest lines, then random), read
   from `/api/restaurants/<id>/history` with a cache-busting query, which is
   what the card shows:
   - `missing_on_site` (fail): a settled inspection the site does not have.
     Only records before their source's settled day are sampled.
   - `report_missing_on_site` (fail): the site has the day, but not this
     report of it. A record is compared with its own row, found by D1's
     report id (`_d1_report_identity`), never with another report of the
     same place and day: a stadium's stands or a store's departments are one
     place with a report each. A day stored before 2026-12-08 has one row
     under the bare day id (`<id>_<YYYYMMDD>`) for all of them; that row is
     the report it matches best (score, then lines), and the others are
     this flag. They come in only when the day is read again (LA County,
     2026-12-27: about 7,650 reports of 2024-01 to 2026-09 at about 1,470
     places, a history re-read).
   - `filed_under_another_id` (fail): the site has the place under another
     id with the same name and street number. The agency re-spelled the name
     or address; the next refresh adds a second place.
   - `score_differs`, `official_score_differs` (fail).
   - `notes_counted` (note): the scores differ only by the inspector's
     notes Jev counts as findings (`note-<tier>` on the site, 5 / 2 / 1
     points off; `jev_reader.count_problem_notes`). The re-read runs Jev
     off, so its notes are plain and its score the department's.
   - `same_key_report` (note): the source gives two reports of a place and
     day one key (San Francisco's permit and day, Arlington's place and
     day), so D1 stores one row, the worse (`_same_day_rank`); the report
     merged away is compared as the one kept. A line only it has is
     `same_key_line_dropped` (review).
   - `line_missing_on_site`, `line_cut_on_site`, `line_not_in_source`
     (fail): the card's lines are not the source's lines.
   - `line_changed_at_source` (review): a card line and a source line that
     are 90% alike: the agency edited its text after it shipped ("440 LBS"
     became "40 LBS"). The site catches up when the day is read again, if it
     ever is; say so in the review.
   - `lines_over_storage_cap` (fail): more lines than D1 keeps.
   - `stored_before_full_text` (note): a row written before 2026-12-09 (20
     lines of 400 characters). It heals when the source is read again.
   - `not_shipped_yet` (note): a day the next refresh reads again.

Verdicts: **FAIL** (the site and the source disagree), **REVIEW** (text a
person must judge), **PASS**, **EMPTY** (nothing in the window), **ERROR**
(the re-read itself failed: see `pipeline.log` in the artifact). A re-read
that read nothing because its fetcher recorded an error, a block or a skip
for the unit's fetch group (in the run's scratch `freshness.json`) is an
ERROR whose note quotes the fetcher's reason, not an EMPTY (2026-12-28:
Marion County's 502, Fresno's deadline and Vermont's empty last chunk had
all read as empty windows); one that read some records says "partial read".

Two document shapes the linker knows: a CDP list (Kentucky's county pages)
shows each row's cited items only in its
hover box (`detailRolloverPopup`), which `html_text` reads as the row's
text; and a page served at an ASP.NET session address (`/(S(...))/`) is
the record's own page when it is that address without the segment
(`session_free`): of the pages that print a record's name and date, the one
at its own address comes first. A JSON document whose address names the
record and whose body never repeats the id (a Hedgerow checklist,
`inspectionResults/<id>`) is the record's whole.

## The weekly rotation

Saturday (GitHub starts it in the afternoon), about 25 units:

1. Units whose code changed since their last audit.
2. Units whose last audit failed or needs review, until they are clean.
3. The most overdue: big sources (20,000+ restaurants) every 4 weeks, 3,000+
   every 8, the rest every 16; never audited first. One unit per state
   before any state gets a second, the biggest first.

Caps: 16 MyHealthDepartment tenants and about 500 of their detail pages a
run (they share the portal's ban windows, and they run one after another
through the relay), whole-list sources (Maricopa, Oklahoma, Salt Lake ...)
150 minutes summed, the rest four at a time. A run whose units read
through the relay (any MyHealthDepartment tenant, Las Vegas, Orange County;
`source_qa.py relay`) waits in the refresh's `data-refresh` concurrency
group, so it never reads a portal beside a refresh; any other run starts at
once, beside whatever the refresh is doing, so a pull request's audit never
waits behind a day of queued backfills. `data/qa/audit_log.json` (committed by the scheduled run) records
each unit's last audit; `data/qa/source_sizes.json` (restaurants per source
label and state in D1, re-counted each run) sizes the intervals.

## Reviewing a run (the Monday health check)

The run summary lists every unit with its verdict, flags and examples. The
artifact `source-qa-<run id>` holds, per unit, `result.json`, `pipeline.log`
and up to 8 packets: the record, the lines we ship, the lines the site shows
and the source document's part side by side, plus the raw document
(`*.source.html|json|pdf`).

For each FAIL or REVIEW flag, open the packet and decide:

- **A real miss** (a finding, a field or an inspection the site does not
  show): fix the fetcher, add the raw document under `tests/fixtures/` as a
  regression test that fails before the fix, and run the audit for the unit
  on the branch (below). If stored rows are wrong, say how many and re-read
  or regrade them (ask Jordan before deleting stored data).
- **Not a finding** (the agency's standard advice, a form legend, an
  instruction): add an entry to `data/qa/allowlist.json` with the reason,
  scoped to the unit or source label unless it is truly generic:
  `patterns` (a regex on one sentence; `"known": true` for a finding the
  site leaves out by decision, reported as a note), `fields` (a JSON / CSV
  key that is not a finding, such as a provision's title printed beside the
  inspector's words) or `strip` (marks the site words differently, taken out
  of a sentence before it is matched: Florida's `**Corrected On-Site**`
  ships as "Corrected during inspection."), `records` (records whose
  unshown text is known, by field regexes: South Carolina's follow-up at
  100 reprints the routine visit's items), `notes` (where the inspector's
  general notes are: a `field`, a `section` from a start to an end line, or
  a `pattern`), `rows` (the line where a list page's row ends when no
  listed name follows it) and `dates` (for a JSON source whose page holds
  several visits of one place: `field` names an epoch date field and
  `zone` its time zone, and a row is then a record's only on that record's
  day there; Suffolk County NY's tables hold every visit of a facility in
  one page). Never allowlist a sentence to silence a real miss, and never
  a note: notes ship.
- **A checker false alarm** (wrong document linked, a date format the
  linker does not know): fix `source_qa.py` and add a case to
  `tests/test_source_qa.py`.

A unit's verdict stays in the plan until it audits clean.

## Before a source change merges (the gate)

`.github/workflows/source-qa-gate.yml` runs on every pull request that
touches `dinescores_pipeline.py`. It computes the units the change reaches:

    python3 scripts/source_qa.py affected --base origin/main

(direct: a fetcher, a config entry, a form reader or a slug's dispatch;
shared: a helper many fetchers call, sampled; pipeline-wide: the output stage
or `main()`, a cross-section). Then run the audit on the branch:

    gh api repos/jordanbmcgowen/DineScores/actions/workflows/source-qa.yml/dispatches \
      -f ref=<branch> -f "inputs[units]=<units>" -f "inputs[mode]=branch"

and put the run in the PR body:

    Source QA: https://github.com/jordanbmcgowen/DineScores/actions/runs/<id>

The gate passes when the named runs succeeded on the PR's branch with the
same `dinescores_pipeline.py` as its head and their titles cover the units.
Push again and the audit must be run again. In branch mode differences from
the live site are notes (the code is not deployed); every check against the
agency's document still counts. A change that cannot alter what a source
ships (a comment, a log line) says so instead:

    Source QA: skip (log message only)

## Limits

- MyHealthDepartment and Las Vegas answer only through the site's relay, so
  their units are audited in CI, never from a cloud session; never run an
  MHD audit beside a refresh (the concurrency group sees to that).
- Never read past a reCAPTCHA or an expired certificate to audit a source.
- The checker reads text. A scanned PDF or an image is linked but its words
  are not compared.
- `source_text_not_shown` is a heuristic: it errs toward asking.
- A source that posts once a year (Suffolk County NY) is audited at its
  newest days: the window ends at the latest inspection the freshness file
  records for it. Before its first load nothing is recorded and the default
  window is empty, so dispatch the branch audit with `inputs[days]` long
  enough to reach the newest table (about 400).
- An agency that edits a record after the refresh last read it shows as
  `line_changed_at_source` or `score_differs`: the source moved, not the
  site. The packet shows both versions.

Tests: `python3 -m unittest tests.test_source_qa` (no network).
