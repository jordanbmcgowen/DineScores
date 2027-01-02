# Grading rules

Read before changing how a score, a letter, a follow-up, a note or an
institution is treated.

- **An inspector's general notes ship whole and are graded** (owner
  decision 2026-12-09: inspectors write problems into the notes and keep the
  score high). A note is a violation line `['note', <tier>, <text>]`
  (`NOTE_CATEGORY`, `note_lines`, `note_paragraphs`): tier 'note' (may
  count), 'note-on-cited' (a caption or remark on a cited item, never
  counted) or, once counted, 'note-priority' / 'note-priority_foundation' /
  'note-core', which `calc_risk_score` and the card score at 5/2/1. The
  text rules (pest / sewage F, the dead-pest C cap) read notes;
  keyword chips and regex summaries read cited lines only
  (`build_violation_text(notes=False)`, mirrored in `src/grading.js`).
  Counting is Jev's (`jev_reader.count_problem_notes`, decide mode with
  'summary'): a 'note' counts when Jev's confident summary phrase names a
  problem no cited line or already-counted note names, at the tier of that
  phrase's level (`NOTE_TIER_BY_LEVEL`), off the source's own score too;
  without Jev nothing is counted, only the text rules apply. **A cited
  line names its problem however it was read** (2026-12-26: 6 of the 7
  notes counted in Austin's first load of comments repeated a citation,
  five of them "the food permit was expired" under the cited item 1a, whose
  stock sentence Jev gives no phrase): by Jev's phrase, by the regex's
  phrase, by its own words for pests, a permit, a food manager's
  certificate, a hand sink and hot water (`NOTE_CITED_TOPICS`: a note about
  roaches under a cited pest item is that item's detail; the text rule still
  reads it, so a live roach is an F all the same; for hot water the note
  must speak of it too, since its phrase is the sink's: "3 compartment sink
  needs to reach 110 degrees F" read 'Dishwasher not sanitizing' under a
  cited 5-103.11, Austin 2025-10-01), and by pointing at the notes
  ("See inspector notes on second page": no note of that visit counts,
  `NOTE_CITED_REFERS_RE`). Hot and cold holding stay two problems. It errs
  toward not counting: a second problem of a cited kind goes uncounted,
  never a cited one twice. **A note about the permit never counts**
  (`NOTE_NEVER_COUNT_PHRASES`, 2026-12-26): a permit's status is paperwork,
  not food safety, as on the sources that print it as an item of its own
  (Suffolk County, Erie County NY, FDACS). Of the 151 notes counted in
  Austin's loads of December 2025 on, 102 said only that the food permit
  had expired, most written while the department had paused renewals and
  its inspectors were not citing item 1a for it (a 70 read 69, an F). The
  note still ships. What is left is what the rule is for: of the other 46,
  and of Tacoma-Pierce's 849, nearly all are a leak, a hand sink without
  hot water, a cooler at 47 F or broken tiles the inspector wrote up and
  gave no points. **After a source's notes first ship, list the
  notes that were counted (history API lines tiered 'note-priority' /
  'note-priority_foundation' / 'note-core') and read each beside the
  visit's cited lines.** A note never
  counts when it reports an earlier problem fixed, points at a cited item
  ("see violation"), is advice alone with no reading or observation, is
  nothing but a quotation (`NOTE_QUOTED_RE`: the complaint's words, not what
  the inspector saw; Austin 2025-07-07, '"touching face without gloves and
  then handling food"' beside "Inspector did not observe any bare hand
  contact"), or
  names nothing wrong (`note_states_defect`: a defect word or a pest seen,
  outside "no evidence of" / "not observed" sentences, or a temperature of
  46-134 F; Jev names the topic of an in-range reading, "QUAT residual
  250PPM", as a problem) (`note_may_count`). A note SENTENCE that reports an earlier problem fixed
  ("previous spots with mouse activity have been cleaned up and no longer
  show evidence of mice", `note_sentence_fixed`: `NOTE_FIXED_RE` and not
  `NOTE_STILL_OPEN_RE`) is not read by the pest / sewage rule either
  (`note_hazard_text`, in `build_violation_text` and `src/grading.js`), and
  Jev's F on such a note stands only if a pest or sewage word is left
  outside those sentences; a fix made during the inspection ("cleaned
  during inspection", "corrected on site") or anything still open stays a
  finding. The first measurement (2026-12-09, two weeks of the four
  sources, 1,162 inspections with notes) had 4 new F's, 2 of them such
  re-inspection notes. `total_violations` and the
  P/PF/C counts exclude notes. Each source strips its standard sentences
  before shipping (`NYS_NOTE_BOILER_RE`, `VT_NOTE_BOILER_RE`,
  `SC_NOTE_BOILER_RE`: penalty warnings, "all violations must be
  corrected", follow-up scheduling): NY State's "stop operations ... sewage
  backup" reminder tripped the text F about 100 times in three days. Sources
  so far: NY State `inspection_comments`, Vermont's "Inspection Published
  Comment", South Carolina's footnotes and Comments box (a footnote on a
  cited item is 'note-on-cited') and Sioux Falls' C-code remarks. The card
  lists notes under "Inspector's notes" (`inspectorNotes` in
  `src/findings.js`), a counted one also as a finding marked "From the
  inspector's notes"; the restaurant page lists them too. Measure a change
  with `jev-probe.yml`'s `notes_cities` input (`scripts/notes_probe.py`:
  notes per source, counted, points lost, letters moved). Tests:
  `tests/test_inspector_notes.py`. Austin's portal comments ship since
  2026-12-25 (its invariant). Still to add: the other MyHealthDepartment
  tenants' "Additional Comments" (each needs a note reader of its own:
  `MHD_NOTE_READERS`), Orange County's general comments, Florida's
  fire-safety rows, Sonoma's and Fresno's General Comments.

- **Schools, child care, hospitals, care homes and senior meal sites ship,
  graded like any restaurant and tagged with their kind** (owner,
  2026-12-09: "schools and hospitals shouldn't be left out"). Until then
  nearly every fetcher dropped them by permit type or by name; many
  per-source notes below and in the README still say "schools ... go by
  name / type": read those as "schools ship, tagged" unless the note is one
  of the exceptions here. They are inspected on the same form by the same
  inspectors and are not graded on a curve. Each record carries its kind:
  the agency's type where a fetcher has one (`facility_type` on the record,
  or `facility_kind` set outright: Chicago, Harris, North Carolina types 5 /
  11 / 12 / 16, Garland programs 1607 / 1608 / 1611 / 1612, Alabama's typed
  queries (`AL_KIND_TYPES`), Abilene's permit classes, McKinney's school
  layer, Sonoma's 3S element, Sioux Falls, Anne Arundel, Marion County IN,
  Mississippi, the Hedgerow and MHD permit types), else the name
  (`institution_kind`, mirrored by `src/facilityKind.js` for D1 rows written
  before the column; `tests/fixtures/facility_kinds.json` feeds both tests).
  The kind ships as data.js `k`, D1 `restaurants.kind` (added by
  `ALTER TABLE` in the refresh, Orange County poll, seed-load and setup
  workflows; SQLite has no IF NOT EXISTS, so "duplicate column" means done),
  API `k` and public API `facility_type`; the card, list rows, search
  results and restaurant pages say "School", "Hospital" ..., and the page's
  JSON-LD type follows. **The API selects `kind`: add the column to D1
  BEFORE deploying code that reads it** (dispatch `load-d1-seeds.yml` with a
  glob that matches nothing). Old scope rules go through
  `scope_name_excluded` / `scope_type_excluded`, which let a kind through
  unless the text still matches once its kind words and host words
  (church, district, cafeteria, fee-exempt ...) are blanked out, so "St.
  Paul Lutheran Church" stays out and "St. Paul Lutheran School" ships.
  **Still out everywhere** (`INSTITUTION_EXCLUDED_RE`, `_tp_institutional`):
  jails, prisons and detention centres, food pantries and banks, shelters,
  summer feeding sites, group, foster and in-home day-care homes (private
  residences), a school's concession stand or a district's food warehouse,
  and every mobile, temporary, vending or non-food permit as before; church,
  lodge and other fee-exempt kitchens that name no kind. Name-only words
  that look like a kind and are not (`_KIND_NOISE_RE`): Old School, cooking
  and driving schools, car care. 'ISD' counts as a school in Texas only
  ('Palazzo Isd' is a Las Vegas suite). The six sources whose own types
  still left kitchens out were sampled and changed on 2026-12-24: Vermont's
  'School License' (`VT_SCHOOL_LICENSE_RE`), Maine's school and senior
  meal licences (`ME_KIND_TYPES`), Baltimore's school, child care, care
  home, hospital and senior meal codes (`BAL_KIND_CODES`), San
  Bernardino's school kitchen permits (`SB_SCHOOL_PERMIT_RE`) and Rhode
  Island's 'Food Service (Non-Profit)' licence when the name names a kind
  (`RI_NONPROFIT_LICENCE_RE`) ship tagged; Albuquerque needed nothing (its
  schools, day cares and care homes file under the routine food
  establishment inspection type and already shipped). Their older visits
  come in with a `kinds_only` history run per source. Known gaps: Alabama drops a place
  whose street has no number ('One Hospital Drive'), and a kitchen whose
  name names no kind ships untagged (an El Paso career academy's food
  service). **Backfill only the kitchens** with `refresh-data.yml`'s
  `kinds_only` input (with `since_date` and `until_date`,
  `BACKFILL_KINDS_ONLY`, `_kinds_only`): the MyHealthDepartment rows, the
  publicportals facilities and North Carolina's report postbacks of places
  with no kind are never read, every other record with no kind is dropped
  before Jev, and no source's recorded latest moves. Tests:
  `tests/test_facility_kind.py`, `node tests/test_facility_kind.mjs`.

- **Every report of a day is stored; the grade counts each day once, at its
  worst** (since 2026-12-08). Several permits can share a name and an address
  (Disneyland's food stands, a grocery's deli and bakery counters), so they
  share a restaurant id, and a routine visit and a same-day follow-up are two
  reports. D1 keys an inspection by restaurant, date and the source's own
  visit key (`_d1_report_identity`: `<restaurant>_<YYYYMMDD>_<hash>` of the
  source_id, plus the inspection type when the source_id is a made-up
  place-and-day key ending in the date); a row stored under the old
  restaurant + date id is kept and updated when it is the same report (same
  source_id; same type too for a made-up key). The grade, `h` and the
  weighting still take one report per date, the worst (`_same_day_rank`: an
  F first, then the lowest score), and across runs a cleaner report of the
  same day never replaces a worse one (D1's restaurant upsert;
  `_compact_day_rank` in the data.js merge, where a record built this run
  has no `vg` yet), while a re-read of the SAME report (same source_url /
  `url`) does. Before, a follow-up shipped a week after its routine visit
  overwrote it (Tennessee, found 2026-12-08). **A source_id must be stable
  across runs**: one that changes for the same visit files a new row every
  run. Arlington's layer renumbers its OBJECTIDs on every reload, so its key
  is place and day (`_arlington_visit_key`; the 3,444 stored rows were
  re-keyed by `data/d1_seed_2026-12-08_arlington_source_ids.sql.gz`). A
  place with several permits (a kitchen and a bar, a grocery's counters) is
  inspected permit by permit, often on one day, and the layer names a
  permit only by its type: such a day's reports each get
  `arlp_<place>_<permit type>_<yyyymmdd>` (`_arlington_permit_keys`; one
  key had kept the worst report and dropped the rest, The Londoner Pub
  2026-11-11: kitchen 83 kept, bar 91 lost; 644 reports on 2026-12-28)
  and supersede the day's shared row. A closure and reopening of one
  permit on one day keep the shared key. The
  history API, restaurant pages and `/api/v1` list a day's follow-ups first
  (`functions/_lib/inspection_order.js`); the card's summary describes the
  report its grade came from (`inspectionForGrade`). `inspection_count` in D1
  counts stored reports. Records kept from earlier runs keep their history
  until the restaurant is fetched again. `--skip-known-inspections` lists
  (restaurant, day) pairs from data.js, which proves only one report of a
  day, so the MHD and Houston reads re-read a known day whole when they
  list it twice for one restaurant (`_drop_known`): Twisted Oaks,
  Dowelltown TN, lost its same-day follow-up of 2026-10-29 that way.
  The follow-ups lost before 2026-12-08 come back through a backfill chunk
  that searches one purpose alone: `refresh-data.yml`'s `mhd_purposes`
  input (`MHD_ONLY_PURPOSES`, only with `until_date`; tenants with a
  `purposes` list, i.e. Tennessee), which also turns `_drop_known` off for
  them, since a follow-up listed alone on a known day looks stored.
  The card and the history order tell a follow-up by its type, so an MHD
  row whose purpose is a follow-up or re-inspection ships its type as
  '<inspectionType> (<purpose>)' (`MHD_FOLLOWUP_PURPOSE_RE`).

- **A pest item TITLE must never reach the text-F regex on its own.** The
  Texas TFER criterion 'No evidence of Insect Contamination, Rodent, Other
  Animals' trips the regex (an evidence word before a pest word) by itself
  and across the '|||' join when 'Rodent' is left in a heading: 10/72
  Lubbock and 8/136 Mesquite records were false F's before the Hedgerow
  fetchers started shipping that criterion as 'Pests and animals:
  <observation>' (`HH_PEST_TITLE`). Fort Bend prints the Food Code dead-pest
  title (6-501.112) under whichever pest code the inspector cited, and that
  wording is registered in `CITED_PEST_ITEM_TITLES` (`_item_key` drops the
  item number and page reference); so are the bare TFER/FDA item 38 title
  'Insects, rodents, and animals not present' that Harris County and Georgia
  (empty notes) print, Harris's older item-34 title and McKinney's
  no-observation placeholder: pest chip and 'Pests found', no F, whole-line
  matches only. The regex itself removes code titles that list every kind of
  pest after an evidence word (`DEAD_PEST_TITLE_RE`, `LISTED_PEST_TITLE_RE`:
  "Dead or trapped birds, insects, rodents and other pests", "No Evidence of
  Insect contamination, rodent/other animals", Ohio's "Presence of live
  insects, rodents, and other pests" that Cuyahoga prints before every pest
  line) and reads droppings written pest-first ("rodent droppings") unless a
  negation precedes them in the clause (`PEST_AFTER_RE`); measured 2026-11-03
  over 244,538 distinct lines: 228 F's gone, all from those titles, 230 come
  in, all recorded droppings. `src/grading.js` mirrors the rule (41,952
  lines checked identical). A new source that prints form titles with pest
  words needs either a neutral heading or an entry in
  `CITED_PEST_ITEM_TITLES`.

- **Advice after "Corrective Action(s):" is not a finding** (2026-12-10,
  owner's example: a Mills WY donut shop showed the red Pests tile because
  the Casper-Natrona advice under its dirty-shelf line says "... attract
  insects and rodents"). The keyword chips, the regex summaries, the
  pest / sewage text rule and `jev_reader.names_vermin` read
  `finding_text()` (`findings_only` for joined text; `findingText` in
  `src/grading.js`): after the label, a sentence that says what the code
  wants (shall, must, to prevent, attract, an imperative) and reports
  nothing seen (observed, was / were, droppings, "a mouse", "the dead
  roach"; an "if pests are found" clause does not count) is left out;
  the inspector's own words there stay ("A dead mouse was observed on a
  trap", "PIC removed the squashed dead roach"). Cutting everything after
  the label lost real findings in Philadelphia, Summit County and VDH
  lines. The stored and shown line keeps the advice, Jev is still sent the
  whole line (cache keys unchanged). The keyword category
  (`classify_violation`), which sets a keyword-scored source's tier, reads
  the finding too since the owner's decision of 2026-12-10, and the
  portals whose advice it misread most (Virginia, Wyoming) moved to their
  form items the same day (the form-item invariant below). Stored
  rows were healed with `scripts/advice_heal.py` on a full `export-d1.yml`
  export (seed `data/d1_seed_2026-12-10_advice_heal.sql.gz`: 520 rows,
  guarded like `jev_regrade.py`; a row changes only when the old readers
  reproduce its stored chips, summaries and grade). Tests:
  `tests/test_advice_text.py`, `tests/test_advice_heal.py`, the shared
  fixture `tests/fixtures/advice_lines.json`.

- **Green / yellow / red placards cap the score** (Hawaii DOH, Placer
  County; `placard_caps` in an MHD config, `_mhd_apply_placards`). Yellow
  is a conditional pass (two or more major violations), capped at 79; red
  is a closure, capped at 65 (an F, like Colorado's Closed and Waco's
  FAILED); a cap only lowers. Placer sends the placard in the row's
  `InspectionOutcome` (`placard_field`, blank on ~15% of rows), Hawaii only
  on the detail page (`MHD_PAGE_PLACARD_RE`, `_MHD_PAGE_PLACARDS`). The
  placard goes to `results`. When most of a jurisdiction's records show no
  placard the template changed and the fetch raises: a closure must never
  read as an A. Hawaii's clean reports print the whole IN/OUT grid, so an
  empty observation block there is a real clean read.
  **A Hawaii recheck is not a full inspection** (Jordan's pick, 2026-12-22).
  A yellow placard is rechecked within days as purpose 'Follow-up'; the
  recheck looks only at the items cited (it reprints the open ones or
  nothing) and was graded as a full visit, so a place that failed on Monday
  read as an A on Wednesday (24 of 45 sampled Honolulu places with several
  visits). With `placard_followups` (`_mhd_placard_followups`, after the
  caps): a red recheck is a closure and stays graded (an F); a green one
  after a red one in the same run is the reopening clearance (a counted C);
  any other green one is the ungraded "Corrected" event (`fx`) only when
  its report lists no finding (`_mhd_cited_lines`; inspector's notes
  aside), as every other source's tag requires; a green one that still
  lists findings, a yellow one, or one with no placard read, ships nothing
  (Jordan, 2026-12-22: Hideaway By Aloha Prime, Kihei, showed "Corrected
  Oct 28" over a green recheck listing four findings, one new; 283 of 709
  green rechecks stored then listed some). Routine and complaint
  visits are graded as before. A foodborne illness investigation (purpose
  'FBI', in `purpose_allow` since 2026-12-24, Jordan's pick) prints no
  placard: one that records a finding is graded like any visit, one that
  records nothing ships nothing, never a clean 100
  (`MHD_ILLNESS_PURPOSE_RE`, in `_mhd_placard_followups`, so Placer's
  illness visits follow it too). Jordan asked why the Fairmont Kea Lani
  (Wailea) was missing: since 2025 the portal posts only one visit there,
  an illness investigation at Ko on 2026-03-09 that recorded nothing; Four
  Seasons' Komo (2026-08-26) recorded two findings. Older illness visits
  come in only if Hawaii's history is read again. `scripts/mhd_probe.py
  --find 'name|street|ZIP'` (probe-sources `mhd_find`, run on a branch ref)
  lists the permits a portal search finds a year at a time, with
  `--details` for their pages: how a reader's "why isn't X here" is
  checked. Rechecks stored before were taken out with
  `scripts/hawaii_followups.py` (a history export plus the probe's
  `mhd_row_ids` list of every row's purpose: a report stored before
  2026-12-08 does not name its purpose in its type;
  `data/d1_seed_2026-12-22_hawaii_followups.sql.gz`: 804 rechecks at 599
  places, 645 "Corrected" events and 5 reopenings; letters of the 2,415
  stored places A 2,284 to 1,929, B 80 to 25, C 33 to 412, F 18 to 49); a
  place whose only stored visit is a recheck (65) is left until its
  history is loaded and the script is run again. The "Corrected" events
  that seed wrote for rechecks that still listed findings were taken off
  by `--retract` on the same export
  (`data/d1_seed_2026-12-22_hawaii_followups_retract.sql.gz`: 260 events
  at 214 places, 9 embedded tags); the first history chunk (2026-04-01 to
  08-31) ran on the first rule (939 "Corrected" events, about 4 in 10
  on rechecks that still listed findings; the run keeps no record file to
  tell them apart), so every Hawaii "Corrected" event in that window was
  deleted (`data/d1_seed_2026-12-23_hawaii_followups_chunk1.sql.gz`, from
  `--retract --chunk-window 2026-04-01..2026-08-31`) and the window is
  read again on the fixed rule, which writes the true ones back. The
  history from 2025-01-01 to 2026-08-31 was loaded the same week (four
  chunks, every report detailed, no deadline cut: 2,415 places to 7,416),
  and the places whose only stored visit had been a recheck were done
  again on a fresh export (`data/d1_seed_2026-12-23_hawaii_recheck_only.sql.gz`:
  66 rechecks at 54 places; 11 places still have no full visit on the
  portal since 2025 and keep their recheck). A backfill chunk leaves new
  places unpinned for the geocode backlog, which waits in the
  `data-refresh` queue: the history's 5,058 unpinned places were placed
  from a local SQLite of the site's own records (`geocode_backlog_d1.py
  --from-sqlite`) and shipped as a guarded seed
  (`data/d1_seed_2026-12-23_hawaii_pins.sql.gz`). Tests: `tests/test_hawaii_followups.py`,
  `tests/test_hawaii_followups_cleanup.py`. Placer County CA has the same
  placards and rechecks and the same rule since 2026-12-23
  (`placard_followups` on 'pchd'; the script's `--source 'Placer County
  Health Dept' --slug pchd`, `data/d1_seed_2026-12-23_placer_followups.sql.gz`:
  67 graded rechecks at 64 places, 28 "Corrected" events and 7 reopenings;
  letters of its 1,046 places A 811 to 782, B 148 to 151, C 37 to 52, F 50
  to 61; 10 places whose only stored visit is a recheck are left as they
  are).

- **An unscored reopening after an F counts as a C; after anything else it
  changes no grade** (owner decisions 2026-12-10, replacing the tag-only
  rule of 2026-12-02 and, the same afternoon, the "one letter up" rule: "a
  closure tied to an inspection goes to an F and reopens as a C; a closure
  for a renovation or something like that should not change the grade"). A
  `cleared_to_reopen` follow-up (Arlington, the MyHealthDepartment
  reopening clearances) whose newest visit before it (same-day closures
  included) scores under 70 becomes an inspection of type 'Reopening',
  result 'Cleared to reopen', scored `REOPENING_SCORE` (70)
  (`reopening_score`, `score_reopenings`). A clearance after a visit that
  is not an F, or with no visit on record, follows a closure no inspection
  records and stays the "Reopened" tag (`ro`) and its follow-up row; D1
  deletes a `_reopen` row an earlier rule stored for it. Closures are F's
  by the verdict caps (65) everywhere a source publishes one, which is what
  ties a closure to an inspection. While a counted reopening is the newest
  visit the letter is C and the weighted score is held inside the C band
  (`reopening_grade`); after the next inspection it weighs 30% and 10% like
  any visit. A same-day closure and reopening: the reopening follows the
  closure. data.js marks it as an `h` entry `[date, 70, 'r']`
  (`_apply_reopenings`, run on every record in `write_data_js`, so a record
  tagged `ro` before the rule moves on the next write, and an entry an
  earlier rule counted is taken back); D1 stores it as inspection id
  `<rid>_<YYYYMMDD>_reopen` and re-weights the restaurant from its stored
  inspections in SQL (`_d1_reopening_sql`, after the restaurant upsert). A
  reopening that publishes a score or findings is an ordinary inspection.
  The card, the restaurant page and `/api/v1` list it once:
  `ungradedFollowups` (`src/inspectionTimeline.js`) drops the clearance a
  counted reopening stands for. The 30 reopenings stored before the rule
  and the Arlington closure caps went in through
  `scripts/reopening_migration.py`
  (`data/d1_seed_2026-12-10_reopenings.sql.gz`); with the unscored closures
  added, all 30 follow an F. Tests: `tests/test_reopened_tag.py`, `node
  --test tests/test_public_followups.mjs`.

- **D1's weighted score and letter are re-weighted from every inspection
  D1 holds, not from the run's records** (2026-12-14). `write_d1_sql`'s
  restaurant upsert writes the blend of the inspections the run READ, and a
  weekly run reads only the newest visit: until this date every place
  inspected since its first load showed that visit's score as its weighted
  score (Montgomery County MD: 383 of 4,919 places, about 35 letters;
  Chicago 17 of 40 sampled), and a backfill of older visits never changed
  the row. After the
  upsert `_d1_reweight_sql` (id-batched, `D1_RECOUNT_IDS` a statement)
  re-weights every place in the file from its stored inspections: one entry
  a day (`_d1_entries_sql`, the day's lowest score; the newest day is the
  row's own `risk_score`, the day's worst report), the newest three blended
  6 / 3 / 1 in whole numbers (`_D1_BLEND`: within a point of
  `_weighted_from_history`'s float blend, never a letter apart, every score
  triple checked), then the grade rules: a newest visit under 70 or a blend
  under 70 is an F; the newest visit's text cap holds (this file's cap
  where this file wrote the row, else a stored F stays an F and a stored C
  over a blend of 80+ stays a C, as data.js keeps them); a counted
  reopening on top is a C with the blend held in the C band. A row whose
  newest stored scored day is not its `inspection_date` is left alone, and
  only rows that change are written. Tests: `tests/test_d1_reweight.py`.
  Rows written before were healed once by `scripts/d1_reweight.py` from a
  `grades` export (`data/d1_seed_2026-12-14_reweight.sql.gz`: 110,347 of
  841,770 rows, 12,691 letters; guarded on id, date, `updated_at` and the
  old score and letter, so a row a refresh rewrote since is skipped and a
  second load changes nothing; ambiguous text caps read from the newest
  day's stored text, Jev's cached answer first). **data.js had the same gap
  for a restaurant that ENTERS it in a run**: its `h` holds only what the
  run read, usually one visit (19,563 of 62,451 embedded records lacked a
  day of their blend, 1,612 letters differed). `scripts/d1_fill_history.py`
  adds the stored days of the blend a record lacks (days up to its own `d`,
  never replacing a day it holds) and writes the file through
  `write_data_js`, so data.js's own rules re-grade it (a stored F and a `tc`
  C cap stay) and the size cap trims. The refresh runs it after a good D1
  update for the run's restaurants with fewer than three `h` entries
  (indexed, 90 ids a query, fails open) and saves the fill, which
  `push_refresh_commit.sh` applies again after a conflict re-merge
  (`HISTORY_FILL`). It was run once over every embedded record from the
  same export (60,685 of 60,698 then agreed with the healed D1; the fuller
  histories cost 1,642 embedded records at the cap). A backfill
  absorbed with `absorb.sh` carries its own history and needs no fill.
  Tests: `tests/test_d1_fill_history.py`.

- **A follow-up or re-inspection can lower a grade but never raise it**
  (owner decision 2026-12-24, card "Never lift; after F, a C", after the
  Ecolab / Hazel comparison: `https://claude.ai/artifact/BqsnaAe5HA9iYSCEiREkgq`).
  A re-check looks only at what the visit before it cited; counted as a full
  visit it took 60% of the blend, so a place that failed on Monday and
  passed on Tuesday read as an A (87% of Boston's newest visits were such a
  100). The rule (FOLLOW-UPS in the pipeline): a day is a follow-up when
  every report of it names one in its type (`followup_type_class`:
  FOLLOWUP_TYPE_WORDS, never a type naming a routine or standard visit, a
  re-score or a reopening), or, for a report with NO type, when it scores
  higher than the entry before it within FOLLOWUP_GAP_DAYS (21: Boston,
  Houston and Oklahoma publish no type); a follow-up that scores higher than
  the entry before it (and 70+) is left out of the blend, or after an F
  counts as REOPENING_SCORE, a C held in the C band while newest (data.js
  `[date, 70, 'r', 'f']` internally, D1 `fc`), exactly like a reopening;
  one that scores the same or lower counts. "The entry before" is the raw
  previous entry, a reopening or a dropped follow-up included, on both
  sides. FULL_REINSPECTION_SOURCES (NYC: its letter comes from the
  re-inspection; North Carolina, Wake, Union and Buncombe NC; Jefferson
  County CO: full scored re-inspections) are left out. data.js flags a
  follow-up day in `h` (`[date, score, 'f']`, `mark_followups`) when the
  run read its report types (`_fc`, carried through the merge, stripped
  before writing); a day from an earlier run keeps its flag, so the flags
  are the record of which days were follow-ups. D1 applies it in
  `_d1_entries_sql` from the stored `inspection_type` and the restaurant's
  source, so every re-weight (`_d1_reweight_sql`) and reopening applies it;
  the re-weight's guard is the place's newest stored day (`ld`), a dropped
  follow-up included, and the row keeps that visit's date, score and
  findings while its grade comes from the visits before it. The two sides
  must agree: `tests/test_d1_reweight.py` runs 80 random histories with
  types through both. A dropped follow-up's own text F still holds; a
  text-forced F on a visit with a passing score is not remembered per
  visit, so a clean re-check after it falls back to the blend without the
  re-check (usually a B), not a C. Stored rows were re-weighted by
  `scripts/followup_regrade.py` (`seed`: the refresh's own re-weight
  statements for the 79,566 places with a lifting follow-up, with
  `file_wrote_rows=False` so a second load keeps stored text F's; checked
  on a SQLite copy of the export with `--check`: 26,117 letters, A to B
  15,363, B to C 7,499, A to C 3,160; `data-js`: flags and re-grades the
  embedded records), seed `data/d1_seed_2026-12-24_followups_never_lift.sql.gz`.
  A stored F stays an F there (the seed cannot tell a text F), so the few
  places a counted re-check would move from F to C wait for their next
  refresh. Sacramento's stored layer follow-ups ('FOLLOW-UP') are in the
  seed like any other; its new reader (PR 389) ships follow-ups only as
  ungraded events. Tests:
  `tests/test_followups_never_lift.py`.

- **The grading rules of 2026-11-27** (owner decision; review and numbers in
  `docs/grading-review-2026-11-27.md`, public explanation in the README's
  "How grading works"). (1) A pest finding that shows only dead or trapped
  pests, or names no pest but ants, caps the grade at C instead of forcing
  the F (`pest_finding_is_minor`, `text_cap_of_lines`, `cap_grade`; Jev's
  result carries `pest_minor`; a kept data.js record remembers the cap in
  the compact field `tc`: 1). It errs toward the F: a live word, droppings,
  un-negated "activity", sewage, or a flagged line naming no pest at all (a
  failing septic system read as minor before the last check) stay F.
  `src/grading.js` mirrors it. **A live word the inspector denies is not a
  live word** (2026-12-27; the "Grade them a C" side of the owner's decision
  card "Stop a 'no live pests seen' remark from forcing an F?"): "2 dead
  cockroaches on a glue board. No live activity observed." was an F and the
  same finding without its second sentence a C; 146 of 26,905 F's rested on
  nothing else (read-only count over the 2026-12-25 grades export; 101 in
  California, 95 with a department score of 90+; every one read by hand).
  `_pest_word_denied`: a denial counts only in the word's own sentence and
  ON the word ("no" / "none" / "without" / "free of" before it; "not" only
  on a verb of seeing; "... was not observed" after it); "and", "but",
  "other than" and a comma that opens a new clause end it; "except ..."
  after the word and a denial of the denial ("none of the traps were free
  of live roaches") undo it; "NO LESS THAN 20 LIVE ROACHES" (Suffolk
  County) is a count; there is no "prevent" exemption (the stock "at a
  frequency that prevents ..." sentence precedes real droppings); and
  between the denial and a live-evidence word only the words such remarks
  are made of may stand (`PEST_DENIAL_GAP_RE`: every gap in the 142 counted
  findings fits), so "No screens on the windows allowing live roaches in"
  denies nothing. Add a word to that list only with a stored finding that
  needs it.
  `_found_only_dead_or_trapped` then keeps the F unless what the line
  reports found is dead or trapped pests alone: a dead or trap word outside
  the denial, no eggs, chewing or pellets, no pest seen or counted in a
  sentence without such a word (list items take their header's). The guards
  run only where a denial would lift the F, so the rule only ever adds
  minor lines (`tests/test_grading_rules.py` `PestDenialTests`: the 142
  stored F's it turns into C's, 17 more lines read while the stored grades
  were moved, the 4 it leaves and the 11 findings looser versions softened
  are `tests/fixtures/pest_denials.json`, which `node tests/test_grading.mjs`
  reads too). A refresh keeps a stored text F it does not re-read, so stored
  rows move only with `scripts/pest_denial_regrade.py` (grades export in; a
  guarded seed, `moved.csv` and `undo.sql.gz` out; `python3 -m unittest
  tests.test_pest_denial_regrade`). **Loaded 2026-12-27**
  (`data/d1_seed_2026-12-27_pest_denials.sql.gz`, from the export taken
  after that Sunday's weekly refresh): 142 stored F's became C's, every one
  read by hand on its current visit; no blended score moved. A row whose
  stored text may be cut (20 lines, or a line of exactly 400 characters:
  before 2026-12-09 the database kept 400 a line) keeps the F unless the
  whole line is on hand, three ways: `--recover-cut` reads it from the Jev
  cache (a cached text that starts with the cut line and is not itself at
  the readers' old 500 or 600 limit; 10 rows), `--whole-lines FILE`
  ({restaurant id: [lines]}) takes lines read again from the department's
  own record, matched within that restaurant only and with people's names
  taken out (13 rows: Santa Clara and Boulder open data, Napa report pages,
  Pima's portal), and a one-day refresh re-reads the visit (Pennsylvania,
  Plano; a same-day re-read rewrites the restaurant row only where its
  source URL is unchanged). Two rows were still held at the load (Placer
  and Washington County OR, their days queued); one keeps its F on its
  whole text (House Of Bagels, San Jose: the advice sentence "If
  cockroaches are observed, contact pest control" trips the pest-seen
  guard; known, not changed). `--cut-reference EXPORT` names an export
  taken before the names cleanups of 2026-12-27 (PRs 415 and 421), which
  rewrote stored lines that named someone: a cut line is then no longer
  exactly 400 long and would read as whole (14 lines), so any line that is
  that export's cut line rewritten still counts as cut. Any later cleanup
  that rewrites stored lines needs the same guard. **Before loading a seed
  that moves stored letters, wait out any refresh that checked out main
  before the rule merged** (the jobs API's "Checkout repository" time): the
  restaurant upsert rewrites a re-read visit's row when its own letter is F
  and the stored one is not, so the seed would be undone and followers
  e-mailed each way (that Sunday's weekly run made two new F's of this kind,
  both in the 142). A stored grade that moves e-mails its followers both
  ways: load that seed once, never to try it. Not changed, known: Vermont's
  code title "... prevented
  from entering, living, or breeding ..." makes a lone dead mouse an F at
  two places, and "one cockroach on the shelf, two dead on the floor" with
  no live word was minor before this rule and still is.
  (2) Fort Worth and Frisco are `tx-demerit`
  with `tiers: 'tx-form'`: the city's demerit total is the score and the
  form item number gives each line its tier; keyword scoring made 15% of
  Fort Worth F's. (3) An agency verdict caps the inspection:
  `VERDICT_FAIL_RISK_CAP` 65 for Chicago Fail, San Francisco Closure, NYC
  "Establishment Closed by DOHMH" and Florida emergency orders;
  `VERDICT_CONDITIONAL_RISK_CAP` 79 for San Francisco Conditional Pass.
  (4) Rows that are not inspections are skipped, never a clean 100:
  `CHICAGO_NOT_INSPECTED`, `SACRAMENTO_NOT_INSPECTED`,
  `BOSTON_NOT_INSPECTED`. Stored rows were regraded the same day with
  `scripts/grading_regrade.py` (history export of the eight sources plus the
  full export; guarded seed and data.js patch). Still keyword-scored:
  Cincinnati, Houston, Chicago, NYC, San Francisco, Delaware (Cuyahoga
  moved to Ohio's form items on 2026-11-30, Virginia and Utah County to
  the FDA form's items on 2026-12-10, both below).

- **Virginia, Utah County, Montana, Wyoming and Hawaii are scored on the
  FDA form's items, each item once** (owner decision 2026-12-10). These
  MyHealthDepartment portals publish a line as 'NN: [section] <words>
  [Corrective Actions: <advice>]' under the form's item number, and were
  keyword-scored until then: the keyword tier matched the Food Code tier
  of the cited section on 30.8% of lines (36.4% on the finding alone),
  the form item's usual tier on 85-91%, and the keywords read the
  department's advice ("... to prevent contamination") as the finding.
  The 33 VDH districts (`_mhd_va_district`), Utah County, Montana,
  Casper-Natrona and Hawaii print the 2017 form: `'tiers': 'wv-form'`
  (the Food Code section's tier where a line cites one, else the item's;
  Virginia's smoking-law item 99, '15.2-2825', stays on keywords).
  Cheyenne-Laramie and Teton County print the 2013 form: `'tiers':
  'fda13-items'` (`_fda13_item_tier`: the 2013 item mapped to the 2017
  one by `fda2013_item_tier`, plumbing item 49 core unless the words name
  backflow). None of them publishes a score the site trusts (Utah
  County's demerits run harsh, the rest send none), so each item counts
  once at its most severe line, 100 - 5P - 2PF - C. Hawaii's placards
  still cap (yellow 79, red 65). `8-304.11(A)` (posting the
  permit, which Utah County files under item 1) is core in
  `PA_CODE_TIERS`. The 2013 mapping was one item off for items 4-27 until
  the same day (PR #176: 2-3 map to n+1, 4-54 to n+2), which also moved
  Philadelphia and Taney County lines. Stored rows were regraded with
  `scripts/form_item_regrade.py` on a per-source history export (Cuyahoga's
  rule: a score is recomputed only when the stored tiers reproduce it, a
  text-forced F stays), seed
  `data/d1_seed_2026-12-10_form_item_regrade.sql.gz` plus data.js: over
  11,051 places, B to A 836, C to B 306, F to C 127, F to B 111, C to A
  79, A to B 43, B to C 12, F to A 5, C to F 2; F's Utah County 79 to 24,
  Teton 25 to 8, Norfolk 24 to 6, Richmond 23 to 3, Montana 17 to 6.
  Tests: `tests/test_form_item_tiers.py`, `tests/test_form_item_regrade.py`.
