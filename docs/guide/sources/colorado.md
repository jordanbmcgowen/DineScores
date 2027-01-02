# Sources: Colorado

- **Colorado's state library gives every cited provision a tier; score on
  it.** CDPHE's template prints it ("This is a Core item 6-501.111(A-B), and
  (D) ..."), and the keyword classifier ignored it: 405 of 836 Core lines
  and 894 of 1,238 Priority Foundation lines counted as Priority, so 119 of
  806 inspections were F's, 61 of them on a state verdict of Pass (found
  2026-11-23, before anything shipped). `'tiers': 'colorado'` in a config
  makes `_co_line_tier` read the printed designation, or for Pueblo, Mesa
  County and Broomfield (same library, section printed without the
  designation) the tier CDPHE states for that section (`CO_SECTION_TIERS`,
  184 sections). The six Front Range counties are on it since 2026-11-25,
  and how many lines STATE a tier depends on how each county writes: El Paso
  County (Colorado Springs) prints the designation in brackets after the
  cited provision's title ("3-501.17 Ready-To-Eat ..., Date Marking (Pf).";
  `CO_PRINTED_TIER_RE`, 94% of its lines; the bracket belongs to the
  provision quoted, which is not always the library section the line is
  filed under, and the bracket wins), Douglas cites the library section on
  74% of lines, Broomfield 31%, Adams 12%, Arapahoe 10%, Larimer 3%, Weld 2%.

- **A Colorado line that states nothing takes its form item's usual tier,
  not a keyword tier.** Those inspectors write the form's item number and a
  sentence ("13: Three dented cans ..."). The form is one statewide form, so
  `CO_ITEM_TIERS` gives 49 of its items the tier most of the state's lines
  under that item carry (counted over the 12,970 lines of the ten portals
  that state theirs; an item needs four stated lines and a majority; item 29
  has none and stays on keywords). Tested held out (table from CDPHE, Pueblo
  and Mesa; scored on the other counties' stated lines): tier right on
  80-92% of lines, inspection letter right on 83-95%, score off by 0.6-1.4
  points; keywords got 37-41%, 56-69% and 3.7-5.8. **The violation reader's
  category does not fix this** (tier right on 42-56%): `SEVERITY_MAP` gives a
  category one tier, and "no certified food protection manager" is Core on
  this form. `_co_tier` returns (tier, 'stated' | 'item'); the fetch log
  prints how many lines went each way and how many fell to keywords. It is
  an estimate, weakest on the split items (13, 14, 18, 28, 33, 51: 59-69%),
  and it lines up with the counties' own demerit totals: F's on inspections
  a county scored in its Pass band went 99 to 27 in Adams, 84 to 31 in
  Arapahoe, 65 to 8 in Larimer, 23 to 0 in Weld. Never read another
  program's report this way (a child-care item 22 is not cold holding): the
  portals are `programs: ['Retail Food']`. All ten Colorado sources are
  `tier_policy` 'fixed' in `jev_reader`, so a category can never move these
  tiers. Stored rows were regraded twice on 2026-11-25 with
  `scripts/co_regrade.py` from a per-source D1 export (stated tiers: 1,710
  restaurants; then item tiers: 3,309 more changes; F's across the ten
  sources 398 to 206, Adams 111 to 38, Arapahoe 102 to 47, Larimer 72 to 26,
  Weld 26 to 12; `docs/co-frontrange-regrade-2026-11-25.md`). Re-run it the
  same way if a table grows: export with `sources`, dry run, then `--seed`
  and `--write-data-js`.

- **A Colorado inspection with the verdict Closed is an F** (owner decision
  2026-11-25; `closed_is_f` on the ten Colorado portal configs,
  `MHD_CLOSED_RISK_CAP` 65, like Waco's FAILED). Closed means the place may
  not operate until re-inspected (110+ risk-index points or an imminent
  hazard) and can cite a single line: a water-line-break closure graded A on
  its lines. The cap only lowers a score; Re-Inspection Required caps
  nothing. The verdict arrives in `result` (Arapahoe) or `scoreDisplay`
  (CDPHE, Pueblo, Mesa County); Douglas, Larimer, Weld and Broomfield
  publish none.

- **The Front Range portals carry more than restaurants.** El Paso County,
  Adams, Weld and Larimer publish Child Care, Body Art, Waste Tire and pool
  inspections on the same slugs, and until 2026-11-25 those shipped as
  restaurants (a tyre dealer and a preschool pass `_mhd_is_food_record`).
  All six are `programs: ['Retail Food']` now. The 945 such places stored
  when this was found (601 child care, 173 body art, 162 waste tyre, 9
  pools) were deleted the same day on the owner's word
  (`scripts/co_nonfood.py`: a place is deleted only if none of its stored
  inspections is a food one, guarded again in SQL; two schools with a
  cafeteria AND a child-care licence kept their rows, rebuilt from the food
  inspection). The stored inspection type names the program on three of the
  portals; Larimer leaves it empty on child-care rows, which was checked
  against the portal row by row (218 of 220 confirmed; one is a Retail Food
  test record, excepted by id).

- **Boulder County CO is back, on a new Socrata set.** The 2013-2025 set
  the survey found stale (`tuvj-xz3m`) was replaced by `6ytb-f2cq`
  ("2025-present") on data.colorado.gov; `fetch_boulder` reads it. One row
  per inspector's comment, an inspection being a business id and a
  timestamp; the county's score is its risk index (points, 0 is best) and is
  never shipped as a score; the verdict is Pass / Reinspection Required /
  Closure and a Closure caps at 65 like the other Colorado sources. Comments
  are written five ways (library section first, form item first as "28." or
  "16 -", an "FV2" or "OBSERVATION:" prefix, or the observation alone):
  `_boco_tier` takes the designation printed in the line's first 160
  characters, else the library's tier for the first section cited
  (`_pa_code_tier`), else the form item's usual tier, else keywords (53% /
  24% / 13% / 10% of 2,683 lines). Every inspection in the set cites
  something (a clean visit is not published), so an inspection whose
  comments are all empty ships only on a Pass with 0 points. A
  re-inspection's "Corrected since last inspection" note is not a finding.
  The county posts in batches months late (newest row 2026-09 on
  2026-11-30): every run re-reads 150 days and nothing is held. Schools,
  churches, caterers and mobile units go by name.

- **Denver CO is Accela too: an export of every food facility record,
  then one report PDF per inspection, read only through a session that
  opened the search page.** `fetch_denver` (`DNV_`: `DEN_` is Denton's;
  group 'Denver CO', slug `denver`, Wednesdays, 2026-12-12) reads
  aca-prod.accela.com/DENVER (no robots.txt). A record link asked cold is
  answered by a Cloudflare challenge; a session that opened the public
  search page first is served normally, so every session starts there
  (`_DnvSession`), and a challenge anywhere stops the read, holds the
  window and reports the group 'blocked' (`_DnvBlocked`, `_dnv_check`):
  never answered, retried around or worked around. The host's own "HTTP
  Error 503. The service is unavailable." page is an outage, not a
  challenge, though Cloudflare adds its passive `scripts/jsd` script to it
  (2026-12-14, see Davis County UT). There is no date
  filter: a run searches the records named 'Food - ...' and takes the
  grid's own CSV export (8,555 rows on 2026-12-12; under
  `DNV_MIN_RECORDS`, 6,000, raises), opens each Active record that ships
  (about 5,600, two requests each, `DNV_WORKERS` 4) and downloads the
  reports stamped in the window ('DDPHE_FOOD_INSPECTION_<YYYYMMDD>_
  <HHMMSS>_ID_<n>.pdf', filed since October 2024; the stamp is the FILING
  day, three to thirty-odd days after the visit, so the window is by
  stamp, `DNV_REREAD_DAYS` 45 back, and a report dated more than
  `DNV_FILED_SLACK_DAYS` before its stamp is another inspection's).
  About 75 minutes a run. The report is read by position with
  `_oc_pdf_text_rows(array_strings=True)`: its subset fonts have glyph
  bytes that are ']', which ended a TJ array early and lost the rest of
  the line; the switch reads the array's strings one by one and is off
  for every other PDF source. Each page has a header (visit type, date,
  inspection number, facility id, 'Reinspection Required' / 'Not
  Required', name and address; a 'Manager' label ends the address and
  the person named after it is never read), page 1 the form's grid (62
  sub-items in 15 sections, each V, VC, C, NA or NO; two layouts, the
  grid moved in January 2026), then 'Violations:' (a bold heading per
  cited sub-item, each citation with the department's standard sentence
  and the inspector's words), 'Comments:', the enforcement actions and
  their notes, a temperature table and the signatures (never read). A
  report is read only when its pages are all there, the grid's sub-items
  read (`DNV_MIN_MARKS` 55) and the headings under 'Violations:' are
  exactly the sub-items the grid marks V or VC; else it is logged by its
  reason, never held (it reads the same next week; `DNV_UNREAD_ERROR_MIN`
  20 unread turn the group red). A report that does not download or a
  record that does not open holds. No score is published: sections 1-8
  are the form's critical items and an asterisk marks a citation that is
  a foodborne illness risk factor: an asterisked citation is priority,
  any other citation on a critical sub-item priority foundation, sections
  9-15 core, each sub-item once at its most severe, 100 - 5P - 2PF - C
  (`SOURCE_TIER_SOURCES`). 'Reinspection Required' goes to `results` and
  caps nothing, like the Colorado portals. 'Closure for Imminent Hazard'
  or 'Closure for Cleaning' marked Yes, or a closure written in the
  present tense, caps at 65 ('Closed'), unless the report names a fire or
  building work and no pest or sewage (`CCEH_NOT_HEALTH_RE`); a cease and
  desist for one cooler or one process is not a closure. Routine visits
  ship; a Limited visit (follow-up, complaint, remote check) only when it
  closed the place, and the first visit within `CCEH_STILL_CLOSED_DAYS`
  of a closure that says the place may reopen ships as the
  `cleared_to_reopen` follow-up. A line is '<sub-item>: <the inspector's
  words>' ('7a: ...'); the standard sentence ships only when the
  inspector wrote nothing and never when it names pests or sewage (then
  the registered pest wording or 'Wastewater properly disposed').
  Comments and enforcement notes ship as inspector's notes without the
  sentences that say who got the report; a surname after 'Investigator'
  or 'Inspector' is cut (`DNV_STAFF_NAME_RE`). A place's name is its
  record's ('Food - <NAME> (<street>)') without bracketed notes, an
  address typed into it, 'RFE', legal suffixes and the company before
  'dba' / 'aka'; its address the newest report's. A record filed under
  its holder's own name ('Surname, Given', `DNV_PERSON_NAME_RE`) never
  ships, unless it is a school named for a person
  (`DNV_PERSON_SCHOOL_RE`, reordered). Left out by name: temporary
  events, mobile units, the stadium, arena and amusement park stands,
  wholesalers, warehouses, market stalls, churches, lodges and hotels
  with no food word (`DNV_EXCLUDED_NAME_RE`, `_cceh_name_ships`);
  schools, hospitals, child care and care homes ship tagged. Left out by
  address: P.O. boxes and the shared production kitchens
  (`DNV_SHARED_KITCHENS`: caterers, trucks and packaged-food makers each
  hold a record at the kitchen's address); delivery-only kitchens ship.
  Out-of-town event vendors are filed with a bare '<street>, CO' address
  and have no report. No point (geocoded), `metro` ''. Sample (262
  reports of 83 records, 2024-10 on): 173 shipped, A 127, B 35, C 4, F 5
  (two closures, three by recorded droppings or roaches), 2 reopenings,
  78 limited visits left out; a live run over 160 random records read 22
  routine visits, none unread. Tests: `tests/test_denver.py` (the PDF
  reader's rows of six reports, names replaced).

- **Jefferson County CO is a portal that opens one establishment or one
  inspection per token; its date search lists every place with a visit in
  range.** `fetch_jeffco` (`JFC_`, group 'Jefferson County CO', slugs
  `jeffco` / `jeffersoncountyco`, Sundays, 2026-12-12; `JCDH_` is
  Birmingham's Jefferson County AL) reads Jeffco Public Health's citizen
  portal (citizenportal.jeffco.us/citizenportal, an AMANDA site; no
  robots.txt, anonymous, no reCAPTCHA in the public flow) through the REST
  calls its own page makes: `securityservice/publicAccessToken` answers an
  `x-auth-token` header (every later answer carries the next token),
  `configurationservices/pageConfiguration` names the "custom transaction"
  behind each table (the codes belong to the cookie session, so each worker
  reads its own), `amandaservice/executeCustomTransaction` answers a table
  as columns, `configurationservices/buttonAction` opens an establishment
  (folderId) or one of its inspections (processId) for the token, and the
  inspection's page is then a GET of
  `integration/showinspectiondtlspost2018.html` with the token in the query
  (the site's own flow: that URL is never logged). The dead-ends list had
  the county as "Results Pre-2019": that is a second tab; the food page
  (`public-search4`) lists every licence (2,268 on 2026-12-12) and its
  inspections since about 2020. The portal keeps what is open per TOKEN and
  answers 401 "Invalid page overwrite" to a second open, so every
  establishment and every inspection page starts from a new public token on
  the same cookie session, and a failed call starts its whole sequence
  again. A 401 / 403 on the public token or a challenge page stops the run
  and reports 'blocked', never retried around. The list has no date filter,
  but the page's date-range search lists every establishment with ANY
  inspection in range, not only its latest (the first day counts, the last
  does not; not capped: 2,150 for four years; checked against a 400-place
  read, none missed): a window of up to `JFC_DATE_SEARCH_MAX_DAYS` (400)
  opens only those (about 190 for three weeks), a longer one opens every
  establishment (about 2,000, a little over a second each at `JFC_WORKERS`
  3). An opened establishment gives its record (Type, Status) and its
  inspection list (date, type, result and three counts: risk-factor rows,
  priority and priority foundation rows, all rows). Scope is the record's
  Type ('Retail Food - <kind> - Risk Category N'): Full service, Limited
  menu and Grocery ship, Institution only when the name names a kind
  (schools, child care, hospitals and care homes, tagged) or ends in a
  school level (the district files its kitchens as '<Name> Middle',
  '<Name> High', '<Name> Primary': `JFC_SCHOOL_LEVEL_RE`, read only on an
  Institution licence, since a restaurant's name can end in 'High'),
  Mobile unit, Caterer and Seasonal do not, and the status must be Active.
  List rows
  with no street ('Mobile Unit', town 'Jefferson County') or no ZIP are
  never opened; gas stations, pharmacies, dollar and liquor stores, hotels'
  breakfast rooms, staff canteens, stadium and concession stands,
  wholesalers and church, lodge and veterans' post kitchens that name no
  food word go by name. A visit the list counts no violation for ships at
  100 with no page read (a clean page has no table). A page is read only
  when its date, type and result are the list row's, its name is the listed
  one (or its address starts with the same house number), every row has a
  form item, a section and a tier and the rows reproduce the three counts;
  else the visit is unread, dropped and held. A row is the 2017 FDA form's
  item, the state library's sentence with the Food Code section, the
  inspector's own words and the county's Priority / Priority Foundation /
  Core: each form item once at its most severe row, 100 - 5P - 2PF - C,
  like the state's portals (`SOURCE_TIER_SOURCES`, never re-tiered).
  Routine Inspections and Re-Inspections both ship, each graded on its own
  rows (a re-inspection here is a full evaluation: 17 of 18 sampled cite
  items, a median of five); 'Not Pass' goes to `results` and caps nothing,
  like 'Reinspection Required' on the Colorado portals. 'Enforcement
  Closure', 'Temporary Closure' and 'Imminent Health Closure' cap at 65
  ('Closed') unless the inspector's words name a fire or building work and
  no pest or sewage (`CCEH_NOT_HEALTH_RE`: a routine visit then ships
  uncapped, a re-inspection nothing). An enforcement or temporary closure
  that cites nothing ships nothing (it names no reason); an imminent health
  closure that cites nothing ships at the cap with no line
  (`JFC_HAZARD_CLOSURE_RESULTS`: its name is the reason; the three sampled
  that cite an item were sewage backing up, mice and no hot water). A visit
  that finds the place still closed ships nothing. An 'Enforcement
  Re-Opening Inspection' or 'Imminent Health Re-Opening Inspection' cites
  nothing or reprints the closure's rows with dated notes and is never
  graded: 'Re-opening Approved' ships as the `cleared_to_reopen`
  follow-up, on the closure's own day too (visits are ordered by date, then
  the portal's process id, and the closure is entered first), which links
  the search page (`FOLLOWUP_DATASET_URLS`,
  `functions/_lib/followups.js`, `SEARCH_PAGES`). A visit type or result
  the reader does not know ships nothing and is counted by its name in the
  log; `JFC_UNKNOWN_RESULT_MIN` (10) unknown results that are over 5% of a
  run raise. A line is '<item>: <the inspector's words>' plus "Corrected on
  site." when the row's Corrected date is the visit's; the library's
  sentence ships only when the inspector wrote fewer than four words, and
  never when it names pests or sewage (item 38 then ships in the registered
  pest wording, item 52 as 'Wastewater properly disposed', any other as
  'Food Code <section>'). The list's town is typed in two cases and
  'Unincorporated' takes its ZIP's town (`JFC_ZIP_TOWNS`); streets are
  typed '123 W 35Th AVE' and ship as '123 W 35th Ave' (the id hashes
  them). `source_id` is 'jfc_<the inspection's process id>'; no point
  (geocoded), `metro` ''. Arvada, Westminster and Littleton straddle county
  lines: the stored Adams, Arapahoe and Douglas records there are other
  places (checked by address). An establishment that does not open holds
  the window start (the deadline or a block uncounted), an unread visit its
  day; `JFC_UNREAD_ERROR_MIN` (20) unread establishments that are most of a
  run, or a list under `JFC_MIN_ROWS` (1,800), raise. An outage is not a
  changed portal: on 2026-12-13 it answered HTTP 500 to every
  `buttonAction` for two hours, and a history run tried 1,877
  establishments twice each, raised and shipped nothing. Now
  `JFC_OUTAGE_MIN` (12) establishments in a row answered with a server
  error or no connection (`JFC_OUTAGE_RE`) stop the run: what was read
  ships, the rest are not tried and are held NOT counted, and the group
  reports that the portal stopped answering. A portal that answers now
  and then never makes that streak: when most of a run's unopened
  establishments failed that way it is read as the same outage, never as
  "the portal changed". Every run re-reads
  `JFC_REREAD_DAYS` (21); history from `JFC_HISTORY_START` (2023-01-01).
  Trial (400 places, 500 days, 2026-12-12): 590 inspections and 5
  reopenings at 376 places in 459 seconds, none unread; by score A 361, B
  146, C 51, F 32 (five closures, four of them imminent health closures;
  every other F a visit with four or more priority rows), 62 school and
  child care kitchens.
  Tests: `tests/test_jeffco.py` (pages built in the portal's markup,
  made-up places).
