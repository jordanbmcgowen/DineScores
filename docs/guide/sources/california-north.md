# Sources: Sacramento, the Bay Area and Northern California

Placer County is in `../grading.md` (placards), Berkeley in `new-england.md`
(one note with Cambridge), Tehama in `../myhealthdepartment.md`; Stockton,
Modesto and the Central Valley in `california-south-central.md`.

- **Sacramento is graded on the findings in the county's own reports since
  2026-12-24 (the owner's card pick, thread "Close the hardest coverage
  gaps"); the open layer's reader is off the weekly list, and a visit is
  joined to the layer for its type and result.** Until then Sacramento
  shipped from the county's open ArcGIS layer (`fetch_sacramento`, slug
  `sacramento`, source label 'Sacramento County Open Data'): a result word
  per visit mapped to a made-up score (PASS = 100, CONDITIONAL PASS 70,
  CRITICAL VIOLATIONS 60, CLOSED 40, an unknown word 70) and only the
  titles of MAJOR violations. A green PASS means "no more than one major
  violation, corrected during the inspection" (the county's definition),
  not a clean visit: in December 2026 the layer showed no line on 716 of
  1,006 visits, while the county's reports on the MyHealthDepartment portal
  (tenant `sacramento`) list 1 to 15 cited items in the inspector's words
  on 29 of 32 sampled food visits, 14 with a 'MAJOR VIOLATION:' mark. The
  reader (`SACP_`, `MHD_METRO_JURISDICTIONS['ca:sacramento']`, slug
  `sacramentoportal`, Sundays in 'MHD metros', source label 'Sacramento
  County Health Dept') reads those reports. Never run `sacramento` and
  `sacramentoportal` in the same period: the layer's rows would come back
  as second copies. **The join**: the portal row has no visit type and no
  result and a follow-up there lists only what is still open, so each
  portal visit is joined to the layer's visits of the same facility and day
  (`_sacp_place`: name, house number, street; 328 of 359 sampled rows found
  theirs) and ships under the layer's spelling, which is the stored id (a
  place the layer dropped takes `data/sacramento_places.json`; 335 of 351
  sampled rows land on a stored id). A facility can have several visits a
  day (a restaurant and its bar, each with a result: 471 days of 2026 read
  PASS and IN COMPLIANCE both): the day's lead is an inspection before a
  follow-up before a visit that is none, at the day's worst result
  (`_sacp_visits`, `_sacp_visit_rank`), so a cap is the day's.
  **Grading** (`'tiers': 'sac-form'`, like Contra Costa, Sonoma and San
  Mateo): a line marked MAJOR VIOLATION is priority, any other citation on
  items 1-23 priority foundation, the rest core, each item once ('14a' and
  '14b' are two), 100 - 5P - 2PF - C. A repeat mark typed in angle brackets
  ('Correct in 7 days. <REPEAT VIOLATION>': until 2026-12-25 the detail
  parser took it for a tag and lost it) ships as "Repeat violation." at the
  line's end (`SACP_REPEAT_TAG_RE`; typed as plain words it stays as typed;
  visits loaded before that date lack the mark until they are read again).
  `_sacp_post` (the config's `'post'`,
  `MHD_POST_STEPS`: a last step over a tenant's finished records) applies
  the layer's type and result: routine and complaint visits are graded,
  CONDITIONAL PASS a C at best (79), CLOSED or a suspended permit an F (65)
  unless the report names only a fire or building work. A follow-up is
  never graded unless it closed the place: it is the `violations_corrected`
  follow-up when it lists nothing and ships nothing while items are open.
  After a closure (`_sacp_prior`: the layer's visit before is CLOSED or a
  suspension) a follow-up that finds the place still closed ships nothing
  and the first that does not is the `cleared_to_reopen` follow-up, as is
  any visit whose result is a reinstatement of the permit (a phone approval
  too). A closure and its reopening on one day (11 days of 2026) are the
  report that cites most and the other, or, when the portal has one report
  for the day, a follow-up that links the county's page (`SACP_PAGE`, in
  `FOLLOWUP_DATASET_URLS`, functions/_lib/followups.js and `SEARCH_PAGES`).
  Permit visits ('INITIAL/PERMIT (EH)': an opening visit, and a food
  truck's yearly permit inspection), attempted visits and results that are
  not an inspection's ('NOT APPLICABLE', a permit not approved) ship
  nothing (`_sacp_visit_class`); mobile, seasonal, temporary, vending and
  catering permits go by permit type. A visit the layer does not list yet
  is held (uncounted) while it is under `SACP_LAYER_LAG_DAYS` old, an older
  one ships on its findings or not at all when it lists none. **Replacing
  the layer's copy**: `'supersedes': 'sac_'` deletes the layer's stored row
  of the same restaurant and day (Austin's rule), and `'supersedes_source'`
  (the old label, carried on the record) makes that replacement hold where
  the portal's score for the day is the BETTER one: D1's restaurant upsert
  and the data.js merge otherwise keep the worse report of a day, and the
  layer's 60 for the words CRITICAL VIOLATIONS would have stood over a
  report that lists two core items (`superseded_clause` in `write_d1_sql`,
  `_sups` in `write_data_js`). Any source that moves to a feed with other
  scores needs both keys; Austin's scores are the same on both feeds and it
  carries only the first. **The layer's stored follow-ups stay stored and
  are handled by the sitewide follow-up rule**: 2,372 follow-up visits at
  1,322 places sit in D1 as rows typed 'FOLLOW-UP' with a made-up 100. The
  owner's answer of 2026-12-24 ("Never lift; after F, a C": a follow-up or
  re-inspection can lower a grade and never raise it) is applied when a
  grade is computed, from the stored inspection type, and both Sacramento
  labels are in that regrade (thread "Stop re-inspections from lifting
  grades"). Nothing is deleted: do not write a Sacramento-only cleanup (one
  was written and shelved the same day). The stored 'INITIAL/PERMIT (EH)'
  rows are permit visits, not follow-ups, and stay graded. New follow-ups
  read from the portal are never graded (above).
  The kept visits keep the layer's made-up scores until their days are read
  again from the portal: history chunks in the shared lane, newest months
  first (a chunk reads known days again: `_drop_known` is off for a tenant
  with `supersedes`), about 1,000 visits a month and 4,000 detail pages a
  run. Stored permit visits ('INITIAL/PERMIT (EH)') stay as they are too.
  Never run the layer's reader again
  by hand. `src/detailsRequest.js` keeps its 'Sacramento County Open Data'
  entry until the stored places have been read again. Measured before the
  switch on 25 sampled routine visits that all read Pass / 100 / A: A 9, B
  11, C 5 (its inspectors cite about seven items a visit). Tests:
  `tests/test_sacramento_portal.py`.

- **Napa County CA is a snapshot of each facility's latest inspection.**
  `fetch_napa` reads the county's Tyler healthinspections.us portal
  (`ca.healthinspections.us/napa`, the older Garrison template): the search
  filters on the facility's LAST inspection date and pages ten facilities at
  a time; each row's report prints the county's Total Points Deducted (A
  0-10, B 11-20, C 21-30, F over 30, which is DineScores' bands on 100 -
  points) and the points of every OUT item (6 major / 2 minor risk factor,
  1 good retail practice). Every run re-reads `NAPA_REREAD_DAYS` (90) and
  never holds; the first weekly run after the source's `history_from` is
  missing from the freshness file reads the whole snapshot from
  `NAPA_HISTORY_START` and sets it (the first version keyed this on "no
  limit", which CI never is: the 2026-11-26 run read 90 days). An inspection ships only when its
  item points add up to the printed total (a 2024 form printed item 23
  twice and does not); a report with no total (re-opening after a closure)
  is skipped; a checked Facility Closed box caps the score at 65. Mobile
  units, schools (NVUSD names, one spelled 'ELEMENTERY') and caterers listed
  outside the county are left out. The county posts weeks late (newest row
  2026-10-28 on 2026-11-26).

- **Sonoma County CA publishes report PDFs and no score.** The county's
  Socrata dataset (`8r44-w5qd`) stopped in 2018; `fetch_sonoma` reads its
  OnBase Public Access API (`onbaseprodext.sonoma-county.org/EHSEP5/api`):
  custom query 204, a wildcard Facility Name keyword search filtered on the
  date a document was STORED, 15-day chunks (~1,000 documents each, not
  capped), `Inspections - FOOD` rows only, then one PDF per report
  (`GET /Document/{id}/`, ~5 s each, `SONOMA_WORKERS`=3). The listing's
  inspection date is the report's, so the search reaches back
  `SONOMA_STORED_MARGIN_DAYS` (21) for late filing and a report listed more
  than 7 days before the window is never downloaded. Items print
  `Status: MAJ|MIN`; MAJ is Priority, MIN on CalCode items 1-23 Priority
  Foundation, 24+ Core, scored 5/2/1 by the fetcher (no score published;
  the green/yellow/red placard is not in the text). Two or more majors cap
  the score at 79 ('Conditional pass', the county's yellow-placard rule),
  a closure written in General Comments at 55. A report is unread, dropped
  and held when an item heading has no Status, the Status lines and items
  disagree, or more items are cited ("Inspector Comments"/"Violation Code")
  than read: a shape change must never read as a clean 100. Kept out
  without a hold: scans (DisplayType not `OleActivePage`), text with no
  program element (lab reports), mobile (3M), school (3S), cottage food
  (3C) and caterer (3R40) elements, and attempted visits ("inspection was
  attempted": the "facility is closed" there is the owner's, not the
  county's). The empty General Comments section once swallowed every item
  (`\s*` ate the newline before Observations), so "keep doors closed" read
  as a closure; the regex uses `[ \t]*`. First run: the last 90 days.

- **Marin County CA is Socrata (73zb-z5me), one row per cited violation,
  no score.** Major = priority; a minor CalCode section below 114095
  (employees, handwashing, temperatures, food protection) = priority
  foundation, 114095 and up (equipment, facility) = core; distinct sections
  scored 100 - 5P - 2PF - C. The placard caps: YELLOW 79, RED 65. Only a
  fifth of rows carry the inspector's text; the rest ship as "CalCode
  <section>" or a title from `MARIN_SECTION_TITLES` (only unambiguous
  sections; never give the vermin section 114259.1 a pest title, which
  would reach the text-F regex). Every run re-reads 45 days (late entry).

- **Alameda County CA is a snapshot: the facility row carries the score.**
  `fetch_alameda` reads the county's own Hedgerow portal
  (`ach-portal.hedgerowsoftware.com`, `HH_PORTALS['alameda']`, found
  2026-11-30 in the vendor's certificate log). It replaced the county's
  ArcGIS layer of cited violations before anything shipped: the layer ran
  five months late, had no score and no row for a visit that cited nothing.
  The facility list is one response; each row has the facility's type,
  coordinates, last-inspection day and the county's own 0-100 score and
  placard (Pass/Green, Conditional Pass/Yellow, Closure/Red) for that
  inspection. Inspection rows hide both (`INFO_REDACTED`), so a facility
  ships only the visit of its last-inspection day, with the list row's
  score (`score_from_facility`); an earlier visit has no score to ship and
  a visit newer than the list read waits for the next run. Routine and
  Rescore inspections are the only visit types. The score ships as the
  county's and is never recomputed; the placard caps it (yellow 79, red
  65). A checklist lists the cited form items with the county's mark where
  it gives one ('Major - 4', 'Minor - 2', 'Closure - 26') and no words:
  Major and Closure are priority, Minor priority foundation, an unmarked
  item priority foundation when the form calls it critical, else core (the
  tier only labels the line); a mark the table does not know leaves the
  checklist unread (held). Titles ship in full from `ALA_ITEMS` (the form
  prints two generations of wording): the sewage item as "Wastewater
  properly disposed", the vermin item in the wording
  `CITED_PEST_ITEM_TITLES` registers (pest chip, no F from the title). An
  item cited several times is one line at its most severe mark; the code
  text a citation quotes never ships. A checklist that comes back empty
  although the row says there were infractions ships on the county's score
  and placard alone (29 of the first read; they do not depend
  on it), and a closure the county did not score ships at the red cap; a
  fetch that fails is still dropped and held. The name is the first part of
  '<facility> - <permit's name> - <type>', so a store's deli, bakery and
  coffee counter share the store's id (the worst visit of a day stands).
  `ALA_SHIP_TYPES` is a whitelist (Restaurant, Bakery, Coffee House,
  Cocktail Lounge, Tavern, Confectionary): markets, vehicles, school
  cafeterias, commissaries, snack bars and care homes ship nothing, and a
  new type ships nothing until added; liquor stores, pharmacies and gas
  stations typed as restaurants go by name. The slug is `alameda` only:
  `oakland` is Oakland County MI. First read (2026-11-30, every facility's
  latest visit since 2024-11-01): 3,964 inspections, 3,939
  places (A 73%, B 25%, C 1.2%, F 0.7%).

- **Nevada County CA is Alameda's form without the score.**
  `fetch_nevada_ca` (`HH_PORTALS['nevadaca']`,
  `neva-portal-prod.hedgerowsoftware.com`; the same vendor program id and
  California form as Alameda County, live since 2025: the oldest
  inspection is 2025-02-27 and most places have one visit). The facility
  row's `hazardScore` is 0 and its rating 'Unassessed' on every row, so
  nothing official ships: a citation on one of the form's risk-factor
  items (`isCritical`) is marked Major or Minor, the good-practice items
  carry no mark, and nobody writes an observation. Sonoma's rule
  (`_neva_severity`): Major is priority, any other citation on a
  risk-factor item priority foundation, the rest core; each item once,
  100 - 5P - 2PF - C; a mark the table does not know leaves the checklist
  unread. Titles ship from `ALA_ITEMS`, so the vermin and sewage items are
  worded as on Alameda. 'Financially Complaint' [sic] is the county's fee
  item and is never a line. Routine visits only (`ship_reason_re`: the
  visit TYPE says 'Routine Inspection' on follow-ups too, the REASON tells
  them apart). An empty checklist is a clean visit only when the row's
  `hasInfractions` is false. `NEVA_SHIP_TYPES` is a whitelist (Food
  Facility, Bar, Bakery): retail markets, temporary events, school
  kitchens, caterers, snack bars, B&B kitchens, pools and body art ship
  nothing. The county types care homes, camps, senior apartments, a
  shelter and gas-station marts 'Food Facility' too: they go by name
  (`NEVA_EXCLUDED_NAME_RE` on top of the Alameda and Michigan rules; a
  name list this short is tied to this county). The type is cut off the
  name ('Pastime Club - Bar'). `metro` is ''. First backfill from
  2025-01-01 (2026-11-30): 261 inspections, 254 places (A 194, B 56, C 4,
  no F; 31 visits cited nothing).

- **Mendocino County CA is a publicportals tenant the shared reader cannot
  read; its reports carry the findings.** `fetch_mendocino`
  (`mendocino-ca.healthinspections.us`; the candidates list had it down as
  "titles only", which is the history API: the full report prints the
  inspector's words and a Severity). Facility ids are GUIDs and the
  search pages OVERLAP (five rows a page, the next page about one row
  further on), so a window is read to its empty page, about one request per
  facility, twice, and both reads must list the same facilities
  (`_mendo_list`, 31-day chunks; a chunk near the list's 1,000-row cap
  raises). The filter is on each facility's LAST inspection, bounds
  inclusive, and the window always runs to today. A facility's history
  lists every program's reports (hazardous materials, pools, temporary
  events, mobile units, cottage food): every report in the window is opened
  and only the "Permanent Food Inspection Report" form's Routine visits
  ship (Re-Inspection, Complaint, Attempted and pre-opening visits do not).
  The history's own violation list is NOT used: it names items the report's
  grid marks In. An item is cited when the grid marks it Out, or when its
  observation states a Severity (a few inspectors write the finding and
  leave the box on In); an observation with neither is a note ("dishwasher
  was repaired since the previous inspection") and never ships. Severity
  Major is priority; otherwise form items 1-23 are priority foundation and
  24 on core (Sonoma's rule), each item once, 100 - 5P - 2PF - C. Item 51
  (Permit Suspension) marked Out caps at 65; items 51 and 52 are never
  lines. A report whose grid is not filled in (under 40 ticked boxes, or
  not 52 items) or whose date is not the history's is unread: dropped and
  held on its own. The line is the inspector's words (droppings and roaches
  written there reach the text rule, as they should); an item marked Out
  with no words ships under the form's title, the vermin item in the
  wording `CITED_PEST_ITEM_TITLES` registers and the sewage item as
  "Wastewater properly disposed". Schools, churches, granges, service
  clubs, camps and nutrition programs go by name (`MENDO_EXCLUDED_NAME_RE`
  on top of the shared rules). The window never starts later than 21 days
  ago. `metro` is ''. First backfill from 2025-01-01 (2026-11-30): 742
  facilities listed, 862 reports opened (690 permanent-food, 502 of them
  routine), 494 inspections, 353 places (A 88%, F 24: every one a recorded
  droppings or roach line; no F by score), 15 without a pin.

- **Solano County CA publishes each visit's major violations on its Accela
  food facility page and nothing else; the roster with licence numbers is
  the licensee lookup's export.** `fetch_solano` (`SLN_`, group 'Solano
  County CA', slugs `solano` / `solanocounty` / `vallejo`, Sundays and
  Thursdays, 2026-12-24). Logged as "Accela with no public inspections": a permit's
  record page shows none, but aca-prod.accela.com/SOLANOCO (no robots.txt)
  has the built-in food facility page Tacoma-Pierce's reader uses
  (`FoodFacilityInspectionDetail.aspx?LicenseeNumber=<n>&LicenseeType=
  Business`, opens with no session: the official record link). Solano
  attaches no report: the page lists each visit's date, type and its MAJOR
  violations, each the form item cited ('7 Proper hot & cold holding
  temperatures') over the inspector's words and, as a paragraph of its own
  before or after them, the rule's sentence with its section numbers (cut:
  `SLN_RULE_TAIL_RE`). Minor violations are not published, so a grade rests
  on majors alone and `src/sourceNotes.js` says so on every Solano place
  (as it does for Suffolk and Monmouth). The food facility search's own CSV
  has no licence number; the general licensee lookup (`isLicensee=Y`,
  licence type 'Business', every other field empty) exports every
  Environmental Health licence with its number, name and address (4,945:
  food, pools, wells, body art, hotels, solid waste). A food facility is
  '<n>-16F-<k>' or 'EH-FDP-<yy>-<n>' (`SLN_LICENCE_RE`; '16V' vehicles,
  '16R' and 'EH-CTG' home kitchens, the rest other programs); the newer
  numbers hold trucks and caterers too, which go by name (a plate number
  typed into the name, `SLN_EXCLUDED_NAME_RE`) and by their page (a facility
  with a 'Mobile Food Facility ...' visit ships nothing). Only Solano
  County towns ship (`SLN_TOWNS`: a vendor based in Sacramento or Concord
  does not; American Canyon is Napa County's). No date filter: every run
  exports the roster and opens food facilities (about 1,900 in all), ten
  visits a page, and ships the 'Routine Inspection' visits in the window;
  follow-up and observational visits ship nothing. No score: 100 - 5 for
  each form item with a major violation, each item once
  (`SOURCE_TIER_SCORE_SOURCES`); a closure written in the present tense caps
  at 65. A visit row that reads neither violations nor "No major violations
  observed" leaves its page unread: a layout the reader does not know must
  never read as clean. Like the other Accela sources a session opens the
  site's home page first and a challenge or 401 / 403 is 'blocked'. **The
  facility page is slow by the facility, not by the hour, and no weekly
  run can open every one**: the server builds every listed visit's
  violations before it answers, so a new licence's page (92 KB) takes 1 to
  7 s and an established restaurant's (200 KB, ten visits) two to four
  minutes (87 pages at 08:30 UTC and 8 at 18:20 UTC on 2026-12-24: 120 to
  262 s for the big ones). The first history run asked each page three
  times with a 90 s timeout: 57 such pages took the whole run and it
  opened 80 of 1,930. So a page is asked ONCE with `SLN_PAGE_TIMEOUT`
  (330 s; a read timeout is never retried, any other failure is), three
  sessions (`SLN_WORKERS`), and a full round of the list is about 36 hours
  of waiting between them. Each run reads as far round the list as
  `SLN_MAX_MINUTES` (200) allows, starting where the last run stopped
  (`_round_order`, the freshness entry's `round_at`), on Sundays and
  Thursdays: a facility is read about every two weeks, and the window
  reaches back `SLN_REREAD_DAYS` (75) so a visit is still in it when its
  facility's turn comes. What the reader's own clock leaves for the next
  run is a note ("N of M facilities reached this run"), never a hold or a
  failure; the run's fetch deadline or `SLN_OUTAGE_MIN` facilities in a
  row not answered still holds, not counted. A history chunk runs to the
  run's own fetch deadline and is split with `facility_slice` (five
  slices from 2025-01-01, `fetch_minutes` 290). **Before blaming the hour
  for a slow site, time the same few pages at two hours of the day and
  compare them by size.** **The same page on other Accela sites**: empty on Monterey's, no
  food licence type on Butte's, Santa Barbara's, Humboldt's, Stanislaus's or
  Boise's; DuPage County IL's opens by permit number through the licensee
  lookup (type 'Food Facility') but every one of 554 sampled visits reads
  score 0 and "No major violations observed", follow-ups too: dates and
  types only, not built. Sample (58 facility pages, 41 places that ship):
  74 routine visits since 2025, 16 with a major violation, A 70, B 3, F 1 (a
  sewage backup that closed the place). Tests: `tests/test_solano.py`
  (markup in the site's shape, made-up places).

- **San Mateo County CA is a Salesforce search with no visit type and no
  score; the inspector's comment says what the visit was.** `fetch_san_mateo`
  (`SMC_`, group 'San Mateo County CA', slug `sanmateo`, Sundays,
  2026-12-11) calls the guest Apex class
  `smcehs_InspectionReportSearchHandler` on smcehs.my.site.com through
  `/s/sfsites/aura` (New Hampshire's Aura call): `getBlaRecordList` with
  'BLA' lists every permit (6,694; name, 'STREET, CITY, CA ZIP', latest
  result), `getInspectionRecordList` a permit's visits since December 2024
  (date, Pass / Conditional Pass / Failed/Closed, the inspector's comment),
  `getViolationRecordList` a visit's citations (the county's standard
  CalCode text, the inspector's words). The visit's kind is read from the
  start of its comment, fee sentences ignored (`_smc_visit_kind`,
  `SMC_KIND_PATTERNS`: "re-inspection fee will be charged" sits on routine
  reports): routine visits and visits that name no kind ship; a follow-up,
  complaint or critical hazard visit only when it closed the place, and the
  next Pass after a closure ships as the `cleared_to_reopen` follow-up;
  change of ownership, initial licensing, plan check, structural and cottage
  food visits are approvals and ship nothing (`_smc_plan`). The form item
  comes from the standard text, the phrase that comes FIRST in it
  (`SMC_ITEMS`: the storage citation also says "protected from
  contamination"), else the item number the inspector wrote; 16,882 of
  17,217 citations since 2025-06 agree with the inspectors' own numbers
  (the rest mostly the permit item, which they number 48). Scored like
  Fresno: each item once, 1-23 two points, the rest one; Conditional Pass
  caps at 79, Failed/Closed at 65. A citation whose standard text names no
  item leaves the visit unread (held: a new item wording to add); a row
  typed with no standard text and no item number (3 of 8,728 inspections
  since 2024-12: propane grills outside, a buffet cart over its load line)
  ships whole as an inspector's note, so Jev decides whether it counts; it
  read as unread until 2026-12-12 and held the county at 2025-01-13; an
  empty row is skipped. The line is 'NN: <the words>';
  the visit comment ships as notes without the sentences naming the person
  in charge, contacts, fees or the result (`SMC_NOTE_DROP_RE`). People
  quoted or named in the words become 'staff' or '[name]' (`_smc_unname`:
  "Maria stated", "informed by Diana", "Rommel (GM)", "FSC: <holder>",
  inspectors by initial and surname); role words, places and firms stay,
  and a name in no such shape still ships. '[CA]' and '[Corrective Action]'
  become the label `finding_text` reads. No facility type: pharmacies,
  liquor stores and the like go by name, schools ship tagged. The airport's
  ZIP 94128 is the town 'SFO Airport'. Since 2025-06 (crawled 2026-12-11):
  6,310 inspections, 3,297 places, 87 reopenings; by the regex alone A
  5,417, B 154, C 173, F 566 (148 closures; most of the rest are recorded
  rodent droppings, which San Mateo inspectors write up often; Jev decides
  the text F's in CI). Every run lists every permit's visits (about 3,700
  calls) and reads citations in the window, never later than
  `SMC_REREAD_DAYS` (30) ago. Tests: `tests/test_san_mateo.py`.

- **Contra Costa County CA is a postback search plus one report PDF per
  visit; the placard and the Major mark carry the grade.**
  `fetch_contra_costa` (`CCEH_`, group 'Contra Costa County CA', slug
  `contracosta`, Sundays, 2026-12-11) reads hsdmobile.cchealth.org's
  ASP.NET search: every run lists every facility ZIP by ZIP (`CCEH_ZIPS`,
  4,316 rows; a ZIP's "N matches" must be its rows), opens each by a
  narrow name and ZIP search and a row postback (its history: date, visit
  type, each cited item, the visit's Green / Yellow / Red placard), and for
  a facility with a visit in the window posts "View full inspection
  reports" (every report since about 2021 with its permit and permit type)
  and downloads the reports in the window from
  `ViewOBDInspectionReport.aspx?IRG=` (no session; some answers are an
  error page a fresh try reads). The site answers an unknown client with
  ASP.NET's "downlevel" markup (`<font><b>` instead of styles):
  `CCEH_HISTORY_ROW_RE` reads both. About five minutes a run. The report
  (`_cceh_report`, read by position) has the placard (PASS, CONDITIONAL
  PASS: two or more majors, CLOSURE, PLACARD PENDING), each cited item
  'NN. <title>' with Major / Minor / Corrected On Site marks (a mark row
  printed a few points off its heading goes with it), the inspector's
  Observations (the county's standard Corrective Action never ships) and
  General Inspection Observations (notes; bold standard sentences, names,
  contacts, fees and the placard dropped). The letterhead sits higher on
  complaint reports and is told by its text; rows below `CCEH_FOOTER_Y`
  are the footer's e-mail addresses, cut off at the page edge. No score is
  published: Major is priority, any other citation on items 1-22 (the risk
  factors: 21 sewage, 22 vermin) priority foundation, 23 on core, each item
  once, 100 - 5P - 2PF - C; a Conditional Pass caps at 79, a closure at 65.
  Routine visits ship, and re-placarding visits and re-inspections that
  print a placard (the history's colour stands when the report prints
  none). Complaint and other visits ship only when they closed the place; a
  closure is read in the present tense ("hereby closed", "permit
  suspended", "remain closed"; never "was closed on 3/4"). A visit that
  finds the place still closed within `CCEH_STILL_CLOSED_DAYS` (30) of the
  closure ships nothing, and the first visit after it that says it may
  reopen ships as the `cleared_to_reopen` follow-up, or, when it posts a
  Pass or Conditional Pass placard and cites items, as a scored
  re-inspection (the follow-up rule sets its letter; its yellow placard's
  majors were lost until 2026-12-28). A closure for a fire
  or building work with no pest or sewage in the report ships nothing
  (`CCEH_NOT_HEALTH_RE`, the owner's rule of 2026-12-10: a fire at a Jack
  in the Box, a remodel after fire damage). A report is read only when its
  date is the listed one, every page is there and its cited items number
  the history's for that visit (an item printed with no observation that
  the history leaves out is dropped; the history's Major / Minor is not
  compared: it calls some a minor that the report marks Major, and lists a
  closure's items unmarked); else it is logged, never held: the report and
  the history disagree the same way next week, and every run re-reads 45
  days (the first backfill held 29 such reports and pinned the county at
  2025-02-02, 2026-12-12). Only a report that does not download holds.
  Two reports of one permit, day and
  kind are one visit filed twice, and the one the history matches ships
  (both matching: the one with more items). **A visit's id is
  `cceh_<facility>_<permit>_<yyyymmdd>_<kind>` (`_cceh_visit_key`), never
  the report id**: the county files a report under a new IRG every few
  days and the old one then answers "GetFileContentForOnBaseDocument()
  failed", and ids built on it stored a visit again on every re-read (El
  Tarasco, Brentwood: one visit six times, 2026-12-28). Each record
  carries `supersedes_source_id` 'contracosta_', so the old report-id rows
  of its day go once it is written, except on a day with a report the run
  did not read. Stored report links older than a few days are dead.
  Reports download oldest first, so a run the deadline cuts holds at the
  oldest report it did not read and the next window starts there (in
  facility order the cut fell on every date: the Sunday of 2026-12-13
  re-read 13 months, hit the deadline with 2,289 left and held at the
  window's first day again). A report that does not download holds only
  when its visit is within `CCEH_REREAD_DAYS`: an older one is read only
  while a backlog drains, an earlier run already shipped it, and holding it
  pinned the window at its date (2026-12-20: nine months re-read, held at
  2026-03-03 by eight failed downloads, four of them reports the site never
  serves); it is logged and left as stored.
  An observation printed under no item heading (about 1 report in 100:
  a sink with no soap, rice cooled covered, a certificate brought in) is
  one the county's history counts under no item either: it ships whole as
  an inspector's note, so Jev decides whether it counts. A report whose
  layout does not read otherwise is logged, never held. The line is 'NN: <the
  words>' with contacts and cut-off addresses removed and people written
  as 'staff' (`_smc_unname`), "Corrected on site." when marked; with no
  words the pest and sewage items ship in the registered wording.
  `CCEH_SHIP_TYPE_RE` permit types only (restaurants, bakeries, bars,
  school kitchens tagged school, skilled nursing kitchens tagged care);
  markets, snack bars, caterers, event centres, charitable feeding and
  school feeding programs do not. The official record is the report PDF
  itself. Every run re-reads `CCEH_REREAD_DAYS` (45). Sample (637 reports
  of 190 facilities, 2025 on): 485 inspections, A 337, B 92, C 35, F 12
  (closures and recorded roaches or droppings). Tests:
  `tests/test_contra_costa.py` (synthetic PDFs and pages).

- **Santa Cruz County CA is read from its document archive: one EHS 224
  report PDF per routine visit; the form's grid is the record of what was
  cited.** `fetch_santa_cruz` (`SCZ_`, group 'Santa Cruz County CA', slug
  `santacruz`; `santacruzaz` is Nogales AZ; Sundays, 2026-12-12). The
  county's results page and its MyHealthDepartment tenant list nothing;
  every report is filed in the county's public Laserfiche WebLink archive
  (sccdocs.santacruzcounty.us/ENV, repository EnvironmentalHealth) with
  the facility, program element, document type, type of inspection and
  document date as metadata. A run asks the archive's own search
  (`SearchService.aspx/GetSearchListing`, the call its search page makes;
  program elements 1100-1199, 'Inspection Report', dated on or after the
  window start, 500 a page, the count checked against hitCount), keeps the
  electronic 'Routine Inspection' reports (re-inspections and reports
  before about 2025 are scans, not read) and downloads each
  (`ElectronicFile.aspx?docid=`, no session needed: it is the official
  record link). Program elements choose what ships (`SCZ_SHIP_ELEMENTS`:
  restaurants, bars, bakeries, markets with food preparation, hospital,
  care home and school kitchens tagged; the elements that cover camps,
  churches and the like ship only when the name names a kind;
  `_cceh_name_ships` on top). The report (`_scz_report`, read by position):
  the header labels (name, record id, M/D/YYYY date, 'street, CITY CA zip'
  with a ZIP+4 sometimes typed with no hyphen, program element), the grid
  (the 24 critical items' IN / N/O / N/A / MAJ / MIN / COS boxes and the 36
  good retail practices' OUT box; page 1, page 2 on one variant, items
  58-60 on the next page), then the list: 'NNN <title>' in bold ('10M' on
  some: the M is not reliable, two of three such codes were notes) and the
  inspector's words with OBSERVATION / CORRECTIVE ACTION / COS / NOTE
  labels, the inspection comments and the temperature table. No score and
  no verdict are published (the status box is never ticked): MAJ is
  priority, MIN priority foundation, a good retail practice OUT core, each
  item once, 100 - 5P - 2PF - C. Item 60 (permit suspension) OUT, or a
  closure in the present tense ("permit to operate is being temporarily
  suspended", "facility is closed due to rodent activity"), caps at 65; a
  closure for a fire or building work with no pest or sewage on the report
  does not (`CCEH_NOT_HEALTH_RE`). Items 59 and 60 never ship as lines. A
  cited item with no words ships its title (the vermin item in the wording
  `CITED_PEST_ITEM_TITLES` registers, the sewage item as 'Wastewater
  properly disposed'); a list entry under an item the grid does not cite
  (notes, recommendations, an out-of-temperature reading the inspector
  left IN) ships as an inspector's note, so Jev can count it, and the
  comments do too without the manager-certificate, report-sent and
  handout sentences (`SCZ_NOTE_DROP_RE`). The county's warnings and
  pest-control advice name pests and report nothing ("If active rodent
  activity is evident ... the facility may be subject to closure", "check
  deliveries for vermin", whose 'deLIVEries' the text rule read as a live
  pest): a sentence that names a pest or sewage and is conditional or
  advice with nothing seen is cut from the line (`_scz_unwarned`). A report
  that does not read (no grid, a grid with no mark, a header that does not
  parse) is logged, never held (it reads the same next week); one that
  does not download holds its day. Two reports of one record and day are
  one visit filed twice: the later filing ships. Filing lag: median a day,
  99% within 19 days, so the window never starts later than
  `SCZ_REREAD_DAYS` (30) ago. One request a second (`SCZ_DELAY`). Sample of
  220 reports (2026): A 166, B 31, C 6, F 17 (every F a recorded roach or
  droppings line or a closure); a live month (2026-11-12 to 12-09) read 80
  inspections in two minutes, none unread: A 64, B 8, C 5, F 3, 15 school
  kitchens among them. Tests: `tests/test_santa_cruz.py`
  (synthetic PDFs).
