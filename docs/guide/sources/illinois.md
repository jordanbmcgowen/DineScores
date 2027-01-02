# Sources: Illinois

DeKalb County is in `arizona-nevada-new-mexico.md` (the Yavapai note); Henry,
Stark, Oak Park, Montgomery, Pike, Hancock and Clinton in
`../myhealthdepartment.md`. Two notes here also cover New Jersey counties
(Somerset, Camden).

- **Three more Illinois departments read like DeKalb or by form item;
  Somerset County NJ ships its score alone.** Four tenants of the
  MyHealthDepartment portal (2026-11-30, 'MHD metros (Thursday)', slugs
  `jacksoncountyil`, `mcdonoughil`, `bureauil`, `somersetnj`; never
  `jacksoncounty...mo`, which is the Paragon source). All three Illinois
  ones ship ROUTINE visits only: a Bureau County Follow-Up reprints the
  routine visit's lines word for word (the same two lines under a routine
  visit of 11-03 and its follow-up of 11-13) and Jackson County's carries
  notes on them ("Send pictures to JCHD when corrected"); DeKalb's
  follow-ups, which cite nothing or little, still ship. **Jackson County**
  (`il-jackson`: Carbondale, Murphysboro): 'NN: <the inspector's words>',
  no section and no tier, so `'tiers': 'wv-form'` gives every line its
  form item's usual tier (72 of 72 sampled) and each item counts once; no
  rewriter. Non-profit and charitable kitchens are a permit type,
  institutions go by name, 'Monthly' visits are not read. Sample of 15
  routine reports: A 10, B 3, C 1, one empty. **McDonough and Henderson
  counties** (`il-msh-county`: Macomb, Bushnell; programs 'McDonough -
  Food' and 'Henderson - Food', display name 'McDonough County IL'):
  DeKalb's line with the county's (P) / (Pf) / (C) and no advice
  (`'tiers': 'il-form'`, 51 of 52 lines stated). Mobile and satellite
  permits and institutions by name are left out. Sample of 21 routine
  reports: A 20, B 1, four empty. **Bureau, Putnam and Marshall counties**
  (`bureau-putnam-marshall`: Princeton, Spring Valley, Granville, Lacon;
  display name 'Bureau County IL'): the same plus 'Corrective Actions:
  <what to do and the rule's text>', cut by `'line_rewrite': 'wv-form'`
  (the rule under a door gap says "protected against the entry of insects
  and rodents"). 140 of 143 lines state a tier. School, nursing-home and
  mobile permits go by type. Its inspectors cite a median of seven lines a
  visit: sample of 20 routine reports A 12, B 5, C 1 (two cut by the
  sampler's line cap). `IL_CITATION_RE` reads three more shapes for these:
  '4-602.11 C & D (P)', '3-501.19 B4 (P)' and a bare '3-602.11 PF'. Item
  59 (Illinois's allergen notice) is not on the FDA form and takes a
  keyword tier. **Somerset County NJ** (`scdoh`: Somerville, Franklin
  Township, North Plainfield, Manville, the towns the county department
  inspects): `'score_scale': '100'`, the county's own score, and no
  observation on any of 25 sampled reports, so a record has a score and no
  lines, like North Carolina's. Initial Inspections and Re-Inspections are
  both scored (88, 76, 91 on re-inspections); a Pre-Operational visit is
  the one before a licence. Child-care and school kitchens and vending
  machines are permit types. Thirty days of rows: 100 on 33 of 126, 90-99
  on 62, 70-89 on 28, under 70 on 3. If its reports ever start showing
  lines they ship as written with keyword labels, since the score is the
  county's.

- **Lake County IL and Camden County NJ are Tyler "Digital Health
  Department" sites, each read from its full reports.** Both live on
  `healthinspections.us` (found 2026-11-30 by asking the vendor's hosts for
  every county name; see the candidates list for the tenants not built).
  **Lake County** (`il.healthinspections.us/lake`, `fetch_lake_il`): the
  only search that answers is by first letter (`LAKE_LETTERS`, no '0', no
  punctuation) with a date range, which lists the facilities with ANY
  inspection in the range, 25 a page; then each facility's history page and
  one report per routine visit. The report states the county's own tier (P /
  PF / C, ', R' for a repeat) on every cited provision and the inspector's
  words in a bold underlined span, which is the line that ships (the
  provision's text names every pest and never ships). Only Routine and
  Routine/Educational visits ship: a Follow-up or Complaint report that
  finds its item corrected cites nothing and would read as a clean 100; a
  facility whose newest entry is 'Closed facility' (out of business) ships
  nothing. A Follow-up report whose grid marks nothing OUT ships as
  an ungraded `violations_corrected` event (the "Corrected" tag, never a
  grade; 633 of 2,608 follow-ups since 2025-11-01); any other follow-up
  ships nothing and an unread one is never held. A report is complete when its rows cite exactly the items the
  grid marks OUT / X and the header's risk factor count is the number of OUT
  items in 1-29, else unread (dropped, held). Facility pages answer in ~3 s
  each (the reports in 0.3 s), so a year of history is ~40 minutes at 4
  workers. **Camden County** (`camden-nj.healthinspections.us/camden`,
  `fetch_camden_nj`, Philadelphia's site template): the search filters on
  each facility's LAST inspection (31-day chunks, 10 a page, the pages must
  add up to "N Facilities matched"); the facility's last-three page often
  lacks the NEWEST visit, so the search row's own inspection is read too. New
  Jersey's form F-35 has no tiers and no score: each cited item takes the
  usual tier of the FDA form item it corresponds to (`CAM_ITEM_FDA`; the
  plumbing item is core unless the inspector's words name backflow), and the
  county's Evaluation caps the result (`CAM_RATING_CAPS`: Conditionally
  Satisfactory 79, Unsatisfactory 65; owner to confirm). Initial Inspections
  and Re-Inspections both ship, each under its own Evaluation; 'No Posting'
  visits are skipped. A visit over several days is listed on its last day
  and its report prints the first (`CAM_DATE_SLACK_DAYS`); the listed day
  ships. A remark for an item the grid does not mark out makes the report
  unread; an item marked out with no remark ships under the form's title
  (never the pest or sewage title). Both are `metro` ''. First backfills
  from 2025-11-01 (2026-11-30): Lake County 6,402 routine inspections, 2,738
  places (A 83%, F 1.8%; 9 reports whose rows and grid disagree given up; a
  facility page can print no ZIP, and one with no town is left out); Camden
  County 2,219 inspections, 1,537 places (A 79%, F 1.9%; 7 reports given up,
  32 visits with no box marked and 31 'No Posting' skipped).

- **Kankakee County IL is the older Tyler template: its date filter is
  ignored.** (Since December 2026 the county posts on the MyHealthDepartment portal: see the Kankakee invariant by the permit-list one. This reader is off the weekly list.) `fetch_kankakee` (`KK_`, group 'Kankakee County IL', Sundays,
  2026-12-06) reads `kankakee-il.healthinspections.us/kankakee`: every range
  answers the same 100 facilities, so each run lists every facility by
  first letter (`search.cfm?searchType=letter&srchLetter=`, 10 a page; a
  letter at the 100 cap raises), opens every facility page (665, about
  eight minutes at 3 workers; each lists EVERY report) and reads the
  reports in the window (`_kk_report`). The report is Lake County's 2017
  FDA form with the county's P / PF / C on each cited row and the
  inspector's words after the provision's text (the text never ships; a
  trailing 'COS' or '(Correct By: ...)' is cut). 100 - 5P - 2PF - C over
  the rows (`_lake_record`). A report is complete when its rows cite
  exactly the items the grid marks out; the header's risk factor count is
  NOT kept in step with the grid (1 over two OUT items) and is not checked.
  'ORIGINAL INSPECTION' only: follow-ups, complaints, pre-opening and
  'OTHER' visits (risk assessments) are not read further. A name filed as
  '<company> DBA <trade name>' ships the trade name (`KK_DBA_RE`: the
  Dunkin' stores sit under their franchisee's commissary). Schools, child
  care, pantries, dollar stores, trucks and care homes go by name (Lake's
  rule). Window never later than `KK_REREAD_DAYS` (30) ago. Sample
  (2026-09-01 on): 177 routine inspections, A 120, B 35, C 13, F 9 (all by
  score: inspectors cite a median of five rows). Tests:
  `tests/test_kankakee_il.py`.

- **Nineteen Illinois health departments publish on CDP's Illinois site;
  a visit ships only when its cited lines number the row's counts.**
  `fetch_illinois_cdp` (`ILC_`, group 'Illinois counties (CDP)', slugs
  `ilcdp` / `illinoiscounties` / `springfieldil` / `peoriail`, Thursdays,
  2026-12-22) reads public.cdpehs.com/ILENVPBL (no robots.txt), North
  Carolina's CDP application: one table per department, named by an opaque
  page token (`ILC_DEPTS`; the site lists no tenants, the tokens were found
  by search: a department that moves to the site needs its token added), a
  date-filter search postback, 100 rows a page. A row is the date, the
  establishment number and name, the address ('street', 'TOWN IL ZIP'), the
  inspection type and the establishment type (Lee County prints no
  inspection type: every visit there counts), the inspector (never read)
  and three counts: repeat violations, risk factor items (1-29) and good
  retail practices (30 up, with Illinois's 57 food handler training, 58
  allergen training, 59 allergen notice). The row's Details postback answers
  a 302 to ShowViolationTablePage.aspx?ESTABLISHMENT=..&VIOLATION_INSPECTION=..,
  which reads with no session and is the official record link: the
  inspector's general comments and each cited line (form item, the item's
  title, the comment: the Food Code section, the inspector's words, often
  the rule's text and the advice). A visit is read only when its date and
  name are the row's and its lines (or distinct items) number the two counts
  (every sampled visit did; departments count either way), else it is
  dropped and held. No score is published: each form item once at its most
  severe line, 100 - 5P - 2PF - C (`SOURCE_TIER_SCORE_SOURCES` by family:
  `_healthspace_source` in `jev_reader` also takes `ILC_SOURCES`); the tier
  is Sangamon's printed '[P]' / '[Pf]' / '[C]', else the Food Code's for the
  section cited (`_pa_code_tier`), else the item's usual tier (plumbing core
  unless the words name backflow; 57-59 core). A line is what the inspector
  saw (`_nc_comment` cuts the citation, the rule's text and the advice;
  'Reference 3-501.18' and 'FIRST REPEAT' marks go, the latter as "Repeat
  violation."), else the instructions, else the item's title (pest and
  sewage items in the registered wording), and a sentence that may name
  someone never ships (`_wda_clean`). The general comments ship as
  inspector's notes without the departments' standard sentences
  (`ILC_NOTE_BOILER_RE`: Smoke-Free Illinois, Whiteside's structural-item
  note, Adams's repeated-violation notice, correction contacts). Routine
  visits only (`ILC_ROUTINE_RE`: Routine, Regular, Sangamon's Original,
  Christian's Routine 2-4, routine visits joined with a complaint or a
  re-inspection); mobile, temporary, seasonal, concession, vending, cottage,
  market, pantry, lodging and prepackaged-only types ship nothing, church and
  not-for-profit types only when the name names a kind, the Indiana name
  rules (`_vbh_name_out`: fuel and convenience chains, liquor and dollar
  stores, halls) apply to every row, and an address outside Illinois or a
  P.O. box ships nothing. Each department is its own source label
  (department + ' (IL)'); every run re-reads `ILC_REREAD_DAYS` (30). Test
  run (2026-11-22 to 12-22, six departments): 418 routine inspections, none
  unread; Sangamon A 94, B 25, C 8, F 1; Madison A 140, B 7, C 1; Whiteside
  (its inspectors cite many items) A 21, B 3, C 11, F 8. Tazewell, Iroquois
  and Champaign's Tyler sites are stale; Tazewell and Iroquois are read here.
  **Delaware County PA is a department of the same site** (`fetch_delaware_pa`,
  `DCPA_`, group 'Delaware County PA', slugs `delcopa` / `delawarecountypa` /
  `upperdarby`, never `delaware`: that is the state; Thursdays beside
  `ilcdp`, 2026-12-24), page token `DCPA_TOKEN`, found through the county's
  "Restaurant Inspection Reports" page. The same reader with `DCPA_SITE`
  (`_ilc_department(..., site=)`: state PA, its own source label 'Delaware
  County Health Department (PA)', metro 'Philadelphia', its own type and
  note rules); Illinois keeps `ILC_SITE`, unchanged. PA's types: food
  facilities by seats or floor area, with a liquor licence, take-out only,
  retail outlets and tasting rooms ship, school meal programs and school
  facilities run by a vendor ship tagged school; mobile units, farmers
  market vendors, commissaries and caterers and exempt retail outlets ship
  nothing, a tax exempt facility (fire companies, churches, clubs) only when
  its name names a kind. A closure order in the comments ("Closure Order:
  Due to imminent health hazards the establishment must discontinue
  operation") caps the visit at 65 ('Closed') unless it names only a fire or
  building work (`CCEH_NOT_HEALTH_RE`). The county's standard sentences
  (shellfish sold or not, basement and attic, licence renewal) never ship
  as notes. Town slips are fixed before the id is made (`DCPA_TOWN_FIXES`:
  'Glen Mils', 'East Landsdowne'). The PDA's statewide site carries only a
  handful of places in the county (Tinicum and the like), so nothing
  overlaps. Sample (2026-11-23 to 12-23): 450 visits listed, 245 routine
  inspections read, none unread; A 216, B 23, C 5, F 1. A live run of the
  same month read 227 (four closure orders among them; the rule reads only
  the order itself, never "failure to comply will result in a closure
  order" or "closed for winter season").
  Tests: `tests/test_illinois_cdp.py` (pages built in the site's markup,
  made-up places).

- **Champaign-Urbana Public Health District is a Tyler EnerGov self-service
  portal whose public API lists inspections by day and serves each report
  PDF.** `fetch_champaign_il` (`CUPHD_`, group 'Champaign County IL', slugs
  `champaignil` / `champaign` / `urbana`, Thursdays, 2026-12-22) reads
  champaignurbanapublichdil-energovweb.tylerhost.net/apps/selfservice (no
  robots.txt answer; the old Tyler Digital Health Department tenant stopped
  in 2025). The app's API answers with no sign-in when the tenant headers
  are sent (`CUPHD_HEADERS`: tenantId 1, tenant name
  champaignurbanapublichdilprod): `energov/inspections/todaysinspections/`
  lists every inspection scheduled on one day (number, type, status,
  address; no name), `energov/inspections/getById/<id>` gives the
  inspector's comment, and `energov/report/single?value=<id>&reportName=
  IM_FoodEstablishmentInspection&tenantId=1` (the name from
  `report/inspectionReportName`) is the report PDF, read with no session and
  the official record link. The checklist and violation APIs need a sign-in
  and are never asked. The report is the Illinois form: page 1's header
  (establishment, address, date, the Green / Yellow / Red placard, the count
  of P and Pf violations; the person in charge is never read), the grid, then
  one block per citation ('Code: <section> - <the rule's text>', 'Violation
  Observed:', 'COS:', X marks in the P / Pf / C / R columns, the form item in
  the margin centred on its group of citations: a block without one takes
  the nearest), then NOTES (clipped at the page edge, so the comment comes
  from the API) and the signatures (never read). A report is read only when
  its blocks marked P or Pf number the header's count; else it is logged and
  held. No score is published: each form item once at its most severe mark,
  100 - 5P - 2PF - C (`SOURCE_TIER_SCORE_SOURCES`); a Yellow placard (a Food
  Safety Alert) caps at 79, Red (a closure) at 65. A line is what the
  inspector saw plus 'Corrected on site: ...' and "Repeat violation." from
  the R column; the rule's text, '(R2)' counters, repeat-history sentences
  and 'VCF:' requests never ship, nor a sentence that may name someone
  (`_wda_clean`); the comment ships as inspector's notes without contact and
  VCF sentences (`CUPHD_NOTE_BOILER_RE`). Routine Inspections only (Follow Up
  Site Visit, Opening, Construction and the septic types ship nothing); the
  Indiana name rules apply. Every run re-reads `CUPHD_REREAD_DAYS` (30): an
  inspection is listed under its scheduled day and completed later.
  Thirty-day live read (2026-12-22): 153 routine visits listed, 122 shipped,
  1 unread; A 67, B 41, C 12, F 2; 3 Yellow placards. Tests:
  `tests/test_champaign_il.py` (rows in the PDF reader's shape, made-up
  places).

- **McHenry County IL's site is a name search that answers 20 rows; a
  window is read by splitting the search, and the report's entries are
  form XObjects, not page text.** `fetch_mchenry` (`PHM_`, group 'McHenry
  County IL', slugs `mchenry` / `mchenryil` / `crystallake`, Thursdays,
  2026-12-24) reads the Department of Health's page on ABS's PHIMS
  (central.phims.org/Mchenry/Result.aspx, no robots.txt; it was logged as
  unreadable: "a name search capped at 40 rows, no date filter"). The one
  box takes part of an establishment or site name (three characters or
  more) and answers the newest 20 matching inspections: number (one
  county-wide sequence), both names, street, visit type, date and a View
  button whose postback answers the report PDF (the inspector column is
  never read). The box is a SQL LIKE pattern, and '_' and character classes
  work in it, as on Snohomish County's search. A pattern is done when it
  answers under 20 rows or its 20th row is older than the window; a full
  one is split at its first position that still holds several characters
  (one pattern per character the listed names show there plus one for
  every other character, when they show `PHM_SEEN_MAX` or fewer; else the
  class is halved), and a full literal is lengthened on its RIGHT, up to
  `PHM_MAX_LITERAL` (7). `PHM_ATOMS` and one negated class cover every
  character, so the children match exactly what the parent did
  (`_phm_split`, checked in the tests against a stand-in LIKE search).
  Lengthening on the left as well was tried and is not done: a phrase 20
  visits share ('ELEMENTARY SCHOOL' in December) then cost a search for
  every stretch of it, and 400 searches found nothing new. A phrase still
  full at seven characters is only logged: its visits are found through
  their other words, and the check that matters is how many of the
  inspection numbers in the window's span were listed (`PHM_MIN_DENSITY`
  0.75; the sequence has numbers that are never listed, 8 to 13% in the
  trials). Nine days (123 visits) took 572 searches, five minutes; a
  longer window costs far more than its share (every common phrase fills),
  so history is not loaded by a long window. Instead a place with a graded
  visit in the window also ships its `PHM_PRIOR_VISITS` (2) graded visits
  before it, back to `PHM_HISTORY_START`, found by one search of its own
  name (`_phm_literal`; rows of the same name at another street are
  another place). The report is the Illinois form filled in by iTextSharp:
  each entry is a small form XObject placed on the page
  (`_phm_placements` reads them with where they sit; the page's own text is
  the blank form). Read by position: date, name, street, city, ZIP,
  purpose, risk classification (`PHM_HEAD`), the IN / OUT / NO / NA of
  items 1-29 (`PHM_GRID_Y`), the temperature box, the "OBSERVATIONS AND
  CORRECTIVE ACTIONS" block of pages 3-5 and the comments from page 6. The
  phone, the e-mail (the inspector's), the permit holder (often a person),
  the certified manager, the person in charge and the inspector sit at
  other positions and are never read. The observations are 'Item #N', one
  line per citation ('Section N (P|Pf|C) <the department's standard
  sentence> Reference <section>.', the reference sometimes wrapped to the
  next line), then the inspector's words. **The header's count of risk
  factor violations and the grid are not a check on them**: the count is
  the software's own (1 on a visit that cites nothing) and inspectors cite
  an item under a row left IN (a Priority citation under item 16 with every
  row IN). The observations are the record; an item the grid marks OUT that
  they do not cite ships under its form title at the item's usual tier. No
  score is published: each item once at its most severe printed tier, 100 -
  5P - 2PF - C (`SOURCE_TIER_SCORE_SOURCES`). A line is 'NN: <the
  inspector's words>'; with none, the standard sentence, never one that
  names pests or sewage (then the item's title, 38 and 52 in the registered
  wording). The deadline clause ('Correct by next routine inspection',
  often run into the finding with no capital) is cut, a repeat counter
  reads "Repeat violation.", the administrative paragraphs
  (`PHM_BOILER_RE`) and any sentence that may name someone (`_wda_clean`)
  never ship. Comments ship as inspector's notes, the temperatures as one
  note that is never counted. 'Full' and '30 Days Full Operational' visits
  ship graded; a Re-inspection reprints the routine visit's items with
  dated notes, a Partial is a memo ("No items were evaluated"), and
  Complaint, Training, Opening, Pre-Opening and Closure visits report on
  one thing: none ships. The Indiana name rules apply (`_vbh_name_out`);
  schools, care homes and hospitals ship tagged. The record link is the
  search page (`PHM_URL`, in `SEARCH_PAGES`): a report opens only by a
  postback. A report that does not download holds its day; one whose date
  or name is not the row's is logged, never held. Every run re-reads
  `PHM_REREAD_DAYS` (9). No point (geocoded), `metro` ''. Andrews County TX
  is on the same software (tx.phims.org/Andrews) with the Texas form and is
  not read. Live week (2026-12-15 to 12-23, run 2026-12-24): 572 searches,
  123 visits listed, 70 graded visits at 70 places and 108 earlier visits
  of theirs, none unread, nine minutes; the week's visits A 55, B 10, C 4,
  F 1 (a visit with sixteen items), all 178 A 146, B 24, C 7, F 1; 63
  school, child care, care home and hospital kitchens. Tests:
  `tests/test_mchenry.py` (a stand-in LIKE search and report entries in the
  reader's shape, made-up places).

- **Kankakee County IL moved to the MyHealthDepartment portal in December
  2026; the portal reader ships each row under its place's stored spelling,
  and the table that holds those spellings must be there.** The county's
  Tyler site (`fetch_kankakee`, the invariant further up) holds nothing
  dated after 2026-11-25 and nothing said so: found 2026-12-24 because the
  portal tenant `il_kankakee`, one row in thirty days on 2026-12-02, showed
  118 rows. The old reader is off the Sunday list (slug `kankakee`, kept for
  history) and the tenant runs on Thursdays (slug `kankakeeportal`, 'MHD
  metros (Thursday)', source label 'Kankakee County IL Health Dept'):
  program 'RETAIL FOOD', 'Original Inspection' and 'Routine' visits as
  before, lines 'NN: [section] <words>' on the 2017 FDA form's numbers with
  no printed tier (`'tiers': 'wv-form'`: the old site printed the county's
  P / PF / C, the portal does not, so a line takes the Food Code's tier for
  its section, else its item's usual one). A restaurant id hashes name,
  address and city, and the portal types some places another way ('739 S.
  SANDBAR RD.' for '739 S SANDBAR RD', a suite left off, '<company> DBA
  <trade name>'): `'place_rewrite': 'kankakee'` (`MHD_PLACE_REWRITERS`,
  `_kkm_place`) gives a row the old reader's name (`KK_DBA_RE`, `_ok_name`),
  address and city, leaves out what the old reader left out by name
  (`_kk_ships`) and the portal's test rows, and where the row's key
  (`_kkm_key`: the name's letters and digits, the house number, the town
  with Saint read as St) is a stored place's, ships that place's own
  spelling from `data/kankakee_places.json` (517 places;
  `scripts/place_table.py --source 'Kankakee County IL Health Department'
  --state IL --export <export-d1.yml artifact of that label> --out
  data/kankakee_places.json --write` builds it from the export's ids and
  the site's public API, keeping a place only when its spelling reproduces
  its id). A
  missing table, or one under `KKM_PLACES_MIN` (400), stops the tenant. On
  118 sampled rows: 76 land on a stored id, 28 are places not stored before,
  14 are left out by name. Rebuild the table only from an export that still
  holds the old source's places. **When a county-run source goes quiet,
  search the portal's tenants with a search string before waiting**
  (`mhd_find` 'a' over the tenant list finds a tenant that started
  publishing). Tests: `tests/test_kankakee_portal.py`.
