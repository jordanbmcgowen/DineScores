# Sources: Ohio, West Virginia and Kentucky

Cleveland, Toledo, Lake, Geauga, Jackson, Morgan and the other portal tenants
are in `../myhealthdepartment.md`.

- **Ohio's Standard Inspection Report is scored on its form items, each
  item once.** Every Ohio health district on the MyHealthDepartment portal
  prints the same state form and no score: a line is 'NN: 3717-1-xx.x(...)
  <code text> <the inspector's words>' (some districts put '**' before the
  words, some drop the code text). Items 1-29 are the 2017 FDA form's own
  numbers, 30-37 are Ohio's (special processes, variances), 38-39 are the
  FDA's 30-31, 40-63 its 33-56 and 64-66 administrative
  (`_oh_fda_item`). `'tiers': 'ohio-form'` gives a line its item's usual
  tier (`_oh_form_tier`: `CO_ITEM_TIERS`, `FDA_FORM_EXTRA_TIERS`; items 17,
  27 and 30-36 stay on keywords; plumbing, item 58, is core unless the line
  names backflow) and scores the inspection with each item counted once, at
  its most severe line (`_oh_form_score`): a report repeats an item for
  every paragraph of the rule cited, and one sampled Richland County report
  ran to 54 lines. Measured 2026-11-30 on Cuyahoga's stored history (2,302
  inspections, 7,392 of 7,409 lines carrying an item): F by score on 9.7%
  of inspections with keywords, 2.3% with form tiers per line, 1.4% with
  each item once. The 39 districts of 2026-11-30 (`_mhd_oh_district`, slug
  `ohio`, their own fetch group and Thursday run), Summit County and, by
  the owner's decision of 2026-11-30, Cuyahoga County use it. Cuyahoga's
  stored rows were regraded the same day (`scripts/oh_regrade.py` on a
  per-source D1 export with every inspection; guarded seed
  `data/d1_seed_2026-11-30_cuyahoga_regrade.sql.gz` plus the same change in
  data.js): 1,519 inspections and 1,373 of 2,097 restaurants moved, A 1,240
  to 1,644, B 470 to 344, C 206 to 60, F 181 to 49; 6 places went down a
  letter (A to B). An F the text rule gave stays: only an F the old score
  alone explained is lifted. Re-run it the same way if the form table
  changes: export with `sources`, dry run, then `--seed` and
  `--write-data-js`. The districts share row filters: `programName` 'Food' only
  (pools, campgrounds and body art share the slugs), no 'Non-Commercial
  FSO' (school, church, hospital and care-home kitchens), vending,
  micro-market or mobile permit, and no visit whose purpose list names
  neither Standard nor Follow-Up (a complaint, consultation or
  pre-licensing visit reports on one thing and would read as a clean 100).
  Hamilton, Butler and Clermont counties are `metro` '' like the Cincinnati
  source; Lorain and Medina are 'Cleveland' like Cuyahoga. Their source
  labels reach `jev_reader` through the config (`_mhd_form_tier_jurisdictions`:
  any MHD entry with 'tiers' is 'fixed' and 'source_tiers'), so a new
  district needs no line there.

- **West Virginia's reports are scored on the Food Code section each line
  cites, and their standard advice never ships.** Twenty-two county health
  departments on the MyHealthDepartment portal (`_mhd_wv_district`, slug
  `westvirginia`, fetch group 'MHD West Virginia counties', Thursdays after
  Ohio) print the FDA form (the portal's "Food Report 2013", numbered like
  the 2017 form, plus 57, the state's permit / food handler card item) and
  no score. A line is 'NN: S-SSS.SS(x) <the inspector's words> Corrective
  Actions: <the department's standard advice for that citation>'.
  `'tiers': 'wv-form'` (`_wv_form_tier`) takes the Food Code's tier for the
  section (`_pa_code_tier`: 380 of 444 sampled lines), else the form item's
  usual tier (64), and each item counts once at its most severe line
  (`_wv_form_score`; item 55 is cited twice or more on a quarter of the
  reports that cite anything). `'line_rewrite': 'wv-form'` (`_wv_line`,
  `MHD_LINE_REWRITERS`, applied before the text rule, the tiers and
  storage) cuts the advice off: "To prevent the entrance of insects and
  rodents make appropriate repairs" is printed under a gap in a door and
  "Clean up all pest activity evidence" would be a finding nobody wrote. A
  line with no words of its own (17 of 451) keeps the advice as its
  wording unless the advice names a pest or sewage; then it ships as 'Food
  Code <section>'. Keys are 'wv:<portal slug>' with the slug in 'path':
  the bare key 'berkeley' would also answer `--cities berkeley`, which is
  Berkeley CA. Routine and Follow-Up visits of the `Food` program only;
  mobile units, vending, school cafeterias, day care, institutions and
  fee-exempt kitchens go by permit type. `metro` is ''. Sample
  (2026-11-30, 174 routine and follow-up reports): A 167, B 3, C 2, F 2
  (one by score, one a recorded mouse-droppings line).

- **Ohio's health districts moved to the state's Accela site in 2025; a
  district ships only if it attaches its report PDFs.** `fetch_ohio_accela`
  (`OHA_`, group 'Ohio districts (Accela)', slugs `ohioaccela` /
  `franklincountyoh` / `warrencountyoh` / `springfieldoh`, Wednesdays beside
  Denver and Allegheny, 2026-12-24). In May 2025 the Ohio Department of
  Health moved local districts' inspection records to Accela Citizen Access,
  one agency code per district on aca-prod.accela.com (FRANKLINCPH,
  WARRENCNTYHD, CLARKCCHD, WASHINGTONCHD, ERIECGHD, CRAWFORDCPH, NOBLECHD;
  found by asking the host for each county's name with the usual suffixes:
  an unknown agency answers 404, no robots.txt). Every district uses the
  same record type, `EnvHealth/Food/NA/License`, so Allegheny's
  `_AchdSession` reads them given the agency's addresses (its constructor
  now takes them; Allegheny's defaults are unchanged). No date filter: a run
  exports every licence, opens those that can have a report in the window
  and reads the 'Food_Inspection_HEA5302A_280_<stamp>.pdf' files stamped in
  it (matched by name: the list's columns differ by address; the short
  attachments address is used). Many districts on the site list licences
  and attach no report, or publish no food records; only districts with
  reports are in `OHA_AGENCIES` (the others are in
  docs/coverage-dead-ends.md), and districts already read from
  MyHealthDepartment, YourFoodSafety or Columbus's portal are left there.
  Franklin County posts reports from 2026-05-19 on (2025-05 to 2026-05 by
  records request; older ones on its HealthSpace site, which Erie's reader
  could read: not built). The report is the state form HEA 5302 / AGR 1268,
  read by position (`_oha_report`): header (facility, licence number, date,
  address, 'Town OH zip', licence category, type of inspection boxes; the
  licence holder is never read), the 66-item grid ('þ' the checked box),
  then a row per citation (item, Ohio code section, C or NC, the code's own
  sentence and the inspector's words, COS / R boxes) and the remarks;
  "Person in Charge" and below are never read. No score is published:
  critical is priority, non-critical core, each form item once at its
  most severe line, 100 - 5P - C (the MHD districts count this state form
  the same way: a report cites an item once per paragraph of the rule;
  counted per code section, a 30-day live read had 14 F's, per item 9). Rows
  under items 35-37 (critical control point, process review, variance)
  restate other citations and ship as notes on cited items; an item marked
  OUT with no row ships its form title at its usual tier (pest and sewage
  in the registered wording). A line is 'NN: <the comment>', 'Correction:'
  read as the advice label, people written as 'staff' (`_achd_words`); the
  remarks ship as one note without the districts' standard sentences and
  never the manager certification line (a name). Standard visits ship
  graded (with 30 Day / CCP / process review); a follow-up that cites
  nothing is the `violations_corrected` follow-up (it links the agency's
  search page: `FOLLOWUP_DATASET_URLS`, functions/_lib/followups.js,
  `SEARCH_PAGES`); complaints, foodborne illness, pre-licensing and
  consultation visits ship nothing. A present-tense closure caps at 65
  unless it names only a fire or building work. Licence categories naming
  mobile, vending, micro-market, temporary, seasonal or risk level I
  (packaged food only) ship nothing, '- MKT' names neither; non-commercial
  licences (schools, churches, care homes) only when the name names a kind;
  fuel, convenience and liquor stores go by name (`_achd_name_out`). A store
  inspected department by department files several reports a day: the
  source_id carries a hash of each report's content, so they stay apart
  while a report made twice ships once. A report whose date, facility or
  grid does not read, or that is another licence's, is logged, never held;
  one follow-up event a licence a day (a visit can file several);
  a draft with no date and a report of an earlier visit filed later are
  skipped; one
  that does not download holds its day. `metro` 'Columbus' for Franklin,
  'Cincinnati' for Warren, else ''. Every run re-reads `OHA_REREAD_DAYS`
  (30); history from `OHA_HISTORY_START` (2025-05-01). A licence named
  '<company> / <trade name>' ships the trade name (`OHA_COMPANY_RE`). Live
  read of Franklin, Warren, Erie and Crawford (2026-11-24 to 12-24, 30
  minutes: 4,730 licences opened, 1,538 reports): 391 records, by item A
  254, B 94, C 29, F 9, 5 corrected follow-ups; 20 reports filed under
  another licence and 23 whose grid did not read left out. Tests:
  `tests/test_ohio_accela.py` (rows
  in the PDF reader's shape, made-up places).

- **Auglaize and Shelby counties OH post one PDF per visit, Ohio's form as
  text from The Baldwin Group's software; graded as the Accela districts
  are.** `fetch_auglaize_oh` (`AGZ_`, `AGZ_TENANTS`, group 'Auglaize and
  Shelby counties OH', one source label per county, slugs `auglaize` /
  `auglaizeoh` / `wapakoneta` / `stmarysoh` / `shelbyoh` / `sidneyoh`, one
  run reads both, Sundays, 2026-12-28). Auglaize's page,
  auglaizehealth.org/restaurant-inspections (robots.txt allows all), lists
  every licensed place as an accordion (its public name, about 180) with a
  link per inspection, labelled with a date, to a PDF on the site builder's
  file host irp.cdn-website.com (a label can be a year off: the report's own
  date is used, and a link is read when its label or file-name date is in
  the window, `AGZ_LINK_MARGIN_DAYS` early). The PDF is HEA 5302 as
  `_oha_report` knows it, drawn differently: `_oc_pdf_text_rows` gives the
  check boxes as \x01 (checked) / \x02, a point or two off their status
  word's row, so `_agz_grid` pairs each box with the word to its right and
  the nearest item number in its column; the observations table's columns
  are set from its own header (some reports are drawn a dozen points left);
  a row's first paragraph is the code's title, the next (16 points down,
  `AGZ_PARA_GAP`) the inspector's words; 'Comment/ Obs' rows are remarks.
  `_oha_header` reads the header. Graded by `_agz_lines`, `_oha_lines`'s
  rule (critical priority, non-critical core, each item once at its worst,
  grid OUT with no row ships its title, items 35-37 notes), 100 - 5P - C,
  a present-tense closure capped at 65; Jev keeps the tiers
  (`_healthspace_source`). Standard visits ship (with the 30 Day, critical
  control point or process review boxes); a report with Follow Up checked
  ships nothing, even beside Standard (its remarks read "All critical
  violations were corrected"), nor do complaint, foodborne, pre-licensing
  and consultation visits; `_oha_kind` leaves out convenience stores,
  hotels, halls and churches by name as for the Accela districts. A
  Variance box beside Standard does not stop a visit shipping. **Shelby**
  (shelbycountyhealthdept.org/inspection-reports/, robots.txt allows all
  but /wp-admin/) lists about 580 links, 'Name M-D-YY'; only the files its
  software names `<name>-<licence>-inspection-MM-DD-YYYY-<types>.pdf`
  (about 170, from late 2025) are text and read (`AGZ_FILE_RE['shelby']`),
  the older scans are not. Shelby's software prints the signature block
  ("Person in Charge") on every page and the observations go on after it,
  so the reader stops a page there, not the report. Town spellings 'Ft
  Loramie' / 'Ft. Loramie' ship as Fort Loramie (`_agz_town`). A page that
  lists fewer entries than its floor (100 Auglaize, 300 Shelby) fails the
  run. **Auglaize's page files some reports under the wrong place**
  (Captain D's under Casa Lupita, a Wapakoneta Wendy's under the New
  Bremen one) and lists some under two, so each report takes the page
  name that fits it (`_agz_page_name`): one listing the link that shares a
  word with the report's own name, then one sharing a word with its file
  name, then any page name all of whose words are in the report's name,
  then the one listing it; never a name that names another town
  (`AGZ_TOWN_WORDS`). In a trial every one of 712 reports found a page
  name. Shelby's records take the report's own name (`_oha_place`: a DBA
  name, no company suffix). **Inspectors name the staff who corrected things** ("corrected
  by <first name>"): an inspector's sentence that holds a capitalised first
  name from the Census list that is no word of the trade (`PN_FIRST`,
  `PN_VOCAB`, also in capitals), or opens with an unknown word followed by
  'is', 'was' ..., is left out of findings and remarks (`_agz_named`,
  `_agz_words`; 13 of about 400 sentences in a trial, every one a name;
  'Jackson Center', the village, 'Gordon Food Service' and 'Columbus' are
  not names, `AGZ_NOT_A_PERSON_RE`);
  the code's title is never cut. No point (geocoded), `metro` ''. History
  from `AGZ_HISTORY_START` (2025-01-01); every run rereads
  `AGZ_REREAD_DAYS` (45; the counties post a week or two late). Trial over
  every link since 2025 (2026-12-28): 879 reports (Auglaize 712, Shelby
  167), one unread (a Shelby report whose date does not read); Auglaize
  511 inspections at 151 places (A 449, B 58, C 4), Shelby 114 at 74
  places (A 103, B 10, C 1); 120 follow-up and other visits and about 125
  convenience, hotel, hall and other places left out; 82 inspector's
  sentences left out.
  Tests: `tests/test_auglaize_oh.py` (rows built in the reader's shape,
  made-up places and people).

- **Columbus OH is EnvisionConnect too, on two press agents, and grades
  on the department's critical mark.** `fetch_columbus` (`EC_SITES`
  'columbus' and 'columbusretail', group 'Columbus OH', slugs `columbus` /
  `columbusoh` / `worthington`, Sundays, 2026-12-22) reads
  col-eco-prod.envisionconnect.com (no robots.txt; answers a cloud
  container and GitHub's runners directly). Columbus Public Health's old
  PressAgent host (`pressagent.envisionconnect.com`) no longer resolves:
  the department moved to this portal in November 2026, and the relay was
  never needed. Two press agents carry food, Food Service Operations (pa1,
  ~4,200 licences) and Retail Food Establishments (pa2, ~1,360): each is
  its own `EC_SITES` entry with its `route` (the detail and search links
  use it) and `categories` (the program categories that ship); a licensee
  holding both is listed by both and an inspection ships once. The search
  is a prefix match capped at 50, split like Snohomish's. No score: each
  line is marked C (critical) or N with the inspector's words in its memo;
  scale 'oh-critical' scores each item (the line's title) once at its most
  severe mark, critical = priority, 100 - 5P - C (Ohio's YourFoodSafety
  rule, `SOURCE_TIER_SCORE_SOURCES`). The portal cuts titles at 50
  characters, so a cut word goes (`EC_TITLE_CUT`). Standard (with or
  without CCP / PPR) and 30-day visits are graded; a follow-up that lists
  nothing is the ungraded `violations_corrected` event (it links the press
  agent's search page, in `FOLLOWUP_DATASET_URLS`), one with items open
  ships nothing, nor do pre-operation, plan, complaint and other visits.
  The list has no type: trucks, vending, carts, concession, stadium and
  arena stands and catering-only names go by name (`_EC_COLUMBUS_NAMES`),
  and the Indiana rules (fuel, convenience, liquor and dollar stores,
  pharmacies, hotels, halls; `name_rules` 'indiana') apply. History from
  January 2024. Sample (180 licences since 2025-06): 435 graded visits, A
  368, B 44, C 17, F 6 by score, 22 with a recorded pest line, 52
  corrected follow-ups. Tests: `tests/test_columbus.py`. Dayton
  (`inspections.phdmc.org`) drops every connection whose user agent names
  DineScores, from anywhere (relay, runners, container) while answering
  others: a block on our crawler, left alone (`docs/coverage-dead-ends.md`).

- **Kentucky is a snapshot list with the state's score and the cited
  items' titles, mixed with every other program.** `fetch_kentucky`
  (`public.cdpehs.com/KYEnvPBL`, `?COUNTY=<alphabetical number>`, one GET
  for the session URL and one POST setting the page size to 5,000; group
  'Kentucky', Sundays): one row per permit with its LAST inspection's date
  and official score ('98' or '98/A'), a follow-up score with no date (not
  shipped) and the cited items' titles in a hover box. No ZIP, no type, no
  id. Pools, lodging, mobile home parks, tattoo studios, school sanitation
  and septic installers share the list: a row ships only when every title
  it cites is on the food form (`KY_FOOD_ITEMS`, two generations of FDA
  form wording, any case), or, citing nothing, when its name is none of
  those (`KY_NONFOOD_NAME_RE`). The score ships as the state's; the item's
  usual FDA form tier only labels the line (`SOURCE_TIER_SOURCES`). The
  sewage item ships as 'Wastewater properly disposed' and the pest item in
  the wording `CITED_PEST_ITEM_TITLES` registers. Jefferson County is
  skipped (`fetch_louisville`). A county list whose rows do not number its
  'N Items' is unread (group red); a statewide read under `KY_MIN_ROWS`
  raises. Every run ships `KY_REREAD_DAYS` (45) back, no holds. First full
  read (2026-12-03): 28,098 rows, 17,305 inspections in the year, A 97%,
  F 6 (Kentucky's scores are lenient: a deduction per item).

- **Louisville ships the official score, and lines only for the
  inspections the city counts as failed** (2026-12-10). `fetch_louisville`
  reads FoodServiceData (each place's last ~3 inspections, score and
  grade, no lines; the bulk violations layer stopped in 2022-02) and joins
  `LOUISVILLE_FAILED_LAYER` ("Inspection Violations of Failed
  Restaurants", updated daily, rows since 2021-12) by InspectionID: each
  cited item with its critical Y / N (priority / core, a label only:
  `SOURCE_TIER_SOURCES`) and the inspector's comment. It covers about 270
  of a year's 6,800 inspections under 100, most of those under 90, and is
  not always every item (a one-line inspection can be 13 points down), so
  the score is never recomputed. The comment ships as the line: its
  English half when it is written in both languages, and the sewage
  item's sentence ("Sewage and waste water not disposed of ...") worded
  on waste water (`_LOU_SEWAGE_SENTENCE_RE`), so only the inspector's own
  words ("sewage backup") reach the text rule; with no comment the item's
  title ships (pest and sewage titles in the registered wording). An
  unreadable lines layer raises (the group goes red, nothing ships), and
  every run re-reads `LOUISVILLE_REREAD_DAYS` (14) so late-posted lines
  reach the record. First read (since 2025-12-01): 273 of 11,001
  inspections with lines, 20 F's by the text rule, all recorded roaches,
  mice or sewage. Tests: `tests/test_louisville.py`.

- **Mahoning, Greene and Sandusky counties OH are one YourFoodSafety site
  answering AJAX calls; Ohio's critical mark is the tier.**
  `fetch_yourfoodsafety` (`YFS_`, group 'YourFoodSafety Ohio counties',
  slugs `yourfoodsafety` / `mahoning` / `boardman` / `greeneoh` / `xenia` /
  `sanduskyoh` / `fremontoh`, Sundays, 2026-12-22) reads The Baldwin Group's
  www.yourfoodsafety.com/<county>/ (no robots.txt; found by asking the host
  for every Ohio county's name: Mahoning, Greene, Sandusky and Holmes, whose
  last upload was 2026-01-14 and is not read). The page's script posts
  'Remote=1&FunctionName=...' to YourFoodSafetyServices.php and the answer
  is UPDATE commands carrying HTML (`_yfs_call` keeps the longest).
  SearchForPlaces (FRF, `plShowInspectionOnly`, a date range) lists every
  food licence with an inspection in the range; SearchForInspections a
  licence's visits (date, type, GUID); InspectionDetails one visit: date,
  'Violation List' ('*' before a critical item), the counts of violations
  and critical violations, the inspector's comments, then a block per cited
  item ('*CRITICAL VIOLATION*', the OAC section '3717-1-03.4(F)', its title,
  any rule text the inspector pasted as '3717-1-...: ' lines, never
  shipped, and the inspector's words). A report with no comments prints its
  first item with no separator, so a block also starts at a critical mark
  or a section. Variance records ('VR01.()' HACCP plan on premises) count
  as violations on the site and are not findings: never shipped or scored.
  Blocks with no section ('Employee Health: The operation had ...', 'NOTES:
  ...') are inspector's notes. A report is read only when its cited blocks
  number the violation count and the list, and its critical marks the
  critical count (a section cited twice counts twice); else logged, never
  held. No score is published: critical is priority, the rest core, each
  section once at its most severe, 100 - 5P - C (`SOURCE_TIER_SCORE_SOURCES`;
  Adair County MO's and Maine's rule). Visits whose type names 'Standard'
  ship graded ('Standard, 30 Day Inspection' included); a 'Follow up' that
  cites nothing is the `violations_corrected` follow-up, other follow-ups,
  complaints, consultations and prelicensing visits ship nothing. A line is
  '<section> <the inspector's words>' (contacts and people out,
  `_achd_words`); with no words the title, or 'Ohio Food Code' when the
  title names pests or sewage. Names and addresses are typed in capitals
  (`_dvs_case`); `_achd_name_out` leaves out fuel, convenience and liquor
  stores, halls and churches; schools, child care and care homes ship
  tagged. Records link the county's page (no page per inspection;
  `SEARCH_PAGES`, `FOLLOWUP_DATASET_URLS`). No point (geocoded), `metro` ''.
  Every run re-reads `YFS_REREAD_DAYS` (30); history from 2024-01-01 (the
  site holds Mahoning since 2019-12, Greene since 2019, Sandusky since 2021;
  Sandusky last uploaded 2026-09-14). Live month (2026-11-15 to 12-22): 223
  licences, 183 records (Mahoning 140, Greene 43), A 130, B 34, C 7, F 2,
  10 corrected follow-ups, none unread. Tests: `tests/test_yourfoodsafety.py`
  (markup in the site's shape, made-up places).
  Since 2026-12-27 also Mercer County Health District (slug `merceroh`),
  Ashland County Health Department (`ashland`) and Hocking County Health
  Department (`hchd`): the 2026-12-22 sweep asked for county names only, and
  these use their department's short name. Slugs `merceroh` / `celinaoh` /
  `ashlandoh` / `hockingoh` / `loganoh`. Trial (2026-01-01 to 12-27): 373
  records (Mercer 59, newest 2026-12-07; Ashland 233, newest 2026-08-19;
  Hocking 81, newest 2026-07-09: the two post late or in batches).
