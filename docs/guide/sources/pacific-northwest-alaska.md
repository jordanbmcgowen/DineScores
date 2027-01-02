# Sources: Washington, Oregon and Alaska

Benton-Franklin and the six small Washington counties are in `wisconsin.md`
(one note with Wisconsin DATCP).

- **King County ids depend on `data/king_county_address_map.json`.** The
  county's republished feed formats addresses differently from the retired
  one, and ids hash name+address+city; the map (new `business_id` → stored
  address) is what keeps re-inspected restaurants on their existing ids and
  coordinates. `fetch_seattle` warns loudly if it's missing. Unmapped
  businesses are new since Nov 2025 and get fresh ids; if the county
  reformats again, rebuild the map by matching on name+city+house number
  against D1 before shipping a refresh.

- **Spokane County WA publishes one report file a year: the items each
  visit cited, with no points, no words and no town; it is graded on
  Washington's fixed points per item, and a place ships only once the town
  table knows its street.** `fetch_spokane` (`SPK_`, group 'Spokane County
  WA', slugs `spokane` / `spokanecounty` / `spokanevalley`, Sundays,
  2026-12-24) reads Spokane Regional Health District's "Food Inspection
  Violations" PDF (`SPK_FILE`, linked from `SPK_PAGE` as "Food
  Establishments"; srhd.org and assets.srhd.org serve Cloudflare's managed
  robots.txt, read under the owner's rule above). The file of 2026-01-21
  covers 2024-12-31 to 2026-01-15: 2,047 facilities, 3,291 visits. It is
  replaced about once a year, so the newest inspection is up to a year old,
  the group reads as late between files (the note says why) and the card
  says so on every Spokane place (`src/sourceNotes.js`). **The text has no
  ToUnicode map**: each glyph is a two-byte code that is its ASCII code
  less 29 (a Windows TrueType font's glyph order; past '~' it is Mac
  Roman's, so 0x65 is 'É'), each run one BT block at its own Tm, the page
  drawn top down. `_spk_pages` reads exactly that and `_oc_pdf_text_rows`
  reads nothing in it; a file that reads as fewer than `SPK_MIN_FACILITIES`
  facilities raises. The audit reads the file through `_spk_text`
  (`pdf_text` in `scripts/source_qa.py`), which lists a facility's visits
  newest first under 'Facility:' / 'Address:' lines (the allowlist's `rows`
  entry ends a place's rows there). The file is alphabetical: a row per
  facility (name, street), a row per visit ('Inspection Date: MM/DD/YYYY'
  and its type) and the Washington form items cited (number and title; a
  title is cut at 100 characters, `SPK_TITLES` has them whole). 'Violations'
  with nothing under it is a clean visit. **Points**: the form fixes them
  per item (`SPK_POINTS`, checked against King County's open data, where
  every item carries one value except hot holding, 25 or 5, and cold
  holding, 10 or 5). The report does not say which of the two applied, so
  both count in full (King County: the full value on 65% and 54% of
  citations); risk is 100 less the points, each item once; items 1-27 are
  red (priority), the rest blue (core), labels only
  (`SOURCE_TIER_SOURCES`). `original_score` is None: the district publishes
  no number. The pest item (32) ships in the registered pest wording and
  the sewage item (45) as 'Wastewater properly disposed'; an item whose
  printed title is not the table's ships its printed words, and a file where
  a fifth of the items are like that raises (the form changed). ROUTINE
  INSPECTION visits ship graded. A re-inspection or follow-up that cites
  nothing is the `violations_corrected` follow-up (it links the district's
  page: `FOLLOWUP_DATASET_URLS`, functions/_lib/followups.js,
  `SEARCH_PAGES`); one that still cites items ships nothing, as do
  pre-operational, educational and site visits. **Towns**: the file names
  none and the id hashes the town. `data/spokane_places.json` gives each
  street (`_spk_key`: the address without its unit, in capitals) its postal
  town, ZIP and point, or null for a street asked about and not found
  (ships nothing). `scripts/spokane_towns.py` builds it: the Census
  geocoder town by town (it matches a street only inside the town it is
  given; exact matches only), other spellings of what it does not know (a
  typing slip, a street with no type, a highway by its number), then
  OpenStreetMap for the rest (only an answer with the same house number).
  The town is the ZIP's postal town (the Spokane Valley ZIPs read 'Spokane
  Valley'). A street the table has never been asked about ships nothing,
  and when those are over `SPK_UNPLACED_MAX` (3%) of a file the group goes
  red and the file is not marked as loaded: run the script, commit the
  table, load again. A missing table, or one under `SPK_PLACES_MIN`, stops
  the fetch. Never use Spokane County's own address points for this: its
  licence is non-commercial share-alike. Names: the trade name after 'dba',
  legal suffixes off, '(THE)' to the front; trucks, trailers, stadium,
  arena and school concession stands, caterers that name no kitchen, a
  commissary and the fairgrounds by address (`SPK_SKIP_ADDRESSES`), then the
  shared rules (pharmacies, dollar, fuel, convenience and liquor stores,
  hotels, churches and lodges); a name with a kitchen word ('Cafe and
  Catering', 'Liquor Bar') is not left out for the catering or liquor in
  it. A place the file lists twice ships once: under two spellings at one
  address ("Mac Daddy's" and "MacDaddy's", a permit typed again; four in
  the file) it takes the spelling with most visits (`_spk_fold`), and typed
  with and without its unit ('2020 N Monroe ST' and '... ST C'; three) the
  address with most visits; two different units stay two places. The audit
  tells a namesake's row by its street (the allowlist's `rows` entry says
  `street`); its few remaining notes are two businesses at one address
  whose names hold one another ('Safeway #1799' and 'AFC Sushi @ Safeway
  #1799'). Item 1 ships as the form prints it ('PIC present ... to maintain
  AMC', King County's wording too). **A
  weekly run downloads the file and ships it only when it is a new
  one** (its printed date, period and counts: `report` in the source's
  freshness entry), then every visit in it; a run with an until_date or a
  since_date well before the recorded latest ships the visits in its
  window whatever the file. There is no visit id: `source_id` is place and
  day ('_re' for a follow-up; a second permit of the same name and street
  on the same day gets '_2'). `metro` 'Spokane'. Trial over the file
  (2026-12-24): 1,621 of 1,692 streets placed (Spokane 1,040, Spokane
  Valley 364, Cheney 50, Liberty Lake 41, Airway Heights 29); 2,475 graded
  visits and 173 corrected follow-ups at 1,701 places, none unread; by
  score A 1,707, B 364, C 169, F 235 (Washington's points are harsh, as in
  King County: an F here is 35 points or more, about where the district
  itself orders a re-inspection; the file lists 251 of those); 973 visits
  cite nothing; 45 distinct lines. Tests: `tests/test_spokane.py` (a PDF
  built in the file's glyph codes, made-up places).

- **Snohomish County WA and Anchorage AK are one Accela EnvisionConnect
  client with no date filter.** `_ec_fetch` (`EC_SITES`) lists every
  facility, reads every food permit (`programs`, then `inspections`: a
  permit's whole history with its lines) and ships what falls in the
  window, every run (~9,000 requests Snohomish, ~4,000 Anchorage, minutes).
  Snohomish's search answers at most 50 rows sorted by NAME and matches SQL
  LIKE '<input>%' with character classes, so a full answer is split one
  character deeper (`_ec_split`: 36 letters and digits, 19 punctuation
  marks and one negated class for everything else; 2,311 searches on
  2026-11-30). A place named exactly a prefix sorts first and is in the 50
  rows already read; 50 rows of ONE name are also split on the ZIP, and a
  name that still fills a page inside one ZIP raises (a partial list must
  never read as closures, like a list under `min_facilities`). Snohomish's
  score is Washington violation points, shipped as 100 - points like King
  County; items 1-27 are the red ones (priority), the rest core. Anchorage
  publishes a 0-100 score (100 minus the cited points on every one of 760
  checked) and a critical flag per line, and scores Regular and
  Reinspection visits only: Opening, Complaint, Change of Ownership, Other
  and Enforcement rows are never shipped (a complaint visit that cites
  nothing would read as a clean 100). Anchorage posts two to four months
  late (newest 2026-10-05 on 2026-11-30), so its window never starts later
  than 180 days ago and the group carries a source-lag note. The line text
  is the inspector's words: Anchorage prints the code first and the
  observation after '***', Snohomish quotes the rule in '(WAC ...)' lines
  that name every pest and are dropped. The pest item ships as 'Pests and
  animals: <observation>' and the sewage item as 'Wastewater properly
  disposed'. Snohomish leaves out schools, mobile units, caterers, camps
  and vending machines by permit type (`program_exclude`); Anchorage has no
  type, so schools, food trucks ('- MOBILE'; a '- FIXED MOBILE' coffee hut
  stays), commissaries and cannabis shops go by name, and only FOOD permits
  are read (it lists pools and salons too). An unread facility holds the
  window start. Alaska has its own box in `OUTSIDE_CONUS_BOUNDS`, mirrored
  in `src/grading.js`. First backfills (2026-11-30): Snohomish from
  2025-11-01, 3,084 facilities listed, 4,387 inspections, 2,358 places
  (A 74%, F 7%: Washington's points are harsh, as in King County);
  Anchorage from 2023-11-01 because routine visits are a year or more
  apart, 1,681 inspections, 998 places (A 83%, F 1%).

- **Oregon's counties post in batches about two weeks late.** The 26
  county slugs outside Portland (`_mhd_or_county`, fetch group 'MHD
  Oregon counties', slug `oregoncounties`, Wednesdays, 2026-12-03) carry
  the state's official 0-100 score like Multnomah's, `lag_days` 21. On
  2026-12-03 every county's newest row was 2026-11-19 and on 2026-11-22 the
  same slugs answered nothing: a batch had not posted yet, which is why the
  November sweeps listed them as empty. Program 'Food' only; mobile units,
  warehouses, commissaries, fee-exempt kitchens, B&Bs and pool / spa /
  camp permits go by permit type. Grant, Lake, Wallowa and Wheeler
  counties answered no rows in forty days and are not configured.

- **Alaska DEC is Wyoming's site on the state's own 50-item form; the
  site's violations link answers only for an establishment's latest
  visit, so a past visit's findings are read from its report.**
  `fetch_alaska_dec` (`ADEC_`, group 'Alaska DEC', slugs `alaskadec` /
  `alaska` / `fairbanks` / `juneau`, Sundays, 2026-12-24) reads
  adec.safefoodinspection.com (no robots.txt; the honest `IA_UA`,
  `_ia_post` and `_vt_fields` as Iowa and Wyoming). dec.alaska.gov sits
  behind DataDome and is never read. The Department of Environmental
  Conservation inspects every food business outside the Municipality of
  Anchorage (its own source): a place in Anchorage, Eagle River, Chugiak or
  Girdwood ships nothing (`ADEC_ANCHORAGE_TOWN_RE`). The search filters on
  each establishment's LATEST inspection with no class filter, in
  `ADEC_CHUNK_DAYS` (12) ranges split while one fills `ADEC_SEARCH_CAP`;
  each row lists the place's past visits too, each with a report button and
  a "Violation(s) N" link. The latest visit's link posts back the site's
  violations list (section, '[Title] rule', the inspector's comments after
  '--'); a past visit's link answers the plain search page, so its
  findings come from the report (`_adec_pdf_obs`): each cited item's block
  starts at its '[Title]' line, the rule's paragraph runs while lines are a
  line apart, and what follows a paragraph gap is the inspector's words (a
  page break ends the rule when the next page starts a new sentence). On
  the 16 sampled latest-visit findings the report's words were the list's
  word for word on 15, the 16th one space apart. The report (Form
  18.31.INS.01, `_adec_report`): 'Food Establishment Inspection' (body art
  and pool reports are other forms and ship nothing), Permit ID,
  establishment, Type of Operation, the physical location (street, then
  'Town, AK zip': the telephone, e-mail, responsible party and person in
  charge are never read), the purpose, the 50-item grid (risk factors 1-25
  IN / OUT / N/O / N/A with COS and R boxes; good retail practices 26-50 an
  X), the counts "NUMBER OF RISK FACTOR / INTERVENTIONS: N" and "... GOOD
  RETAIL PRACTICES: N", the observations, the published comment, and the
  visit date (the first cell of the signature row only: the names beside it
  are never read). A report is read only when its citations number its two
  counts, the findings number the link and are the report's sections (in
  any order: the list's order is not the report's, `by_section`), and its
  visit date is the listed day; a citation printed again on the next page
  is one. Unread reports are logged, never held; one that does not
  download holds its day. No score and no tier are published: each cited
  item takes the usual tier of the 2017 FDA form item it stands for
  (`ADEC_ITEM_FDA`; items 3, food worker cards, 25, 30 and 31 are core;
  plumbing, 44, core unless the words name backflow), each item once, 100 -
  5P - 2PF - C (`SOURCE_TIER_SCORE_SOURCES`). A line is '<item>: <the
  inspector's words>' (contacts out, `_achd_words`, names through
  `_wda_clean`) plus "Corrected on site." / "Repeat violation." from the
  grid; with no words the '[Title]' (pest and sewage items in the
  registered wording). The published comment ships as an inspector's note
  without contact sentences. Types of operation: food service, deli /
  takeout, tavern / bar, bakery and coffee ship; FE school food service
  ships tagged school; church / institution kitchens only when the name
  names a kind; labor camps (oil field and cannery camps), mobile units,
  retail, meat markets, wholesale and processors ship nothing; vessels
  ('F/V', 'M/V') and convenience stores by name, but lodges, Elks, Moose and
  Legion posts ship (`ADEC_CLUB_RE`: they serve the public there). A
  routine visit whose comment calls it a pre-operational inspection and
  cites nothing ships nothing (`ADEC_PREOP_RE`). Every run re-reads
  `ADEC_REREAD_DAYS` (30); history from `ADEC_HISTORY_START` (2025-01-01).
  No point (geocoded), `metro` ''. Live month (2026-11-24 to 12-24): 157
  establishments listed, 136 routine reports, 86 shipped (A 82, B 4; 14
  school kitchens), none unread. Tests: `tests/test_alaska_dec.py` (rows
  and reports in the site's layout, made-up places and people).

- **Kitsap County WA posts every inspection on a public page per
  establishment; its score is Washington's points divided by four, and
  the site ships the points.** `fetch_kitsap` (`KIT_`, group 'Kitsap
  County WA', slugs `kitsap` / `kitsapcounty` / `bremerton`, Sundays,
  2026-12-14). The district's "Emoji Food Map" layer (`KIT_LAYER`, ArcGIS
  Online, object id `ESRI_OID`) lists every OPEN establishment (1,323:
  EstID, name, street, town, ZIP, permit type, point) with no date; each
  establishment's page (`KIT_PAGE_URL` + EstID, a plain GET, no robots.txt)
  lists every visit under the current owner: date, the district's score,
  '<TYPE> INSPECTION.' and each violation as the form item's short phrase
  in a red (high-risk) or blue (low-risk) span. "View report" posts back to
  a PDF that names the person in charge and an e-mail: never read. The
  score is 100 - points / 4 (a report printed TOTAL POINTS 15 over FINAL
  SCORE 96.25; every score is a multiple of 0.25), so the points are
  (100 - score) * 4 and ship like King's, Snohomish's and Benton-Franklin's:
  risk 100 - points (floor 0), `original_score` the points
  (`src/officialScore.js`); red is priority, blue core, labels only
  (`SOURCE_TIER_SOURCES`). The district's own number is much kinder (63
  points read 84.25): the Washington rule is kept so the state's counties
  grade alike. An "ESTABLISHMENT CLOSURE: closed during inspection" span
  caps at 65 ('Closed'), on any visit type; one left unscored ships at 65.
  Routine and Probation visits ship; follow-up, complaint, illness,
  education, pre-opening, hearing, 'Other' and attempted visits do not. A
  score under 100 with no phrase, or 100 with phrases, leaves the page
  unread (held; none in 1,328 sampled visits). Five phrases are the item's
  title in the positive and ship reworded (`KIT_PHRASE_FIXES`); the pest
  phrase ships in the registered pest wording (pest chip, no F). Permit
  types are a whitelist (`KIT_SHIP_TYPES`): mobile units, caterers (a
  restaurant's catering permit too: the restaurant has its own), special
  process, warewashing and hotel permits ship nothing; school kitchens ship
  tagged school, Head Start childcare; fuel stations, pharmacies, dollar
  stores and the jail go by name. A store's departments are permits of
  their own ('... (DELI)', '... - BAKERY'): `KIT_DEPT_RE` cuts the
  department into the visit type ('Routine (Deli)'), so they share the
  store's id. Every run reads every shipping page (about 1,000, some twenty
  minutes at `KIT_WORKERS` 2: the host resets connections at three) and
  ships visits since `KIT_REREAD_DAYS` (45) ago, from `KIT_HISTORY_START`
  (2024-01-01). Trial over 405 places (2026-12-14): 1,686 inspections, A
  1,212, B 133, C 160, F 181 (Washington's points are harsh, as in King
  County). Tests: `tests/test_kitsap.py` (made-up pages).

- **Tacoma-Pierce County WA posts every inspection on a lookup page of its
  Accela site; the report link is built by the page's own script, and the
  facility pages slow to a crawl around midnight Pacific.**
  `fetch_tacoma_pierce` (`TPC_`, group 'Tacoma-Pierce County WA', slugs
  `tacoma` / `tacomapierce` / `piercecounty`, Thursdays, 2026-12-24) reads
  the Health Department's "Search for a Restaurant Inspection" page
  (aca-prod.accela.com/TPCHD, `GeneralProperty/PropertyLookUp.aspx?
  isFoodFacility=Y`; no robots.txt). The county was logged twice as a dead
  end ("no machine-readable source", then "per-inspection PDFs need an id no
  public page shows"): the id IS on the facility page, as plain text in the
  "Inspection Report" column, and the page's script turns it into
  `GET_INSP_DOCHandler.ashx?AltId=<permit>&InspId=<id>`, which answers the
  report PDF with no session (the official record link). The same built-in
  page exists on every Accela site and is empty on Monterey's, Butte's and
  Boise's. A search with every field empty lists every food permit (4,513)
  and the grid's own CSV export answers them (name, program, permit number,
  'street   City WA zip'); `FoodFacilityInspectionDetail.aspx?
  LicenseeNumber=<permit>` lists a permit's visits, ten a page (the next
  page is a postback of this one), each with date, type, result and
  inspection id. No date filter: every run lists the permits and opens
  every facility that ships (about 3,300). Like Denver, every session
  opens the site's home page first and a challenge or 401 / 403 stops the
  run as 'blocked', never retried around. **A facility page answers in
  about a second at its best and in ten to thirty around midnight Pacific**
  (2026-12-24; the report handler stays fast); the first history chunk
  averaged ten seconds a facility and opened 1,980 of 3,270 in its 170
  minutes. So the pass runs at `TPC_WORKERS` (2), stops at
  `TPC_MAX_MINUTES` (170) and **the next run starts with the facilities it
  did not reach** (`_round_order` / `_round_mark`: the source's freshness
  entry keeps `round_at`, the first permit not reached). What the reader's
  own clock leaves is a note on the report, never a hold or a failure (a
  hold that never clears would widen the window, and the reports to
  download with it, every week); the run's fetch deadline or an outage
  still holds, not counted. Until 2026-12-24 a run started where the
  calendar put it, so three history chunks dispatched on one day were cut
  at the same 1,290 facilities. A history chunk (an until date) runs to
  the run's own fetch deadline and is split with `facility_slice`: six
  slices of the whole window (`since_date` 2025-01-01, `fetch_minutes`
  280), one after another in one lane; a slice that still reports permits
  not opened is run again another day (a chunk starts by the calendar).
  `TPC_OUTAGE_MIN` (12) facilities in a row not
  answered stop the run as an outage. The report is Washington's Food
  Establishment Inspection Report (Crystal Reports, two layouts, one
  reader), read with `_oc_pdf_text_rows(simple_tounicode=True,
  carry_font=True)`: name, address, date, TOTAL POINTS, RED POINTS, the
  form's 50 items (1-27 red, 28-50 blue) with a CDI (corrected during
  inspection) and an R (repeat) box each, then "OBSERVATIONS AND CORRECTIVE
  ACTIONS": an entry per cited item (its number, '1900' or '19', sometimes
  drawn in two runs; its title, sometimes wrapped or missing; its points)
  and the inspector's paragraphs (what was seen, the rule, what was done),
  a 'TEMP' entry of temperatures, then "Inspection Comments". IN and OUT
  are rectangles, not text, so the cited items come from the entries. A
  report is read only when its entries' points add up to TOTAL POINTS and
  the red ones to RED POINTS (155 of 159 sampled, the rest scans) and its
  date is within `TPC_DATE_SLACK_DAYS` (3) of the listed visit's; else it
  is logged by its reason, never held. One that does not download holds
  its day; a visit whose report the site does not have (or holds a picture
  for) ships nothing. Never read: the person in charge, the inspector, their
  phone and e-mail, and everything from the "Compliance Schedule" page on.
  The points are Washington's, shipped like King, Snohomish and Kitsap
  counties': risk 100 - TOTAL POINTS, `original_score` the points
  (`src/officialScore.js`), red priority and blue core as labels only
  (`SOURCE_TIER_SOURCES`). The department's rating sign (Great / Okay /
  Needs to improve: red points over four routine visits) is not shipped.
  'A Reinspection is Required' (35+ red points) goes to `results` and caps
  nothing. A result that says the place is closed ('FSE IS CLOSED UNTIL
  APPROVED TO REOPEN BY TPCHD', 'FACILITY CLOSED') caps at 65 on any kind
  of visit, unless the report names a fire or building work and no pest or
  sewage (`CCEH_NOT_HEALTH_RE`: a routine visit then ships uncapped, any
  other nothing). Routine inspections ship graded; a reinspection whose
  report cites nothing is the `violations_corrected` follow-up; the first
  pre-opening visit that meets standards within `CCEH_STILL_CLOSED_DAYS`
  of a closure is the `cleared_to_reopen` follow-up (both link the lookup
  page: `FOLLOWUP_DATASET_URLS`, functions/_lib/followups.js,
  `SEARCH_PAGES`); other reinspections and complaint, compliance, change
  of ownership, screening, training and 'Other' visits ship nothing, nor a
  visit still 'Scheduled'. A line is '<item>: <what was seen> Corrective
  action: <the rule and what was done>' plus "Corrected on site." /
  "Repeat violation." from the boxes, so `finding_text()` keeps the rule's
  sentences out of the chips and the text rule; an entry with no words
  ships its title (the pest item 32 in the registered wording, sewage 45
  as 'Wastewater properly disposed'); people become 'staff' and contact
  clauses go (`_achd_words`); temperatures ship as one note that is never
  counted, the inspector's notes as notes without the department's
  standard sentences (`TPC_NOTE_BOILER_RE`). Scope is the permit's program
  (`TPC_SHIP_PROGRAMS`: restaurants by seats, low-risk and no-seat
  establishments, buffets, a restaurant's cocktail lounge, bakeries,
  groceries, meat and fish markets; school kitchens tagged school, the
  highly-susceptible-population kitchens by their kind); mobile units,
  caterers, commissaries, mealsites, food banks, vending, kiosks, camps and
  hotel breakfasts ship nothing; fuel, convenience and liquor stores,
  pharmacies, hotels, stands and hall kitchens go by name
  (`_achd_name_out`), but "Stadium" is a Tacoma neighbourhood (Stadium
  Thriftway, Stadium High School) and the word alone leaves nothing out
  (`TPC_STADIUM_PLACE_RE`). A store's department typed after a dash ('-
  DELI', '- BAR') goes to the visit type ('Routine (Deli)') so the
  departments share the store's id, and notes typed there ('- SIP 2027',
  '- SEASONAL') are cut; '(THE)' moves to the front. The place is the
  permit list's name and address. History from `TPC_HISTORY_START`
  (2025-01-01); every run re-reads `TPC_REREAD_DAYS` (30). No point
  (geocoded), `metro` ''. Tests: `tests/test_tacoma_pierce.py` (rows in
  the PDF reader's shape and pages in the site's markup, made-up places).

- **Thurston County WA types its inspections onto one web page, half of
  them with no town; the county's own address points give each its town,
  ZIP, street spelling and pin.** `fetch_thurston` (`THUR_`, group 'Thurston
  County WA', slugs `thurston` / `olympia` / `thurstoncounty`, Sundays,
  2026-12-24). Logged on 2026-12-03 as stale (newest row 2026-09-30); three
  weeks later the "Food Safety Inspection Lookup" page was current again
  (it says weekly): **a "stale" row is worth one more look before its
  recheck date.** One GET of the page (www.thurstoncountywa.gov; robots.txt
  keeps crawlers out of /admin/, /search/ and the like only): about sixteen
  weeks of inspections, newest first (348 on 2026-12-24), each a bold
  paragraph '<name> - <street>[, <town>]' typed by hand (hyphen, en dash or
  comma; some with 'WA 98597', a unit, a department) over a table: permit
  type, date ('12/22/26', '9/2/2026', a slip like '12/22/826'), red, blue
  and total points, deficiencies ('#21- Proper Cold Holding Temperatures',
  Washington's form items) and inspection notes (the temperatures taken,
  then the inspector's words under each item's '#21', often a
  'Correction:'). A store's departments are rows of one table. The points
  are Washington's and ship like King, Snohomish, Kitsap and Tacoma-Pierce
  counties': risk 100 - total, `original_score` the points
  (`src/officialScore.js`), items 1-27 red (priority), the rest blue (core),
  labels only (`SOURCE_TIER_SOURCES`). The county re-inspects above 45 red
  or 65 total points; on 100 - points a visit over 30 points is an F, as in
  King County. A row whose red and blue points do not add up to its total
  (5 of 350), or whose date does not read, is unread (logged; more than
  `THUR_UNREAD_MAX` of the page raises, as do fewer than `THUR_MIN_ENTRIES`
  tables). A line is 'NN: <the inspector's words for that item>'
  ('Correction:' read as the advice label, 'CDI' as corrected during
  inspection), else the item's title (the pest item in the registered
  wording, sewage as 'Wastewater properly disposed'); the temperatures
  ship as a note that is never counted when items are cited; words under
  an item number the row does not cite, and 'Note:' remarks, ship as
  inspector's notes. A '#' inside a store number ('Costco#64', 'store
  #1503') is not an item. **Towns**: 194 of 348 entries give no town, and
  the id hashes it. TCOMM 911's address points on the county's ArcGIS
  server (`THUR_ADDRESS_LAYER`, no robots.txt) are asked for each house
  number and one word of the street (`_thur_street_word`: a highway's
  number, else the first word that is not a direction or a type; ordinals
  typed apart are joined, 'E Street' is asked whole), twelve addresses a
  query (`_thur_lookup`); the street whose words fit best wins, a typed
  direction decides between 'Capitol Way N' and 'S', a typed town or ZIP
  between two towns (`_thur_place_at`). An entry ships under the layer's
  spelling of its street ('4514 Lacey Blvd SE', no unit), its postal town
  and ZIP and the point (278 of 283 on the first read), so the next typing
  of the place keeps its id; an address the layer does not settle ships
  under its typed street when the entry names a town, else nothing (11
  rows: a typo like 'Colombia St'). No visit type is published: every row
  is an 'Inspection', a department in its type ('Inspection (Deli)'), and
  the worse of two rows of one place, day and department ships. Mobile
  units, caterers, concession stands and 'New FE' rows go by permit type,
  market and event stalls by having no street, fuel, convenience and
  liquor stores, pharmacies and hotels by name (the Indiana rules). The
  record links the page (a search link: `SEARCH_PAGES`). The page is read
  whole every run and rows dated in the window ship, never later than
  `THUR_REREAD_DAYS` (45) ago; the first run ships the whole page; history
  builds from the runs. The audit's allowlist says where a row ends (the
  next bold line: `rows`). First read (2026-12-24): 350 rows, 283
  inspections at 280 places in two minutes, A 187, B 36, C 19, F 41; Lacey
  99, Olympia 95, Tumwater 58, Yelm 18. Tests: `tests/test_thurston.py`
  (markup in the page's shape, made-up places).
