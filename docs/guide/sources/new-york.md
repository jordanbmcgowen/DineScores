# Sources: New York

- **Erie County NY (Buffalo) is HealthSpace's legacy site: one list of
  every facility, a page per facility, a page per inspection; the list's
  date runs ahead of the inspection's page.** `fetch_erie_ny` (`ERNY_`,
  group 'Erie County NY', slugs `erieny` / `buffalo` / `eriecountyny`,
  Sundays, 2026-12-22) reads
  www.healthspace.com/Clients/NewYork/Erie/Erie_Live_Web.nsf/ (no
  robots.txt; answers a cloud container and GitHub's runners; the bare
  `healthspace.com` host has an expired certificate and is never read; New
  York State's dataset leaves the county out). Three Domino views, plain
  GETs with the honest user agent: `Food-ByInspectionDate?OpenView&Count=
  1000&Start=N` (every facility, 4,124 on 2026-12-22, newest "last
  inspection" first: name, street, town; pages overlap by 50
  (`ERNY_PAGE_STEP`) and are read down to the window's start; a whole list
  under `ERNY_MIN_LIST` raises), `Food-FacilityHistory?...RestrictToCategory=
  <32 hex>` (name, 'street, Town', type, the ZIP from the map link; the
  phone is never read; every inspection with its type, date and 'N
  critical & N non-critical') and `Food-InspectionDetails?...` (the
  official record: each cited Part 14 section with the department's
  description, a red Critical / Repeat mark, 'Corrected During Inspection',
  the inspector's words and, in green, what was done). The list's date can
  be weeks ahead of the inspection's page (73 of the 80 newest-dated
  facilities on 2026-12-22 showed no visit since December 2025): it is never
  earlier than the newest posted visit (228 of 228 sampled), so it chooses
  which facilities to open, and every run re-reads `ERNY_REREAD_DAYS` (60)
  so a report posted late is still in a window. No score is published: a
  red Critical line is priority, any other core, each section once at its
  most severe (`_erny_section` folds '14-1.110(b .)' and '14-1.44
  (critical)'), 100 - 5P - C, New York State's own dataset's rule
  (`SOURCE_TIER_SCORE_SOURCES`). The permit and insurance-placard sections
  (14-1.190, 14-1.191) ship as notes that never count, as Suffolk County's
  permit items do. A report is read only when its critical lines reach the
  history's critical count and its lines the total (more lines ship: a 0
  & 0 routine visit can list a line corrected on the spot); else dropped
  and held. A clean visit's page has no violations table. Routine
  inspections ship graded; a Re-inspection that the history counts 0 & 0
  is the `violations_corrected` follow-up (it links the search page,
  `ERNY_PAGE`, in `FOLLOWUP_DATASET_URLS`, functions/_lib/followups.js and
  `SEARCH_PAGES`); other re-inspections and complaint visits ship nothing.
  A line is '<section> <description>: <the inspector's words>' plus
  "Corrected on site." / "Repeat violation." and 'Corrective action: <what
  was done>' (contacts and people out, `_achd_words`); the pest section
  (14-1.160) ships its description as 'Pests and animals' (or the registered
  pest wording with no words), a description naming sewage as 'Wastewater
  properly disposed', any other naming pests ('insect-proof and
  rodent-proof containers') is left out, so only the inspector's words reach
  the text rule. Types: Food Service Establishment and College Food Service
  ship, School K-12 Food Service tagged school, State Office for the Aging
  sites tagged senior, church and fraternal kitchens only when the name names
  a kind; mobile units, carts, caterers, commissaries and soup kitchens
  ('Nutrition for the Indigent') ship nothing; stands, fire halls, pantries
  and the Indiana name rules (`_achd_name_out`) by name. `metro` 'Buffalo',
  no point (geocoded). Live read (2026-09-01 to 12-22): 2,167 facilities
  opened, 1,666 records none unread, by score A 1,274, B 81, C 11, F 1,
  about 30 more with a recorded pest line, 299 corrected follow-ups, 319
  school kitchen visits. **The site's load balancer answers HTTP 405
  (sometimes 429) to a GitHub runner past about 100 pages in five minutes**
  (an AWS rate rule): four history loads on 2026-12-23 stopped after 70 to
  160 records at two or three workers, and at one request a second each
  five-minute pause bought about 110 pages before the next 405, while the
  same pages read normally from a cloud container. It is read by one worker
  3.5 s apart (`ERNY_WORKERS` 1, `ERNY_DELAY` 3.5, about 80 pages in five
  minutes), and a 405 or 429 is a request to slow down: every worker waits
  `ERNY_RATE_PAUSE` (300 s) and asks again, at most `ERNY_RATE_PAUSES` (12)
  times a run, never past the fetch deadline; a 401 or 403 stops the run as
  'blocked'. Never add workers or route it through the relay to go faster.
  At that pace a weekly run is about two hours; a history load (about 9,000
  pages) is split with `refresh-data.yml`'s `facility_slice` input ('k/n',
  `FACILITY_SLICE`, `_facility_slice`: every n-th facility from the k-th;
  Tacoma-Pierce County's and Solano County's readers take it too), the
  slices run one after another in one lane. The outage note names the
  errors it met and the pauses taken. Tests: `tests/test_erie_ny.py`.

- **New York State is read from the state's FULL inspection file, one row
  per cited item** (since 2026-12-27). `fetch_nys` (group 'NY State', slugs
  `nys` / `newyorkstate`, Sundays) reads `health.data.ny.gov` `2hcc-shji`
  ("Food Service Establishment Inspections Beginning 2005"): a row per
  cited item (`violation_item`, `violation_description`, `critical_violation`
  'Critical Violation' / 'Not Critical Violation'), one 'None' row for a
  clean visit, each row repeating the visit's totals, comments and place.
  Until then it read `cnih-y5dw` ("Last Inspection", one row per active
  permit, its newest visit): 18,485 operations with a 2026 visit against
  31,907 in the full file (Nassau 870 vs 3,289, Westchester 905 vs 3,059,
  Albany 406 vs 1,293, Dutchess 368 vs 1,284), and no history. Every one of
  the last-inspection file's 1,721 visits since 2026-11-15 was in the full
  file with the same operation id, day, name, address, municipality, ZIP and
  totals, and the same lines item for item (`_nys_text_items` reads the old
  text; checked 2026-12-27), so restaurant ids and source ids
  (`nys_<operation>_<day>`) did not change. Rows group by operation and day
  (`_nys_group`); a second visit of the same day (an 'Inspection' and a
  'Re-Inspection', about one day in 3,000) is its own record, its type in
  the source id. Scored as before on the official totals, 100 - 5 x
  critical - non-critical; items sorted by number, each line once. Rows are
  read newest first (`date_of_inspection DESC, :id`); a cap that cuts the
  oldest day drops that day. A first load with no since date reads from
  `NYS_HISTORY_START` (2025-01-01); a history chunk takes `until_date`
  (`NYS_UNTIL_DATE` / `BACKFILL_UNTIL_DATE`) and is uncapped. Most newly seen
  permits have no coordinates in the file (74 of 1,130 new visits from Nov
  15 to Dec 27): the weekly run geocodes them, a backfill chunk leaves them
  to the geocode backlog. Records link the visit's rows
  (`?nys_health_operation_id=...&date_of_inspection=...`). Suffolk and Erie
  counties and New York City are in neither file (their own sources).
  Tests: `tests/test_nys_full.py` (rows in the file's shape, made-up places).

- **Suffolk County NY posts one table of cited violations a year; a
  weekly run never loads one, and a place ships for good under its first
  spelling.** `fetch_suffolk` (`SFK_`, group 'Suffolk County NY', slugs
  `suffolk` / `suffolkny` / `longisland`, Sundays, 2026-12-13). New York
  State's dataset leaves Suffolk out (the county runs its own program; the
  stored 'Hempstead' and 'Oyster Bay' places are Nassau's) and the county's
  lookup page answers a Cloudflare challenge, which is never worked around.
  What is read is Suffolk County GIS's open data on ArcGIS Online
  (`SFK_SERVICES_URL`): one "Restaurant Violations" service a year, posted
  between late January and April for the year before, so the newest
  inspection is up to sixteen months old and the group is STALE on every
  report with a note saying why. The services are found by listing the
  organisation's services (`SFK_SERVICE_RE`; the county spells them five
  ways), never by a stored name; every layer and table of a service is read
  (2025: a point layer and a 'Review' table of 188 more rows); a year
  missing between `SFK_FIRST_YEAR` (2024) and the newest, two services for
  one year, a table under `SFK_MIN_ROWS` (10,000), a missing field or a
  short read raises. 2023's table carries owners' mailing addresses and is
  not read. A row is one section of the county Sanitary Code cited on one
  visit: facility id, name, address, hamlet, ZIP, the visit's timestamp (a
  UTC instant with a time of day: the visit's day is its Eastern date,
  `_us_eastern_date`), the section and a text of two parts,
  '<section> - <the rule's own sentence>' on the first line and then the
  inspector's words (2024 breaks lines with a lone \r, 2025 with \n). The
  rule's sentence never ships (760-1356's names every pest); more than
  `SFK_HEAD_UNREAD_MIN` (25) rows and 2% of a read whose text does not start
  that way means the layout changed and raises. **Only visits that cited
  something are published**: no clean visit, no score, no visit type, no
  closure, so a place's grade is built from its visits with a citation and a
  clean visit between them is never seen (Boulder County's shape). A
  Facility ID is one site, and the county re-types its name and address
  from year to year (114 ids carry more than one address, 330 more than
  one name), so a facility's rows are put in time order and its names
  grouped into tenancies (`_sfk_same_business`: the same letters, one name
  the start of the other, or half of the shorter name's own words found in
  the longer; a lone shared word only when both names lead with it); a
  tenancy ships for good under the name, address, hamlet and ZIP of its
  FIRST row from 2024 on, so a later table that types it another way moves
  no id, and a new business at the site is a place of its own. Graded on
  the county's own inspection form, which is close to the 2017 FDA form:
  each section belongs to a county form item (`SFK_ITEM_SECTIONS`, 162
  sections; an inspector's own item code before their words, '12E:',
  wins), each county item to an FDA form item (`SFK_FDA`; a thermometer,
  label or in-use utensil cited under the item it was found with goes to
  its own, `SFK_SECTION_FDA`), and the FDA item's usual tier is the line's
  (`CO_ITEM_TIERS`, `FDA_FORM_EXTRA_TIERS`, `SFK_FDA_TIER`; plumbing core
  unless the section or the words name backflow; the sanitizer's strength
  and chemical labels priority foundation, `SFK_SECTION_TIER`). Each form
  item counts once at its most severe line, 100 - 5P - 2PF - C
  (`SOURCE_TIER_SOURCES`, never re-tiered). The state's allergy notice and
  the county's allergen poster and latex glove laws are core items
  (`SFK_CORE_LAW_RE`). What is not food safety ships as a note that is
  never counted (`NOTE_TIER_ON_CITED`) and never scores (owner to confirm):
  the form's permit and posting items, 53 on (seats over the permit's
  number, insurance papers, a certificate or choking poster not on
  display; 8,700 rows, and scored as core they made 127 more visits an F),
  and straws, smoking, fees and the other county and state laws, like
  Philadelphia's ordinance items. A visit that cited only those ships at
  100 with its notes (44 in two years). A line is the inspector's words: a
  'CORRECTIVE ACTION' paragraph joins the one before, list numbers and
  '***' lines go, the closing sentence that gives the office's phone or
  e-mail is dropped; a section with no words ships its form item's plain
  title (the pest item in the wording `CITED_PEST_ITEM_TITLES` registers).
  The inspectors' stock clause for a propped door or a gap ("ALLOWING THE
  POTENTIAL ENTRY OF VERMIN") names a route, not a pest seen, and the text
  rule read 14 such paragraphs as an F: inside entry, harbourage and food
  source clauses VERMIN ships as PESTS (`_sfk_route_pests`), which the same
  inspectors write there too; nothing else is reworded, so recorded
  droppings and roaches reach the text rule. Schools, child care, hospital
  and senior nutrition kitchens ship tagged; food trucks, carts, concession
  stands, gyms and cinemas with no food word and the like go by name
  (`SFK_EXCLUDED_NAME_RE`). The pin is the 2025 layer's point inside
  `SFK_BOX`, else geocoded; `metro` is ''. The record link is an ArcGIS
  query page of the visit's own rows. **A weekly run never loads a table**:
  a year is about 54,000 lines nobody has read, and shipped in a Sunday run
  it would spend that run's Jev budget and leave most of its own lines to
  the regex. A weekly run reads only the tables' metadata (nine requests):
  a table with no recorded signature (edit date and row count, kept under
  `tables` in the source's freshness entry) is reported as an error that
  names the manual run which loads it (`refresh-data.yml` by hand,
  `cities=suffolk`, `since_date=<year>-01-01`, `until_date=<year>-12-31`);
  a loaded table whose signature moved has every visit with a row in it
  shipped again (their lines are in the Jev cache). A run with an
  until_date, a since_date well before the recorded latest
  (`SFK_LOOKBACK_SLACK_DAYS`) or a record limit reads every table, ships
  the visits in its window and records the signature of each table it
  covered whole (never on a limit or kinds-only run). So each spring the
  refresh goes red once for the new year's table: load it by hand, one
  dispatch. The audit: the allowlist's `fields` entry for `suffolk` drops
  the rule's sentence, and its `dates` entry makes a row a record's only
  on that record's Eastern day (a facility's other visits are in the same
  captured page). The scheduled audit's window ends at the source's newest
  inspection, so it reads the last days of the newest table; before the
  first load a branch audit needs the `days` input at about 400 to reach
  them. Two-year read (2026-12-12, 107,843 rows and the Review table):
  8,571 inspections at 4,979 places, 131 hamlets, every score reproduced
  by a second implementation; median score 82; by place, on the regex
  alone, A 29%, B 26%, C 26%, F 18.5% (its inspectors write a median of
  thirteen lines a visit and clean visits are not published); 677 school
  kitchen visits; 7,523 visits pinned from the layer. Because clean
  visits are never published, the card, the restaurant page and `/api/v1`
  (`source_note`) say so on every Suffolk place (owner, 2026-12-14;
  `src/sourceNotes.js`, keyed by source label, `node
  tests/test_source_notes.mjs`): add a department there when how it
  publishes changes how its grades read. Tests:
  `tests/test_suffolk.py` (an in-memory ArcGIS organisation, made-up
  places).

- **New York's stores come from the Department of Agriculture and Markets'
  file, and the owner's column is never read.** `fetch_ny_agmarkets`
  (`NYAM_`, group 'New York Agriculture & Markets', source 'New York State
  Department of Agriculture and Markets', slugs `nyagmarkets` / `nyam` /
  `nystores`, Sundays, 2026-12-28). Found by a sweep of the open-data
  catalog (`api.us.socrata.com/api/catalog/v1`, 14 phrases, 199 datasets:
  the other current ones were already read; New York City's school
  cafeterias were built the same day, below). data.ny.gov
  d6dy-3h7r, "Food Safety Inspections - Current Ratings": one row per cited
  item of an inspection, the last 24 months, replaced about quarterly (the
  newest visit can be two months old: `_note_source_lag`). The state's
  letter is A no critical deficiency, B critical ones all corrected during
  the inspection, C one not corrected. **An A lists nothing** (its general
  deficiencies are not published), so it ships as a letter alone at 95; a B
  or a C lists every item: 01 to 08 are the form's critical deficiencies
  (priority), 09 to 16 its general ones (core), each item once, 100 - 5 a
  critical - 1 a general, capped by the letter as Mississippi's same scale
  is (B 89, C 79). Tiers are the form's and fixed (`SOURCE_TIER_SOURCES`),
  the score is the reader's (`SOURCE_TIER_SCORE_SOURCES`). The pest, sewage
  and closure rules read the words as everywhere: item 04F is fresh rodent
  droppings, the file's most cited critical item, and an F. First read:
  35,361 inspections at 19,265 stores (A 25,265, B 3,741, C 6,355), about
  5,100 of them an F by the sitewide rules. Only a store that prepares food
  ships: type letters A with B or C (a deli, kitchen or meat room), or a
  bakery that is no wholesale plant or warehouse (as Florida's FDACS stores);
  a plain store (a pharmacy, a dollar store), warehouses, plants, vehicles
  and slaughterhouses ship nothing. **`owner_name` is often a person's and
  is never asked for: every query names its columns, and a test checks
  it.** The words were read for staff names before the first load (99,976
  distinct texts: the sitewide scrub changed 46, all brand names; the
  department writes "management" and "food worker"), so the source is not
  in `STRICT_NAME_SOURCES`. The state cuts `trade_name` at 23 characters;
  `data/nyam_trade_names.json` completes 1,942 of them from the
  department's licence list (9a8c-vfzj, same ZIP and street number, a full
  name the cut one begins) and is FROZEN: the id hashes the shown name, so
  the reader never asks the licence list (a store that entered it later
  would be renamed and become a second place). Add a key only for a store
  with no stored record. New York City's five counties ship under the city
  'New York' (as `nyc` does); a point more than three streets share is a
  ZIP or town centre and ships as no point. A history chunk (a run with an
  until date) reads exactly its days; a weekly run reaches back 120 days.
  A supermarket cafe the health department also inspects can sit in both
  `nys` and here under two ids (the health file's town is the
  municipality, this file's the post office). Tests: `python3 -m unittest
  tests.test_ny_agmarkets`.

- **New York City's school cafeterias are their own file, graded as the
  city's restaurants are.** `fetch_nyc_schools` (`NYCS_`, group 'NYC school
  cafeterias', source 'NYC Health Department (school cafeterias)', slugs
  `nycschools` / `nycschoolcafeterias` / `nycs`, Sundays, 2026-12-28; the
  lead the open-data catalog sweep logged). data.cityofnewyork.us 5ery-qagt,
  refreshed daily, the last three years: one row per cited item of an
  inspection, or one row with no item for an inspection that cited nothing
  (a third of them: a clean 100). The restaurant file `nyc` reads holds none
  of these places (60 ids asked for there, 0 found). No score and no letter
  are published, so the score is the lines': 100 - 5P - 2PF - C. A line's
  tier starts from the department's Level: C, CH and CP (critical) are never
  below priority foundation, as the restaurant file's critical flag is read;
  G (general) and AV / NV / TV (administrative: a permit not posted, a
  nutrition label) are core whatever a keyword says (the keyword reader
  makes a priority item of a wash-hands sign). The findings reader may move
  a critical line between priority and priority foundation and nothing else
  (`BOUNDED_TIER_SOURCES`), and the score follows
  (`SCORE_FROM_TIERS_SOURCES`). The lines are the code's standard sentences
  (77 distinct, the restaurant file's own), so the pest rule reads them as
  it does there: "Evidence of mice or live mice" is an F. First read: 11,582
  inspections at 2,285 cafeterias, 99% with a point; by each cafeteria's
  latest inspection about A 86%, B 2%, F 12%. **`permittee` is the permit
  holder's name, often a person's, and is never asked for: every query
  names its columns, and a test checks it.** Ships as kind 'school' under
  the city 'New York'; a point of 0, 0 or outside the city ships as no
  point. No inspection type is published, so nothing is a follow-up. The
  restaurant reader keeps a general line the keywords call priority at
  priority foundation (it stores no level); bringing it in step with this
  reader would change how an existing source scores and is the owner's
  call. Tests: `python3 -m unittest tests.test_nyc_schools`.
