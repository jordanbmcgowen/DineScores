# Sources: Austin, San Antonio, Central and West Texas

Bell County (Killeen, Temple) is in `texas-gulf-east.md` (one note with
Victoria County). Lubbock is Hedgerow (`../vendor-sites.md`); Amarillo and
South Plains are MyHealthDepartment tenants (`../myhealthdepartment.md`).

- **Williamson County reads the district's Quickbase export; the zip's
  permit table keeps every place on its record** (2026-12-27). The zip on
  Google Cloud Storage froze on 2026-11-23 (newest row 2026-11-20); the
  Inspection Scores page now embeds a Quickbase app whose "WCCHD Public
  Inspections" table exports a CSV to anyone (`WM_CSV_URL`, three
  cookie-setting redirects; 3,068 visits from 2024-12-26 to 2026-12-22 on
  2026-12-27). `_wm_export_rows` turns each row into the zip's
  inspections.csv row and the rest of the reader is unchanged, so the
  grading is too (the score, 100 minus the demerits, which the export
  checks against its own column; an Imminent Health Hazard is capped to F).
  Against the frozen zip on the 2,857 permit-days both hold: the same
  number of visits each day and, on the 2,852 with one, the same score; Passed, Failure (Unsatisfactory), Imminent Health Hazard and
  Compliance read Pass, Fail, IHH and Pass (the zip's word on all ten
  Compliance visits); Compliance Inspection is the follow-up, every routine
  type (' (OLD)' marks visits moved from the old system) Routine. **The
  export spells a quarter of the places differently** ('115 SUNDANCE PKWY
  340 ROUND ROCK TX 78681', '(OUT OF BUSINESS)' and '(CHOW)' after names),
  and a restaurant's id hashes the spelling, so a permit the zip shipped
  takes its stored spelling from `data/williamson_permits.json`
  (`scripts/williamson_permit_table.py`: the 2,040 food permits the frozen
  zip held inspections for, as its businesses.csv spelled them, and 17 it no
  longer listed as `d1_seed_2026-11-03_williamson` stored them); a missing
  or short table stops the run. Two permits the export renumbered keep the
  zip's number (`WM_PERMIT_RENUMBERED`). Any other permit has no record yet
  and is placed from the export: the name less the district's notes
  (`WM_STATUS_NOTE_RE`), the street cut at the last known town (`WM_TOWNS`
  and the table's); most of them unplaceable means the column changed and
  the run raises. Measured with the old reader on the frozen zip and the new
  one on the live export: all 2,326 shared visits carry the same source id,
  restaurant id and score; two results the department has since changed
  from Pass to Failure (at 100, so their grade stays A), one visit the
  export moved from 2026-01-13 to 2025-10-24 (2023-453-FFE: the old date
  stays in D1), and 135 visits the zip never held ship. Between the
  2026-10-29 and 2026-11-23 copies of the zip the district respelled 44
  permits, most by a note after the name ('Donut Crown (Out of Business)'),
  so a zip-reader run in between may have filed those places' recent visits
  under a second record; `merge-duplicates.yml` is the place to fold them.
  Tests: `python3 -m unittest tests.test_williamson`.

- **Austin's addresses carry the state and ZIP since about December 2026;
  the id is the street and town without them.** The dataset (`ecmv-9xxi`, a
  rolling three years: 19,991 visits at 6,432 facilities on 2026-12-18) was
  republished with every address written '<street> <Town>, TX <zip>'
  ('... Manor,  78653' with no state), old rows too. `fetch_austin` read the
  town only off the end, so the whole string was hashed as the street and
  every place inspected since filed under a second id with one visit: 1,270
  of 7,464 stored places, and Austin's pages held about one visit each where
  the city lists three. `_austin_address` cuts the tail
  (`AUSTIN_ADDR_TAIL_RE`) before reading the town, which reproduces the 6,030
  ids stored before the change. The dataset's own point ships when it lies
  in `AUSTIN_BOX` (`_austin_point`; 19,376 of 19,941 rows), else the Census
  geocoder places the record as before. Tests: `tests/test_austin.py`.

- **Austin is read from the department's portal since 2026-12-24; the open
  dataset's reader is off the weekly list, and its score-only copy of a
  visit is replaced, never kept beside the portal's.** The dataset
  (`fetch_austin`, slug `austin`, source label 'Austin Open Data') carries a
  score per visit and no finding and runs about six weeks late. Austin
  Public Health posts the same visits on the MyHealthDepartment portal
  within days, with every cited item (tenant `aph`, slug `austinportal`,
  Sundays in 'MHD metros', source label 'Austin-Travis County Health Dept',
  `metro` ''). Measured on 47 sampled visits (`mhd_find` by ZIP): 43
  reproduce a stored restaurant id, 4 are places not stored yet, and all 40
  that fall on a stored day carry the stored score. Program 'Food' and the
  '2017 FDA Food Inspection' form only (mobile vendor permits, pools,
  pre-opening, wholesale and central preparation visits are other forms);
  Routine and Follow-Up visits; the department's 0-100 score ships as it is
  and is never recomputed (a published 0 is "not scored", as on every
  0-100 tenant). **The place**: `'place_rewrite': 'austin'` (`_aph_place`)
  gives a row the old reader's name (`_dfw_hole_title`), street
  (`.title()`) and town (`AUSTIN_AREA_CITIES`), and where the row's key
  (`_kkm_key`) is a stored place's, that place's spelling from
  `data/austin_places.json` (5,844 places; a missing table or one under
  `APH_PLACES_MIN` stops the tenant). `scripts/place_table.py --source
  '<old label>' --state XX --export <export-d1.yml artifact> --out <file>
  --write` builds such a table for any source that moves (Kankakee's too):
  ids from the export, addresses from the site's own API, a place kept only
  when its spelling reproduces its id. **The visit**: a record of a config
  with `'supersedes': 'atx_'` carries `supersedes_source_id`, and
  `write_d1_sql` then deletes, after the inspection upsert, the stored row
  of the SAME restaurant and day whose source_id starts with that prefix
  (`_d1_supersede_sql`, through the restaurant index, idempotent): the
  visit stays, under the portal's report, with its findings. Never run
  `austin` and `austinportal` in the same period: the dataset's rows would
  come back as second copies. A history chunk of such a tenant (an
  `until_date`) reads known days again (`_drop_known` is off for it: the
  known copy is the one to replace); a weekly run skips them as usual. A
  place the portal spells differently from the dataset gets a record of its
  own; the weekly merge folds the pair into the portal's record once the two
  share a visit (`SUCCESSORS` in `scripts/duplicate_places.py`, the "One
  restaurant, one record" invariant), so an older chunk's new pairs fold the
  next Saturday.
  **The lines**: 'NN: <Food Code or 25 TAC 228 section> <the department's
  sentence for the citation, the inspector's words written into it or
  after it> Corrective Actions: [CORRECTIVE ACTION] <the standard
  correction, or what was done>'. A line ships whole but for the bracketed
  tag (`_aph_line`; `finding_text()` already keeps advice out of the chips
  and the text rule). Six standard wordings that name sewage or list every
  pest and report neither are reworded (`APH_REWORDS`: "Observed sewage
  that was not conveyed to the point of disposal and sewage system was not
  constructed ..." is printed under a leaking hand sink and ships as waste
  water, as do its short form, cut at "the point of disposal", and
  5-402.13's other sentence, "Observed sewage that was not disposed through
  an approved facility"; "a direct connection between the sewage system and
  a drain"; the advice "to dispose of sewage properly"; 6-501.112's "dead or
  trapped birds, insects, rodents or other pests"), so only an inspector's
  own words can read as sewage or a rodent. The last two sewage wordings
  shipped as printed until 2026-12-25: the regex never fired on them, but
  Jev read them as sewage seen, and twelve places held an F for a leak under
  a sink (found by sampling the F's of the first history loads: 12 of 143). A third
  shape turned up when the rest of the year loaded (2026-12-26, three more
  false F's): some inspectors' copy of the sentence reads "sewage/leaking
  dirty water", "sewage or leaking dirty water" or "sewage / dirty water"
  and is printed over a leak under a sink; the slash form ships as
  "(leaking) dirty water", and the sentence's second half ("and sewage
  system was not constructed ...") as "as the law requires" wherever it
  follows typed-in words.
  **After a first load of a source with stock sentences, sample its F's and
  read the line that made each.** Stored rows were healed with
  `scripts/aph_sewage_heal.py` on a history export of the source
  (`data/d1_seed_2026-12-25_aph_sewage_sentences.sql.gz`: 26 inspections
  reworded, 20 rows lose the "Sewage backup/issue" summary, 12 grades F to A
  or B; guarded on id, date and `updated_at`). **The page's "Additional
  Comments" ship as inspector's notes** (2026-12-25, the owner's rule of
  2026-12-09; `'notes': 'aph'`, `_aph_notes`, `MHD_NOTE_READERS`): the
  inspector's own account of the visit, one note a paragraph. The raw
  comments name the certified food manager, the legal coordinator and the
  inspector with their phone numbers, so a sentence never ships when it
  holds a phone number, an e-mail address (the portal hides them behind a
  protection link, read as `MHD_EMAIL_TOKEN`) or a link, may name someone
  (Wyoming's word-list filter `_wda_named`; `APH_NOTE_ABBREV` are the
  department's own abbreviations: CFM, TPHC, SIPPO; the city, the county
  and the department by name are not people, `APH_NOTE_PLACE_RE`: "City of
  Austin", "Austin Public Health", "Travis County", while a bare 'Austin'
  is still read as a possible first name), or is the department's
  standard sentence about fees, payment, a certificate's number or expiry,
  the closure sign, a signature or whom to ask (`APH_NOTE_DROP_RE`). What
  the place is told to do ("Eliminate presence of pests (German roaches)",
  "Please ensure the cooler holds 41F") goes after 'Corrective action:', so
  the text rule and the chips read what was seen and the instruction still
  shows; a sentence is never split before a bare number ('by Dec. 16').
  Notes are kept on the record as `_mhd_notes` and join its lines at the
  end of `_fetch_mhd_jurisdiction_api`, after every filter that reads cited
  lines: a visit the department left unscored that cites nothing is still
  left out, note or not, and the counts exclude notes. **A permit suspended
  in the comments is the department's closure** (`'comment_closure':
  'aph'`, `_aph_closed`, `MHD_COMMENT_CLOSURES`; the settled closure rule):
  "Permit suspended for 3rd failure (score below 70) within 36 months.
  Cease all operations ..." is written nowhere else, so a visit whose raw
  comments say, in the present, that the permit is suspended or operations
  must stop is capped at 65 with `results` 'Closed' (`APH_CLOSED_RE`); a
  warning of what may happen, a condition ("if", "failure to") or a lifted
  suspension is not one (`APH_NOT_CLOSED_RE`), nor a closure for a fire or
  building work with no pest or sewage in the comments. **The order must
  stop the place, not one thing in it** (2026-12-26: five of the first seven
  comment closures were false and stood as F's for half a day at places the
  department scored 75 to 93): "Establishment must cease using the walk-in
  cooler until it has been repaired", "must cease reduced oxygen packaging
  of Swordfish", "must cease using unpasteurized eggs", "must cease food
  preparation due to no kitchen facilities" (a hotel's self-service
  breakfast) and "Establishment was closed for service but prepping during
  time of inspection" are not closures. "Must cease" counts only with
  operations, operating or service after it, "must close" only as an order
  of its own, "is / was closed" only by someone, due to something or until
  it is approved, cleared or re-inspected. **After any load that turns a
  closure rule on, list the visits it closed (stored `results` 'Closed')
  and read each beside the department's score.** Only a tenant with
  a reader ships its comments (Austin alone so far): every other
  MyHealthDepartment tenant's "Additional Comments" are still read for the
  reopening verdict only. To add a tenant, sample its comments first (the
  audit's packets carry them) and write its own drop list. Tiers only label a line
  (`'tiers': 'aph-form'`: West Virginia's reader, the form's lettered item
  '1a' read as item 1). `src/detailsRequest.js` keeps its 'Austin Open
  Data' entry until the stored places have been read again from the portal
  (history chunks in the shared lane, newest months first). Tests:
  `tests/test_austin_portal.py`, `tests/test_aph_sewage_heal.py`.

- **San Antonio since 2026-11-16 is read from the city's weekly
  spreadsheets and the report PDF each row links; the city's new search
  page hides the low scores and is not read.** Metro Health left its Tyler
  portal on 2026-11-16 (`SA_PLATFORM_MOVED`) and San Antonio shipped
  nothing for six weeks. `fetch_san_antonio` now splits its window: days
  before the move go to the old portal's reader (`_sa_fetch_portal`, the
  next invariant), days from it on to `_samh_fetch` (`SAMH_`, same group
  `sanantonio` and source label 'San Antonio Metro Health', Sundays,
  2026-12-24). The city publishes two things. Its new search page
  (webapp1.sanantonio.gov/FoodEstablishmentInspections) answers by name,
  street or ZIP, five places a page; on 2026-12-24 it showed NO inspection
  for places whose newest visit scored 76, 80 and 81 (one of them closed by
  order of Metro Health) while showing the 94s and 100s, and printed each
  comment up to seven times: never read it for grades. The record is the
  weekly "Restaurant Reports" on sa.gov (the department's Food
  Establishment Inspections Reports page, two addresses in `SAMH_PAGES`;
  sa.gov's robots.txt allows the page and the files): one spreadsheet a
  week ('.../fe/<year>/<MMDD>-<MMDD>.xlsx', posted two to three weeks
  later), a row per inspection with the establishment, 'street[, unit] San
  Antonio, TX zip', the date and time, the council district, the total
  score and a hyperlink to the report
  (accelainterface.sanantonio.gov/wsEHMediaRpt/api/InspRpt/{id}: a PDF with
  no session, no robots.txt on the host; it is the official record link and
  the `source_id`, 'sa_<id>'). `_samh_sheet` reads the cells and the
  links (`xl/worksheets/_rels`). The report is the Texas 47-item form, read
  by position (`_samh_report`): the header (date, permit, establishment
  type, the purpose's X, TOTAL/SCORE, name, street, ZIP; the contact /
  owner, the phone and the signatures are never read) and the grid, where
  every item carries an X under OUT, IN, NO or NA (and COS, R). **The marks
  sit on the form's table rows, which pair a left-half item with a
  right-half one, so a mark is not level with a one-line item's text**: a
  mark belongs to the item, of its half, whose first line is the nearest at
  or above it (`_samh_grid`, `SAMH_ROW_REACH`). From page 2: the
  temperature table, the inspector's remarks, then a block per item written
  up (its number in the margin, the words, the rule cited: a line that
  opens with a section number, `SAMH_CITE_RE`, and all after it never
  ship). A report is read only when all 47 items carry exactly one status
  and the items marked OUT, at the form's weights, add up to 100 less the
  score, which must be the spreadsheet's, as must the date when the form
  prints one (the Date box is sometimes empty). A report that downloads
  and does not read that way ships the city's score with no line (the
  spreadsheet states it; counted in the log; `SAMH_UNREAD_ERROR_MIN` that
  are most of a run raise); one that does not download holds its day;
  `SAMH_OUTAGE_MIN` in a row stop the pass. The score is the city's
  (`SOURCE_TIER_SOURCES`), an item's weight its line's tier. A line is 'NN:
  <the inspector's words>' with "Corrected on site." / "Repeat violation."
  from the grid; a short line ends its sentence, as does a line before one
  that opens OBSERVED or ENSURE (`_samh_join`: inspectors type a line a
  sentence, often without a full stop); the first instruction among the
  words goes after 'Corrective action:' (`_samh_words`), so the chips and
  the text rule read what was seen; an item marked OUT with no words ships
  its title (`_acr_line`: pest and sewage in the registered wording). Most
  inspectors type in capitals, where the mixed-case name filters see
  nothing: `_samh_unname` takes out a word the plain-words list does not
  know beside a role ('MANAGER <NAME>'), after 'SPOKE WITH' / 'EDUCATED' or
  before 'STATED' (`_smc_unname` is not used: it read 'Manager
  Certification' as a name). Words under an item not marked OUT, the
  remarks without the city's fee, placard, posting and contact sentences
  (`SAMH_REMARK_DROP_RE`, then Wyoming's name filter) and the temperatures
  ship as inspector's notes. Remarks that say the place "is closed by
  order of Metro Health", "is being closed due to ..." or its licence or
  permit "is suspended" cap the visit at 65 ('Closed': `SAMH_CLOSED_RE`;
  never "may result in ... closure", nor "was closed to the general public
  at time of inspection", a place found shut for the day, which the first
  trial read as a closure), unless they name only a fire or building work.
  Routine inspections ship; another purpose ships nothing and is counted
  by name; the city's letter grade and placard boxes are not shipped (an
  87 printed A beside an 88 printed B). Types: warehouses, wholesalers,
  manufacturers, caterers and commissaries ship nothing
  (`SAMH_SKIP_TYPE_RE`), a church kitchen only when its name names a kind;
  nursing home, hospital and school kitchens ship tagged
  (`SAMH_TYPE_KINDS`, else by name). A report that reads as a broken form
  is downloaded once more before it is called unread (one of 409 in the
  trial read whole on a second copy).
  **The id must stay the old portal's**: the name through
  `_dfw_hole_title`, the street WITHOUT its unit (the old portal printed
  '12656 WEST AV' where the new files print '12656 WEST AV, #B'; 53 of 57
  sampled rows reproduce a stored id that way, the rest are new places or
  moved suites) and the city 'San Antonio' whatever the postal town
  (`_samh_place`). A run opens the page, every spreadsheet whose week ended
  within `SAMH_FILE_REACH_DAYS` (70) and the reports of rows dated in its
  window, plus every row of a spreadsheet it has not read before or whose
  row count changed (the freshness entry's `files`: {week's first day: row
  count}, written only by a complete run). Trial over everything posted
  (2026-12-24: three spreadsheets, 409 reports from 2026-11-16 to 12-04,
  four and a half minutes): all read; A 383, B 22, C 1, two closures (a
  sewage backup, a kitchen with no working dish sink). Tests:
  `tests/test_san_antonio_reports.py` (rows in the PDF reader's shape, a
  workbook built in the test, made-up places and people).

- **San Antonio's old portal stops at Metro Health's platform move, and a
  failed search day no longer costs the run.** `_sa_fetch_portal` (Tyler
  `sanantonio-tx.healthinspections.us`) searches one day at a time (about 18
  s a day), then reads one facility page per facility listed (2 workers,
  about 1,600 an hour). Metro Health moved to a new platform on 2026-11-16
  (`SA_PLATFORM_MOVED`): the portal lists nothing dated from then, and
  `fetch_san_antonio` sends it only the days before the move.
  On 2026-12-12 a backfill from 2025-09-01 listed 11,101 facilities over
  362 days, then one day's search failed and the whole run shipped nothing;
  now a failed day is tried once more after `SA_RETRY_PAUSE` in a fresh
  session, and a second failure ends the search there: the days before ship,
  nothing from that day on (the next window starts there) and the group goes
  red. Backfill in chunks of about four months (`until_date`) so the search
  and the facility pages fit one run's fetch deadline.

- **Waco: a FAILED inspection is an F** (`WAC_FAILED_RISK_CAP` 65; owner
  decision 2026-11-23). The layer carries a demerit total and a status, no
  items. FAILED is the district's verdict that a re-inspection is required
  (items or an imminent hazard not corrected on the spot, repeat violations,
  or more than 30 demerits), which the total does not carry: scored on
  demerits alone not one Waco restaurant was an F while 21% of inspections
  failed. `-INACTIVE` names (closed permits), mobile units and dated events
  are skipped; the layer's OBJECTIDs are renumbered on reload and are never
  an id.

- **El Paso and Waco publish a score and nothing else**, and neither holds
  freshness: each reads its whole window or raises, and re-reads a margin
  every week (35 and 60 days). El Paso's form sits behind Cloudflare: a
  challenge or a 401/403 reports the group `blocked` (never zero rows), and
  a window with too few rows or a changed table header is an `error`. Its
  `toDate` is exclusive. If GitHub's runners are refused, the fix is the
  relay (add the host to `ALLOWED_HOSTS` in `functions/api/relay.js`).

- **Abilene's `requestedDate` is the next visit's due date, not the
  inspection date.** The fetcher searches requested dates from 60 days
  before the window with no upper bound and ships by COMPLETED date (the
  longest gap seen was 49 days; a visit done later than 60 days after its
  due date is missed). The date filter silently drops rows with no scheduled
  date, so each new food type is also listed unfiltered. The score counts
  each distinct form item once (100 − 3P − 2PF − C); a mismatch drops and
  holds. ~600 requests a week.

- **Wichita Falls is a Hedgerow tenant whose citations state no severity.**
  The tier comes from the category's (P)/(PF)/(C) suffix, with the two
  measured corrections in the config; a citation with no readable tier drops
  and holds its inspection, it never becomes core. The differences are
  config keys that Pima, Lubbock and Mesquite do not carry.

- **New Braunfels and Seguin TX publish a score per inspection and nothing
  else** (2026-12-11, Sundays). **New Braunfels** (`fetch_new_braunfels`,
  `NB_`, group 'New Braunfels', slug `newbraunfels`): the city's restaurant
  map layer (`NB_LAYER`, gismaps.newbraunfels.gov RestaurantMap/0) is a
  snapshot: one row per permit (CASE_NUMBER, 'RES2020-0006', 758 rows) with
  its LATEST inspection only: date, purpose (Routine / Compliance), the
  city's 0-100 score, result and establishment type. The whole layer is
  read every run (strict paging, count checked; under `NB_MIN_ROWS` raises)
  and rows dated in the window ship (never later than `NB_REREAD_DAYS`, 90,
  ago), so history builds from the runs and a visit replaced before a run
  read it is lost, as on Garland's layer. Only `NB_SHIP_TYPES` ship
  (restaurant, bar, bakery, meat processor, grocery, school; a non-profit
  permit only when its name names a kind), so packaged-food groceries
  (dollar stores, pharmacies, Spec's, vending) and the jail's and the
  water park's kitchens go by name. A score outside 30-100 is a typing slip
  (one 6), a dated row with no score is not shipped and a window mostly
  unscored raises. Two rows of one permit and day ship as two reports
  (`_tx_same_day_suffixes`). No ZIP on most rows (the LOCATION's end when
  it has one). First read: 666 inspections, A 555, B 98, C 13.
  **Seguin** (`fetch_seguin`, `SGN_`, group 'Seguin', slug `seguin`): an
  ArcGIS layer of every inspection since 2022-09 (1,913 rows: number,
  scheduled date, score, Passed / Re-Inspection Required, company and DBA,
  street) whose Link is the inspection's page on the city's EnerGov
  self-service site. The layer's date is the SCHEDULED one: the
  inspection's EnerGov record (an anonymous GET, `SGN_RECORD_API`, one per
  scored row, `SGN_WORKERS` 4) carries ActualDate, a different day on 10 of
  50 sampled (one six months off where the year was mistyped), and its
  Central-time date ships (`_us_central_date`). The record also gives the
  food licence (LinkNumber) and MainAddress (town, ZIP). It names the
  inspector and their phone too: only the six fields the fetcher needs are
  kept, never those. A record that cannot be read or names another
  inspection drops the row ('error', or 'blocked' on 401/403; most of them
  unreadable raises); nothing is held, every run re-reads `SGN_REREAD_DAYS`
  (45). Names: `_sgn_name` (a company name with a legal suffix gives way
  to the DBA, a DBA that is a person's name never ships), then rows of one
  licence, and rows of one street address whose name keys share their
  first `SGN_NAME_PREFIX` (7) characters, take the newest row's name and
  address (one barbecue place held three licences under three spellings);
  a P.O. box is never an address. A score of 0 is "not scored" (110 rows).
  No type field: smoke and vape shops, dollar stores, pharmacies, hotel
  breakfast rooms, vending canteens and sports leagues' stands go by name
  (`SGN_EXCLUDED_NAME_RE`). Checklists need a login and no printable report
  is configured, so both cities' records are score-only (Re-Inspection
  Required is carried in `results`, never a cap). First read: 1,595
  inspections, A 1,406, B 165, C 18, F 6. Tests:
  `tests/test_new_braunfels.py`, `tests/test_seguin.py`.

- **Weatherford TX is read from the city's GovBuilt permit site**
  (`fetch_weatherford`, `WFD_`, group 'Weatherford TX', slug
  `weatherford`, metro 'DFW', Sundays, 2026-12-28). Two public JSON answers
  asked with `X-Requested-With: XMLHttpRequest`: the Food Establishment
  Operating Licenses (`PublicReport/GetAllContentToolModels`, `Start` is a
  1-based PAGE number, 200 a page; 2,602 licenses, 1,980 of them
  'Histo-License' rows imported in 2024) and each license's inspections
  (`GetCaseOrLicenseInspectionsByCaseIdOrLicenseId`: date, score, the
  inspector's notes as HTML; visits since 2022). **The license rows also
  carry the applicant's name and phone: `_wfd_licenses` keeps neither.**
  robots.txt is Cloudflare's managed file (named AI crawlers turned away),
  read as DineScores under the 2026-12-24 rule; a 403, 429 or non-JSON page
  stops the run. One place holds several licenses spelled differently
  ("Papa John's" at '1314 S Main St 104 104', "Papa Johns" at '1314 S MAIN
  ST'; LongHorn at '325 E I-20' and '325 E INTERSTATE 20'): licenses are
  grouped by house number and the name's first word (`_wfd_place_key`), the
  license with the newest visit gives the spelling, and a visit filed under
  two licenses ships once. The score is the Texas form's 0-100, shipped as
  is. Words in the score box ('Unscored', 'Pass', 'Final CO Health',
  'Follow-up inspection' ...) ship nothing, nor do permit visits whose notes
  open 'Health Review', 'Certificate of Occupancy' or 'Remodel Inspection'
  (`WFD_PERMIT_VISIT_RE`: plan reviews and pre-opening visits, 100 nearly
  always); a visit whose notes say the city closed the place for a health
  reason is an F (`_wfd_closed`; not a gas leak, fire or remodel). Notes
  ship in full as note lines, less the attachment pointer and bare visit
  labels ('Courtesy and Complaint Investigation' types the visit). Hotels,
  dollar stores, pharmacies and the jail go by name as in the other Texas
  score sources. A weekly run reads the licenses that are not Expired,
  Withdrawn or Denied plus those changed since 30 days before the window
  (about 1.4 s a license); a backfill window, or a run in a month's first
  week, reads all of them (about an hour), which catches a seasonal stand
  inspected on an expired license. `source_url` is the permit site's
  license search by street (`SEARCH_PREFIXES` in `src/officialLink.js`).
  A visit whose note only names a concession stand (a school district's
  ball-field stands are inspected under the school's license) ships nothing
  (`WFD_CONCESSION_RE`). First read (2026-12-27, all 2,602 licenses): 1,320
  inspections of 293 places, 2022-01-03 to 2026-12-20 (A 250, B 42, C 1 on
  the blend); only 7 visits carry notes (most bodies are the attachment
  pointer or a label); one closure (Papa John's, 2025-03-10, no hot water).
  Tests: `tests/test_weatherford.py`.

- **Fredericksburg / Gillespie County TX is read from each inspection's
  summary page; the county's score ships.** `fetch_gillespie` (`FBG_`,
  group 'Gillespie County TX', slugs `fredericksburg` and `gillespie`,
  Sundays, 2026-12-12) reads the Gillespie County Health Division's report
  site (hia.cityoffbg.com, no session, robots.txt allows it, 1 request a
  second): `/place/public/` lists every place (~390) with the date of its
  newest visit, a place page lists every summary since about 2022, and
  `/inspection/summary/<id>/` is the Texas 47-item form as HTML: each item
  with IN / OUT / NA / NO / COS / R, its demerits under its section's
  weight (3 / 2 / 1) and the inspector's words, plus a Notes row. Every run
  lists every place, opens the pages of shipping names inspected since the
  window start (never later than `FBG_REREAD_DAYS`, 21, ago; from
  `FBG_HISTORY_START` 2022) and reads their summaries in the window. A
  report is read only when its 47 items are there, each OUT item's demerits
  are a multiple of its weight, they add up to the Total and the score is
  100 - Total (32 of 32 sampled); demerits under an item left IN count as
  cited. Unread reports are logged, never held (the county's page reads the
  same next week); a summary or place page that does not download holds.
  Routine visits only (follow-ups, field investigations and requests are
  other purposes); "No score is given" (score 0, the Notes row holding the
  Total: a fire call or a closure) ships nothing. The score is the
  county's; the weight labels the line (`TX_FORM_WEIGHT_TIER`). A line is
  'NN: <the inspector's words>' plus "Corrected on site." / "Repeat
  violation."; items 21 and 22 keep only their 'Observed ...' sentences,
  since the rest names the certificate holders and their expiry dates
  ('Kayla 12/27/29'), and the inspector, receiver and owner on the page are
  never read. Words under items not cited and the Notes ship as notes
  without staff counts, grease-trap and hood schedules, bare readings
  ('200ppm mechanical'), praise and the CFM-required sentence. An inspector
  who closes the place or its bar during the visit ("bar is voluntarily
  closed until hot water can be restored", "in order to reopen") caps it at
  65, unless the closure is for a fire with no hazard on the report; a
  "will suspend food until the CFM returns" is not a closure. The town is
  the ZIP's (`FBG_ZIP_TOWNS`: Fredericksburg, Stonewall, Harper, Doss,
  Willow City), a ': Harper' suffix names it, a ZIP outside the county
  ships nothing. Mobile units ('MFU'), temporary events, trade days, RV
  parks, catering-only names, hotels, churches and the jail go by name;
  schools and Head Start ship tagged. Live read since 2026-10-01: 112
  inspections, A 97, B 11, C 3, F 1 (a kitchen closed for no hot water).
  Tests: `tests/test_fredericksburg.py` (fixtures with names replaced).

- **San Angelo TX publishes one PDF a month: each licensed area's latest
  grade.** `fetch_san_angelo` (`SJT_`: `SA_` would read as San Antonio;
  group 'San Angelo TX', slug `sanangelo`, Sundays, 2026-12-12) reads the
  Health Inspections page (www.sanangelo.gov/326; robots.txt asks 10 s
  between requests, `SJT_DELAY`) for the "Food Establishment Grades" link
  (a new `/DocumentCenter/View/<id>` every month, never stored), then the
  PDF: one row per licensed area with name, street, the city's Grade (100 -
  the Texas form's demerits; the page's bands are DineScores' own) and the
  date of that area's LATEST inspection. It reads with the plain
  `_oc_pdf_text_rows`; the columns move between months (the grade at x 420
  in Feb-Apr 2026, 433 since), so `_sjt_rows` places them from each page's
  header row, and a street is told by its column, not a leading digit
  ('COLLEGE HILLS'). A row with no street is an area of the establishment
  above it ('HEB, BAKERY'), graded on its own; the establishment row then
  has no grade. One place ships one inspection a day, the lowest grade of
  its areas inspected that day (`results` says so). Names lose the city's
  notes ('(OP 7/1/26)', '(INACTIVE)') and a department after a comma or
  dash (`SJT_DEPARTMENT_RE`); one place's spellings across months (same
  house number and street word, and equal name keys or `_fbr_same_place`;
  'HEB' is too short for the prefix rule) take the newest month's. Staff
  mistyped a few dates ('914/2026'): skipped and counted. Mobile units,
  seasonal stands, the city's venue concessions ('SAN ANGELO
  HOST-COLISEUM'), stadium and league stands, fuel stations, hotel
  breakfast rooms, church and lodge kitchens go by name
  (`SJT_EXCLUDED_NAME_RE`, `SJT_CHURCH_RE` unless a kind is named);
  schools, hospitals and senior centres ship tagged. No ZIP or point
  (geocoded), `metro` ''. Score only: the card links the city's GovQA
  records center (`src/detailsRequest.js`). A weekly run reads the current
  list and ships `SJT_REREAD_DAYS` (75); a window starting more than
  `SJT_ARCHIVE_DAYS` (100) ago also reads the archived months in
  `SJT_ARCHIVE_IDS` (February to October 2026; August 2026 was linked
  nowhere found, 2025's lists are gone), so history is each area's last
  visit as of each month. Nothing is held: a current list under
  `SJT_MIN_ROWS` (400) graded rows or with over 5% unreadable dates raises,
  an archived month that does not download is skipped. First read (nine
  lists, since 2024-01): 1,367 inspections at 509 places, A 1,309, B 42,
  C 14, F 2. Tests: `tests/test_san_angelo.py`.

- **Midland TX is Brazos's Inspect2Go form plus the inspector's words by
  item; only routine visits in the city ship.** `fetch_midland` (`MDL_`,
  group 'Midland TX', slug `midland`, Sundays, 2026-12-12) reads
  midland.inspect2go33.com (live since February 2026, no robots.txt, no
  session): `GetAllPublicFacilities?ApplicationType=RF` lists every retail
  food record (~1,090), `GetAllPublicInspections?id=` a record's visits and
  `GetInspectionPdf?id=<record>&iId=<visit>` the report. The listing and the
  visit rows carry the owner's name and e-mail and the inspector's name:
  never kept. Page 1 is Brazos's Texas 47-item form, read by `_brz_report`
  (it now takes `pages=` so a report is parsed once): the date and score
  must be the listed ones and the cited items' 3 / 2 / 1 points must add up
  to 100 - the score. Page 2's "OBSERVATIONS AND CORRECTIVE ACTIONS" gives
  the inspector's words by item number (`_mdl_sections`; a wrapped row
  continues the item above, a row under no number or an item outside 1-47
  leaves the report unread) and page 3 the comments ('* ' paragraphs). Each
  section ends at the signature block ('Received By:' / 'Inspected By'),
  which names the person in charge, the inspector and a business e-mail and
  is never read; page 4's photo grid comes after it. A cited item ships as
  'NN: <its words>' (else its title) with "Corrected on site." / "Repeat
  violation." from the COS and R boxes; words under an item not cited (an
  inspector who wrote a cold-hold temperature under item 1, or a "COS-"
  finding left unmarked) and the comments ship as inspector's notes, so Jev
  can count them. `_mdl_clean` takes e-mail addresses, phone numbers,
  people's names and zero-width spaces out. The department's score ships as
  it is (`SOURCE_TIER_SOURCES`). Routine visits only (purposeId 3):
  Compliance visits are scored follow-ups, Opening, Field Investigation and
  Plan Review are other forms. Only records whose city is Midland ship (a
  few are filed under Odessa, Stanton, Monahans or Terrell); a store's
  '/Deli' or '/Bakery' record shares the store's name; hotel breakfast
  rooms, shops with no kitchen, shelters, caterers and churches go by name,
  schools and senior centres ship tagged. Visits are entered late (95 of
  659 after a later-dated one; 11 days at the median of those, 43 at the
  90th percentile), so every run re-reads `MDL_REREAD_DAYS` (60). A visit
  list or report that does not download holds (two reports answered 500 on
  every try in the sample: given up after three runs); a report that does
  not read is logged, never held. Sample (58 reports, 2026-02 to 2026-11): every one read; of the
  52 that ship A 41, B 10, C 1, no F. Tests: `tests/test_midland.py`
  (the PDF reader's rows of four real reports, names X'd out).
