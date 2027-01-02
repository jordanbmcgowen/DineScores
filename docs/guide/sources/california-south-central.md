# Sources: Southern California, the Central Coast and the Central Valley

Orange County is in `../workflows.md` (its daily poll and the permit sweep),
with LA County's quarterly lag.

- **San Luis Obispo County CA publishes the points it deducted as a
  negative number, and names the visit in `histPurpose`.**
  `ca-san-luis-county` (slug `sanluisobispo`, 'MHD metros (Thursday)',
  2026-11-30). `'score_scale': 'neg-points'`: since May 2025 a perfect
  inspection is 0 and -22 is 22 points off, shipped as 100 + score
  (trusted, `original_score` the published number; a 0 is a clean visit:
  42 of 127 sampled, none with a finding except two dented-can notes);
  before that the county scored out of 100, which is what a positive
  number still is. The row's `purpose` is EMPTY on every row, so
  `purpose_allow` cannot be used: the config excludes on `histPurpose`
  everything but 'Routine Inspection' (an Opening Inspection is the visit
  before a permit; whether a Reinspection is scored was not established,
  so it is left out). A line is 'NN[a]: [a list of CalCode sections]
  <the inspector's words and the county's standard advice in one run>';
  `_ca_line` cuts the section list (`'line_rewrite': 'ca-form'`) and
  nothing else, because the advice cannot be told from the observation.
  That advice says "vermin" under doors propped open, flies and cardboard
  shelf liners; over the 279 lines of 127 reports the text rule fired on
  two, both recorded rodent evidence. Re-check that on a new sample if the
  county changes its wording. Items 53 and 54 are cross-references ("See
  comments in sections 35 and 36") and are dropped (`observation_exclude`).
  `'tiers': 'ca-form'` only labels a line (form items 1-23 priority
  foundation, 24 on core; the form's major / minor mark is not on the
  portal, so no line is ever 'priority'). Left out by permit type:
  temporary events, caterers, host facilities, B&B kitchens, schools, the
  quarterly-inspection facilities and markets with minimal preparation
  (packaged food); pools and body art are other programs; a row whose
  state is not CA is a typing slip ('RD'). `metro` is ''. Sample
  (2026-11-30, 127 reports, before the permit filter): A 88, B 13, C 16,
  F 10 (eight by the
  county's points, over 30 off; two by the rodent lines).

- **Ventura County CA is an EnvisionConnect site whose name search is a
  substring match.** `EC_SITES['ventura']` (`eco.vcrma.org`, the 'Food
  Facility Inspections' press agent, slug `ventura`, Sundays, 2026-12-03),
  read by `_ec_fetch` like Snohomish and Anchorage. `searchFacilities`
  answers names that CONTAIN the input, 50 rows sorted by name, with no
  paging, so `_ec_split_contains` reads ZIP by ZIP (`zip_prefixes` 930 and
  913, narrowed to five digits) and lengthens a full answer's name input
  by one character (`EC_CONTAINS_CHARS`). On Oxnard's 93030 also
  lengthening at the front found nothing more (512 of 512, 3,487
  searches). No score (100 on every row): each line has a degree, 4 major
  (priority), 3 minor (the keyword tier, never above priority
  foundation), scored 100 - 5P - 2PF - C (`scale` 'ca-degree'). Codes
  99xx are the inspector's status notes and never lines; 9998 PERMIT
  SUSPENDED caps at 65. The line is the inspector's memo. Routine
  inspections only (`service_re`): follow-ups restate the routine visit.
  Programs are FinDescriptions ('RESTAURANT 1-49 SEATS'): mobile units,
  commissaries, remote storage, vendors, markets and the like go by
  `program_exclude`. The full read is ~21,500 searches (12 minutes at
  6 workers) plus every facility's programs and inspections (4 more).
  Sample (2026-11-03 to 12-02): 4,393 facilities listed, 444 routine
  inspections, A 342, B 64, C 13, F 25 (nine permit suspensions, the rest
  recorded roaches, droppings or sewage, or 13+ lines).

- **San Bernardino County CA publishes its score and no lines.**
  `fetch_san_bernardino` (`SB_`, group 'San Bernardino County', slug
  `sanbernardino`, Sundays, 2026-12-03) reads the county's Customer
  Service Portal (`ehscsp.dph.sbcounty.gov`), ASP.NET page methods
  answering JSON: `FacilityList.aspx/getFacilityList` (Food module,
  'Permit' 16, 50 a page sorted on each facility's newest inspection, so
  the read stops at the window), then per facility `getPermitSummary`
  (name, address, ZIP, every permit) and `getInspections` per permit.
  Only 'Public Eating Pl' permits ship (markets, prepackaged food,
  micromarkets and pools do not) and only '001 Inspection - Routine' and
  '033 Re-score Grade Inspection' rows with a numeric score (follow-ups and
  complaints print 'N violations'). The county's 0-100 score ships as it
  is (its A/B/C card uses DineScores' bands); `getViolations` answers
  nothing to a public session, so a record has no lines, like North
  Carolina's. A list page whose rows do not all parse, or a list under
  `SB_MIN_TOTAL`, raises; an unread facility holds at its newest date.
  Every run re-reads `SB_REREAD_DAYS` (30). `metro` is ''.

- **Fresno County CA is read from one text PDF per inspection.**
  `fetch_fresno` (`FRES_`, slug `fresno`, Sundays, 2026-12-07) reads the
  county's Environmental Health Document Portal
  (www.fresnohealthinspections.com, ASP.NET Core and Kendo): the search
  form (anti-forgery token, POST `/search-results/inspection` with
  `searchDocType` 'Inspection Reports' and `searchStartDate` M/D/YYYY)
  answers every facility with a report filed since that day, embedded in
  the page as JSON (the embedded count must equal the stated total), then
  `/search-results/inspection/facility?id=FA...` lists each facility's
  documents, and every 'FOOD Facility Routine Inspection' in the window is
  downloaded (`/return-document?id=`; a transient 500 "Document not found"
  is retried). The report (`_fres_report`, read by position with
  `_oc_pdf_text_rows`) has the header, "Violations / Not in compliance"
  (each item 'NN. title', 'Violation:' code text, 'Comments:' the
  inspector's words, 'Remedy:' advice), the temperature log, "Observed and
  in Compliance" and General Comments. Items are keyed with their letter
  ('1a', '1b'). No score and no major / minor mark is printed, so it is
  scored like Tehama County: each form item once, 1-23 priority foundation,
  the rest core; item 51 (an imminent health hazard) cited caps at 65. A
  line is 'NN: <the words>' without the corrective sentences inspectors
  start with '*'; an item with no words ships its title (vermin and sewage
  in the registered wording). Unread and held: pages missing (the footers'
  'Page N of M' against the pages read), an item both cited and in
  compliance, no date. A report whose permit type does not read cannot be
  told from a school or jail kitchen and ships nothing (not held); until
  2026-12-10 that was about one in twelve, because the PDF reader ended a
  text block at the 'ET' inside a capital word (PROMETRIC, STREET), fixed in
  `_pdf_text_blocks`. Only 'Permanent
  Food Facility - ' types ship, not school cafeterias, commissaries,
  markets, satellite or CalCode-water permits. A report with neither
  section (a business found closed) ships nothing. No holds on the window;
  every run re-reads `FRES_REREAD_DAYS` (30). The site is slow at times (a
  search once took over 180 s; it is tried `FRES_SEARCH_TRIES` times), and it answers some downloads
  with an error page instead of the PDF (103 of 1,908 on 2026-12-11, all
  readable later, which held the county at 2026-09-01 for two runs): a
  download is tried `FRES_PDF_TRIES` times, and the reports and facility
  pages still unread get one more pass after `FRES_REREAD_PAUSE`: a
  week took 13 minutes on 2026-12-07 (222 facilities, 176 reports; A 89,
  B 10 of 99 shipped). Tests:
  `tests/test_fresno.py`.

- **Riverside County CA ships the county's failed inspections and
  closures only, and says so wherever it shows.** `fetch_riverside`
  (`RVC_`, group 'Riverside County CA', source 'Riverside County Department
  of Environmental Health', slugs `riverside` / `riversidecounty` /
  `riversideca`, Sundays and Thursdays since 2026-12-29). Showing a county
  by its failures alone was the owner's call: card of 2026-12-28, answered
  "Add them, labeled" on 2026-12-29 (over "Add closures only" and "Leave
  Riverside off"). The label is the source note below; a Riverside place
  must never show without it, and a new surface that lists Riverside places
  carries it too. The reader was built and merged switched off (on no
  weekly list) while the card was open: hold a load that way, never a
  branch. What the reader does: the county's grading site and both
  report archives answer a bot challenge and are never read; its Power BI
  "publish to web" report ("Public - Downgrade List", the Farmers Branch
  service, read as DineScores) holds a Downgrade Table (every inspection of
  the last 60 days that scored under 90, with the re-inspection's day and
  score) and a Closure Table (reason, closure date, reopened date), each
  with a map point and, through its 'Link Table', a link to the county's
  report PDF, which ships as the record's link and is never opened here.
  **A place that passes never appears**: `src/sourceNotes.js` says so on the
  card, the restaurant page, `/api/v1` (`source_note`) and, since this
  source, the city page of a town whose main department has a note. A
  downgrade ships on the county's score ('Grade B'); a closure for a health
  hazard (pests, sewage, water, hot water, plumbing) is an F (the 65 cap on
  that day's inspection, or 65 alone), each reason a finding 'Closed by
  Riverside County: <reason>.'; a closure over a permit, building work, a
  fire, 'Other' or no reason ships nothing, and a reason the fetcher does
  not know ships nothing and turns the group red. The Reopened Date (or,
  when blank, a re-inspection that earned an A) is `cleared_to_reopen`; a
  re-inspection that earned an A with no closure is `violations_corrected`.
  The county's own filter on a table goes with the query (it hides a name),
  and a filter the fetcher cannot send raises. Every run ships every row
  (60 days is all there is); ids are a hash of name, address and day. A
  record ages: nothing replaces a B or a C when the place later passes,
  which the note says. The full records (about 11,000 facilities) need the
  county to allow the crawler or send an extract
  (docs/coverage-dead-ends.md). Tests: `python3 -m unittest
  tests.test_riverside`.

- **Pasadena CA is read from the city's own inspection site: the city's
  score, its marks as the tiers, and a report's findings only when the
  report checks.** `fetch_pasadena` (`PSD_`, group 'Pasadena CA', source
  'Pasadena Public Health Department', slugs `pasadena` / `pasadenaca`,
  Sundays, 2026-12-28). Pasadena (138k) has its own health department: LA
  County's data never held it. Logged on 2026-12-11 as a Blazor app with
  no plain requests; the city has since replaced it with
  `healthinspectionreports.cityofpasadena.net`, a small page whose script
  posts JSON to its own host (no robots.txt: the path is a 404; no cookie,
  token, sign-in or challenge; the honest user agent).
  `/Inspection/SearchPermits` needs a keyword: 'PASADENA' lists every
  permit in about a second (982 on 2026-12-28) and the six ZIP codes
  answer the same list, so either reading is the whole list
  (`_psd_permits`); a one-letter keyword takes half a minute and fails,
  and a body that carries `city` or `zipCode` as null is an error.
  `/Inspection/GetInspections {entityId}` lists a permit's visits since the
  city changed systems in late 2025 (number, day, the city's 0-100 score,
  rating, type, status, the report's attachment), and
  `/Inspection/DownloadReport` (a form post) answers the report PDF, read
  with `_oc_pdf_text_rows`. Every run asks every kept permit for its list
  (about 900 small requests, two at a time) and opens the reports of the
  visits in its window. **The owner's company on a permit row and the
  header every report page repeats (owner, inspector, certified food
  manager) are never read; the signature page is never read; comment
  sentences that say who the report was reviewed with or e-mailed to, a
  phone number, a fee or a hearing never ship (`PSD_COMMENT_DROP_RE`), and
  `unname_people` runs over the rest.** There are two report forms, told
  apart by the header (a Score, or a 'Number of Violations'). The routine
  form's first page is the state form's 49 items each with a mark (IN, N/A,
  N/O, or MAJ / MIN / OUT when cited: priority, priority foundation, core,
  labels only since the city's score ships as it is,
  `jev_reader.SOURCE_TIER_SOURCES`); its details give each cited item's
  standard text, which ends in its '(CHSC ...)' sections and never ships
  (item 24's names "rats, mice, cockroaches, flies" on every report that
  cites it), then the inspector's words. A finding is '<item title>: <the
  inspector's words>'. It reads only when the items detailed are exactly
  the items the summary marks, its inspection number is the list's and its
  score is the list's. **A report filed twice lists the visit twice, and
  the earlier filing can be a draft with nothing marked, scored 100:
  `read()` takes the filing that carries the list's score
  (`PSD_REPORTS_MAX` 4; one convention centre stand lists 24,234 report
  rows on a single inspection, so never loop over an inspection's rows).**
  The other form (a complaint visit, a reinspection) has no summary: each
  item is a paragraph 'ITEM TITLE: standard text (CHSC ...)' and the words
  follow; it reads only when it details as many items as its header
  counts, and its items take the form's tier (1-24 priority foundation,
  the rest core). A routine visit whose report does not check, has no
  attachment or does not download ships on the city's score with no
  findings (counted; a failed download is held and read again).
  Verdicts, the standing owner rule: a rating of 'Closed' or a status of
  'Permit Suspended' caps at 65 and ships as 'Closed', on a routine visit
  or a complaint visit (which has no score and ships at the cap);
  'Conditional Pass' caps at 79. **A closure needs its report: one whose
  report did not read ships nothing, and so does a suspension over the
  permit itself (nothing cited but items 47-49 and words about an unpaid
  or expired permit, `PSD_PERMIT_CLOSURE_RE`), a fire or building work.
  The city scores any suspension about 70, so shipping the number alone
  would grade an unpaid bill a C.** A 'Permit Reinstatement' (or any
  status 'Permit Reinstated') is the `cleared_to_reopen` follow-up, a
  'Reinspection' rated 'No Violations Observed' the `violations_corrected`
  one; other reinspections, incidental visits and owner investigations
  ship nothing. Stadium and convention centre stands, theaters, vending and
  micro markets, shops and fuel stations go by name (`PSD_EXCLUDED_NAME_RE`
  plus the shared rules; 127 of 982 permits); schools, hospitals and care
  homes ship tagged. Measured on 2026-12-28: 982 permits, 1,372 visits
  since November 2025 (about 110 a month), 48 of 49 sampled reports read
  (the one left is an owner investigation, which ships nothing anyway).
  **Visits before the change of systems come from the city's previous
  system, and only for a place it can be sure of.** The same host serves
  EnvisionConnect, frozen since late 2025, as plain JSON back to 2014:
  `/Inspection/SearchEnvisionPermits` (948 permits by the same keyword; the
  business name sits under 'CompanyName' there) and
  `/Inspection/GetEnvisionInspections {entityId}` (each visit's type, day,
  the city's score, always 100 less the points, and each violation's code,
  title, standard text, inspector's comment, status and points). Its
  permits have other ids, so a place's older visits ship under its
  current permit's name and address, and only when exactly one older
  permit at the same street number and street carries the same name
  (`_psd_env_match`: the whole name, or the same first word and most of
  the words; 723 of 856 kept permits on 2026-12-28). A business that
  changed its name, one of two permits that share a name and an address,
  and an older permit with no current one (a business that closed) get
  nothing: a new restaurant must never carry the last one's record.
  `_psd_env_record`: a 'ROUTINE INSPECTION' ships on the city's score,
  each line '<item title>: <the inspector's comment>' with the status as
  its tier (C priority, NC priority foundation, OU core: 4, 2 and 1
  points); the standard text never ships; a violation the system lists
  twice ships once; a line with no points is a note. K051 'Permit
  Suspension' and K053 'Imminent Health Hazard - Closure' (26 points) are
  the closure: the 65 cap and 'Closed', on a routine visit or a complaint
  one (which ships at the cap with no score); with nothing else cited and
  no words, or words about an unpaid permit, it ships nothing. K055
  'Permit reinstated' on a follow-up is the `cleared_to_reopen` follow-up;
  other follow-ups and complaint visits ship nothing; K048 'Plan Review',
  K052 'Permit Suspension Hearing' and K055 are not findings. **A sentence
  that carries an e-mail address or a phone number goes whole
  (`PSD_CONTACT_SENTENCE_RE`, both systems): the comments tell operators
  to send plans or invoices to a named member of the city's staff, and
  stripping the address alone left the name. A sentence about e-mailing
  anything goes too.** **A capitalised word the reader does not know is
  written '[name]'** (`_psd_unname`, both systems, 2026-12-28): the first
  load shipped a dozen staff first names and one full name the shared
  scrub does not know (names the Census lists lack: "by <first name>",
  "for <three first names>", "The manager (<name>)", "discussed with
  <name> (assistant manager)"), found by reading the judged lines. Every
  capitalised word outside `data/plain_words.txt`, Wyoming's abbreviations
  and `PSD_PLAIN_WORDS` (the city, its agencies, months, a few brands and
  dishes) becomes the mark, and past a sentence's first word so does a
  Title-case first name that is also a word; every other word stays, so a
  pest finding keeps its words (dropping the sentence, as Wyoming does,
  would have lost "dead cockroaches ... next to the <brand> shelf"). The
  price is a brand, a dish or a misspelt first word written '[name]' (134
  of 29,582 older sentences); add a harmless word to `PSD_PLAIN_WORDS`
  rather than loosen the rule. A comment typed in capitals is read for
  names before it is put in sentence case (in capitals every unknown word
  is marked, then lower-cased names would pass unseen). The overall
  comments also lose "The content of this report was discussed with ..."
  and "<name> (<role>)" sentences, and the report writer's "Error:
  Subreport could not be shown." never ships. The first load was read
  again after the fix, and the 206 judged lines it changed were taken out
  of that run's Jev cache file (git history still holds them). Read only
  by a backfill
  whose window starts before `PSD_HISTORY_START`, back to `PSD_ENV_START`
  (2023-01-01; raise the depth by moving that date and running a backfill);
  a weekly run never asks the older system, and a visit both systems list
  ships from the current one. The card links
  the site's search page (`SEARCH_PAGES`, `FOLLOWUP_DATASET_URLS`,
  functions/_lib/followups.js). Tests: `python3 -m unittest
  tests.test_pasadena`.

- **San Joaquin County CA's inspection search is empty; its reports are in
  the county's document archive, filed up to a year late, and a run's window
  is the day a file last changed, not the day of a visit.**
  `fetch_san_joaquin` (`SJQ_`, group 'San Joaquin County CA', slugs
  `sanjoaquin` / `stockton` / `sanjoaquincounty`, Sundays, 2026-12-24). The
  county was logged as "the public search answers no rows for any query":
  that is the department's own lookup. Its reports are filed in the county's
  public Laserfiche WebLink 9 archive (lfweb.sjgov.org/EHD, "Search
  Facilities"; no robots.txt; Imperva in front, which answers the DineScores
  user agent: a block page or 401 / 403 stops the run as 'blocked', never
  worked around), found by searching the web for a report's own wording. **A
  county's document archive can hold what its inspection search does not.**
  One document per permit, file section and year ('COMPLIANCE INFO_2026'),
  its pages every report filed for the permit that year (applications,
  service-request reports and scanned copies among them), its fields the
  permit number, program element, facility name, street and town.
  `Search.aspx?dbid=0&searchcommand=` takes Laserfiche's search syntax
  (`_sjq_command`: `{[EHD - Public]:[ProgramCode]="1600 - Food Program",
  [File Section]="COMPLIANCE INFO", [PE]="16[1-2]*"} & {LF:Modified>=
  "MM/DD/YYYY"}`; wildcards and character classes work in a field); 20
  results a page, the next page a postback (`TheSearchResultsBrowser`,
  `StartIndex:<n>`), about 6 s each. A result list can name one document
  twice, so a search is complete when the rows read number the count it
  states (`_sjq_listing`; read once more, then it raises).
  `PageTextData.aspx?r=EnvironmentalHealth&i=<document>&p=<page>` answers a
  page's text as a `<pre>` (UTF-8). A page of the department's electronic
  "Food Program Official Inspection Report" prints its footer in one run
  ('Page 1 of 2EHD 16-23  Rev. 09/16/2020 Food Program OIR', then the permit
  and the day): `SJQ_FOOT_RE` is strict about that, so a scanned copy's
  recognised text (about 3 pages in 100) never reads as a report. A report
  is its pages 1..N in order (`_sjq_runs`), its permit the file's; it reads
  only to the closing paragraph ("The person in charge is responsible ..."):
  the inspector's and the recipient's names and phone come after it and are
  never read, nor the telephone, the owner / operator or the food safety
  certificate holder (printed among the temperatures). Each cited item of
  California's form is '#7 <title>', 'OBSERVATIONS: <the inspector's
  words>', 'CALCODE DESCRIPTION: <the rule>' (never shipped) and 'This is
  (Major) Violation.' / '(Minor - Food)' / '(Minor)' or nothing; a new item
  starts only after the one before reached its rule, so a line of the
  inspector's words that starts '#2 door ...' stays words. No score is
  published: Major is priority, any other citation on items 1-23 (the risk
  factors; 23 is vermin) priority foundation, 24 on core, each item once,
  100 - 5P - 2PF - C (Sonoma's and Santa Cruz's rule;
  `SOURCE_TIER_SCORE_SOURCES`). A closure written in the present tense
  ("shall remain closed until", `SJQ_CLOSED_RE`, `CCEH_CLOSED_RE`) caps at
  65 unless it names only a fire or building work. Routine inspections ship
  graded ('Routine', 'Routine Inspection', '001 - Routine'); a re-inspection
  that cites nothing is the `violations_corrected` follow-up (it links the
  search page: `FOLLOWUP_DATASET_URLS`, functions/_lib/followups.js,
  `SEARCH_PAGES`), any other ships nothing, nor do plan checks and field
  activity reports. A line is '<item>: <the words>'; a sentence that gives
  an e-mail address or phone number (where to send a certificate: it names
  the inspector) is left out, people become 'staff' (`_sjq_words`); a cited
  item with no words ships its title (vermin in the registered wording). The
  temperatures ship as one note that is never counted, the notes as
  inspector's notes through Wyoming's name filter, without the department's
  standard sentences (`SJQ_NOTE_BOILER_RE`). The place is the file's fields
  (name, street parts, town, ZIP), never the report's own header. Program
  elements choose what ships (`SJQ_SHIP_ELEMENTS`: restaurants and bars
  1621-1626, food establishments without seating 1612-1614, markets with
  food preparation 1616 / 1617 / 1619, licensed health care kitchens 1628
  tagged; 1632, fee-exempt, only when the name names a kind); packaged-food
  markets, vehicles and carts, home kitchens, temporary events and
  commissaries ship nothing; a town outside the county ships nothing. **The
  department files a visit's report weeks to a year later** (in December
  2026 it was filing December 2025 and January 2026; 2025 has about 1,200
  restaurant files, 2026 about 240), so the window is the day a file was
  last modified: since_date, never later than `SJQ_REREAD_DAYS` (14) ago,
  and every routine report in a file read ships when dated
  `SJQ_HISTORY_START` (2025-01-01) or later, whatever its own date. The
  county reads as late on every report and the site says so. About one file
  in a hundred is kept as a PDF of its own ('COMPLIANCE INFO_2026 (2)', the
  Crystal Reports original; the archive prepends a script tag to the
  download): listed, not read yet. A file that does not read holds the
  window start; `SJQ_OUTAGE_MIN` (12) in a row stop the run, not counted.
  The record links the file at the report's first page
  (`DocView.aspx?id=&dbid=0&page=`). No point (geocoded), `metro` ''. Live
  five weeks of files (2026-11-15 on, run 2026-12-24): 310 files listed, 253
  read, 227 reports, none unread, six minutes; 210 inspections (A 183, B 25,
  C 1, F 1) and 2 corrected follow-ups, dated mostly November 2025 to
  January 2026. Tests: `tests/test_san_joaquin.py` (text in the archive's
  shape, made-up places and people).

- **Stanislaus County CA replaced its scanned reports with an inspection
  site whose pages read a small JSON API; a closed box with nothing cited
  ships nothing, and only the facility closing is a closure.**
  `fetch_stanislaus` (`STAN_`: `STN_` is Stone County MO; group 'Stanislaus
  County CA', slugs `stanislaus` / `modesto` / `turlock`, Sundays,
  2026-12-24). Logged as "scanned reports only": the Department of
  Environmental Resources now has secure.stancounty.com/foodinspections (a
  single-page app; the host serves no robots.txt and www.stancounty.com's
  allows it), found by a web search on the dead end's name. **Search a dead
  end's department again before calling it closed: counties replace their
  sites.** `api/facilities?startDate=&endDate=&page=&pageSize=` lists every
  inspection in a range of days (business id, name, street, town,
  inspection id, day, type, closed?), at most 1,000 a search
  (`isTruncated`): a window is read `STAN_WINDOW_DAYS` (14) at a time and a
  cut range is halved. `api/inspections/<id>/detail` is one inspection: ZIP,
  the form's own boxes (permit posted, sanitizer, certificates,
  temperatures), the counts of major and minor violations, each violation
  (`sViolDesc` the inspector's words, `sViolCorrAction` the department's
  standard correction with the CalCode sections it cites, major?, corrected
  on site?) and comments. It also carries the inspector's name, who received
  the report and the signature image: dropped as soon as the answer is read,
  never kept. Online from January 2024 (the site shows three years). No
  score is published: a major violation is priority; a minor one priority
  foundation when the section its correction cites belongs to one of the
  state form's risk factor items (1-23), else core (`STAN_SECTION_ITEMS`:
  the numeric rule Marin uses would call a permit not posted, 113978, and a
  torn gasket, 113984, priority foundation and hot water, 114192, core; a
  section the table does not know still takes it). One correction in four
  is typed by hand with no section: a minor one is then read by its topic
  (`STAN_RISK_TOPIC_RE`, which agrees with the form item on 161 of 176
  minors that do cite a section) and counts on its own. Violations citing
  one section count once at the most severe and ship as one line; 100 - 5P
  - 2PF - C (`SOURCE_TIER_SCORE_SOURCES`). A detail whose violations do not
  number its two counts is unread (dropped, held). 'Routine' and
  'Routine_Complaint' visits ship graded. One that cites nothing ships at
  100 only when at least `STAN_FORM_MIN` (3) of the form's boxes are filled
  in and its comments do not say the visit was attempted (the boxes are
  empty on every "facility was closed" / "denied permission" visit); a
  comment that approves a new business to operate makes it an opening
  approval, which ships nothing. **Closures**: `bFacClosed`, or a comment or
  correction that says the FACILITY closes ("Facility has opted to close on
  its own due to the lack of hot water", "Facility is closed until this
  violation is corrected"; `STAN_CLOSED_RE` needs the word: "the juice bar
  will be voluntary closed until repairs" capped a supermarket at an F in
  the first live read), caps at 65 on any kind of visit; one that names only
  a missing permit, a fire or building work caps nothing; a closed box with
  no violation ships nothing (two school kitchens had the box ticked on
  clean visits). A reinspection that lists nothing (and whose own counts say
  nothing is left) is the `violations_corrected` follow-up; 'Reopening
  following DER closure', a reinspection that says the place may reopen and
  the first clean reinspection within `CCEH_STILL_CLOSED_DAYS` of a closure
  in the same run are `cleared_to_reopen` (they link the county's page:
  `FOLLOWUP_DATASET_URLS`, functions/_lib/followups.js); openings, changes
  of ownership, complaints, illness investigations, construction visits and
  reinspections with items open ship nothing. A line is the inspector's
  words plus "Corrected on site."; the standard correction ships only when
  the inspector wrote nothing, never when it names pests or sewage.
  Comments ship as inspector's notes without the department's standard
  sentences, what a complaint alleged ("a reporting party alleging seeing
  cockroaches" is not a finding; what the inspector then saw is a sentence
  of its own) and sentences with a phone number or a possible name
  (`STAN_NOTE_DROP_RE`, `_sjq_words`, `_wda_clean`). The pests of a NEGATED
  clause are written 'pests' in lines and notes (`_stan_no_pests`, Monmouth's
  helper): "no evidence of a cockroach infestation was observed" read as a
  pest finding to the text rule on three records. The list has no facility
  type: trucks, caterers, stands, fuel, liquor and tobacco shops, department
  stores, charities and camps go by name (`STAN_EXCLUDED_NAME_RE`,
  `STAN_CHARITY_NAME_RE`, the Indiana rules; Church's Chicken stays), a
  person typed after the place ('<name> - <Given Surname>') is cut and a
  permit filed under a person's name never ships; schools, senior meal sites
  and hospitals ship tagged. Only the county's towns ship. `source_id` is
  'stan_<business>_<inspection>'; the record links the county's page opened
  on a search for the place and day (a search link: `SEARCH_PREFIXES`). An
  unread detail holds its day; a 401 / 403 or challenge is 'blocked';
  `STAN_OUTAGE_MIN` in a row stop the run, not counted. Every run re-reads
  `STAN_REREAD_DAYS` (21). No point (geocoded), `metro` ''. Live read
  (2026-09-15 to 12-23, run 2026-12-24): 736 inspections listed, 542 opened,
  none unread, four minutes; 427 graded visits at 443 places (A 373, B 40,
  C 9, F 5: four closures and one by score; two more by recorded live
  cockroaches), 39 corrected follow-ups, 2 reopenings; 49 school kitchens.
  Tests: `tests/test_stanislaus.py` (answers in the API's shape, made-up
  places and people).

- **Merced County CA ships the county's points; its server speaks one
  old cipher.** `fetch_merced` (`MERC_`, group 'Merced County CA', slug
  `merced`, Sundays, 2026-12-11) reads apps.co.merced.ca.us: FoodInspect.aspx
  lists every facility at once (~1,090: id, name, rating, LAST inspection
  date, city, street; no ZIP, no type; the link count must equal the rows
  read) and FoodInspectDetail.aspx?id= every inspection since about 2022:
  'Rating on date M-DD-YYYY: <rating> (Total Points: N)' and one row per
  cited item (CalCode requirement, points, the county's standard correction,
  never shipped, the inspector's comments, the permit area). Points are the
  county's own (a major risk factor 7, a minor 3, a good retail practice 1,
  doubled on a repeat; Good 0-6, Satisfactory 7-13, Unsatisfactory 14+):
  100 - the total is the score, `original_score` the points (in
  `src/officialScore.js`), never re-scored; the tier only labels a line (7+
  priority, 3-6 priority foundation, 1-2 core). 'Unsatisfactory -
  reinspection required' caps at 79, a C at best, like Taney County's Fail
  and Maine's Failed (on points alone a 14 reads 86). A cited row at 0.00
  ships as an inspector's note. Rows that do not add up to the total, or
  carry another date, leave the inspection unread (dropped, held). A visit
  whose comments say 'OK to open' (plan review final, change of ownership)
  ships nothing. Only facilities with a food-preparation, bar, bakery,
  open-air barbecue or school cafeteria area ship (`MERC_SHIP_AREA_RE`; a
  market with a kitchen ships whole, senior meal sites under a charitable
  feeding permit ship tagged); markets, gas stations and dollar stores with
  no kitchen, commissaries and cottage food do not. The server offers only
  TLS 1.2 AES128-SHA, which Python's default context refuses (every request
  reset; curl worked): `_MercTLSAdapter` adds that suite for this host,
  certificate verification unchanged. Every run lists every facility and
  reads the pages of those inspected since the window start, never later
  than `MERC_REREAD_DAYS` (30) ago. Tests: `tests/test_merced.py`.
