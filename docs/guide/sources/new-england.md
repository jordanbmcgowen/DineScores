# Sources: New England

New Hampshire is in `arizona-nevada-new-mexico.md` (the Albuquerque note);
Rhode Island in `south.md` (the Arkansas note); the other Connecticut
districts in `../myhealthdepartment.md`. Berkeley CA shares Cambridge's note.

- **Cambridge MA and Berkeley CA are Socrata sets that under-report, each
  in its own way.** `fetch_cambridge` (`ryb9-qzmw`): one row per cited Food
  Code provision, grouped by case; a case's single row with no code is an
  inspection that cited nothing (the dataset says so), but only about a
  tenth of the dated cases are such rows, and a fifth of the dataset's rows
  carry no name, address or date at all and can never ship. The date is
  `case_open_date`; a case appears once complete, up to a month later, so
  every run re-reads 90 days and nothing is held. The tier is the Food Code
  designation the city prints after the provision's title; where it prints
  several ("Controlling Pests (Pf, C)", "(P, C)": 17% of lines) the
  citation's paragraph settles it when it names one (`_pa_code_tier`), else
  the keyword tier if it is one of those printed, else the least severe
  printed. The line is the inspector's words with e-mail addresses removed
  (inspectors sign with theirs), one line per comment; each provision
  scores once, at its most severe tier (until 2026-12-09 only a provision's
  first comment shipped). The provision's title is the fallback and never
  the pest title. Cambridge inspectors write up mouse droppings
  plainly: about a fifth of its inspections since 2024-11 trip the text
  rule, and 90 of the 431 places shipped are F's (NYC is 17%). Schools,
  day care, churches, camps and pharmacies go by name; Harvard's dining
  halls (HUDS) stay. `fetch_berkeley` (`izax-e46a`): a snapshot of ~750
  facilities, each with the date of its LAST inspection and ten 0/1 flags
  (major and minor for five risk factors); no text, no score, no ZIP, no
  coordinates. Major is priority, minor priority foundation; no major flag
  was set on any row on 2026-11-30, so every Berkeley place is an A (100,
  98 or 96). A market's deli, bakery and meat counter are a row each under
  one id and date: `_berk_build` takes them together and a flag on any
  counts. The city's program codes are stripped from names ("CEDAR MARKET -
  1642", "... 1099/1615"). Both are `metro` '' and neither holds.

- **Maine (CDC Health Inspection Program) is scored on the state's
  critical mark; Vermont ships the state's Rating Score.** Both statewide,
  Sundays (2026-12-03). **Maine** (`fetch_maine`, `apps.web.maine.gov/
  online/hip_search`, group 'Maine'): a date-range search (CSRF form, then
  the results page; the row count must equal "N inspections found", 31-day
  chunks) lists every licence's inspections with the licence TYPE; only
  eating places ship (`ME_SHIP_TYPE_RE`: tiers, takeout, limited menu,
  eating and catering / lodging / campground, 'MUN - ' municipal ones),
  not schools, mobile, temporary, catering-only, lodging, pools or tattoo
  licences. Each inspection page prints the purpose, the state's
  Passed / Failed, "N Critical, N Non-critical" and the cited lines (a
  critical line in a red span). REGULAR visits only. A line is the Food
  Code section and the state's standard sentence ("6-501.111.(C) - Pests
  found on premises due to not using proper methods ..." is that sentence,
  not a recorded pest: the text rule does not fire on it). A licence that
  is also a campground or lodging cites those rules on the same page
  (`8.A.4`, `10-A.(1).a`), counted on some pages and not others: only Food
  Code lines (`ME_FOOD_CODE_RE`) ship, the counts must match either all
  lines or the food lines, and a visit citing only the other rules is that
  licence's and is skipped. No score: critical = priority, the rest core,
  100 - 5P - C. The state's Failed caps the inspection at 79, a C at best
  (`ME_FAILED_RISK_CAP`, owner decision 2026-12-04, like Taney County's Fail). The site dropped a
  burst of 23 page reads on the first run, all readable a minute later:
  failed pages are read once more after `ME_REREAD_PAUSE`. Every run
  re-reads `ME_REREAD_DAYS` (75; the state posts about a month late).
  Sample (2026-09-19 on): 197 routine inspections, A 134, B 46, C 8, F 9.
  **Vermont** (`fetch_vermont`, `vtdoh.safefoodinspection.com`, group
  'Vermont'): an ASP.NET search on each establishment's MOST RECENT
  inspection date (so [start, today] lists everyone with a visit since
  start), 15 rows a page, each row carrying its past inspections; every
  routine visit in the window (latest or past) has its report opened (a
  postback answering `ExternalFileViewer.aspx?ID=..&Key=..`, a PDF read by
  the stdlib reader, `_vt_report`). The report gives the licence types,
  the state's 44-item form with the critical items starred, "Total Debit
  Points" and "Rating Score" (100 - debits), and each cited line as item,
  rule (5-2xx.yy), 'C' when critical, the standard sentence and the
  inspector's words. The Rating Score ships as the score
  (`original_score` too); the 'C' only labels the line. A report is unread
  (dropped, held) unless score = 100 - debits, the grid's score and date
  agree and debits and lines are both zero or both not. Restaurant,
  commercial caterer (store delis, coffee shops) and commercial bakery
  licences ship; school, home, fair-stand and lodging licences do not, and
  schools and a Friends meeting house licensed as caterers go by name
  (`VT_EXCLUDED_NAME_RE`). The report can leave the street out; the grid's
  'street City, VT zip' supplies it. The pest item's standard sentence
  ("Insects, rodents and vermin inadequately prevented from entering ...")
  does not trip the text rule; inspectors write the finding after it, and
  recorded droppings do (9 of 163 sampled, all real). Every run reads the
  last `VT_REREAD_DAYS` (30). A date range whose pages hold fewer rows than
  its "N record(s) found" is read once more after `VT_REREAD_PAUSE` before
  the fetch fails (2026-12-24: 168 of 179 for the range ending that day,
  all 179 an hour later; the failure had cost the whole state's run). Sample (2026-11-03 on): 163 routine
  inspections, A 133, B 28, C 2 by score, 9 F's by recorded mice.

- **Dover NH is read from the city's inspection map layer, letters only**
  (`fetch_dover_nh`, `DVR_`, slug `dovernh`, Sundays, 2026-12-28). Dover is
  one of the 15 self-inspecting towns the state's list leaves out. Its
  Health Inspection page embeds an ArcGIS web map whose hosted view
  `HealthInspectionsView` (`DVR_LAYER`, anonymous) lists every licensed
  place (211): name, street with no town, the LATEST inspection's date
  (midnight Eastern, `_us_eastern_date`) and letter, and a point. The
  city's scale is the state form's: 90-100 A, 80-89 B, 70-79 C, below 70
  "immediate intervention" (the layer's D). No number and no finding, so
  the letters ship at DineScores' band middles (`DVR_LETTER_SCORE` A 95,
  B 85, C 75, D 65, an F), `original_score` None, `results` 'Grade <letter>';
  no letter yet ships nothing, an unknown one raises. The layer is read
  whole each run and rows dated in the window ship, never later than
  `DVR_REREAD_DAYS` (120) back, so history builds week by week. Names: a
  company before '•' goes, '<company> dba <name>' ships the trade name, a
  trailing owner and legal suffix go ('<name>, <owner>, L.L.C.'). Shops,
  hotels, the county jail, a warehouse, a pasta plant, pantries, beer
  stores, lodge and church halls and field and arena stands go by name
  (`DVR_EXCLUDED_NAME_RE` plus the city-table rules); schools, care homes
  and the hospital's cafés ship tagged. ZIP 03820 for every street address
  (03821 and 03822 are PO boxes). First read 2026-12-28: 176 places shipped
  (A 162, B 9, C 4, D 1), 35 left out by name or with no letter. Tests:
  `tests/test_dover_nh.py`.

- **The Farmington Valley Health District CT posts a rating per inspection
  on a page per town; a rating ships as the middle of its band.**
  `fetch_fvhd` (`FVHD_`, group 'Farmington Valley Health District CT', slugs
  `fvhd` / `farmingtonvalley` / `farmingtonct` / `simsbury` / `avonct`,
  Sundays, 2026-12-22) reads fvhd.org/environmental-health/food/
  food-ratings/<town>/ for its ten towns (robots.txt allows it): an
  accordion item per place with its street (or the mall or store a counter
  sits in), 'Current Rating: <letter> – <date>' and the ratings before it,
  under the system the district adopted in 2025 (A Excellent, B Good, C Fair,
  U Unsatisfactory, given with each inspection from the violations likely to
  cause illness, repeats and the history). The pages are typed by hand (the
  dash, the year's century or a tag in the middle of the date vary): a
  paragraph is read with its tags stripped. No score or finding is
  published: a rating ships as its band middle (A 95, B 85, C 75, U 65, the
  settled rule for letter-only sources: Mohave, Rockwall, Longview),
  `original_score` None, `results` 'Rating <letter>'; the pre-2025 archive
  pages are another system and are not read. The town is the page's; no ZIP
  (geocoded); a 'Mobile' location, camps, food trucks and stands ship
  nothing, schools and care homes ship tagged. Records link the town page
  (`SEARCH_PREFIXES`). Every run reads the ten pages and ships ratings from
  `FVHD_REREAD_DAYS` (120) back, from 2025-01-01; nothing is held; under
  `FVHD_MIN_PLACES` (300) places raises. A page that does not answer is asked
  twice more (`FVHD_RETRY_WAITS`, 15 and 60 s): the first history load timed
  out on all ten pages at once (2026-12-23) while every runner type read
  them minutes later. `metro` 'Hartford'. First read
  (2026-12-22): 526 places, 1,368 ratings, A 1,143, B 158, C 37, U 30.
  Tests: `tests/test_fvhd.py`.
