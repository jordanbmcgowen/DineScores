# Sources: Arizona, Nevada and New Mexico

Las Vegas (SNHD) is in `../workflows.md`; Pima County in `../vendor-sites.md`
(Hedgerow); Santa Cruz and Navajo counties in `../myhealthdepartment.md`. The
Yavapai note also covers DeKalb County IL and Johnson and Christian counties
MO; the Albuquerque note also covers New Hampshire.

- **Maricopa County has no date filter outside a reCAPTCHA-gated report,
  which is never used or worked around.** Every run re-lists all ~21.7k
  permit pages (~52 min at `MCESD_LISTING_RATE`=7/s) before any detail page:
  a listing cut ships nothing (held, 'skipped'), a detail cut drops the
  newest tail (held). The county posts ~5 days late: `MCESD_POSTING_LAG_DAYS`
  (21) widens every window and `--skip-known-inspections` keeps the re-read
  cheap for embedded restaurants. One county item can cite several Food Code
  sections, each its own violation line; a header Priority tally above the
  citations read means a missed citation (page unread), below means a
  suspension/re-inspection/corrected-on-site item the county does not tally
  (logged). Grades are the county's voluntary cards, so `results` says 'Not
  Participating' for ~a third of inspections while risk_score is computed.
  Freshness has no per-permit scope: an unread permit page in a backfill run
  holds the window at the backfill's start; `scripts/backfill/freshness_copy.py`
  reports such a pinned entry, and for an existing group refuses to move it
  backwards.

- **Incomplete Maricopa reports are never scored by guessing.** Some pages
  print free-text observations or local MCEHC citations without a P/PF/C
  tier, and a header can be followed by `Data Not Currently Available`.
  These remain dropped, with an explicit reason, not clean. Answered but
  incomplete reports persist in the source's `pending_details` freshness
  metadata without the generic three-run expiry. Every weekly retry includes
  them outside the normal date window, even if their listing disappears or
  a different same-day inspection is already embedded. Only a complete read
  removes one; do not clear the queue or move freshness forward by hand.
  Since 2026-11-26 a queued report does NOT also hold the window (the queue
  already retries it; the hold pinned the county at 2026-09-20 for good) and
  only a NEW pending report, or `MCESD_UNREAD_ERROR_MIN` fresh unread pages,
  turns the run red; the known queue is a note on the report row. Since
  2026-12-24 only a page this reader could not read ('unread') counts: a new
  report the county published with no tier or as 'Data Not Currently
  Available' (one or two a week) is named in the note, not red (eight red
  runs in a row to 12-24 for nothing anyone could do).
  A queued report the portal ANSWERS and that is still incomplete never
  counts toward the detail breaker (`MCESD_BREAKER_TRIP`): the queue is read
  oldest first, ahead of every fresh page, and once 25 of its reports were
  older than the weekly window (74 queued on 2026-12-22 after a history
  chunk found 36 more from 2025; 57 older than the window) the breaker
  tripped before the first fresh page: a run shipped nothing and said
  "portal blocked" while the portal answered every request (fixed
  2026-12-24). A queued report the portal REFUSES still counts. Before
  calling Maricopa blocked, check that the failures are downloads, not
  the queue.
  Florida's rows with blank or unreconciled official counts work the same
  way: `pending_rejected` in its freshness entry, re-checked every run
  whatever the window, red only when new, never a hold.
  See `docs/maricopa-incomplete-reports-2026-11-08.md` for the 12 live cases.

- **Yavapai County AZ and DeKalb County IL are West Virginia's form;
  Johnson and Christian counties MO publish their own 0-100 score.** Four
  more tenants of the MyHealthDepartment portal (2026-11-30, 'MHD metros
  (Thursday)', slugs `yavapai`, `dekalbil`, `johnsoncountymo`,
  `christiancountymo`; about 400 rows a month between them before the
  filters). **Yavapai** (`az_yavapai`: Prescott, Prescott Valley, Chino
  Valley, the Verde Valley): no score (0 on every row), a line is 'NN:
  S-SSS.SS (..) <words> Corrective Actions: <standard advice and what staff
  did>', read by the West Virginia reader as it stands (`'tiers':
  'wv-form'`, `'line_rewrite': 'wv-form'`, `clean_share_max` 0.9). The
  county's own code ('YCHC (1-6-102)': food worker cards, temperature
  logs) has no Food Code section and takes its form item's tier. Routine
  visits and re-inspections of the `Food` program; hospitals and care
  homes, mobile units, commissaries, caterers, processors, non-profit
  institutions and school and day-care kitchens go by permit type. Sample
  (25 reports, 42 lines: 32 tiered by section, 10 by item): routine A 18,
  B 3, C 1; 6 of 22 routine reports cite nothing. **DeKalb County IL**
  (`dkchd`: DeKalb, Sycamore, Genoa, Sandwich): the same form, but the
  county prints its own tier after each citation ('3-501.17 A (Pf)',
  '3-302.11 A (2) (P)', '4-602.11 E (C)', once a bare '5-205.15 P'), and
  `'tiers': 'il-form'` (`_il_form_tier`, `_il_form_score`) takes that word
  first (40 of 42 sampled lines): the Food Code table would call a dirty
  ice machine under item 16 priority where the county says core. A bare
  letter counts only as P or Pf, since a bare C can be a paragraph; a line
  with no printed tier is read like West Virginia's. Each item once, 100 -
  5P - 2PF - C. Permit types are risk classes ('Class B No Catering'), so
  school, church, day-care and care-home kitchens go by NAME
  (`MHD_INSTITUTION_NAME_RE`, an `exclude` on `establishmentName`; 'Old
  School Pizza' and Church's Chicken stay); food pantries, seasonal and
  mobile units, vending and shared kitchens by type; a truck sits in the
  city 'Mobile Truck'. The portal's 'Dekalb' ships as 'DeKalb' (`city_map`).
  Display name 'DeKalb County IL': Georgia has one too. Routine and
  Follow-Up visits. Sample: 15 reports with lines, A 12, B 3; 10 of 25
  empty, half of them follow-ups and complaints. **Johnson County MO**
  (`johnsoncounty`: Warrensburg, Knob Noster, Holden) and **Christian
  County MO** (`christian`: Nixa, Ozark): `'score_scale': '100'`, the
  county's score shipped as it is (Johnson's is not one point a line: 85
  on seven lines, 17 on twenty-nine). Routine visits ONLY: Johnson's
  Follow-Up reprints the routine visit's lines and score with 'CORRECTED
  <date>' on each (two visits at 17 would weigh a place down twice), and
  Christian's Reinspection carries no score. Both keep the food form only
  (`inspection_types`; temporary and seasonal events have their own),
  drop school, temporary, seasonal and fundraiser permits, and drop a row
  whose state is not Missouri (a licence holder's mailing address in
  Kansas; `MHD_NOT_MISSOURI_RE`). Johnson's 'Knob' is Knob Noster. Lines
  are 'NN: <words>' (Johnson) and 'NN: S-SSS.SS <words>' (Christian, its
  own item numbers up to 95) and ship as written; tiers are keyword
  labels, since the score is the county's. "Gap under the door, seal to
  prevent pest entry" and a can of Raid stored with food do not trip the
  text rule; recorded mouse droppings do (checked on the 262 sampled
  lines). Sample of routine visits: Johnson A 13, B 2, C 3, F 2 (the
  county's 65 and 17); Christian A 14, B 4, C 2.

- **Albuquerque NM ships the city's score and verdict; New Hampshire
  publishes priority violations only.** Sundays (2026-12-07).
  **Albuquerque** (`fetch_albuquerque`, `ABQ_`, slug `albuquerque`): the
  city's EnerGov inspections are a Socrata dataset (`tjav-xdn8`) that
  answers only a signed-in user; the city's public Info Connect site
  (`albuquerquenm-cc.connect.socrata.com/api/download_dataset.json`)
  serves the same rows as one ~27 MB CSV, read whole every run. 'Routine
  Food Establishment Inspection' rows only (retail food, pools, mobile,
  processors, temporary events and pre-opening visits are other types);
  the city's 0-100 `violationscore` ships, capped by its verdict
  (Conditional Approved 79, Unsatisfactory and Closure 65: settled
  policy). No lines are published (the row's `eh_vio_count` is the
  count). Scheduled / Requested rows are visits not made yet. Name is the
  `dba` when set, else `companyname`; care and senior services by name.
  No holds, `ABQ_REREAD_DAYS` (60) back; under `ABQ_MIN_ROWS` or a lost
  column raises. Sample (2026-12-07, routine since 2025-12): about 150 a
  month. **New Hampshire** (`fetch_new_hampshire`, `NH_`, slug
  `newhampshire`): DHHS's Salesforce Experience site (`nh-dhhs.my.site.com/
  fsre`, results since 2025-12-15) answers its guest user's Apex calls
  through `/s/sfsites/aura` (`_nh_apex`; the Aura framework id and app hash
  are read from the page each run, `_nh_context`). The search matches the
  postal code from its start and stops at 4,000, so licences are listed by
  ZIP prefix ('0300'-'0389' and '300'-'389' for ZIPs typed without the
  zero; a full prefix raises), then every licence's `getDetail` (~9,700
  calls, ~6 min). 'Full Inspection' visits ship ('Observation Inspection'
  is a follow-up or spot check). Only PRIORITY violations are published
  ('4-501.114 -P'), so the score is 100 - 5 per distinct priority section,
  like Anne Arundel's critical items; the header count must equal the
  lines or the visit is unread. Lines are `NH_SECTION_TITLES` wording plus
  the section (none names pests or sewage), else 'Food Code <section>'. A
  few visits are typed a year ahead ('Dec 30, 2026' on 2026-12-07): a date
  after today ships nothing. No type field: schools, hospitals, camps,
  care homes, churches and dairy-farm licences ('DFA - ') go by name, a
  licence outside NH by state. No holds; `NH_REREAD_DAYS` (60) back.
  Tests: `tests/test_albuquerque_nh.py`.

- **Washoe County NV (Reno) is Accela Citizen Access: a permit export,
  then one report PDF per inspection.** `fetch_washoe` (`WASH_`, group
  'Washoe County NV', slug `washoe`, Sundays, 2026-12-11) reads
  aca-prod.accela.com/one (agency WASHOE). Every POST needs Referer and
  Origin or the site answers a CSRF error. A permit-number search of
  '%FOOD' lists every food permit and its grid's export
  (`Export2CSV.ashx`) returns all of them as CSV, uncapped (~7,400 rows,
  about 80 s; no address, no record id). Active permits of
  `WASH_SHIP_TYPES` (restaurant, bar, snack bar, deli, bakery, meat
  market, grocery; school and child-care kitchens tagged) are opened one
  by one: an exact permit search redirects to CapDetail.aspx, then the
  attachments list (same session) names the reports
  `Food_Establishment_Inspection_Report_SSRS_<stamp>.pdf` (since about May
  2025; the older "ehs amo" scans have fonts with no ToUnicode map and are
  not read) and a postback downloads each. `_wash_report` reads the header
  (name, address, date, permit, visit type, the critical risk factor
  count, the rating Pass / Conditional Pass / Fail / Closed), the IN / OUT
  grid (51 items, lettered ones like '15b') and the violations with the
  inspector's words. An item written up under a grid item left IN or blank
  still counts. No score is published: 100 - 5 per critical item - 2 per
  other risk-factor item (1-30) - 1 per good-retail item (31-51), each
  item once; the rating caps (Conditional Pass 79, Fail and Closed 65; the
  county: 3-5 critical violations is a Conditional, 6+ a Fail). Routine
  and Announced Routine visits only. Unread (dropped, held): fewer than 55
  grid items, more critical items than risk factors out, an unknown
  rating, no date, an item cited that the form does not have (2026-12-12,
  after the first history load left 67 unread and 113 without a town:
  'Failed' caps like Fail; a status left on the form's 'SELECT' ships
  uncapped on its items; an empty Date box takes the attachment's upload
  day when the visit times are filled in; an item left unmarked counts as
  a grid row, and the spring 2025 layout prints the mark after the title;
  'School Kitchen Routine' is a routine visit; a form not filled in, or
  one with under `WASH_MIN_MARKS` (10) items marked and no pest or sewage
  closure, is left out, never held: a car through the wall closed one
  place). Some reports
  print the street alone: the town comes from the record page's address on
  the same street (or the same house number and street word: 'Suite 111'
  and '#111'), a county address from its ZIP (`WASH_UNINCORPORATED`).
  Lines are 'NN: <words>'; with no words the pest and sewage items ship in
  the registered wording. Every run re-reads `WASH_REREAD_DAYS` (21) of
  report stamps; about 3,000 permits are opened each week (~2 requests
  each, 4 workers). A permit page the site does not answer is read once
  more at the end, after `WASH_REREAD_PAUSE`, with 2 workers (730 of 3,056
  went unanswered on 2026-12-14), and the log counts unread permits by
  reason. Tests: `tests/test_washoe.py`.

- **Pinal County AZ lists a rolling twelve months by rating class; its
  rating caps a Needs Improvement at a C and an Unacceptable at an F.**
  `fetch_pinal` (`PNL_`, group 'Pinal County AZ', slugs `pinal` /
  `pinalcounty`, Sundays, 2026-12-13) reads the county's own ASP.NET search
  (app1.pinal.gov/search/foodinspection-search.aspx; no robots.txt, no
  captcha). The form searches by town and month or by rating class and year;
  a run reads every rating class (E, S, N, U) of every year the form offers,
  ten rows a page, each page a postback of the page before (its view state),
  a session per class and year (`_pnl_class_rows`; the pager links ten pages
  at a time and '...' for the next ten). The listing reaches back twelve
  months and no further (2,581 rows at 1,238 places on 2026-12-12: E 2,369,
  S 184, N 28, U 0), so older history builds from the runs. A class that
  fails is read once more; a listing that still does not read, or the
  deadline cutting it, ships nothing and holds the window (a partial list
  must never read as a quiet month), and one under `PNL_MIN_ROWS` (1,200)
  raises. A row is the name, date, rating letter, street, town and the id of
  its page, `FoodInspection-Details.aspx?id=<n>.0000`, which opens with no
  session and is the official record link (`_pnl_get_page`, a cookie-less
  GET). The page: labels (establishment, 'street TOWN zip', type, rating,
  date, purpose), the 2017 FDA form as 57 grid rows (item 47 is printed on
  two rows; `PNL_GRID_SUFFIXES` are the rows' ids; In / Out / Out-Corrected
  / Out-Repeat / N/A / N/O on the risk factors, an X on the good retail
  practices, a COS and a Repeat box), a table of the items written up (item
  number, then each Food Code citation as '3-501.16 (A)(2) <title> (P)', the
  rule's text pasted under it and the inspector's words), the inspector's
  Comments and a temperature box. The page's phone, permit holder and permit
  number are never read. No score is published: a citation's tier is the one
  the county prints after its title; where it prints several ('(Pf, C)') the
  Food Code's for the paragraph cited (`_pa_code_tier`), else the keyword
  tier when it is one of those printed, else the least severe; with none
  printed the Food Code's, else the form item's usual tier (plumbing, item
  51, core unless the words name backflow). Each form item once at its most
  severe citation, 100 - 5P - 2PF - C (`SOURCE_TIER_SOURCES`). The county's
  rating (its code 8-407.11) goes to `results`: Excellent (no priority or
  priority foundation item out), Satisfactory (some out, every priority item
  corrected), Needs Improvement (a priority violation not corrected during
  the visit), Unacceptable (an imminent health hazard). Needs Improvement
  caps at 79 and Unacceptable at 65 (`PNL_RATING_CAPS`, the settled verdict
  rule; an Unacceptable for a fire or building damage with no pest or sewage
  on the page does not cap, `CCEH_NOT_HEALTH_RE`); Excellent and
  Satisfactory cap nothing. A line is '<item>: <sections> <the inspector's
  words>' plus "Corrected on site." / "Repeat violation." from the grid when
  the words do not already say so. The pasted rule never ships
  (`_pnl_own_words` drops lines that read as the rule: paragraph letters,
  'shall', the code's capitalised terms), nor does the citation's title
  beside words; under four words the title ships with them, and a pest or
  sewage title never does: item 38 ships in the registered pest wording
  (pest chip, no F), item 52 as 'Wastewater properly disposed', any other as
  the form row's title. An item written up under a row the grid leaves In
  counts (121 of 435 sampled blocks: inspectors write up core items without
  ticking the row); an item marked out that the table does not write up,
  another day's or place's page, an unknown mark or rating or a grid that is
  not the 57 rows leaves the page unread: logged by its reason, never held
  (it reads the same next week; `PNL_UNREAD_ERROR_MIN`, 20, that are most of
  a run raise). A page that does not download holds its day; a 401 / 403 or
  a challenge page stops the run and reports 'blocked', never retried.
  Comments ship as inspector's notes without the county's standard sentences
  (`PNL_NOTE_BOILER_RE`) and contacts; the temperature box ships as one
  'Temperatures recorded: ...' note that is never counted, except a remark
  or a 46-134 F reading in it, which ships as a note Jev may count. Routine
  visits only (follow-ups, complaints and pre-opening visits ship nothing).
  Eating, drinking, bakery and retail outlet types ship; a school, day care
  or institution type ships tagged by its kind; mobile, seasonal, temporary,
  concession, catering, commissary, vending and processor types do not. By
  name: jails, pantries, fuel stations, liquor and dollar stores,
  pharmacies, culinary classes, festival stands, hotels with no food word
  and lodge or church kitchens that name no kind. Names lose legal suffixes,
  a town or its initials typed after a dash ('- CG', '- STV', '- AJ') and a
  store's own counter ('- Deli', which goes to the visit type: 'Routine
  (Deli)'); a brand's counter or a bar keeps its name. The town is the list
  row's (`PNL_TOWNS`, a slip within `PNL_TOWN_CUTOFF`; a town outside the
  list stays as typed), else read off the end of the page's address; the ZIP
  is the page's. No point (geocoded), `metro` ''. Every run re-reads
  `PNL_REREAD_DAYS` (30), one request a second (`PNL_DELAY`), two workers on
  the report pages: the whole listing (about 260 postbacks, some ten
  minutes; nothing is logged until it ends) and the report pages of the last
  30 days (178 on 2026-12-13), eleven minutes in all. Sample (228 pages
  across the four classes, 2026-12-12): 207 ship, none unread; Excellent
  104, all A; Satisfactory 75, A 63 and B 12; Needs Improvement 28, C 26 and
  F 2 (on their items alone A 10, B 12, C 4, F 2); nine records with a
  recorded pest or sewage line. Live window (2026-11-13 to 12-11, run
  2026-12-13): 2,581 visits listed, 178 opened, 170 inspections at 163
  places in 664 seconds, none unread; A 165, B 4, C 1 (the one Needs
  Improvement); 2 with no ZIP. Tests: `tests/test_pinal.py` (pages built in
  the site's markup, made-up places).

- **Mohave County AZ publishes a rating per inspection in a monthly PDF
  list; a rating is graded at the middle of its band.** `fetch_mohave`
  (`MOH_`, group 'Mohave County AZ', slugs `mohave` / `kingman` /
  `lakehavasu`, Sundays, 2026-12-21) reads the Department of Public
  Health's Food Safety Inspection Reports page (mohave.gov; robots.txt
  keeps crawlers out of /bin/, /config/, /umbraco/ and the like only) for
  the links 'food-safety-inspections_<YYYY>-<MM>-<mon>.pdf' (one a month
  since January 2025; under `MOH_MIN_LINKS` raises), then every list whose
  month reaches the window, never later than `MOH_REREAD_DAYS` (75) ago.
  A list is three areas ('KINGMAN & NORTH STRIP AREA', 'BULLHEAD CITY
  AREA', 'LAKE HAVASU CITY AREA'), each a table of inspection date,
  rating (headed 'Status' before September 2025), establishment, address
  and permit description, cells wrapping to lines below; the fonts are
  Type0 with their descendant font inline, read with Corinth's `_cor_lines`,
  and the columns come from each header row (`_moh_rows`). No score or
  finding is published: Jordan's decision of 2026-12-14 grades Excellent
  95, Satisfactory 85, Needs Improvement 75, Unacceptable 65
  (`MOH_RATING_SCORE`, the letter rule's band middles), 'Closed' at 65 as
  every closure, `original_score` None, `results` 'Rating <word>'; 'N/A'
  (packaged retail, follow-ups), 'Scheduled' and 'UnSelected' rows ship
  nothing. Permits: food service types I-III, bars and lounges, bakeries,
  school main kitchens (tagged school) and day care / nursing home / senior
  kitchens (tagged by name) ship; mobile units and peddlers, retail and
  packaged food, satellites, concessions, drink dispensers, meat markets
  and caterers do not (`MOH_SKIP_RE`; a word wrapped mid-word, 'CONFECTIONAR
  Y', is joined, never 'TYPE I'). The visit type names the permit kind
  (`_moh_kind_label`), so a restaurant's food and bar permits inspected the
  same day are two reports and the worse grades the day. The town is the
  ZIP's (`MOH_ZIP_TOWNS`, typed towns in `MOH_TOWN_WORDS`: 'LHC', 'BHC', 'GV'
  ...; Beaver Dam shares Littlefield's ZIP and is read as typed); an
  address with no town takes the town of the same name and house number on
  another row, else its area's one town (Bullhead City, Lake Havasu City),
  else ships nothing; P.O. boxes ship nothing. A list that does not
  download or holds under `MOH_MIN_ROWS` rated rows holds its month and
  turns the group red. No point (geocoded), `metro` ''. First read
  (2026-12-21, January 2025 to October 2026): 4,037 inspections at about
  2,400 places, A 2,100, B 1,278, C 654, F 5. Tests: `tests/test_mohave.py`.

- **Yuma County AZ's ratings layer keeps each permit's latest rating;
  the permit number's letter is its class.** `fetch_yuma` (`YUM_`, group
  'Yuma County AZ', slugs `yuma` / `yumacounty`, Sundays, 2026-12-21) reads
  the layer behind the Public Health Services District's Restaurant Ratings
  app (`YUM_LAYER`, the county's own ArcGIS server; the app is the official
  record link): one row per permit (1,090 on 2026-12-21; under
  `YUM_MIN_ROWS` raises) with its code, name, street, town, the date of its
  latest inspection (noon Arizona time, stored as 19:00 UTC) and a rating,
  E / S / N / U (a few spelled 'E=EXCELLENT'), or NIO (not in operation,
  ships nothing). Read in ONE query checked against the layer's count: the
  server fails any `resultOffset` query (`_yum_layer`). Ratings are graded at
  their band middle like Mohave's (Jordan's decision of 2026-12-14: 95 / 85 /
  75 / 65), no lines. The code's first letter is the permit class
  (`YUM_SHIP_CLASSES`): E eating and drinking, B a store's bakery, G a school
  (tagged school), K care homes and senior kitchens (tagged by name), F
  preschools and child care (tagged childcare) ship; R retail, M markets,
  D distributors, I and P stands and events, A and C others ship nothing.
  Foothills is filed under Yuma (its postal town); a town typed after the
  street ('... SOM') is cut. The whole layer is read every run and rows
  dated in the window ship, never later than `YUM_REREAD_DAYS` (90) ago, so
  history builds from the runs (the layer reaches back to 2024-04 only for
  permits not inspected since). No ZIP or point (geocoded), `metro` ''. First
  read: 784 inspections, A 510, B 222, C 49, F 3. Tests: `tests/test_yuma.py`.
