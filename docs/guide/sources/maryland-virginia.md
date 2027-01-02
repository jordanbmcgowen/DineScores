# Sources: Maryland and Virginia

Virginia's 33 VDH districts: form scoring in `../grading.md`.

- **Montgomery County MD re-types a place on every licence record; a place
  ships under one spelling, and the table that says which must be there**
  (2026-12-12). The county's dataset carries the name, address and town of
  the LICENCE an inspection was filed under, typed again at each renewal
  ('SILVER SPRING' and 'Silver\xa0Spring' with a no-break space,
  'Gaitherburg', '900 Ellsworth Dr' and '900 Ellsworth Drive', "PAPA
  JOHN'S PIZZA #0668" and 'Papa Johns Pizza'), and the id hashes all three:
  until then one place was stored under two or three ids (Silver Spring was
  two cities, 5,322 stored places were 4,902). `_moco_place` gives a row the spelling it ships under: the town from
  `MOCO_TOWNS` (`_moco_town`: abbreviations, a slip within
  `MOCO_TOWN_TYPO_CUTOFF`, a state or ZIP typed after it, a street typed in
  its place; else the ZIP's town, `MOCO_ZIP_TOWNS`; else `MOCO_NO_TOWN`,
  'Montgomery County', where address-less food trucks end up), the address
  without its full stops (`_moco_address`), the trade name after 'dba'
  (`_moco_name`: the licence holder before it is often a person), and for a
  place the county spells more than one way the one spelling
  `data/moco_place_aliases.json` keeps (501 spellings of 264 places, keyed
  by `_moco_spelling_key`: the letters and digits of name and address plus
  the ZIP). An inspection listed under several
  spellings ships under the one in the newest daily snapshot
  (`max(:created_at)`). The id hashes the spelling, so a run without the
  table would file those places under new ids again: a missing file, or one
  under `MOCO_ALIASES_MIN` (250) spellings, stops the fetch.
  `scripts/moco_places.py` builds the table and moved the stored rows
  (`read` takes the county's table, every spelling of every inspection, and
  the site's row of every stored place, from an `export-d1.yml` artifact of
  'Montgomery County Open Data'; `table` folds the spellings, `--show`
  prints every fold for review; `apply` writes the seed and the same move
  in data.js, `data/storefront_pins.json` and `data/city_sizes.json`).
  Spellings are one place, never on the name alone, when (1) name and
  address have the same letters and digits in one ZIP; (2) the county no
  longer uses a spelling and every inspection once filed under it is now
  under one other spelling at the same street address (a rename) or under
  the same name in the same ZIP (an address corrected); (3) name (legal
  words, accents and punctuation aside), ZIP, house number and street
  agree and what is left does not contradict: 'Ste 100' and nothing are one
  place, 'Ste 100' and 'Ste 2200' two, as are 'Tacos El Rey #3' and '#8'
  at one commissary, and a small number or roman numeral in a name ('#2',
  'II') is never joined to the name without one.
  `data/d1_seed_2026-12-12_moco_places.sql.gz` filed 2,089 places under a
  new id and joined 420 stored rows into another (402 places stored more
  than once), each old id answering 301 through `restaurant_redirects`: the row with the newest inspection stays,
  the others' inspections join it, an inspection stored under both
  spellings is kept once (17), a second report of one day keeps a
  row of its own under the id `write_d1_sql` gives it (11), and
  the weighted score is recomputed from the joined history under
  `nyc_dedupe.py`'s rule (47 places; seven letters moved, four A to B and
  three B to A, each on a visit that had sat under the other spelling: a
  Fail filed under '2040 All Hallows Ct' beside the 100 under '2040 All
  Hallows Court'). An embedded record of a joined place takes the joined
  history too (`h`, `ic`), so its score is the blend of what it shows.
  Every statement is guarded, so the seed loads twice safely. The table lists
  only places the county has spelled more than one way SO FAR: a new
  spelling of any place ships as typed, under an id of its own, until the
  tool is run again (`read`, `table --write`, `apply --write`), as
  `nyc_dedupe.py` is for NYC. Left alone on purpose: nine inspection
  numbers still stored twice, seven that the county lists under two places
  the rules do not join (a truck filed at two addresses, two businesses at
  one) and two the county re-dated inside one place. Tests:
  `tests/test_moco_places.py`.

- **A Montgomery County MD violation corrected during the inspection is a
  violation, and the county's marks ship as words** (2026-12-12; owner's
  card pick pending when written: do not merge the change before it). Each
  of the dataset's 16 compliance columns holds one of seven values: In
  Compliance, Not Observed, Not Applicable (nothing cited), Not In
  Compliance, Not In Compliance Repeat Violation, Corrected Onsite and
  Corrected Onsite Repeat Violation (all four a citation). Until then the
  fetcher read only values containing "not in compliance": of 14,863
  inspections since 2024-06, 1,904 whose every citation was corrected on
  the spot read as clean (cold holding: 454 not in compliance, 1,988
  corrected on site), and the repeat mark was never shown. A category is
  cited when any daily-snapshot variant of the inspection cites it
  (`MOCO_CITED_RE`, `_moco_violations`); its line is the category's phrase
  (`MOCO_CATEGORIES`, unchanged, so an unmarked line keeps its Jev cache
  key) plus "Corrected on site." and "Repeat violation." from the newest
  variant that cites it (`_moco_line`). The tier is the unmarked phrase's:
  a mark never moves a score. Measured on those rows: 3,012 inspection
  scores change and 75 of 4,907 places move a letter (73 A to B, 2 A to C;
  F unchanged at 119). The county's pest line, "Evidence of rodents or
  insects observed", is its "Rodents and Insects" column's phrase, not a
  sighting, but the text regex reads it as one; only Jev's cached answer
  for that exact wording kept it off an F. Its four wordings (bare and
  with each mark) are registered whole-line in
  `jev_reader.CITED_PEST_ITEM_TITLES` (pest chip, "Pests found", no F),
  and `_apply_to_record` now counts a line the code read as a cited pest
  item as judged, so a record none of whose lines Jev answered still keeps
  that reading (before, such a record of ANY source fell back to the regex
  whole, cited titles included). With the reader off (no key) the regex
  still makes that line an F, as it always did. The sewage line marked
  "Corrected on site." (5 inspections in the history) is left to Jev: the
  regex does not fire on it and an added F needs 0.7. "Repeat violation."
  adds a false hygiene chip in the regex-only path (the chip regex's bare
  "eat" matches "Repeat"), for every source that ships that mark; Jev's
  chips are not affected. The audit strips the county's marks
  (`data/qa/allowlist.json`, `strip` > `montgomery`) and, for every source,
  takes the site's own mark words off a shipped line before looking for it
  in the source (`SITE_MARK_RE` in `scripts/source_qa.py`: three short
  category lines plus "Corrected on site." read as words the county never
  published, 18 review flags on the first branch audit). Still keyword-tiered:
  nutritional labelling scores 5 points and pests, running water, ill
  workers and toxic substances 1, a grading question not yet put to the
  owner. Tests: `tests/test_moco_places.py`, `tests/test_jev_reader.py`.

- **Fairfax County VA is read from one report PDF per inspection, dated in
  Eastern time** (2026-12-10). `fetch_fairfax` reads the county's ArcGIS
  layers (layer 0 places, layer 1 inspections since December 2024, routine
  visits only); until then only the result shipped, as a made-up score
  (Passed 95, Partial Pass 80, Failed 55, Self Closed 45), and every Fairfax
  place showed "details aren't on DineScores". Each row's `WEBSITE_LINK`
  answers the inspection's report from the county's Accela site, a three-
  to-seven-page PDF (`_ffx_report`): the FDA form's IN / OUT grid (56
  items, 29 on a risk factor inspection), then "The following are Priority
  / Priority Foundation / Core violations:" and each cited provision with
  its form item, the Observation (the department's sentence and the
  inspector's words) and a Corrective Action (never shipped), then
  COMMENTS (notes, standard sentences dropped by `FFX_NOTE_DROP_RE`, a
  whole-sentence match). No score is published: each form item once at its
  most severe tier, 100 - 5P - 2PF - C; Failed, Failed - Self Closed, a
  8-404.11 voluntary closure or a 46.38 permit suspension caps at 65.
  Partial Pass is not capped (it means a follow-up was required). A report
  is unread (dropped and held per inspection) unless its number and date
  are the row's, its pages are all there, its grid reads, its header's
  out-of-compliance counts are the grid's and every item the grid marks
  OUT is cited (a citation under an item marked IN ships: a closure filed
  under item 1, a corrected core item); given up, the result ships alone
  as before. Accela answers an HTML error page for some reports on every
  try (2 of 73 sampled): held, then given up. The layer's INSPECTIONDATE is
  the UTC moment the report was finished, so an evening report carried the
  next day's date until 2026-12-10 (5 of 71 sampled); `_us_eastern_date`
  gives the county's date, which is the report's. Sample of 71 reports:
  Passed 100 to 77, Partial Pass 96 to 54, Self Closed under 65. Tests:
  `tests/test_fairfax.py`.

- **Anne Arundel County MD publishes critical items only, and no town.**
  `fetch_anne_arundel` reads the county's ArcGIS table (`AA_LAYER`, first
  posted 2026-10-26 with rows from 2025-01-02 to 2026-09-30; how often it
  will be refreshed is not known, so watch its source-lag note): one row
  per inspection with a Yes on each of Maryland's eleven critical items, a
  closure / re-opening mark, the business type and a ZIP. Each critical
  item is a priority violation (100 - 5 each), a closure caps at 65, and
  the town is the ZIP's (`AA_ZIP_TOWNS`; 21240 is 'BWI Airport', 21225
  'Brooklyn Park'; a ZIP outside the county is a typing slip and the row is
  left out). Comprehensive and monitoring visits and their re-inspections
  ship, plus any visit that closed the place; complaint, opening and 'Other
  Type' rows do not (a clean one would read as 100). `AA_SHIP_TYPES` is a
  whitelist: a new business type ships nothing until it is added. Rows of
  one place and day are one inspection (a flag on any counts). There is no
  id: `source_id` hashes name, address, ZIP and date. No coordinates: the
  geocoder places them (233 of the first 2,056 places had no pin, 61 of
  them stands inside BWI). No holds; every run re-ships 150 days. With
  critical items alone nearly every place is an A (2,047 of 2,056; 3 F's,
  all closures).

- **Baltimore City MD is read from one PDF report per inspection; its
  portal moved to a JSON API and its reports to a new layout in December
  2026.** `fetch_baltimore` (`BAL_`, group 'Baltimore City MD', slug
  `baltimore`, Thursdays, 2026-12-06) reads baltimoreportal.jadian.com.
  Until about 2026-12-16 that was an ASP.NET WebForms site read ZIP by ZIP
  with postbacks; it then became a script page at /public-portal, and the
  run of 2026-12-17 listed nothing (all 100 ZIPs "unreadable"). Since
  2026-12-24 the reader uses the page's own API (`BAL_API`, plain requests,
  no session): `POST search` with empty filters lists every facility, 100 a
  page at most (`BAL_PAGE_SIZE`; more is HTTP 400), each with its ItemId,
  name, street, business code, ZIP, council district, the date of its
  newest inspection and its count of reports, ordered by that count, most
  first, so `_bal_list` stops at the first page with no reports (about 81
  pages, 8,038 facilities on 2026-12-24; if the counts ever rise again
  down the list it reads every page); under `BAL_MIN_FACILITIES` raises.
  Only facilities in a 212xx ZIP whose newest inspection falls in the
  window are opened: `GET facilities/<ItemId>/reports` gives each report's
  auditId and M/D date, `GET reports/<auditId>/download` the report PDF,
  which is the official record link the record carries. A report list that
  does not read holds the window start (counted). The PDF is BCHD form
  1217 (COMAR 10.15.03) in two layouts: reports filed before about
  2026-11-25 are read by position as before (`_bal_pdf_runs`, one run per
  Tj); the new portal's (every text block at the same Tm and placed by
  nested `cm` operators, Type0 fonts, a heavier file) fail that reader and
  go to `_bal_report_v2` over `_sgl_page_runs` (`_bal_v2_pages`): the
  purpose marked by an X just left of its label, the date M/D/YYYY under
  "Date", the critical items' status beside their numbers (drawn in pieces,
  '6' + 'a': `_bal_v2_cells` joins them row by row), an X beside a good
  retail item's number in either column, and the observations by item
  under "OBSERVATIONS AND CORRECTIVE ACTIONS" on the later pages. Never use
  `_hdn_lines` on these: its small-type merge collapsed whole columns of
  rows into one. Both give the same dict, graded by `_bal_build`. No score
  is published: 100 - 5 per critical item OUT - 1 per good-retail item
  marked (and item 34 when cited), each item once; item 40 (closure order)
  caps at 65. Comprehensive and Monitoring visits ship; follow-up,
  complaint and outbreak visits do not, and a report with no purpose box
  citing only items 35+ is an opening approval. About one report in ten
  has no purpose box ticked at all, its grid and observations filled in:
  it ships, graded like any other, when its critical grid reads (owner
  decision 2026-12-07). A report whose date is not the listed one, or
  whose critical grid does not read, is unread (dropped and held). A form
  filed with nothing filled in (no date, no purpose, no item marked: two of
  a month's reports in December 2026) and a plan review form are not
  inspections and are left out, never held. The line
  is the inspector's words: the regulation's sentence before the first
  citation ("... eliminate rodents, flies, roaches, and other vermin ...")
  is cut, so the text rule reads only what was recorded. `BAL_SHIP_CODES`
  is a whitelist of the city's licence codes (restaurants, carryouts, bars,
  taverns, cafes, delis, bakeries, ice cream, groceries, convenience and
  corner stores); since 2026-12-24 the school, Head Start, day care,
  nursing home, assisted living, adult day care, hospital and Eating
  Together (senior meal) codes ship tagged with their kind
  (`BAL_KIND_CODES`), and a CAFETERIA when its name names a kind; stadium
  stands, market stalls, caterers, trucks, supper and after-school
  programs, soup kitchens, shelters, hotels and colleges ship nothing.
  Every run re-reads `BAL_REREAD_DAYS` (30). Tests:
  `tests/test_baltimore.py` (two new-layout reports' runs in
  `reports_v2.json`, names removed).
