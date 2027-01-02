# The database, data.js, freshness and backfills

Read before writing SQL, touching `public/data.js` or the freshness file,
adding a fetcher or running a backfill.

- **Pipeline**: one file, `dinescores_pipeline.py`. One `fetch_<city>()`
  per source (Socrata, ArcGIS, state portals, SNHD, MyHealthDepartment
  scraper for DFW). Seattle/King County is Socrata dataset `r878-4sxa`
  (the old `f29f-zza5` requires a login since 2026); LA County discovers
  its quarterly inspection/violation CSVs and inventory CSV or Feature Service
  by publisher and title (`_la_hub_items`). Normalizes everything to `risk_score` 0-100 and grades
  A/B/C/F (`calculate_vetted_grade`; an F can be forced by severe violation
  text regardless of score). `write_data_js` merges into the existing
  data.js at restaurant level; `write_d1_sql` emits idempotent SQL
  (INSERT-upserts; inspections keyed by restaurant, date and the source's
  visit key, see the same-day invariant).

- **Cloudflare Pages rejects any asset over 25 MiB**, and `public/data.js`
  is the asset that grows. `write_data_js` bounds it (EMBED_BUDGET global
  cap + EMBED_CITY_FLOOR per-city floor, cities keyed by (name, state))
  and then enforces a hard `DATA_JS_MAX_BYTES` (24,000,000); both trims
  keep the same FRACTION of every city's restaurants, newest first, never
  below the floor (`_embed_trim`). **Since 2026-11-30 the fraction is of the
  city's true size**: `data/city_sizes.json` holds the database's count per
  city (`scripts/city_sizes.py`, from the site's own `/api/cities`; pass a
  backfill's record files with `--add-records` while its seeds are not
  loaded), and `main()` hands it to `write_data_js`. Before that the
  fraction was of whatever the FILE held, which only preserved the
  proportions a file already had, and every expansion broke them: new cities
  came in with a full share while the old ones had been cut by every earlier
  trim, and each new town's floor (10 records) came out of the metros' pool.
  In a week of three expansions New York went from 835 embedded records to
  49, Dallas 390 to 21, Chicago and Los Angeles to the floor, while Novato
  (210 restaurants) held 179; the city pages and the "largest cities" lists
  `build_seo.mjs` writes from this file followed. A city under its share
  keeps everything it has, so the weekly refresh refills a depleted metro on
  its own. While metros are depleted, cap a backfill's new cities at about
  3% of their size before the rebuild (uncapped they took 18% against New
  York's 0.2%); once the pools are full no cap is needed. A missing sizes
  file falls back to the old rule and never stops a run. Refresh the file at
  every expansion. On 2026-11-30 the floors alone were 58,921 of the ~68,000
  records that fit (10,046 cities): about 2,000 more towns and the floor has
  to drop again. It dropped on 2026-12-01, from 10 to 5, after 900 more: the
  Ohio / West Virginia backfill ran in CI, three runs that each merged and
  trimmed main's file, and with 62,281 of 68,079 records pinned by floors
  the new towns' tens came out of the few cities that held more (Atlanta
  432 to 175, Charlotte 261 to 106, Phoenix 194 to 79; New York's 274 are
  under its share and were never touched). At 5 the floors are 38,700
  records. A town the city index does not list (under 25 pinned places) is
  sized on the records the file holds, so it is the first to give: the
  rebuild took such towns from 10 to about 7 and gave the metros theirs
  back (`scripts/backfill/union_rebuild.py`, below). It dropped again on
  2026-12-12, from 5 to 3, at 16,280 cities: 7,978 towns sat at exactly 5,
  the floors held 56,302 of the ~62,000 records that fit and every metro
  shared the other 7,656 (a rebuild at 5 took New York from 561 to 524).
  At 3 the floors are about 38,800 records, under the 3-place line below
  which a city page is noindex. The trim used to land in steps (every town
  of one size loses a record at the same fraction, 5,385 towns at once on
  that rebuild, 1 MB of the cap left unused); since then `_embed_trim`
  gives the remainder back one record a town at that step, largest first,
  so the file lands at the cap (23,999,807 bytes).
  History: the 2026-11-03 rebuild, 4,202 cities: every metro
  keeps its 496 newest of up to 1,000; the 2026-11-23 rebuild, 4,779
  cities: 73% each, New York 610, a new city at the 1,000 cap 730. The 2026-11-29
  rebuild (8,588 cities after Pennsylvania and North Carolina): main's file
  already held at most 194 a city, so the backfill's new cities were capped
  at the same 194 (`DATA_JS_TOP_PER_CITY`) and the floor lowered from 20 to
  10; uncapped, their fresh 1,000s took the cap from every kept metro
  (Chicago 10, Miami 78) and the floors alone (78k records at 20) did not
  fit. Every city now keeps about half of its 194, 97. Dropping the globally
  oldest records instead let a few hundred small towns' newest inspections
  push the metros out one record at a time (Dallas would have kept ~150),
  levelling every city to the same COUNT gave each metro ~158, and the
  record budget alone let the file creep to 24.8 MB as new towns added
  floors. A deploy that fails with no error on the commit is usually this.
  The full dataset lives in D1.

- **Weekly mode's 50,000 record cap is not a test-run limit.** Many
  fetchers read `limit` as "test run" (two counties, two list pages, the
  first 40 facilities), so the expansion jobs get `expansion_limit`, None
  outside test mode. Until 2026-12-03 they got 50,000: the 2026-12-02
  Wednesday run read two of Oklahoma's 77 counties and two of Salt Lake
  County's 56 list pages, and Mississippi, Lake County IL, Camden County,
  Mendocino, Snohomish, Anchorage and Michigan would have read 40 to 80
  facilities or two counties on their first Sunday.
  `tests/test_weekly_limits.py`.

- **D1 rejects any SQL statement over 100KB** (`SQLITE_TOOBIG`).
  `write_d1_sql` caps multi-row INSERTs at 40 rows AND 80KB
  (`_d1_row_batches`) — keep both caps on anything that emits SQL.

- **Writes go to D1 in small requests, and every statement must survive
  being run twice** (2026-12-18). A wrangler file import holds the database
  for the whole file (26 s for the weekly refresh's on 2026-12-17), and D1
  answers one query at a time: every page, card and city list read in that
  time queued and failed ("D1 DB is overloaded. Requests queued for too
  long."). 411 of the 704 restaurant pages that answered 503 from 12-11 to
  12-18 fell within a minute of a D1 write step. `scripts/d1_import.sh` now
  hands the file to `scripts/d1_apply.py` first, which sends the same
  statements through D1's query API, about `TARGET_MS` (700 ms) of database
  time a request with a pause between, the statements that read a whole
  table (GROUP BY, COUNT(*), NOT INDEXED: the city, state and map-cell
  indexes, the site totals) one to a request, and a whole-table `DELETE FROM
  t;` in the same request as its rebuild `INSERT INTO t` so a reader never
  sees the table empty; a busy answer is waited out, a refused request is
  split to find the statement. When it fails part way the whole file is
  imported with wrangler as before, so a statement can run twice: write
  upserts, guarded UPDATEs and rebuilds, never a bare INSERT that a second
  run would duplicate or a step that needs the one before it in the same
  transaction. A file that renames or drops a table (without IF EXISTS),
  makes a trigger or a temporary table, or controls a transaction is
  imported whole (exit 3). Readers can see a file half applied for a few
  seconds. `D1_APPLY=off` turns it off. The longest a read now waits behind
  is one rebuild statement (the map cells, about 5 s), which
  `DB_RETRY_WAITS_MS` outlasts. Tests: `python3 -m unittest
  tests.test_d1_apply`.

- **A violation line is kept whole, and every line of an inspection is
  stored** (2026-12-09). Fetchers cut lines at `LINE_TEXT_MAX` (4,000; it was
  500 or 600) and D1 stores up to `D1_VIOLATION_LINES` (100; it was 20) lines
  of an inspection whole, inside `D1_LINES_JSON_BUDGET` (50,000 escaped
  characters, so a row stays inside one 100 KB statement); past the budget a
  line is shortened to `D1_LINE_FLOOR`, never dropped
  (`_d1_violation_lines`). The old 400-character store cut the end off
  27,171 November lines (droppings written late in a Chicago comment never
  reached the card) and 565 November inspections had a 21st finding nobody
  saw. Stored rows heal as their inspections are read again; a new fetcher
  must not add its own cut. Socrata date filters are inclusive (`>=`): the
  `>` of the Chicago, NYC, San Francisco, Austin, Seattle and NY State
  fetchers skipped a window's first day, so a row posted late for that day
  was never read.

- **D1 rows read/written are metered; scope every statement.** The
  inspection_count recount at the end of each SQL file is limited to the
  restaurants in that file (`D1_RECOUNT_IDS` per statement). Its old
  unscoped form rewrote all 280k restaurants weekly (2.5M rows read, 315k
  written), which by itself exceeded the free plan's daily write cap. The
  account is on Workers Paid since 2026-09-10 (the database is 594 MB,
  over the free plan's 500 MB per-database limit).

- **Never record a blocked detail fetch as clean.** MHD portals
  intermittently 403; a fetch failure must yield "drop the inspection", not
  "no violations". Fetchers retry failures once, then drop the record.

- **Only shipped records advance freshness, and a drop holds it.**
  `_record_group` computes a group's latest date from the records it
  returns, so undetailed batches get refetched by the lookback. A fetcher
  that drops an inspection for a TRANSIENT reason (detail ban, timeout,
  5xx, deadline) while shipping later days must call
  `_hold_freshness(source, date)`: the source's latest is then capped at
  the day before the earliest drop (and pulled back if already past it),
  or the later days would carry the latest beyond the drop and lose it
  for good. Each dropped record (`key=` its inspection or permit id) keeps
  its own count of runs in a row in which it was TRIED and failed
  (`'hold': {'date', 'failures': {'date|key': runs}}` in the freshness
  file); at `FRESHNESS_HOLD_GIVE_UP_RUNS` (3) it is given up and remembered
  (`'given_up'`), so a re-read that fails again cannot restart its count,
  two bad records a day apart cannot take turns holding the window open,
  and a bad record cannot take a newer record's first failure with it. Drops the deadline, a breaker or a block
  caused pass `counted=False`: they hold but never count, so a backlog that
  drains over several runs is never given up. No age limit. A fetcher that
  re-reads a whole window rather than one day holds with
  `_hold_window_start`, which keeps the hold date the same run to run.
  **It did not, once a hold was older than the lookback cap** (400 days
  for open data, 90 for portals): the cap then moves the window's first day
  every run, the same failure came back under a new date, counted 1 again
  and was never given up. Found 2026-12-24 by listing every source's
  recorded latest: Hendricks County IN and Burleson TX were re-reading 400
  days of report PDFs every week for one or two places whose page does not
  read, and four more sources were pinned at the start of their first load
  (Champaign-Urbana two years and 2,600 reports a run, Tooele, Tippecanoe,
  and Wyoming Agriculture by an uncounted hold on a search range that
  answers HTTP 500 on every try). Since then a NAMED window-start failure
  keeps its count under whatever date it comes back with (`prev_named` in
  `_record_group`, `_FRESHNESS_WINDOW_HOLDS`), and once given up it is
  remembered as `FRESHNESS_WINDOW_GIVEN_UP` + its name for as long as it
  goes on failing; a run in which it does not fail forgets it. An unnamed
  hold, a per-record hold and an uncounted hold work as before. The six
  were reset with `scripts/backfill/trim_holds.py`, which is also what to
  run after a first load made without an `until_date` (a first load with one
  leaves no hold, but skips geocoding): `python3
  scripts/backfill/trim_holds.py '<group>'`. Tests:
  `tests/test_window_hold_names.py`. Omaha's two known per-record PDF crashes
  (`OMAHA_PERMANENT_500S`, matched on the 500's body) are not held; any
  other 500 is. An MHD jurisdiction the deadline cut is reported
  'skipped' (`_MHD_DEADLINE_CUT`). Fetchers that ship part of their window
  report it with `_set_group_status` so the run goes red.
  MHD details run oldest-first, and every retry pass keeps that order (in
  the order pages failed, a page that hung until its timeout finished after
  the ban's no-ops, went to the back of every pass and held Tennessee's
  ZIP-prefix search at 2026-09-11: 91 days and 7,121 detail pages a run,
  Ohio and West Virginia skipped, 2026-12-07), so a ban or deadline cut
  drops the newest tail; a page that failed on two passes with no ban in force is held
  COUNTED even in a banned run (`_mhd_hold_unreadable`, at most
  `MHD_OWN_FAILURE_MAX` per jurisdiction), or one bad page pins the window
  at its date for good (Tennessee's ZIP-prefix search sat at 2026-09-10 for
  three Thursdays). Register every new fetch group with `_record_group`.
  An inspection dated after tomorrow is a typing slip (Oklahoma shipped
  2026-12-23 on 2026-12-13): `main()` drops it before the merge and
  `_record_group` never lets one set a group's or a source's latest
  (`_dated_after_tomorrow`), or the next window would start past every
  real visit. A latest already recorded in the future stays: set it back
  by hand for a source with no re-read margin (Oklahoma re-reads 45 days
  every run, so its 2026-12-23 needs nothing).

- **data.js compact field names**: `n`ame, `a`ddress, `c`ity, `s`tate,
  `z`ip, `lt`/`ln` coords, `d`ate, `os` official score (the department's
  own number: 0-100, or points AGAINST the place for the 31 sources
  `src/officialScore.js` lists, McKinney's 0 demerits being a perfect
  visit; the card, restaurant page and `/api/v1` `official_score_kind` say
  which since 2026-12-11, when it read "Official score 0"; a new source
  that ships points as `original_score` goes in that list, `node
  tests/test_official_score.mjs`), `rs` risk score,
  `ws` weighted, `vg` grade, `inf` infraction chips, `vs` violation
  summaries, `h` score history, `i` restaurant id, `ic` inspection count,
  `ro` / `fx` the date of an ungraded follow-up newer than `d` (a reopening
  clearance / a follow-up that found every cited item corrected; `ro` is a
  "Reopened" tag on the pin, list row and card, `fx` no tag since
  2026-12-24, owner: a "Corrected" label beside the grade read like a clean
  bill of health, so a corrected follow-up is only a "Findings corrected"
  row of the card's and the restaurant page's visit history), an
  `h` entry `[date, score, 'r']` a counted reopening (see the reopenings
  invariant), `[date, score, 'f']` a follow-up (it never lifts the grade, see
  the follow-up invariant), `k` the kind of a kitchen that is not a restaurant
  (`school`, `childcare`, `hospital`, `care`, `senior`; absent for a
  restaurant; D1 `restaurants.kind`, see the institutional-kitchens
  invariant).
  `make_restaurant_id(name, address, city)` is the stable join key across
  data.js, D1, and the API — don't change its inputs. A folded id answers with
  the one it went into (`data/place_aliases.json`).

- **A snapshot source re-reads instead of holding.** Williamson County's
  feed is one GET holding the whole history, and a row can be entered late,
  so the fetcher never starts its window later than `WM_REREAD_DAYS` (180)
  ago instead of holding: a hold would pin the group's latest at the row's
  date (a false STALE flag) and give the record up after three runs.
  Re-shipping a few hundred rows a week costs nothing; the merge and the D1
  upserts are idempotent.

- **Never disable TLS verification; ship the chain instead.** Lewisville's
  web service omits its GoDaddy G2 intermediate; `fetch_lewisville` verifies
  against `data/certs/lewisville_ca_bundle.pem` (certifi plus that public
  intermediate, provenance in the file header) for that host only, and a
  chain change makes the group red, never insecure.

- **Backfills are chunked and absorbed, not refetched.** `--output-records`
  dumps a run's inspection records and `--input-records` feeds such files
  into a later run's data.js merge and D1 SQL with nothing fetched
  (`--cities` defaults to nothing then); a record that already carries a
  decided Jev reading keeps it, the rest are read in the absorbing run, and
  absorbed records never touch the freshness file. `scripts/backfill/`
  (README there) is the tooling: `chunk.sh` runs one window in a detached
  worktree and hands the records to `absorb.sh`, which re-merges data.js
  (to a scratch path, moved into place after the seed and size checks), lets
  Jev read the lines, writes `data/d1_seed_<date>_<tag>_<since>.sql.gz` from
  the same records and copies the chunk's freshness entries
  (`freshness_copy.py`: an existing group never moves backwards or picks up
  a backfill hold; a new group keeps its hold and the first weekly runs
  re-read from it). A hold from a long backfill can pin the first weekly runs
  at the oldest unreadable record of the whole history (Pima's 746
  unpublished checklists reached back to 2024-12): `trim_holds.py` keeps
  only the last 45 days of failures and records the rest as given up. The
  2026-11 backfills ran this way, one worktree per vendor family
  (`docs/expansion-2026-11/`), and data.js was then rebuilt once from
  `main`'s file plus every chunk's records (refresh `data/city_sizes.json`
  first, see the 25 MiB invariant). Do the same at the end of any
  chunk-by-chunk absorb: each absorb trims every city again, so the
  established metros are squeezed once per chunk and the city absorbed
  last hardly at all (2026-11-23, after 21 absorbs: New York 507, Kansas
  City 882; one rebuild: 610 and 730), and a branch that lives across a
  Sunday refresh conflicts on data.js and has to rebuild from `main`'s new
  file anyway (the freshness file is then `main`'s plus the new sources
  and groups). Seeds in one push load in path
  order, so a chunk that must win (Louisiana's narratives over the
  titles-only history) needs a tag that sorts last.
  **A backfill of portal tenants runs in CI instead** (the portal refuses
  this kind of container): `refresh-data.yml` by hand with `cities` and
  `since_date`, about 7,500 inspections a run before the ban windows and
  the deadline end it, then again with only the keys the freshness file
  shows unfinished (2026-11-30: 76 tenants from 2026-09-01 in three runs,
  17,500 inspections). CI keeps no record files, so the one rebuild at the
  end is `scripts/backfill/union_rebuild.py --before <data.js from before
  the backfill>`: the union of that file and main's by restaurant id (main's
  record wins), trimmed once with fresh city sizes. Never queue a run
  behind a running one (a newer pending run cancels the older pending one
  in the `data-refresh` group).

- **A history backfill chunk ends at `until_date` and never touches
  holds.** `refresh-data.yml`'s `until_date` input sets
  `BACKFILL_UNTIL_DATE` (`_backfill_until`; `NC_`, `FL_`, `SC_`,
  `TP_UNTIL_DATE` per source), which North Carolina, Florida, South
  Carolina, Pennsylvania, Mississippi, Arkansas and the Tyler publicportals
  (Georgia, Louisiana and the rest of `_tp_fetch`, since 2026-12-21) honour.
  `main()` also hands it to the fetchers that take `until_date` (the MHD
  tenants, Houston, San Antonio, DC, Richardson; before 2026-12-08 an MHD
  chunk read on to today).
  While it is set `_hold_freshness` and `_hold_given_up` do nothing and
  `_record_group` clears no hold, so an old window can neither pull a
  source's latest back months nor clear a weekly hold; an unread record is
  only dropped and its stored row stays. `fetch_minutes` and `jev_minutes`
  (at most 320 together) give a chunk whose lines all need Jev more time to
  read them. The three states' history backfill (started 2026-12-07,
  in chunks through Jev) runs this way.

- **History backfills of 2026-11-27 (toward 500k places).** Florida's
  FY2025-26 statewide DBPR workbook (`scripts/backfill/florida_archive.py`;
  DBPR republished it with database column names, mapped in
  `WORKBOOK_COLUMNS`; rows before 2026-07-01 only, the weekly feed covers
  the rest), Georgia and Louisiana from 2025-05-01 (Tyler publicportals,
  one-day windows; `TP_UNTIL_DATE` stops a backfill window early) and
  Alabama's first read. Each went through `absorb.sh`; the seeds were then
  regenerated under PR #70's rules (1,771 Florida emergency-order
  inspections capped at 65) and data.js rebuilt once from `main`'s file
  plus all four record files. Louisiana's history is item titles only (no
  printable notices), scored by the fetcher as usual.

- **The PDF text reader splits BT / ET outside strings** (2026-12-10).
  `_oc_pdf_text_rows` used `BT(.*?)ET`, which ended a text block at the
  'ET' inside a capital word (FETA, SAFETY, STREET, PROMETRIC) and lost the
  rest of the line. `_pdf_text_blocks` tokenizes strings first and gives
  each block's offsets, which `carry_font` (University Park) needs to read
  a Tf set between blocks. It is the reader of South Carolina, Orange
  County, Sonoma, Vermont, Fresno, the Montana printable grid, Fairfax and
  University Park.

- **A statewide source can have silent county holes: count its rows per
  county.** North Carolina's CDP site lists a county only while that county
  uses CDP's software. On 2026-12-24 a 120-day read of all 100 counties
  (`_nc_county_csv`) found five with no row, while `fetch_north_carolina`
  reported healthy every week: Union (left in April 2024 for the
  MyHealthDepartment portal), Buncombe (March 2025, its own Accela site),
  Swain (about September 2026), Halifax and Alexander. Asheville, Monroe and
  Indian Trail had no place on DineScores for that reason. Union and
  Buncombe shipped the same day (below); the other three post nowhere
  readable: the state's own lookup (ehids.eh.ncdhhs.gov/eh-lookup) sends
  every search to a sign-in, never worked around, and its public Power BI
  dashboards (dataportal.dph.ncdhhs.gov) name no establishment. Run the
  per-county count again when rechecking the dead-ends list
  (`docs/coverage-dead-ends.md`), and do the same for any state source
  that is really a vendor's site (Kentucky, Illinois's CDP departments,
  Pennsylvania's jurisdictions).

- **"Open the official record" goes to the inspection's own record**
  (owner, 2026-12-11: links that opened the department's search page read
  as broken). A fetcher sets `source_url` to the most direct link the
  department answers WITHOUT a session: a Socrata row filter
  (`soda_record_url`: Chicago `inspection_id`, Austin, King County, NY
  State, Cincinnati, Montgomery County MD, Delaware, Marin, Cambridge,
  Berkeley, Boulder, Santa Clara), an ArcGIS query page (`arcgis_record_url`:
  Wake, Louisville, Minneapolis, Detroit, Sacramento, Anne Arundel, Sioux
  Falls, Waco), Boston's CKAN filter, NYC's ABC Eats page for the CAMIS,
  the EnvisionConnect detail page (`ec_detail_url`: Snohomish, Anchorage,
  Ventura) or Sonoma's report PDF. Session-bound or Referer-bound sites
  (LA County, Pennsylvania, Kentucky, Oklahoma, Alabama, SNHD, Arkansas,
  Houston, Vermont, the Dakotas, Salt Lake, Baltimore, Michigan's Sword
  Solutions) keep their search page, and the card, restaurant page and
  `/api/v1` (`official_report_kind` 'search' / 'record') say so instead of
  promising a record (`src/officialLink.js`, `SEARCH_PAGES` from a D1 audit
  of stored URLs; `node tests/test_official_link.mjs`). Add a source's
  generic URL there when it cannot link deeper. Stored NYC and Chicago rows
  were rebuilt from their source_id
  (`data/d1_seed_2026-12-11_official_record_urls.sql.gz`); other sources'
  rows heal as their inspections are read again. Tests:
  `tests/test_official_record_urls.py`.
