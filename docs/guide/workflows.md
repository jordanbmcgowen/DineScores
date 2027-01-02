# Deploys, GitHub workflows, health check and source QA

Read before dispatching or changing a workflow, running a backfill, or working
out why a refresh did not do what it should.

## Deploy model

Pushing to `main` triggers a Cloudflare Pages deploy (~2 min). Pages runs
`npm run build` itself and serves the fresh output, so build artifacts
(`public/assets/`, `public/index.html`) are gitignored — never commit
them. `public/data.js` IS committed: it is pipeline-generated data, not
build output, and the build leaves it alone (`vite.config.js` sets
`emptyOutDir: false`). Verified 2026-07: the live site's bundle hash
differs from any local build, while live `data.js` matches `main` — Pages
builds from git on deploy. `npm run dev` serves data.js through a dev
middleware.

## Workflows (.github/workflows/)

- `refresh-data.yml` — three crons, all 09:17 UTC: Sundays run every source
  but the midweek and Thursday groups; Thursdays run `ohio westvirginia
  wisconsin tricities washingtoncounties sanluisobispo yavapai dekalbil
  johnsoncountymo christiancountymo jacksoncountyil mcdonoughil bureauil
  somersetnj taneycountymo santacruzaz chathamct oakparkil
  montgomerycountyil tehama monroecountywi centralutah pikecountyil
  hancockcountyil clintoncountyil jaspernewtontx henrycountyil
  navajocountyaz healthspacewi tennesseerest`
  (the 39 Ohio health districts of 2026-11-30 and three of 2026-12-02,
  fetch group 'MHD Ohio
  counties', about 1,000 detail pages a week = four or five ban windows,
  then the 22 West Virginia departments, 'MHD West Virginia counties',
  about 330 more, then 'MHD metros (Thursday)': Wisconsin DATCP,
  Benton-Franklin and six more Washington counties, San Luis Obispo
  County, Yavapai County AZ, DeKalb County IL, Johnson and Christian
  counties MO, three more Illinois departments, Somerset County NJ,
  Taney County MO and the thirteen small tenants of 2026-12-02, about 525,
  then 'HealthSpace Wisconsin' in the pool beside them; a
  manual run with `cities=thursday` runs this list; not Tuesday or Friday, when the map pins job runs); Wednesdays run the `MHD metros (midweek)` fetch
  group alone: `cuyahoga virginia` (Cuyahoga County and the 33 Virginia VDH
  districts, ~1,200 detail pages = ~5 fifteen-minute ban windows, which
  would not fit next to DFW on Sunday) and the fourteen jurisdictions added
  2026-11-22 (`montana amarillo tyler orangecountytx wyoming minot stlouis
  jacksoncountymo coloradostate pueblo grandjunction broomfield`, ~650 more
  detail pages a week plus ~35 Montana printables at ~20 s each) and the
  three added 2026-11-27 (`hawaii akron placer`, ~750 more detail pages a
  week; each new jurisdiction's first run reads only the last 8 days), plus
  `saltlake` and `oklahoma` (2026-11-30: neither site has a date filter, so
  each re-reads every establishment, ~45 and ~55 minutes, in the pool beside
  the MHD group), and since 2026-12-03 `oregoncounties` ('MHD Oregon
  counties', about 2,000 rows a month before the filters), and since
  2026-12-12 `denver` (no date filter either: every food facility record
  is opened each run, about 75 minutes, in the same pool). The
  Wednesday run took 54 of its 300 minutes before them. The "Pick the sources for this run"
  step sets `--cities` from the weekday (a manual run takes a `cities`
  input); all three runs share the same merge/commit flow and freshness file.
  The Wednesday run also re-fetches a Sunday MHD group (DFW, 'MHD metros')
  whose last run, within five days, was blocked, skipped or errored
  (`scripts/midweek_catchup.py`), so a lost Sunday heals in three days
  instead of seven; a good Sunday adds nothing.
  Pulls the recent window from the chosen sources, merges data.js, applies
  incremental SQL to D1 (through `scripts/d1_import.sh`, which appends a
  marker row as the file's last statement: on 2026-11-29 wrangler exited
  1 with "Not currently importing anything" after the whole file had
  landed, and the run held back data.js and freshness for nothing; a
  failed import whose marker is in D1 counts as done; since 2026-12-18 the
  file goes in through `scripts/d1_apply.py` in small requests first, see
  the small-requests invariant), commits, and then FAILS the run if any fetch group
  was blocked, errored or skipped (the last step, after the commit, so a red
  run never costs data). Since 2026-11-30 only on a group's SECOND failing
  run in a row, then every sixth (`fail_streak` in the group's freshness
  entry, `_fail_alert`); a one-off or long-known failure is a warning, so
  the owner's failure e-mails mean something new (a county outage, MHD ban
  windows and poison pages had made six red runs in two days). **Since
  2026-12-24 a run judges only its own sources**: each outcome carries the
  run id (`last_run.run`, from `GITHUB_RUN_ID`) and the fail and report
  steps (and the Orange County poll's) read only that run's; they read every
  outcome dated today before, and with four lanes and dozens of manual runs
  a day one source's failure made every later run that day red (63 of the 79
  red runs from 12-13 to 12-24, Maricopa's one red outcome alone in 37). A
  group that still shipped records (a few pages unread and held, the
  deadline cutting the tail) alerts from its fourth failing run in a row
  (`FAIL_ALERT_STREAK_PARTIAL`, past the three-run hold give-up), one that
  shipped nothing on its second, or at once after partial failures. A
  history chunk (`until_date`) leaves the weekly `fail_streak` alone and is
  red only when a source shipped nothing because it errored or refused us
  (`_backfill_alert`); a cut chunk is a warning. Tests: `FailAlertTests` in
  `tests/test_refresh_hardening.py`. Fetchers are
  failure-tolerant and skip rather than ship partial data (the merge
  preserves existing records). Two guards keep a blocked portal from timing
  out the whole job (which ships nothing): a run-wide MHD circuit breaker
  (`_MHD_PORTAL_BLOCKED` — first exhausted 403 retry on a SEARCH skips the
  portal's remaining jurisdictions) and `--deadline-minutes` (past the
  budget, remaining fetch groups are skipped and outputs still get written).
  - **A data.js change on main during a run is merged, not lost**
    (2026-12-10). data.js is one line, so any pull request or storefront
    apply that patched it while a run was going made the run's `git pull
    --rebase` conflict after D1 had already taken the rows: the school and
    hospital backfill run 48484507907 lost its data.js and Jev cache to
    three PRs that way. The pipeline step writes `--output-records
    /tmp/run_records.json.gz`, and `scripts/push_refresh_commit.sh` rebases
    and pushes: on a data.js conflict it takes main's file and merges the
    run's records into it again (`--input-records`, nothing fetched, Jev not
    asked again), a freshness-file conflict gets a three-way JSON merge
    (`scripts/merge_json_3way.py`: each side's own changes, the run's value
    where both changed), any other conflict aborts as before; a push that
    loses a race is retried, five tries. An ungraded follow-up (a
    reopening clearance, a "violations corrected" visit) has no score and
    is a record all the same: until 2026-12-12 `read_records_json` refused
    it, so a run that shipped one (Michigan, Lake County IL, Arlington, the
    MHD clearances) could not have been merged again from its records.
    Tests: `tests/test_push_refresh_commit.py`,
    `tests/test_records_roundtrip.py`.
  - **History backfills can run in a lane of their own** (2026-12-22,
    owner's ask: 21 backfills from several threads stood in the one
    `data-refresh` queue, days of runner time, with the scheduled refreshes
    behind them). A manual run with `until_date` may set the `lane` input to
    a, b, c, d or e: it then runs in `data-refresh-lane-<x>`, beside the
    shared lane and the others, each lane one job at a time (at most six
    refresh runs writing at once; d and e since 2026-12-24, when two threads'
    history loads each needed a day of runs). `scripts/refresh_lane.py` refuses a lane
    for the scheduled lists and for any source whose limits are shared
    between runs: the MyHealthDepartment tenants (anything
    `_mhd_metro_keys` or `DFW_JURISDICTIONS` names, `dfw`), Las Vegas and
    Orange County CA stay in the shared lane. Never put one source in two
    lanes (each would re-read the other's window and double the site's
    load); a lane cannot see that, so it is the dispatcher's rule. Runs in
    different lanes push data.js and the freshness file through
    `push_refresh_commit.sh` (re-merge, three-way merge, five tries), and
    the map pins and storefront jobs apply their data.js change again to
    main's new tip when a lane pushed first, instead of rebasing a one-line
    file. Tests: `python3 -m unittest tests.test_refresh_lane`. **A
    backfill chunk's SQL file leaves out the whole-table rebuilds** (the
    city and state indexes, the map cells, the site totals;
    `_d1_skip_index_rebuild`, whenever `BACKFILL_UNTIL_DATE` is set;
    `D1_REBUILD_INDEXES=1` forces them): the city index rebuild took 12.9 s
    of D1 on 2026-12-22 at about 900k restaurants, and with three lanes
    running the restaurant pages answered 503 in bursts at each run's D1
    step (136 that day against 6 and 28 the days before). The scheduled
    refreshes and the daily Orange County poll rebuild them, so a
    backfill's places reach the indexes and the map's counts within a day.
  - **A green job used to mean nothing about coverage** (2026-09-06 through
    2026-10-04 every scheduled run shipped 0 records for DFW, Portland, the
    CO Front Range, Utah County, Yolo and Las Vegas and still passed). The
    pipeline records every fetch group's outcome in
    `data/source_freshness.json` (`--freshness-file`); the "Report source
    outcomes" step renders it into the run summary with warning annotations
    for groups that failed or whose newest inspection is >21 days old, and
    the final step turns blocked/error/skipped groups into a failed run so
    the owner is notified. Look at the summary first when "the refresh
    isn't working".
  - **A stale source is not always a broken one.** A fetcher can leave a
    one-line reason in `_GROUP_NOTES` (`_note_source_lag` for the common
    "the source itself is behind" case); `_record_group` picks it up and
    the report prints it next to the STALE/FAILED flag. **LA County**
    publishes quarterly into the SAME hub items (the title's end date rolls:
    "... 07/01/2023 to 06/30/2026" became "... 10/01/2023 to 09/30/2026" on
    2026-10-06), so it looks stale for up to three months and then catches
    up in one run; `_note_source_lag` says so in the report. Its inventory
    did move: the CSV item was deleted for a Feature Service around
    2026-10-13, failing the 2026-10-18 run. Discovery follows such moves;
    the `LA_*_ITEM` constants are only the fallback when the hub search
    fails, so keep them on live items. **Austin** simply runs weeks behind
    its own dataset. **Cincinnati**'s dataset is rebuilt daily and has held
    nothing after 2026-11-23: the Health Department moved its inspections to
    CAGIS's ezTrak permit site (an Accela site), which lists licences and
    complaint cases but no completed inspection to the public yet
    (`CINCINNATI_MOVED_NOTE`, `docs/coverage-dead-ends.md`; checked
    2026-12-24). **A big source that stops is usually a platform move, not a
    quiet month**: San Antonio (2026-11-16) and Cincinnati were both found
    by listing every source's newest inspection, weeks after they stopped.
    Search the department's own pages for where it posts now before
    waiting on a stale source.
  - **Self-healing windows**: weekly mode starts each group's window the day
    before its recorded latest SHIPPED inspection (`_lookback_since`)
    instead of a flat 8 days, so a lost week refetches itself. The caps
    (400 days for API/CSV sources, 90 for scraped portals) are safety
    bounds, not the normal window: the old 45/21-day caps silently dropped
    LA County's July-August 2026 when the quarterly extract appeared, and
    would have abandoned every MHD week older than three weeks once the
    portal was reachable again. `--since-date` still overrides everything.
    Only shipped records advance the recorded latest, so a portal backlog
    drains oldest-first across runs; `fetch_dfw` orders jurisdictions
    stalest-first (and `main()` orders the DFW / MHD-metros groups the same
    way) so a run that hits its deadline never starves the same metro twice.
  - **MHD blocks every GitHub-hosted runner type** (ubuntu, macOS, windows
    all get 403 — probed 2026-09-07 with `probe-sources.yml`) and **SNHD
    (Las Vegas) answers 401** to a runner after a few dozen list pages. Both
    now go through the site's own relay, `functions/api/relay.js`
    (`/api/relay?url=`), which fetches from Cloudflare's network. Verified
    2026-10-10 from a Pages preview deployment: MHD searches (Dallas, Plano)
    return real rows, detail pages load, and 70 rapid SNHD list pages all
    returned 200. The portal's two-factor block (egress IP AND client TLS
    fingerprint — Node's undici is refused even from an accepted IP,
    measured 2026-09-15) does not apply to Cloudflare's fetch.
    - **No secrets.** The job mints a GitHub OIDC token (`id-token: write`,
      audience `dinescores-portal-relay`, re-minted by `_relay_token()`
      before expiry) and the function verifies the signature against
      GitHub's JWKS plus issuer, audience, expiry, `repository ==
      jordanbmcgowen/DineScores` AND the immutable `repository_id`
      (1163315559) and `repository_owner_id` (244274424) — names can be
      re-registered after an account rename, ids cannot. If the repository
      moves, set both `RELAY_ALLOWED_REPO` and `RELAY_ALLOWED_REPO_ID` as
      Pages variables (a name override without an id is refused). A static
      `RELAY_TOKEN` Pages variable is accepted as an alternative
      (`PORTAL_RELAY_TOKEN` on the client side). Only the allowlisted
      portal hostnames can be fetched, and redirects are followed by hand only
      while they stay on those hosts over https. Marion County IN
      (`hhcwebfood.hhcorp.org`) and Oklahoma (`www.phin.state.ok.us`) are on
      the list since 2026-12-11: they answer runners on some runs and time
      out every connection on others (Oklahoma from 05:29 UTC on 2026-12-10,
      Marion four runs in a row), so their fetchers use
      `_RelayFallbackSession`: direct first, and once a host refuses a
      connection (a ConnectionError, never a read timeout or TLS error) every
      session goes through the relay for the rest of the run. Check a new
      host from a branch preview: `probe-sources.yml` takes a `relay_url`
      input (`https://<branch>.dinescores.pages.dev/api/relay`). The relay deploys with
      every Pages build, so a broken relay shows up as a red refresh run,
      not a silent one. `PORTAL_RELAY_URL` defaults to
      `https://dinescores.com/api/relay` in the workflows; the
      `PORTAL_RELAY_URL`/`PORTAL_RELAY_TOKEN`/`PORTAL_PROXY_URL` secrets only
      override it. `tests/test_refresh_hardening.py` covers the client side
      and `node tests/test_relay.mjs` the function (JWT verification,
      forged/expired/foreign-repo/re-registered-namespace tokens, host
      allowlist, redirects, header stripping).
    - **MHD allows ~250 searches per TCP connection**, then 403s that
      connection (measured 2026-10-10: 252 searches, 403; cookies cleared,
      still 403; a new connection, 200 at once). `_mhd_rotate_connection`
      reconnects every `MHD_SEARCHES_PER_CONNECTION` (150) searches and on
      the first 403 of a search; only a second 403 goes to the retry ladder
      and the breaker. Tennessee's bucket mode (30 searches a day per metro)
      tripped the breaker in five minutes before this.
    - **A search 403 that survives the reconnect and the retry ladder gets
      one ban cooldown before the breaker trips** (`_mhd_take_search_cooldown`,
      same budget and deadline rule as the detail cooldowns). 2026-11-22: a
      ~310-page detail burst (Clackamas, Multnomah) was followed by a 403 on
      the next search; three minutes of retries later the breaker wrote off
      DFW and 15 metros for the week. A block that outlasts the cooldown
      still trips it.
    - The cooldown budget `MHD_BAN_COOLDOWNS` defaults to 16 (was 3): a
      normal week of every MHD jurisdiction is well over 1,000 detail pages,
      five or more 15-minute ban windows, which the old budget could never
      finish. The job's 300-minute fetch deadline (350-minute job) is what
      bounds a CI run; both crons fire at 09:17 UTC (Sunday, Wednesday), so
      the hours are free.
    - SNHD is rate-limited, not IP-blocked: a 401/429 pauses every SNHD
      worker (`_snhd_pause_all`, `SNHD_RATE_LIMIT_WAIT`) instead of
      retrying three seconds later, and the detail phase runs at
      `SNHD_DETAIL_WORKERS=2` / `SNHD_DETAIL_DELAY=0.5`. A throttle that
      does not lift is a block: once one unbroken throttling episode has
      paused `SNHD_MAX_TOTAL_PAUSE` (15 min), or `SNHD_BREAKER_TRIP` (3)
      requests in a row exhaust their retries for ANY reason (401/429, a 403
      block, 5xx, timeouts), `_SNHD_BLOCKED` fails every further SNHD
      request at once, so Las Vegas can never eat the whole fetch deadline.
      A success resets both counters; a 400/404/410 is that one permit's
      problem and is neither retried, counted nor held. Permits run
      oldest-first; each one not read holds Las Vegas on its own with
      `_hold_window_start(..., advance=True)` (key = permit number), which
      also RAISES the recorded latest to the hold (everything before it was
      read), so the next window starts exactly at the oldest unread permit's
      date and a run the breaker cut short still moves forward by what it
      read. A re-read permit ships its previous inspections back to
      `SNHD_PREVIOUS_MARGIN_DAYS` (14) before the window, or before
      `backlog_from` (the first window start of an unbroken series of cut
      runs, kept in the freshness file) while a backlog drains, so a permit
      re-inspected mid-backlog still ships the downgrade a cut run never
      read. Holding at the window start slid it back two days a run (the
      lookback reaches a day past the cap), and folding every unread permit
      into one hold froze a backlog. A breaker trip reports 'blocked'.
- **Weekly health check** (2026-12-07): every Monday morning Central time
  a scheduled Claude session runs `scripts/refresh_health.py --logs` (missed
  or crashed scheduled runs, failing groups, old and uncounted holds,
  windows that stopped moving, a log digest) and acts on it with
  `docs/refresh-health.md`. Every `data-refresh` concurrency block carries
  `queue: max` (GitHub, May 2026): with the default queue of one, a newly
  queued run cancelled the pending one, and the scheduled Thursday run of
  2026-12-04 was lost behind a manual run that way.
- **Source QA** (2026-12-09, `docs/source-qa.md`): `source-qa.yml`, cron
  Saturday 03:37 UTC plus manual (`units`, `mode` live / branch, `days`),
  re-reads a rotating sample of sources with the pipeline itself
  (`scripts/source_qa.py`, `scripts/source_qa_capture.py` keeps every
  response, never a request header), links each record to the official
  document it came from and checks that every finding, note and count in
  the document is on a shipped line, then that dinescores.com shows the
  same lines, score and grade (`/api/restaurants/<id>/history?qa=`, a
  cache-busting query). Each MHD tenant is its own unit, every other source
  one unit (305). A run takes units whose fetcher changed since their last
  audit, then units that failed or need review (until clean), then the most
  overdue (big sources every 4 weeks, small every 16), at most one per
  state until every state with an overdue unit has one; MHD units are
  capped by the portal's ban windows. A run that reads through the relay
  (MHD, Las Vegas, Orange County) waits in the `data-refresh` group; any
  other starts at once. Only SETTLED days
  are compared: before the day after which a refresh would re-read
  (`settled_days`, from the unit's re-read margin), so a late posting is
  not a miss. `data/qa/allowlist.json` holds what is not a finding
  (patterns, JSON / CSV `fields`, `strip` marks, and `dates`: a JSON row
  that carries the named epoch date field is a record's only on that
  record's day in the named zone), every entry with its reason; `"known": true` marks a finding the site leaves out on purpose.
  `data/qa/audit_log.json` (committed by the scheduled run) drives the
  rotation. **The gate**: `source-qa-gate.yml` fails a pull request that
  changes a source's fetcher unless its body links a passing branch-mode
  run of `source-qa.yml` covering the affected units (`python3
  scripts/source_qa.py affected --base origin/main` lists them), or says
  `Source QA: skip (<reason>)`. Linking records to documents stops after
  `CHECK_LINK_SECONDS` (25 minutes) a unit and the rest are left out of the
  check (a sample, noted in the result): Georgia's re-read of whole facility
  histories took about 18 s a record, and the run of 2026-12-12 hit the
  job's 210-minute limit and committed nothing. Tests: `python3 -m unittest
  tests.test_source_qa`.
- `merge-duplicates.yml` — cron Saturday 10:23 UTC, plus manual (a dry run
  unless `apply`). Finds restaurants stored under more than one record because
  the department typed them another way, folds them into one and links the ones
  whose name changed (`scripts/merge_places.py`; the "One restaurant, one
  record" invariant). Its plan job only reads and keeps the full rows it is
  about to change in the `merge-duplicates` artifact for 90 days
  (`merge_places.py undo` restores from it); a run that would fold more than
  `max_merges` (1,500) records stops for a person to look.
- `poll-orange-county.yml` — cron, 05:00 UTC Monday-Saturday. Orange
  County's MHD jurisdiction ignores every date filter and returns only its
  newest 225 inspections (~1.7 days; measured 2026-10-10, see
  `fetch_orange_county`), so it is polled daily into the sidecar
  `data/orange_county_inspections.jsonl` (last 10 days) and upserted into
  D1; the Sunday refresh ships the whole sidecar to rebuild data.js and
  commits the sidecar too. Both workflows check out `main`'s tip and share
  the `data-refresh` concurrency group so they never push at once; the
  poll commits the sidecar BEFORE its D1 update (an uncommitted day is
  lost for good, a missed D1 update heals on the next poll) and records its
  outcome in a /tmp copy of the freshness file, never the tracked one (a
  dirty tracked file stops its `git pull --rebase`, and only the weekly
  commits freshness). The weekly commits the sidecar and the Jev cache even
  when its D1 update fails, but then leaves data.js and the freshness file
  out, so next week refetches that window into both. Committing data.js
  alone would not work: next week's MHD fetch drops inspections data.js
  already holds (`--skip-known-inspections`), so D1 would never get them.
  The sidecar is pruned to 10 days before its newest inspection but never
  before Orange County's recorded latest (`OC_SIDECAR_MAX_DAYS`=35 bounds
  it), so the days a failed weekly held back are still there next week. It runs Jev like the weekly, so the daily upsert does not flip
  D1's grades back to the regex. OC publishes no score: Pass/Reinspection/
  Closed map to 90/75/50, and violations come from the inspection's
  printable PDF (stdlib parser, county MAJ/MIN/OUT tags set the severity).
  An inspection ships only once its printable is read; a PDF that parses
  without a Result counts as unread (a layout change must not read as
  zero violations). One whose printable failed `OC_PDF_GIVE_UP_TRIES` (3)
  times AND was first polled `OC_PDF_GIVE_UP_DAYS` (5) days ago ships with
  the county's result alone (age alone is not enough: a week the endpoint
  was blocked is not a failed read). Reported as an error: more than half
  the printables unreadable, or over 90% of the read ones showing no
  violations (both need `OC_PDF_MASS_FAILURE_MIN`=20); a printable phase
  the block breaker or the deadline cut short is 'blocked'/'skipped'.
  **The poll only ever sees visits made since it began (2026-10-07); the
  rest of the county comes from the permit sweep** (`fetch_orange_county_sweep`,
  `OCS_`, slug `orangecountysweep`, run by hand in the shared lane, on no
  weekly list; 2026-12-24). On that day the site held about 3,800 of the
  county's roughly 15,000 permits (Irvine 396 of some 1,400): a place not
  inspected since October was simply missing. Measured with
  `probe-sources.yml` (`mhd_find`, `mhd_find_sort`, searches only): a search
  WITH a searchStr ignores the date filter and answers one row per PERMIT,
  the permit's latest inspection, for every permit that matches, up to the
  225-row cap. The searchStr is a SQL LIKE pattern over the address
  ('street city zip': spaces read as '%', '_' as any one character; the
  name is a separate field), so '92602' lists that ZIP's 82 permits and
  '92780-5' the permits whose ZIP+4 starts 92780-5. A sort works with a
  searchStr (`inspectionID`, `establishmentName`, `inspectionDate`): the
  ascending and descending inspectionID answers are the two ends of one
  ordering, so when they share a row they are together the whole set
  (92780: 325 permits, checked against two other orderings on 90620), and
  when they share none the term holds 450 or more and is split by the next
  ZIP+4 digit ('92626-1' ...). About one row in ten has no ZIP+4; in a ZIP
  that had to be split those are looked for in the ends of the name and
  date orderings too (92626: 584 permits, 48 with no +4, 12 of them found
  only there), and the log says when a ZIP may be short. The sweep asks
  every ZIP of `OCS_ZIP_RANGES`, keeps the permits whose latest inspection
  falls in its window (to the day before `OCS_POLL_FIRST_DAY`, and no older
  than `OCS_MAX_AGE_DAYS`, 365: a permit not inspected for longer is most
  likely closed), reads each one's printable with the poll's reader (old
  printables read the same: 24 of 24 in the dry run) and ships it as the
  poll would. A ZIP whose printables were read (`OCS_ZIP_READ_SHARE`, 0.9)
  is remembered in the source's freshness entry (`sweep`: since, until,
  done), so the next run starts at the first ZIP not done; another window
  starts the sweep again. A ban of the printable endpoint is waited out
  (`MHD_BAN_COOLDOWN`, at most `OCS_BAN_COOLDOWNS` a run); a ban that
  outlasts them or the deadline ends the run as 'blocked' / 'skipped' with
  the finished ZIPs kept. It never touches the sidecar and is never run
  together with the poll (both report as the 'Orange County' group). Try it
  on a few ZIPs without shipping anything with `probe-sources.yml`'s
  `oc_sweep` input. Run it again with a later window if the poll ever
  misses days: every permit's latest inspection stays listed. The
  enumeration is the general permit listing (`_mhd_permit_term_rows`, the
  permit-list invariant below), which other tenants use as a config mode.
  Tests: `tests/test_orange_county_sweep.py` (a stand-in search that
  answers as the real one does).
- `load-d1-seeds.yml` — on push to `main` touching `data/d1_seed*.sql.gz`
  (and manual with a glob): loads the seeds that push added or changed.
  Committing a seed IS loading it; the four 2026-09-15 catch-up seeds sat
  unloaded for a month because the setup workflow had to be run by hand,
  leaving D1 nine days behind data.js for DFW. It fetches the push's base
  commit, so a rebase-merge or multi-commit push loads every seed it
  added, and fails loudly if that base cannot be fetched. Each seed goes in
  through `scripts/d1_import.sh` since 2026-12-12: the South Carolina town
  seed landed whole while wrangler exited 1 with "D1 DB is overloaded.
  Requests queued for too long", a red run for a seed that was live. A red
  load run from before that date may be the same false failure: check D1
  (the site's own API) before loading a seed again.
- `export-d1.yml` — manual, read-only. `scripts/d1_export.py` pages through
  the live database and saves every restaurant's stored row plus its latest
  inspection as a three-day artifact, so a regrade reads D1's own text, not
  the seeds (which lag it). With the `sources` input ("A|B") it exports only
  those source labels' restaurants, each with EVERY stored inspection (a
  regrade that moves scores needs the history; the six Front Range counties
  are 4 MB and 30 seconds). With `grades` it exports every restaurant's row
  with the date, score and type of EVERY stored inspection and the text of
  its newest day only (`--grades`, about 900k inspections, for a re-weight
  of stored grades). With `until` (a day) beside `grades`, the text is of
  each restaurant's newest day on or before it, so a closed period such as a
  calendar year can be counted again once newer visits have arrived. Changes
  go back as a committed seed, never from this workflow.
- `geocode-backlog.yml` — cron Tuesday and Friday 12:00 UTC, plus manual
  (a dry run unless `apply`). The weekly only geocodes what it fetches
  (Census, then 150 OpenStreetMap lookups a run), so a Census miss stayed
  off the map for good: 32,300 stored places had no pin on 2026-11-29.
  `scripts/geocode_backlog_d1.py` reads `lat IS NULL` rows from D1 (the
  `(lat, lng)` index; force it with `INDEXED BY idx_restaurants_geo`, a
  plain scan times out), asks the Census in 250-row chunks (2,000-row calls
  hung for 30+ minutes), then Nominatim's STRUCTURED search with the ZIP
  (the free-text "address, city, state" misses places filed under a postal
  town), then Photon for Nominatim's misses (a house with the record's
  number in its ZIP only). A pin ships inside its state and within 40 km of
  its town's other pins, as a guarded `UPDATE ... AND lat IS NULL` applied
  through `scripts/d1_import.sh` plus the same fill in data.js (coordinates
  only, committed in the `data-refresh` concurrency group). The `from_run`
  input applies an earlier run's pins artifact (kept 7 days) without
  geocoding: the first apply (2026-11-30) wrote D1 but wrangler's false
  failure skipped its data.js fill. The fill stops at the size cap
  (`fill_data_js(..., max_bytes=)`, a warning for what did not fit): data.js
  sits ~1 KB under it and each pin adds eleven bytes, so the second apply
  (2026-11-30, 2,646 embedded records) failed as "over the size cap" and
  committed nothing, the misses file included; those pins went in with the
  same day's rebuild (`BASE_DATA_JS` in `rebuild_data_js.sh`). A pin left out
  is in D1, which the map reads for the area in view. Places nothing could place go
  to `data/geocode_misses.json` and are asked again after 60 days. Tests:
  `python3 -m unittest tests.test_geocode_backlog`.
- `storefront-pins.yml` — cron daily 12:00 UTC during the first pass
  (back to Mondays once `data/storefront_tried.json` covers the ~25,000
  cells; a run asks ~1,000-1,500, three workers on the public Overpass
  servers), plus manual (a dry run
  unless `apply`). Every shop of a shopping centre files under the centre's
  one street address, so the geocoders stack them on one point (ten
  Preston Royal restaurants in one donut, 2026-12-04).
  `scripts/storefront_pins.py` reads every stored restaurant from D1, finds
  the points two or more share, asks OpenStreetMap's Overpass API for the
  named places in each ~2 km cell holding one (one query a second) and
  moves a restaurant to the food place (restaurant, cafe, bar, food shop)
  bearing its name within 350 m (`name_score`; generic names never match by
  their words, two equally good namesakes over 40 m apart match neither,
  and several restaurants of one stack matching one place move none: that
  place is their casino or arena, 178 Las Vegas bars matched 'Bellagio'). A restaurant OpenStreetMap does
  not name stays put. Moves are kept in `data/storefront_pins.json`, which
  the pipeline applies to every record it ships (`apply_storefront_pins`,
  after `drop_implausible_coords`), so the weekly geocoding of a re-fetched
  restaurant never puts it back on the stack; D1 gets guarded UPDATEs (old
  point must still match), data.js the same move. Cells asked are kept in
  `data/storefront_tried.json`, asked again after 90 days. Sample: 24 of
  Preston Royal's 29 stacked places matched. Overpass resets connections
  from a cloud container; it answers runners. Tests:
  `python3 -m unittest tests.test_storefront_pins`.
- `jev-probe.yml` — manual. `scripts/jev_probe.py` asks TypeSafe's Jev a
  sample of cached lines three ways and writes the agreement table to the
  run summary (about $0.0004 a line, nothing cached). Run it before
  changing which questions a run asks or the pinned model.
- `probe-sources.yml` — manual. Curls each portal from ubuntu/macOS/windows
  runners, directly and through the relay (with a minted OIDC token) or
  `PORTAL_PROXY_URL`, and prints the HTTP status.
- `setup-database.yml` — manual (workflow_dispatch). Bulk-loads
  `data/d1_seed*.sql.gz` into D1 and writes `wrangler.toml`. Idempotent.
  For a single new seed prefer `load-d1-seeds.yml` (automatic on merge).
