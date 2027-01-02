# Crawlable pages, SEO and sitemaps

Read before changing a built page, a restaurant or city page, robots.txt, a
sitemap or `functions/_lib/seo.js`.

- **Crawlable pages (SEO / AI search)**: the map is an SPA that crawlers
  cannot read, and Pages answers every unknown path with index.html, so
  without these the site was one empty page to Google. `npm run build` runs
  `scripts/seo/build_seo.mjs` after Vite: from `public/data.js` it writes
  static `/about/`, `/inspections/`, `/inspections/<st>/` and
  `/inspections/<st>/<city>/` pages (city pages under 3 restaurants are
  `noindex`), `robots.txt` (disallows `/api/` and the query-string copies `/about/?` and
  `/contact/?` that every restaurant page links, and blocks the SEO-tool
  crawlers in `SEO_TOOL_CRAWLERS`, Semrush, Ahrefs and the like, which send no
  readers; search engines and AI crawlers stay open, 2026-12-11), `sitemap.xml`,
  `sitemap-pages.xml` and `llms.txt` (all gitignored build output). The
  "largest cities" lists rank on `data/city_sizes.json` (the database's
  count per city), not on the sample data.js holds: ranked on the sample
  they led with Salt Lake City, Winston Salem and West Valley City
  (2026-11-30).
  **City pages list the whole city from D1** (2026-12-22, the readiness
  review before Google's January 2027 core update): the built city page
  holds the embedded sample only, so Suwanee GA listed 7 of its 225 places
  and Clarksville TN 23 of 793, and Google had dropped both from its index.
  `functions/inspections/[[path]].js` now answers
  `/inspections/<st>/<city-slug>/` for every city the build has a page for
  (the state's `cities.json`): one read of the city's rows through
  `idx_restaurants_city` (INDEXED BY, seven small columns, `CITY_READ_MAX`
  30,000), then the grade mix, average score, share inspected in the last
  year, the lowest C and F grades of the last 18 months, the 30 newest
  inspections and every place A to Z (a city over `FULL_LIST_MAX`, 500,
  lists its 300 most recently inspected; `functions/_lib/city_page.js`).
  The built page stays as the fallback: a D1 failure with no stale copy, a
  city the database holds under 3 places for, a small town's noindex page
  and every other address under `/inspections/` (state pages, the JSON
  files) are passed to `env.ASSETS`, so a busy database never costs the
  page. A Function now takes these requests, and Pages applies `_redirects`
  only where none does, so the build also writes
  `/inspections/<st>/spellings.json` (`stateSpellings`): a town's other
  spellings for the read (`city IN (...)`, at most 8) and `moved`, each old
  spelling's slug, which the function answers with a 301. Dates on these
  pages are the data's: a city page and its JSON-LD carry its newest
  inspection date, a state page its cities' newest, and the fixed pages
  (`PAGE_UPDATED` in `build_seo.mjs`: bump it when you edit one) the day
  their words changed; until then every page said "Updated" with the last
  data refresh's date. **A town under 3 places has no built file**: the
  build wrote 18,374 files on 2026-12-22, 6,700 of them noindex small-town
  pages, against Cloudflare Pages' 20,000 files a deployment (100,000 on a
  paid plan with `PAGES_WRANGLER_MAJOR_VERSION=4`, not relied on), and
  coverage had added 1,900 towns in ten days. `spellings.json` `small`
  names them and the function renders them from D1, noindex; with no row
  the address is a 404, with D1 down and no stored copy a 503. Watch the
  count the build prints: about 11,700 files now, and every indexed city
  still costs one. Tests: `node tests/test_city_page.mjs`.
  **A city page is written for "lowest restaurant health inspection
  scores near <ZIP>" searches** (Jordan, 2026-12-24; both the D1 page and
  the static fallback): the title is `cityTitle` ("<City>, <ST> Restaurant
  Health Inspection Scores: Lowest Grades and Latest Results", the short
  form ending at "Lowest Grades" past `TITLE_MAX`, 90 characters: 213 of
  12,537 pages), every address carries its ZIP (`streetZip`, the read
  selects `zip`), and the page opens with one dated sentence naming the
  lowest-graded place of the last 18 months, its full address, score and
  inspection date (`leadSentence`). Each table shows the DineScores grade
  beside the department's own score for the latest inspection
  (`officialCell`, with its unit: "12 penalty points"; the static sample
  keeps no source label for most places, so it links the place's page
  instead of printing a number without a unit). **An F whose shown score is
  70 or more says why** (`functions/_lib/grade_reason.js`; about two thirds
  of all F's, Dallas 62 of 66): a closure, live pests or droppings, sewage,
  a failed result the department itself recorded, or a latest inspection
  under 70, read from the place's summaries and its latest day's results
  and lines (`readReasonFacts`: by id and `idx_inspections_restaurant`, 40
  rows a statement, one batch, fails soft to no reason). With nothing to go
  on it links the inspection, never a guess, and a DineScores F is never
  called a failed inspection unless the department's result says so. An F
  under 70 names a closure, a failed result, pests or sewage too (Waco fails
  a visit at 15 demerits, and "F 66" beside "15 demerits" read as a
  contradiction), never "scored under 70", which its score already says.
  "Failed" is only the department's own word Fail or Failed: "Unsatisfactory"
  is King County's result on 28% of routine visits, and Seattle's page called
  those failed inspections for a few hours on 2026-12-25 (`FAILED_RE`). A
  date after today is never the city's newest (`validDay`).
  `functions/restaurant/[slug].js` renders `/restaurant/<name>-<id>` from D1
  (a stale name or bare id 301s to the canonical URL; Restaurant JSON-LD,
  no aggregateRating: a grade is not a review; a "Nearby restaurants" table
  of the ten closest places with grades, from widening 0.15 / 0.6 / 3 mile
  boxes, each capped at 400 rows, added 2026-12-04; each box is read cell by
  cell on `idx_restaurants_cell`, an index on a 0.005-degree grid cell
  expression (`NEARBY_CELL_SQL`, repeated word for word in the query, the
  seed and `D1_SCHEMA_SQL`, or SQLite ignores the index), since 2026-12-11:
  on `idx_restaurants_geo` a box read its whole latitude band, about 1,040
  rows a page and half of D1's reads,
  because restaurant pages held Google visitors 19 s and Google had left
  49.7k crawled pages out of its index; a place with no pin lists ten
  newest-inspected places of its town instead, "More restaurants in <city>",
  since Google filed two thin pages as Soft 404 on 2026-12-06), and
  `functions/sitemaps/[file].js` lists them in 256 shards by the id's first
  two hex digits (16 one-digit shards held ~46,850 of the protocol's 50,000
  URLs each at 736k restaurants on 2026-12-07; the one-digit form still
  answers). A merged record's old id 301s to the record it went into
  (`restaurant_redirects`, `d1_redirect_sql` in the pipeline: any script
  that merges records writes the redirect in the same seed; the NYC merge of
  2026-12-03 deleted 1,212 ids and Google reported their URLs as 404s). A
  deleted non-restaurant (Chicago's not-inspected rows, 2026-11-27) stays a
  plain 404, which is right. **The page leads with its buttons and shows
  every finding in full** (2026-12-22, from the traffic review: Google
  visitors read a restaurant page for 22 s and left, 69% on phones, and the
  small "Open on the map" link got 30 clicks a week): under the grade, a
  large "See nearby on the map" (`mapLinks`, `#near/...`; `#r/` for a place
  with no pin; the header button goes there too), the alert fold-out and
  the official report. "Violations at the last scored inspection" lists
  EVERY stored line of that visit (`inspectionFindings` with the summaries
  as titles, never the five phrases alone), each with its severity, a plain
  title and the inspector's words and what was cited (`findingParts` in
  `src/findingText.js`: the item number and codes come off the front into
  `cite`, nothing is cut; `node tests/test_finding_text.mjs` checks every
  word survives). "Every inspection" is a row per visit that opens
  (`<details>`) to that visit's own findings, notes and report link
  (`visitsHtml`); the graded visit points up to the list. After the
  nearby table, "See these and more on the map"; then "More in <city>"
  (`moreHtml`: the city page with its count, the city's closures page when
  the town has 100+ places, and weekly alerts near this restaurant:
  `areaAlertLink` opens `/alerts/#near&addr=...&at=...` with the address and
  a point rounded to three decimals filled in, in the fragment only). GA
  events: `open_map` via `nearby_button` / `nearby_table` / `header`,
  `open_city`, `open_closures` via `restaurant_more`, `open_alerts`,
  `official_record` via `page_verify`, `select_inspection` via
  `restaurant_page` (a `<details data-ev>` sends its event when opened:
  `withAnalytics`), `area_alert` `how` 'restaurant'.
  **Thin pages are hidden from search engines**
  (2026-12-18, after Google dropped the site from its results Dec 10-13,
  two weeks after the indexed pages went from 19K to 143K): a restaurant
  with at most one stored inspection, no summary phrase or issue chip, no
  stored line on any inspection and no ungraded follow-up is a name, an
  address and one score (171,191 of 881,517 pages on 2026-12-18), so its
  page carries `noindex, follow` and its sitemap shard leaves it out
  (`functions/_lib/thin_pages.js`: `isThinPage` for the page, `thinSql` for
  the shard, a NOT EXISTS on `idx_inspections_restaurant`). People see the
  page as before, and it returns to the index on its own once a second
  visit or a finding is stored. `THIN_NOINDEX.minAgeDays` is the switch:
  0 hides every thin page, 365 only those inspected over a year ago (about
  26K), null none; it is OFF (null) until the owner picks (decision card
  of 2026-12-18). Thin pages drew about a sixth of the restaurant pages'
  Google clicks in Dec 1-9. Tests: `node tests/test_thin_pages.mjs`.
  **"How it compares"** (2026-12-18): the page's grade card says what share
  of its town's places on the map hold an A and an F and the town's average
  score, and whether this place's score is above or below it, from one row
  of `city_index` read through `idx_city_index_city_state` (`townStats`;
  `INDEXED BY`, so without the index the line is left out rather than the
  4,000-row table scanned; the index is in `D1_CITY_INDEX_SQL` and
  `data/d1_seed_2026-12-18_city_index_lookup.sql.gz`).
  A D1 read that fails is tried again four times
  over about nine seconds (`retryRead`, `DB_RETRY_WAITS_MS` in
  `functions/api/_utils.js`; a missing table or column throws at once), then
  the page or sitemap answers 503 with Retry-After, never an uncaught 500.
  D1 runs one query at a time, so a read queued behind a multi-second
  whole-table query fails: on 2026-12-11 one-off COUNT and GROUP BY scans
  run by hand made 144 restaurant pages answer 503 in four hours past the
  single 250 ms retry of the time. Run counts on an `export-d1.yml`
  artifact or a precomputed table, never as whole-table scans on live D1.
  Google counts that 503 as "Server error (5xx)" too (validation of the
  2026-12-07 fix failed 2026-12-10), so restaurant pages and sitemap shards
  (and since 2026-12-15 every `edgeCached` route) keep every good response
  for 7 days under a `__stale=1` cache key, and a 5xx is replaced by that
  copy (`X-Edge-Cache: STALE`). `scripts/seo/build_seo.mjs` writes a
  top-level `404.html` (noindex, no canonical). Without it Cloudflare Pages
  runs in SPA mode and answers every unknown address 200 with the home page
  and its canonical `/`, which Search Console filed as "Alternate page with
  proper canonical tag" (2026-12-10; city pages come and go with the data.js
  sample). The map routes only by `#hash`, so nothing needs the SPA
  fallback; don't delete `404.html`. Small-town pages (under 3
  restaurants) are noindex on purpose: Search Console's "Excluded by
  'noindex' tag" for them is expected. After each refresh whose D1 update succeeded, `scripts/indexnow.mjs`
  sends the state and city pages and the restaurants the run shipped (50,000
  at most) to IndexNow (Bing, Yandex; Bing's index feeds ChatGPT search);
  its key is public by design, served from `static/<key>.txt`. Tests: `node
  tests/test_indexnow.mjs`. Shared template: `functions/_lib/seo.js`. Since
  2026-12-22 its stylesheet is the app's palette (the tokens as CSS
  variables; no color of its own, `node tests/test_design_tokens.mjs`), its
  fonts the app's two (`static/fonts/*.woff2`, the latin files of the
  @fontsource-variable packages, `font-display: swap`; copy them again if
  the packages are upgraded) and its theme the map's: an inline script
  reads `ds-theme` from localStorage before the styles and sets
  `html.dark`, and the header's half-moon button flips and stores it, so a
  reader who picked dark on the map gets dark pages (they followed only
  the device setting before). `index.html` carries
  the meta/OG/JSON-LD and a crawlable summary inside `#root` that React
  replaces on mount. Tests: `node tests/test_seo.mjs`.
- **Perfect-inspection badge** (owner's ask, 2026-12-22: something a
  restaurant can share when it has "a health inspection with no
  deviations", and more for three in a row). `src/perfectRecord.js` (pure,
  `node tests/test_perfect_record.mjs`) reads a restaurant's row and stored
  inspections: the grade is an A, the latest full inspection scored 100 with
  nothing cited (notes aside; a counted note is a finding) and is under 18
  months old (`PERFECT_MAX_AGE_DAYS`), and `streak` counts the full
  inspections before it that were perfect too. A day counts once and every
  report of it must be clean; a clean follow-up, recheck or complaint visit
  is skipped (`PARTIAL_VISIT_RE`), one that cites anything ends the streak.
  The words the never-lift rule reads as a follow-up (the pipeline's
  `FOLLOWUP_TYPE_WORDS`: revisit, compliance; not a type that names a
  routine or standard visit) are follow-ups here too: that rule keeps the
  row's date and score on the follow-up while the grade comes from the
  visits before it, so an A at 100 can sit on a re-check, and a visit that
  cannot lift a grade must not earn a badge. Add a word here when one is
  added there.
  **Visits under 60 days apart are one inspection** (`PERFECT_CYCLE_GAP_DAYS`)
  and it is perfect only when every visit in it is: Plano files a return
  visit under the routine form's own type, and a Plano grill with an 88 on
  Oct 19 and five clean rechecks by Dec 14 first read "5 perfect inspections
  in a row" on the preview. A history cut at the page's row limit never
  counts its oldest inspection (`truncated`).
  It is computed on read from the history the page already loads: no table,
  no pipeline step, nothing in grading. About 1 restaurant in 3 qualifies
  (19,409 of the 59,698 embedded on 2026-12-22) and 11% of those with three
  visits have three in a row, so "perfect" is a note on the page and the
  streak is what is rare; the share by department runs from Mississippi 84%
  to New York City none, which is why the badge states the record and never
  ranks places. Departments that publish only part of what is cited never
  earn it (`PARTIAL_RECORD_SOURCES`: Anne Arundel, New Hampshire, Macomb,
  Arkansas, Berkeley; add a source there when its fetcher's note says the
  same). The restaurant page shows a card under the grade
  (`perfectCardHtml`, `functions/_lib/perfect_badge.js`) with a fold-out
  kit: a share image drawn on a canvas in the visitor's browser (square and
  story, in the page's two fonts; a phone gets its share sheet, a computer
  a download; nothing is uploaded) and the code for a website badge. That
  badge is
  `/badge/<id>.svg` (`functions/badge/[file].js`: two indexed reads, the
  findings counted in SQL by `PERFECT_CITED_SQL`, never the lines' text; six
  hour edge cache, `X-Robots-Tag: noindex`): live, so a record that stops
  being perfect turns it into a plain "Health inspection record" badge. A
  score-only department's card says "scored 100 out of 100", never
  "nothing cited". **Drawn from the brand book**: every color is a token
  (`src/designTokens.js`; the test fails on any other), the grade's green
  is on the A tile alone, teal on the logo alone, no gradient or glow; the
  share image is the night theme, like the brand pill, with sizes on the
  type scale in units of 1/400 of its width. The website badge's grade
  letter and wordmark are outlines of Bricolage Grotesque 800
  (`functions/_lib/badge_glyphs.js`, written by
  `scripts/design/build_badge_glyphs.py`, which needs fonttools and is run
  by hand when the font changes), because an SVG in an `<img>` cannot load
  a web font; its other words are the reader's system font. The words are
  the book's ("Nothing cited on Dec 3", never "violation"; "DineScores is
  independent and is not affiliated with any health department"; a grade
  is never a "rating"). **Keep it honest**: dated, never "certified" or "official",
  never for sale, and the embed link is `rel="nofollow"` with no anchor text
  (Google lists links in widgets handed out across sites, and goods traded
  for links, as link spam; the site was demoted in December 2026, so no
  sticker or badge is ever tied to a link). `/about/#perfect` states the
  rule. Events: `badge_open`, `badge_download` (via square / story),
  `badge_embed_copy`. Not built yet: the mailed window cling and postcards
  for a streak, and any e-mail to restaurants (Cloudflare Email Sending is
  transactional only and bans unsolicited mail: an e-mail may go only to an
  owner who asked, never through `CONTACT_EMAIL_TOKEN` to a cold list).
