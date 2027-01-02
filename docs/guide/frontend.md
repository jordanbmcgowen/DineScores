# The map and the card (src/)

Read before changing anything in `src/`.

- **Frontend**: React 19 + Vite + Tailwind + MapLibre GL. Entry `src/main.jsx`
  → `App.jsx`. Map is `src/components/RestaurantMap.jsx` (donut-chart
  cluster markers, GPS-centered start). Clusters split down to z19 (map
  max 19.9) so neighbours a few doors apart become pins; only places at one
  point stay a donut, and tapping that lists them. Restaurant names show
  beside pins from z10 (`NAME_MIN_ZOOM`; z13 until 2026-12-15, owner's ask:
  names a few levels higher, only where they fit, never overlapping), so a
  big metro shows them once its cells give way to records (about z12) and a
  smaller town from z10. Three symbol layers are placed letters first
  ('unclustered-letter'), then invisible keep-out squares the size of each
  drawn donut ('donut-blocker', set from the HTML donuts in `updateDonuts`,
  which MapLibre's collision cannot see) and each disc ('pin-blocker'), then
  names ('unclustered-name'): a name never sits on a donut, a disc or a
  letter, and never costs a pin its letter (one combined letter-and-name
  symbol did, and names ran under the donuts). The name labels' font is
  probed at load (`pickNameFont`): a glyph 404 fails the whole restaurants
  tile, so when CARTO dropped 'Montserrat Bold' every tile from z13 up broke
  and the map froze on z12's clusters (a '34' donut at street level,
  2026-11-27). The GPS button is our own
  `src/locateControl.js`, not `maplibregl.GeolocateControl`: the stock one
  disables itself until a reload after a single PERMISSION_DENIED (a
  dismissed prompt, iOS Location Services off), which read as "the GPS
  button can't be clicked". Ours never disables, re-asks on every tap,
  zooms to street level and follows live until the user pans; a tap that
  finds no location shows a notice saying why. "Low scores near me" (a
  filter-rail chip) and the at-restaurant alert live in `src/nearMe.js`
  (pure, `node tests/test_near_me.mjs`): recent C/F grades only (18
  months), an "at" radius of 30-60 m from the fix's accuracy, no alert on a
  fix worse than 100 m, "Next door" when a better-graded place is closer.
  Location is read only while the page is open; nothing is stored or sent.
  **A phone opens on its fix at street level** (owner, 2026-12-22: "for
  someone who is at a restaurant ... to immediately see those right near
  them"): zoom 16 (`PHONE_LOCATE_ZOOM`, about 390 m across, 10 to 125
  places in view where 12.5 held 600 to 5,000), as far as the fix's
  accuracy allows and never wider than 12.5 (`openZoom` in
  `src/locateControl.js`), centered between the header and the sheet; a
  sharper fix moments later zooms in once unless the user moved the map
  (`openFixRef`). A computer opens at 12.5 as before, and its GPS button
  goes to 15; a phone's goes to 16.
  On open the map asks once for a quick fix (Wi-Fi or cell tower, or one
  under two minutes old; one retry), then watches precisely; until
  2026-12-08 it was a single high-accuracy watch whose errors were dropped,
  and an iPhone that answered "unavailable" or never prompted stayed on the
  whole country (Jordan's phone). Now when nothing comes back within 12 s
  a phone offers "Show restaurants near me" (a tap is a GPS-button tap,
  through `locateRef`), and the outcome is a `locate` event with `via`
  'load' (or 'prompt' / 'button'). The GPS button retries a failed ask once
  with low accuracy before saying it failed. **No pulsing, no breathing
  pins** (owner, 2026-12-18: a desktop showed the pill over the map, then
  every pin grew and shrank on repeat). A computer never shows the pill
  (its silence is usually the browser's own prompt still waiting; a late
  fix still centers the map). Following the user moves the camera only
  when the dot nears the edge or a fix is much sharper
  (`followMoveNeeded` in `src/locateControl.js`, `node
  tests/test_locate_follow.mjs`): easing on every GPS wobble moved the view,
  the pins in view crossed a size step (`updateDensity`) and every pin
  animated between two sizes each fix. The size steps have a margin both
  ways (`nextDensity`, `src/pinDensity.js`, `node
  tests/test_pin_density.mjs`), so a count hovering on an edge keeps its
  size. The you-are-here dot has a still halo, not an endless pulse. A
  GPS-button fix before the map has loaded sets `gpsCenteredRef`, or the
  first framing of the whole country undid it.
  **Zoomed out, the donuts and the list header count the database, not the
  sample** (`src/mapCells.js`, `node tests/test_map_cells.mjs`):
  `/api/map-cells` (`functions/api/map-cells.js`) serves grid cells (count,
  A/B/C/F mix, mean position, cell index) at three sizes, rebuilt with the
  city index into D1 `map_cell_tiles` (`D1_MAP_CELLS_SQL`, one statement,
  5 s; the pinned rows are read NOT INDEXED, 17.8 s through the geo index):
  level 0, 0.2 degrees, the whole country in one answer (~7,600 cells);
  level 1, 0.05 degrees, `?level=1&tile=ty,tx` per 2-degree tile; level 2,
  0.0125 degrees, per 1-degree tile. Each cell is a quarter of the one
  above and tiles hold whole coarser cells, so `composeCells` swaps a tile
  in for exactly the coarser cells inside it. The map asks for level 1 from
  z8 and level 2 from z10.5, for the view padded 15% (at most 24 tiles a
  level kept, least recently used dropped). Until 2026-12-11 there was only
  level 0: zoomed out a little, a metro read as four to six 20 km circles
  (Atlanta, 27 donuts at z10.5, 4 at z10; owner's screenshot) and then broke
  into pins at once; now 19 to 29 at every step. A cluster of cells sits at
  its restaurants' mean point (`wy` / `wx` sums, `cellDonutCenter`). A tile
  is named by its integer index, a 1- or 2-degree square, never a point. While the records in view are not
  complete (below z9 always; z9-z12 until a viewport load covers the view
  uncut; from z11 only once level 2 covers the view, `FINE_ONLY_ZOOM`) and
  no area, search or Near me narrows the map, it draws
  cell donuts (their own clustered source, the records' layers hidden) and
  the header sums the cells in view; the grade filter applies to the cells.
  Before this the whole country read "60,347 restaurants" (2026-12-07).
  Since 2026-12-10 a place with no pin counts at its town's mean point (a
  second INSERT, through the geo index; owner: the header read 741,417 of
  780,542, the new school and hospital kitchens among the unpinned) and the
  header says "N locations", restaurants and those kitchens together. A town
  with no pinned place stays out until the geocode backlog places one.
  The donut marker cache keys a donut by its 64px square (`donutPosKey`):
  the 'r' / 'g' prefix must be inside the collision check, or two donuts in
  one square share a marker and one disappears (2026-12-08 to 12-11).
  Donuts that would touch on screen are merged before drawing
  (`mergeOverlapping`, largest first, `DONUT_GAP` 6 px apart; a merged
  donut zooms in on tap): supercluster only regroups at whole zooms and a
  500+ donut is 64 px wide, so without it z9.0 drew twice z9.5's donuts,
  overlapping. Too busy or too lumpy: tune `DONUT_GAP` or the cell levels'
  `from` zooms before the cluster radii.
  Every area request (`fetchBboxFromApi`, the search box's nearby `bbox`)
  is snapped outward to a grid of at least 0.05 degrees (`src/areaGrid.js`,
  `node tests/test_area_grid.mjs`), so the box around a GPS fix never
  reaches the server; /privacy/ says so. Keep any new area request on
  `bboxParam`.
  The report says when an area's health department is publishing late
  (`src/sourceLag.js`, `node tests/test_source_lag.mjs`): an area (metro,
  else city, plus state) with 100+ embedded records whose newest is over 21
  days old gets an amber note, so LA County's quarterly posting or Austin's
  six-week lag does not read as "not inspected in months". It is computed
  from the embedded set only, which keeps every city's newest records.
  The restaurant card (`InspectionModal.jsx`) is design "B" from
  2026-11-27. **Its first box is pulled up over the grade header (`-mt-9`),
  so whatever can come first (the late-posting and source notes, the
  tiles, "What they found") needs an opaque background, at night too**: the
  notes' dark amber was 15% see-through and the header showed through
  their top half from 2026-11-27 to 2026-12-22 (`NOTE_BOX`, a neutral
  raised surface now). The Alert, Share and close buttons sit on glass
  over the header (black at 22% under white text; white at 45% under dark
  text on the yellow B header: `FLOAT_BUTTON`, `HEADER_GLASS`) and turn
  into a solid raised surface once the header scrolls out from under them
  (white on their see-through pill over a white panel read at 1.8:1). They
  are 44 px on a phone (36 under a mouse), and Alert and Share are icons
  alone under 480 px so the grade pill keeps its room. A header in the grade's color, issue-type tiles from `inf`,
  then one "What they found" panel: a bar per recent visit in its grade's
  color and height (month under each bar, the year where it changes), then
  that visit's findings tagged Serious / Moderate / Minor
  (CRITICAL / WARNING / INFO) with plain wording from `src/findingText.js`
  (code citations and item numbers stripped from the verbatim; pure, `node
  tests/test_finding_text.mjs`); the inspector's full text opens on tap.
  The track record and the findings were one panel from 2026-12-07 (owner's
  ask; no date chips). Since 2026-12-10 the tiles have no headline ("Findings
  not published online", "Last scored visit: 2 issues") and the bars no
  sentence under them ("Rated A on all 2 inspections on file."): the owner
  called both redundant, so the tiles panel shows only when there are tiles.
  A bar's, a row's and the trend label's letter is the visit's own grade,
  not its score's letter
  (`src/visitGrade.js`, `node tests/test_visit_grade.mjs`; 2026-12-11: East
  China, Louisville, an F for a roach at 92, showed three A bars and
  "Consistently clean"): the visit the grade came from takes the record's
  text cap (`vg` worse than the weighted score's letter: Jev's reading),
  every other visit its score's letter. No text decision is stored per
  visit, and the browser's regex is only Jev's fallback: over stored history
  it made false F's of lines Jev had cleared, so it is not run there. Every inspection is selectable (the bars, the
  "Every inspection" rows) and "What they found"
  shows that inspection's own lines from `/history`, newest by default
  (`src/findings.js`, `node tests/test_findings.mjs`): every line, with its
  severity, not only the summary phrases, so an A that cited eight items
  shows eight findings. A finding is never blank (2026-12-18, Palladino's,
  Dallas: 3,142 code-only lines at 1,298 places showed nothing once the
  code was stripped): `findingTitle` falls back to a plain title for the
  section cited (`src/foodCodeTitles.js`, Food Code, Texas TFER and Dallas
  sections), else 'Code <cite>', else "Item cited, no description given".
  An inspection with no line says whether it was a
  clean 100; one that lost points says its details are not on DineScores
  and links the department's record (`emptyFindingsNote`; owner, 2026-12-10:
  never claim the department lists nothing, older visits were often read
  before their lines were). For a department that publishes scores only
  (Arlington, El Paso, Williamson County, Waco, Denton, Lewisville, San
  Bernardino County, Alabama, Albuquerque, Somerset County NJ, New
  Braunfels, Seguin, Rowlett, Nacogdoches, Flower Mound, Farmers Branch, San Angelo, Rosenberg, Greenville TX, Mobile County AL, Louisville outside its failed inspections) the note says the department does not
  list them online and links its public records request portal (owner,
  2026-12-10); for one that posts findings on a site we do not read yet
  (Austin's visits not yet read from its portal, Sacramento, Monroe County IN, Riverside County CA) it links that site (`src/detailsRequest.js`, keyed by
  source label, then source URL; `node tests/test_details_request.mjs`;
  `official_record` via `records_request` / `department_search`). Drop a
  source from the table once its findings ship. The restaurant page does the same, and lists
  the inspection's own lines when it has no summary phrases.
  **A busy database never empties the card** (2026-12-18: T Bar M Racquet
  Club, Dallas, an A with "5 inspections on file", showed "No history
  available" and no findings after one 503 on each of its three reads).
  The card's reads try again: the browser after 0.7 and 2 s on a network
  error, a 5xx or a 429 (`getJsonRetry` in `src/api.js`), the Functions
  behind `/api/restaurants/:id`, `/history` and `/followups` after 0.25 and
  1 s, the last try on the primary binding (`readCardDb` in `_utils.js`).
  History that still fails is `null`, not `[]`: the card lists what the
  record carries (`recordHistory`: its `h`, else its latest visit) and says
  "Couldn't load the other N inspections" with a Try again button, as the
  findings panel does. Tests: `node --test tests/test_card_fallback.mjs`.
  Headings, names and grade letters use Bricolage Grotesque (`font-display`,
  self-hosted via @fontsource), body text Inter. Every surface has a dark
  variant (the moon/sun toggle, `html.dark`), which the tokens carry: a
  class like `bg-surface` is white by day and slate by night.
  The logo (owner's pick, 2026-12-11) is a teal shield holding a white
  check whose long stroke ends in a small fork, beside "Dine" plus
  "Scores" in teal: one teal, #0d9488, by day and by night (the book,
  2026-12-22; the shield used to lighten at night, where its white check
  read at 2.5:1), and the map's brand pill is the same dark pill in both
  themes (`data-theme="dark"`). Teal is the logo's and the selected pin's
  halo alone: buttons are ink pills, links underlined ink. One drawing at every size, the favicon included (the
  owner turned down a plain-check cut for small sizes): `BrandMark.jsx`
  (map header), `BRAND_MARK` in `functions/_lib/seo.js` (page header), the
  loading screen in `index.html`, `scripts/brand/social-card.html`, the
  `static/` favicons and icons and the masters in `docs/brand/logo-*.svg`.
  Change them together.
  The logo opens How grades work (`/about/`; owner, 2026-12-15), on the
  map (the brand pill, and the shield alone on phones, where there was no
  logo before) and on every built page's header (`renderPage`; the "Open the
  map" button beside it goes to the map). `/about/` starts with a running
  tally of the inspections in the database (`TALLY_HTML` in
  `build_seo.mjs`): the static page asks `/api/totals` in the browser, counts
  up once (set at once under prefers-reduced-motion) and hides the box if the
  answer fails. `/api/totals` (`functions/api/totals.js`, 15-minute cache)
  reads the one-row `site_totals` table and `site_totals_daily` (one row a
  day, 400 days kept, for "N added in the last 7 days"), which
  `D1_SITE_TOTALS_SQL` rebuilds with the city index at the end of every SQL
  file (first loaded by `data/d1_seed_2026-12-15_site_totals.sql.gz`). Never
  count the inspections table in the function: a whole-table COUNT holds D1.
  Tests: `node tests/test_totals.mjs`.
  Each grade has its own color and word (`GRADE_META` in
  `GradeBadge.jsx`: A Safe green, B Caution yellow with dark ink, C Warning
  orange, F Avoid red); B and C shared one amber until 2026-11-27, so an 89
  looked like a 70. One fill per grade on every surface since 2026-12-22
  (`grade-a` #12994a, `grade-b` #facc15, `grade-c` #e8650a, `grade-f`
  #dc2626, no letter yet `grade-unrated` #64748b): pins, donuts, tiles,
  chips, the card header, bars, the built pages, the e-mails and the share
  card. White on A reads at 3.7:1 and on C at 3.3:1 (the pins' old green
  and orange were 2.5 and 2.8, and the card header had a second, deeper
  shade to make up for it). A letter tile on its own grade's fill (the
  header's grade pill, a pressed chip) turns inside out (`meta.inverse`).
  Color means a grade or a finding's severity and nothing else: Serious
  is the F red, Moderate the C orange, Minor neutral; issue tiles, notes
  and tags are neutral. The words live in `src/gradeLabels.js` alone, which the
  map, the card, `/about/`, the restaurant pages, `/api/v1` (`grade_label`)
  and the MCP instructions all read (owner, 2026-12-15: B was "Good" and C
  "Caution", but a B has findings on record; the words now follow the
  ANSI hazard scale the colors already match). The share card and
  `index.html`'s og:image:alt spell them out: change those by hand and
  re-render the card. The donuts' internal keys (`safe`, `good`, `caution`,
  `avoid`) are the old words and only names. Cluster donuts carry a segment per grade and the filter
  rail one chip per letter (letter only on phones, so all four fit beside
  "Low scores near me"). The rail had Pests / Temperature / Hygiene /
  Equipment chips too until 2026-12-22 (owner's ask): GA4 counted 7 users
  of them from Nov 27 to Dec 21, against about 850 map visitors and 135
  users of the grade chips, so they went; the issue tiles stay on the card.
  Grade letters are centred optically, not by
  their font box (owner, 2026-12-10: B, C and F sat up and to the left
  in their circles, F by 3 px on a pin; `src/letterCentering.js`, `node
  tests/test_letter_centering.mjs`). A map pin's letter is drawn on a
  canvas, in Bricolage Grotesque 800 since 2026-12-22 (the device's own
  font until then; `refreshLetterIcons` draws the icons again once the
  font has loaded, and the capital is scaled to `LETTER_CAP`), so
  `makeLetterIcon` measures the ink
  it drew and moves it until 0.7 of its centroid plus 0.3 of its ink box
  sits on the disc centre (A stays where it was); a C takes 0.2 of its
  centroid sideways (`LETTER_WEIGHTS`, `opticalWeightFor`; owner,
  2026-12-15: at 0.7 its open right side pushed it visibly right). The
  chip tile is 24 px with a 16 px letter and the list tile's letter 30 px
  in 48 (owner, 2026-12-15: they read small and high). The card, list and
  chip letters (`GradeLetter` in `GradeBadge.jsx`) are Bricolage
  Grotesque, so a fixed nudge per letter does it, plus `.grade-letter`
  (CSS `text-box: trim-both cap alphabetic`) so the flex box centres the
  capital, not the font's ascent and descent (Firefox lacks it and keeps
  the old placement). Re-measure the nudges if the font or weight
  changes. Chip, pill and button labels beside a letter tile are trimmed
  the same way (`.label-trim`) inside a flex row, so their capitals sit on
  the chip's middle (owner, 2026-12-15: they sat about 2 px high); the
  card's grade pill shares its middle with the Share and close buttons,
  and a bar's letter sits in the middle of its bar. Body text is the
  self-hosted Inter only since 2026-12-15: the Tailwind stack named
  'InterVariable', which nothing registers (fontsource's family is 'Inter
  Variable'), so phones and PCs drew SF Pro or Segoe UI. **Names read as people write them** (2026-12-27): departments' capitals
  go through Python's str.title() ("Wolfgang Puck'S", "Mcdonald'S", "Llc",
  "Bbq"; 2,500 and 3,000 of the embedded names), so the map, the search box
  and the built pages show every name through `src/displayName.js`
  (`ensureVettedFields` tidies each record as it comes in; `seo.js`
  re-exports it): display only, stored names, ids and the lower-cased URL
  slugs stay. `node tests/test_display_name.mjs`. **The map credit sits out
  of the button column's flow** (`src/index.css`, a fixed 44 px band):
  it fills in after the style loads and pushed the zoom and GPS buttons up
  44 px, the phone's biggest layout shift (0.13 of 0.19). Search suggestions rank nearest to the map's centre
  first (`src/searchRank.js`, `node tests/test_search_rank.mjs`): the API's
  `q=` orders by inspection date, so the box also asks it for a `bbox` of 30
  miles around that centre.
  **Taps answer before the work they start** (2026-12-27, measured with a
  4x CPU slowdown, a mid-range phone): the grade chips set `gradeFilter`
  and the list, pins and donuts read `gradeShown` (`useDeferredValue`), so
  a chip shows pressed in 40 ms, not 0.4-0.5 s. The search box's restaurant
  and city scans run on the deferred query, and each record's lower-cased
  name and address (`matchKind`, a WeakMap) and each city's folded name
  (`formsOf`) are kept between keys: median key 140 ms to 40 ms. The list
  sort runs on every area load: work a distance out once per record and
  compare ISO dates as strings, never localeCompare (294 ms to 96 ms).
  **Opening a restaurant never resets the map, and Back closes it**
  (owner, 2026-12-14: "whenever you click into one of the restaurants, it
  goes back to the default page"). A list pick no longer flies to street
  level or collapses the phone sheet: the camera moves only when the place
  is off screen (`focusRestaurant(..., { fly: 'ifHidden' })`); a search pick
  or the at-restaurant alert still flies in. A marker tap leaves the sheet
  as it is. An open card is a history entry: opening pushes `#r/<id>`
  (`pushState`, `{dsReport}`), closing goes `history.back()` when the entry
  is ours, and a `popstate` with no hash closes the card (Forward reopens
  it), so a phone's Back swipe returns to the same map, list and scroll
  instead of leaving the site. Until then the hash was `replaceState`d.
  **A restaurant page's "See nearby on the map" opens `#near/<id>/<lat>,<lng>`**
  (`nearHash` / `nearFromHash` in `src/mapSession.js`, `NEAR_ZOOM` 16;
  2026-12-22): the map starts there at street level (`initialView`, no
  restored view, no GPS move: `areaPickedRef`), marks the place's pin
  (`preview`, the card stays closed), sends `view_nearby` (via
  `deepLinkVia`) and clears the hash, so a reload or Back does not reopen
  it. `#near/<id>` without a position flies there once the record loads.
  The camera, grade filter, picked area, sort, typed search and
  open card are kept in sessionStorage (`src/mapSession.js`,
  `ds-map-view`, 30 minutes, `node tests/test_map_session.mjs`) and restored
  on a reload or a return from a `/restaurant/` page; a `#r/` link to
  another place wins over it. The restored camera skips the GPS start
  (`initialView` on `RestaurantMap`) and the on-open fix only moves the
  blue dot. Nothing leaves the tab; /privacy/ says so. Picking a restaurant
  in the search box keeps the typed words (it replaced them with the name).
  **There is no city dropdown** (owner, 2026-12-11): a city, metro or place
  is picked by typing it into the search box (`src/areaSearch.js`, `node
  tests/test_area_search.mjs`). It offers every city of the city index
  `probeApi` already reads (`/api/cities`, 25+ pinned places) as
  "City, ST", plus the loaded records' towns the index leaves out, ranked
  index cities first, then nearest the map (a city's centre is the median of
  its loaded pins: Arlington TX's index box reached 13.8 degrees north), and
  "dallas tx" / "Dallas, TX" narrow to the state. Enter (a phone's Go) on a
  query that names an area picks it. A city is filtered by name AND state
  (`cityStateFilter`; `/api/restaurants?city=&state=`, state only beside a
  city), so Arlington TX no longer shows Arlington VA's places, which the
  dropdown did. The picked area sits in the search box as a pill; its x or
  Backspace in the empty box clears it and leaves the camera where it is
  (`fitKey`: only picking an area frames the map, and a city with under 20
  pins loaded is framed again once its roster arrives). Once an area is
  picked the on-open location fix no longer moves the camera
  (`areaPickedRef`; owner, 2026-12-11: an iPhone's first fix can land
  seconds after the pick, and Austin picked from Dallas ended on Dallas);
  the GPS button still does. The pick also clears the debounced search in
  the same render, and the narrow effect skips a render that carries a new
  `fitSignal`, so it never zooms out mid-fit.
  Data sources, in order: embedded
  `public/data.js` (top 1,000/city, bounded by EMBED_BUDGET and the 24 MB cap), then viewport lazy-loading via
  `src/api.js` → `/api/restaurants?bbox=`, history via
  `/api/restaurants/:id/history`. All API helpers fail soft so the map
  works even if D1 is down. The browser holds the embedded file plus what
  the user looks at (the area in view from z9, the cells around a GPS fix,
  a selected city, metro or place, a picked search result) and NEVER the
  whole database: see the invariant below. Below z9 the donuts count the
  database through `/api/map-cells` (above), never by loading more
  records; the search pill shows the true total from `/api/cities`.
  **data.js never holds up the page** (2026-12-27): `index.html` no longer
  has a plain `<script src="data.js">` (the loading screen stayed until all
  5.8 MB had arrived and run: 7 s on 4G, 32 s on a weak signal, in a phone
  emulation). Its loader starts the file when the app calls
  `window.loadEmbeddedData()` (`startEmbeddedLoad` in `App.jsx`: at once on
  a computer, on a phone after its first nearby answer, a failed location
  or a failed API probe; a 6 s timer otherwise), and the app waits on
  `window.DATA_READY`, folding the file in under what the API already
  loaded (`seedEmbedded`: embedded records first, as `recordPool.js`
  expects). Until it lands an empty list says "Loading restaurants…", and
  "Failed to load" shows only when the file AND the API failed. A shared
  `#r/` link opens from the API without waiting for the file. Map at 1.2 s
  and nearby list at 2.8 s on 4G (were 6.8 s and 7.2 s). Parsing the file
  still costs about 2 s of a mid-range phone's main thread when it lands.
  Basemap tiles are OpenFreeMap vector tiles since 2026-11-28 (free, no
  key, no quota; `src/basemap/style.js` merges the vendored positron and dark
  styles into one style and the theme toggle flips layer visibility, `node
  tests/test_basemap.mjs`). CARTO's raster tiles before that needed a key
  (`VITE_CARTO_API_KEY`, no longer read) and from 2026-12-01 cost $500/month
  past 1M commercial tile requests. Vector tiles cost the page about 100 MB
  more than the raster ones in the iPhone-sized Chromium (611 vs 507 MB peak).
  A separate labels-only raster drawn at tileSize 512 (bigger street names,
  2026-11-28) was blamed for iPhone Chrome's "Can't open this page" and
  reverted, as was a vector-text version (#75/#76); the crash went on, and
  its cause was the whole-database sync (invariant below), which the same
  PR's city index had just made work again. Still: test any extra basemap
  layer on a real phone.

- **The browser never loads the whole database.** From first paint the map
  used to stream every record in the background (`fetchAllFromApi`,
  `/api/restaurants?cursor=`, 30,000 a page) so the donuts showed true
  totals. At 500,751 restaurants (2026-11-28) that was 17 pages, 185 MB of
  JSON on every visit, and with clustering down to z19 (one cluster tree per
  zoom level per record) the page reached 3.8 GB in an iPhone-sized
  Chromium against 0.6 GB without it. iOS kills a tab long before that: the
  site reloaded itself and then died with "Can't open this page" about 20
  seconds after opening, untouched, on every iPhone. It hid for half a day
  because `/api/cities` was failing at that size (error 1101), which
  switched the sync off; the city index fix (#72) switched it back on, and
  two street-label changes were reverted for it before the cause was found.
  Client memory must not grow with the database: load by area, capped
  (`fetchBboxFromApi` 5,000, `fetchAreaFromApi` 30,000), and if nationwide
  totals are wanted on the donuts, aggregate them on the server.
  `node tests/test_client_load.mjs` fails on any `cursor=` request in
  `src/`. The `cursor` branch of `functions/api/restaurants.js` is unused
  by the site now.
  The records loaded on demand are capped too (`src/recordPool.js`, `node
  tests/test_record_pool.mjs`): each record on the map costs the page about
  6 MB per thousand, and panning across 30 metros reached 170k records and
  1.2 GB. Past `LAZY_LIMIT` (20,000) `mergeRecords` drops the oldest-loaded
  down to `LAZY_KEEP` (12,000), keeping what the user is using (the area in
  view from z9, the box around a GPS fix, the selected city, metro or place,
  the open card); `LAZY_HARD_LIMIT` (40,000) holds whatever is protected.
  The embedded records are never dropped. A trim forgets `coveredBoxesRef`
  and the other areas' `loadedAreasRef` marks so a dropped area loads again
  on the next visit. Every write to the pool goes through `commitPool`
  (`poolRef` is the source of truth, `allData` its mirror).
