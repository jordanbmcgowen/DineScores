# Usage analytics, contact form, closures pages and alerts

Read before changing an event, the contact form, `/closures/`, `/alerts/` or
an e-mail the site sends.

- **Usage analytics**: Google Analytics 4, account "DineScores", property
  "healthinspections", web stream `G-1VB8672S14` (`DEFAULT_GA_ID` in
  `functions/_lib/analytics_id.js`; Search Console for https://dinescores.com/
  is linked to it). The tag loads only on dinescores.com (`LIVE_HOSTS`), so
  local dev and Pages previews report nothing. The Pages variable
  `VITE_GA_MEASUREMENT_ID` overrides the id: read at build time by the map
  (`src/analytics.js`) and the static SEO pages, and at run time by
  `functions/restaurant/[slug].js` (`withAnalytics` in
  `functions/_lib/seo.js`). Events: `search`
  (once typing pauses 1.5 s; `cleanSearchTerm` drops emails, phone numbers
  and street addresses), `select_area`, `filter_grade`,
  `near_me`, `near_me_alert_shown/_dismiss`, `locate`, `select_restaurant`
  and `view_report` (with `via`), `open_stack`, `sort_change`,
  `theme_toggle` (plus a `theme` user property), `share`, `directions`,
  `official_record`, `finding_expand`, `select_inspection` (with `via` and
  `latest`), `follow_open`, `follow_restaurant`, `badge_open`, `badge_download`, `badge_embed_copy` (the restaurant page's badge kit) and `contact_submit` (its `topic` only, from the contact form's
  script). The restaurant, city and state pages
  send events too, from links marked with `evAttrs` (`functions/_lib/seo.js`;
  one click listener in `withAnalytics`'s tag): `open_map` (via `header`,
  `restaurant_page`, `city_page`), `official_record` (via `page`,
  `page_history`, `page_followup`, `page_findings`, `records_request`,
  `department_search`) and `select_restaurant` (via `nearby`,
  `same_city`, `same_address`, `city_lowest`, `city_perfect`, `city_recent`, `city_all`,
  `state_page`); the map's
  `view_report` from a `#r/` link says `restaurant_page`, `site_page` or
  `shared_link` (`deepLinkVia`, from the referrer's host and path). Key
  events (set in GA4 on 2026-12-04): `view_report`, `select_restaurant`,
  `search`, `near_me`, `directions`, `share`, `official_record`.
  Restaurant events carry only the public name, grade, city and state. Never send the user's coordinates or
  distances. Google signals and ad personalisation are off, and a browser sending
  Global Privacy Control or Do Not Track loads nothing (`optedOut`, and the
  same check in the static tag), and neither does a browser driven by
  automation (`navigator.webdriver`; a script-running crawler made 141K GA4
  sessions the week of Dec 25, 2026). `/privacy/` (`privacyPage` in
  `build_seo.mjs`) describes all of this: change it with the events. The
  map links to it from the end of the results list (`siteLinks`). Tests:
  `node tests/test_analytics.mjs`.
- **Contact form** (2026-12-10, owner's ask): `/contact/` (every topic)
  and the grade-only form at the end of `/about/` (`#report`) post to
  `functions/api/contact.js`, which stores the message in D1
  `contact_messages` (topic, message, optional email, report link,
  restaurant, page, time, status 'new'; NEVER the IP, used only in memory
  for the 5-a-minute rate limit). Any non-empty message is accepted: a
  5-character minimum refused "test" with a plain line of text under the
  button, which read as "the form needs an email" (2026-12-10); errors now
  show in a red box with the field marked, success in a green one. Once
  stored, a copy goes by e-mail to contactform@dinescores.com (Email
  Routing forwards it to the owner) through Cloudflare Email Sending's REST
  API (`functions/_lib/contact_email.js`; Pages Functions have no
  send_email binding), after the answer via waitUntil, with the sender's
  address as reply-to. It runs only when the Pages secret
  `CONTACT_EMAIL_TOKEN` (API token, Account > Email Sending: Edit) is set
  and dinescores.com is onboarded to Email Sending; `CONTACT_EMAIL_TO`,
  `CONTACT_EMAIL_FROM`, `CF_ACCOUNT_ID` and `CONTACT_EMAIL_DAILY_MAX` (100)
  override the defaults. A failed send logs only its HTTP status and error
  code, never the message. The grade topic is "A question or comment
  about a grade" (owner, 2026-12-11: no "wrong" wording; it was "A grade
  looks wrong" and required the official report link). Only the message is
  required; the health department's report link is asked for, optional,
  and a dinescores.com link pasted there is kept as the restaurant
  (`validateContact`, `functions/_lib/contact.js`, which also builds the
  form and its script: `?topic=` and `?restaurant=` prefill it). Brakes: a
  honeypot (`website`, answered as sent, stored nowhere), a 20 KB body,
  `CONTACT_DAILY_MAX` (1,000) a UTC day, and messages older than a year are
  deleted on each insert. Since 2026-12-22 (security scan: one sender
  rotating addresses filled the 500 a day and shut the form for everyone,
  and spent the owner's 100 e-mails) each sender, an IPv4 address or an IPv6
  /64, may send `CONTACT_SENDER_DAILY_MAX` (10) a day and only its first
  `CONTACT_SENDER_EMAIL_MAX` (3) are e-mailed, counted in the isolate's
  memory (`countToday`), and a post another site's page sends through its
  visitor's browser (Sec-Fetch-Site cross-site, or another host in Origin)
  answers 403 (`crossSite`). A real fix for a determined flood is Turnstile,
  which needs a site key from the owner's dashboard. The table is created by
  `data/d1_seed_2026-12-10_contact_messages.sql.gz` and, if missing, by the
  function itself. Every "get in touch" links it: the page footer, the map's
  site links, the developers page (button at the end, `?topic=api`), the
  privacy page (the old `contact@dinescores.com` mailto was never confirmed
  to forward and is gone), OpenAPI `info.contact`. The restaurant card
  ("Questions? See how grades work") and page ("Questions or comments about
  this grade?", rel=nofollow) link `/about/?restaurant=<page>`: How grades
  work, whose form at the end (`#report`) gets the restaurant filled in.
  The repository is public: messages are read through D1 (the Monday health
  check, `docs/refresh-health.md`), never printed in an Actions log or
  summary. Tests: `node tests/test_contact.mjs`.
- **Closures pages** (owner's ask, 2026-12-22): `/closures/` (the country:
  latest closures, cities with the most), `/closures/<st>/` and
  `/closures/<st>/<city-slug>/` list the restaurants closed or graded C or F
  in the last 30 days (`WINDOW_DAYS`), newest first, each with its top
  findings, "New this week" (came in within 7 days), "Cleared to reopen" and
  "Inspected again ...: now graded B" (`functions/_lib/closures.js`,
  `functions/closures/[[path]].js` and `index.js`). Read from D1
  `recent_lows` (inspection id, restaurant, city, state, date, added_at):
  every C and F visit of the last `RECENT_LOW_DAYS` (62), the visit's own
  letter as on the card (score, or the record's text cap for the graded
  visit: src/visitGrade.js). Each SQL file `write_d1_sql` emits refreshes the
  rows of its own places after the re-weighting (`_d1_recent_lows_sql`:
  upsert keeping `added_at`, then drop rows that no longer qualify) and
  prunes past the window; `data/d1_seed_2026-12-22_recent_lows_and_alerts.sql.gz`
  filled it once (16 primary-key ranges). Pages read it through
  `idx_recent_lows_place` / `idx_recent_lows_date` and join by primary key,
  never a scan; a city page exists only for a city in the state's
  `cities.json`; under `MIN_INDEXED` (3) visits a page is noindex.
  `/sitemaps/closures.xml` (in `sitemap.xml`) lists the rest. Linked from
  city pages whose sample has a recent C or F (`recentLows` in
  build_seo.mjs), state pages, `/inspections/`, llms.txt and restaurant
  pages with a C or F from the last month. Tests: `node
  tests/test_closures.mjs`, `python3 -m unittest tests.test_recent_lows`.
- **Grade alerts** (owner's ask, 2026-12-22): "Get an email if this grade
  changes" on every restaurant page (`followFormHtml`,
  `functions/_lib/alerts_ui.js`) and map card (`src/components/FollowAlerts.jsx`,
  `src/alertsClient.js`) posts to `/api/alerts/follow`. Double opt-in: the
  follow is pending until the address's owner opens the e-mailed link to
  `/alerts/#confirm=<token>` and presses Confirm (a button, never the link
  alone: mail scanners open links). One 64-hex token per address
  (`alert_addresses`), carried in the URL FRAGMENT of `/alerts/` (static,
  built WITHOUT the GA tag, `NO_ANALYTICS`, robots-disallowed) so no server,
  log or analytics sees it; only the List-Unsubscribe one-click URL
  (`/api/alerts/unsubscribe?t=`, RFC 8058 POST) has it in a query string. A
  browser that confirmed keeps the token (localStorage `ds-alerts-token`,
  and the typed e-mail `ds-alerts-email`) and follows more places at once
  with it; "Forget this browser" clears them. Stop deletes the follow; stop
  all, one-click unsubscribe, a bounce or a suppressed address delete the
  address and its follows. Re-following an active place from a browser
  without the token answers "check your email" and mails the owner the
  alerts link (never reveals the follow). Brakes: crossSite 403, honeypot,
  6/min per client, 20 follows a day per client, `MAX_FOLLOWS` (50) an
  address, 3 confirmation e-mails an address a day (10 minutes apart), 300
  confirmations and `ALERT_EMAIL_DAILY_MAX` (300) alerts a UTC day in all
  (`alert_sends`), unconfirmed requests deleted after 7 days. Sending:
  `.github/workflows/send-alerts.yml` (after each refresh, Orange County poll
  and seed load, and daily; spike guard) mints a GitHub OIDC token
  (audience `dinescores-alerts`, `functions/_lib/github_oidc.js`, shared with
  the relay) and calls `POST /api/alerts/dispatch`, which e-mails, from
  Cloudflare, every confirmed follow whose restaurant's letter is not the one
  last told (one e-mail per address, claimed before sending so two runs
  never send twice, released on failure) and answers counts only: the
  repository is public, so no address ever reaches a run log. Sent through
  Email Sending with the contact form's `CONTACT_EMAIL_TOKEN` (or
  `ALERT_EMAIL_TOKEN`), from alerts@dinescores.com, reply-to contact@. The
  tables are made by the same seed and by the functions if missing. Events:
  `follow_open`, `follow_restaurant` (via card / restaurant_page, status),
  never the e-mail. `/privacy/#alerts` describes it. Tests: `node
  tests/test_alerts.mjs`. **Area alerts** (owner's ask, the same day: "any
  location within a specified radius of an address"): "Weekly alerts
  near an address" on the closures pages (`areaFormHtml`) posts
  an address, half a mile / 1 / 3 miles and an e-mail to
  `/api/alerts/area`; the address goes once to the Census geocoder
  (`geocodeAddress`) and only the point rounded to three decimals (about a
  block), the radius and the town are stored (`alert_areas`), never the
  address. Same address row, token, confirmation, stop and caps as the
  grade alerts; at most `MAX_AREAS` (5) an address. Once confirmed, each
  area is due weekly (`AREA_DUE_MS` 6.5 days; the first one at the next run,
  covering the week before): the dispatch reads the low visits that came in
  since (`recent_lows` through `idx_recent_lows_added`, one read a call) and
  sends one e-mail per address with every area that has something; a quiet
  week sends nothing and moves on (`functions/_lib/alert_areas.js`). The
  index and table came with `data/d1_seed_2026-12-22_z_area_alerts.sql.gz`.
  Events `area_alert_open`, `area_alert` (via, status, radius, `how`:
  typed / suggestion / gps). Tests: `node tests/test_alert_areas.mjs`.
  **The address field suggests addresses as people type and has a "Use my
  location" button** (owner, 2026-12-22): `/api/geo/suggest?q=` asks Photon
  (photon.komoot.io, komoot's OpenStreetMap search; no key, fair use), or
  Geoapify when the Pages secret `GEOAPIFY_KEY` is set (free plan, 3,000 a
  day; "Powered by Geoapify" under the list), from the server, US only.
  Photon answered only 6 of 16 tries from Cloudflare's network on
  2026-12-22 (HTTP 521 from komoot's side; `X-Geo-Upstream` says which
  service answered what), so without the key suggestions often do not show
  and the form works as before. Results are biased to Cloudflare's guess at the visitor's region
  rounded to a whole degree (`b`, set by the function and part of the cache
  key, never taken from the request), a day's edge cache per prefix and
  region, rate limited on misses (`GEO_RATE_PER_MIN`, 90), "©
  OpenStreetMap contributors" under the list (`functions/_lib/geo_suggest.js`,
  `functions/api/geo/suggest.js`). A pick sends its label and its point; the
  server still places the label with the Census and uses the point only
  when the Census cannot (a street with a typed number has no point). The
  target button rounds the browser's fix to three decimals before anything
  leaves the page, shows the town from `/api/geo/where` (two decimals, the
  Census coordinates lookup) and signs up with the point alone; the town is
  then the Census's for the point (`townAt`). Neither the text nor a point
  ever reaches GA. Tests: `node tests/test_geo_suggest.mjs`.
  **/alerts/ is the alerts hub**: your alerts (token), the area form open
  (`#near`) and how to follow several restaurants; every alert box (the map
  card's popover, the restaurant page's fold-out, the closures pages' area
  form) ends with "Alerts for multiple locations" (`/alerts/#near`) and "My
  alerts" (`ALERTS_MORE_HTML`), and the page footers and the map's site
  links list "Alerts". It still carries no GA tag.
