# Tests

Which tests to run, and the screen check.

`python3 -m unittest discover -s tests` (no network: every fetcher test
uses captured fixtures under `tests/fixtures/`) and `node
tests/test_relay.mjs` for the relay function (plus `node tests/test_places.mjs`,
`node tests/test_near_me.mjs`, `node tests/test_pin_density.mjs`, `node tests/test_locate_follow.mjs`, `node tests/test_area_grid.mjs`, `node tests/test_source_lag.mjs`,
`node tests/test_search_rank.mjs`, `node tests/test_area_search.mjs`,
`node tests/test_finding_text.mjs`,
`node tests/test_map_cells.mjs`,
`node tests/test_client_load.mjs`, `node tests/test_record_pool.mjs`,
`node tests/test_analytics.mjs`, `node tests/test_public_api.mjs`,
`node tests/test_indexnow.mjs`, `node tests/test_contact.mjs`, `node
tests/test_official_score.mjs`, `node tests/test_letter_centering.mjs`, `node tests/test_details_request.mjs`, `node tests/test_visit_grade.mjs`, `node tests/test_official_link.mjs`, `node tests/test_date_precision.mjs`, `node tests/test_source_notes.mjs`, `node tests/test_place_links.mjs`, `node tests/test_map_session.mjs`, `node tests/test_edge_cache.mjs`, `node tests/test_totals.mjs`, `node --test tests/test_card_fallback.mjs`, `node tests/test_design_tokens.mjs`, `node tests/test_thin_pages.mjs`, `node tests/test_city_page.mjs`, `node tests/test_perfect_record.mjs` and
`node tests/test_seo.mjs` and `node tests/test_name_search.mjs` for the
frontend logic, crawlable pages and API search). Run them before
pushing.

**The screens have a check of their own** (2026-12-22, after the card's
late-posting note sat half over the header in dark mode for 25 days: every
test read logic, a pull request that changed only `src/` ran no test at
all, and no screenshot had that note at night). `node
scripts/ux/ui_check.mjs` (Playwright, starts its own Vite) opens the
restaurant card through made-up API answers (`FIXTURES`: the late-posting
note, a source note, a long school name, no tiles, a closure, a failed
history read, the Alert popover) and the map, in light and dark, on a
phone and a computer (36 screens, about four minutes), and fails on a
see-through box over two different surfaces, text that runs off the card
or is cut off without an ellipsis, and text under other text or a button;
WCAG AA contrast misses are listed, never failed (white on the A green and
the C orange is under 4.5:1 by the book's rule: grade fills stay bright,
held to 3:1 for a large bold letter). `.github/workflows/ui-check.yml`
runs it and the front end's logic tests on every pull request that touches
`src/`, and keeps the screenshots for 7 days. Add a fixture when the card
gains a state that changes its layout.
