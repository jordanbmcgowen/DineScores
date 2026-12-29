# Public API and MCP server (2026-11-27)

DineScores answers AI assistants and apps directly instead of being scraped:

- **MCP server**: `https://dinescores.com/mcp` (`functions/mcp.js`). Streamable
  HTTP, stateless, no auth, JSON responses only (GET answers 405, as the
  transport allows). Tools: `search_restaurants`, `get_restaurant`,
  `find_restaurants_near`, `lowest_scores_in_city`, `food_safety_priorities`,
  `worst_for_problem`, `chain_food_safety_report`, `compare_chains`,
  `get_coverage`, plus
  `search` / `fetch` in the shape ChatGPT deep research expects. Every tool
  is annotated read-only with a title (a directory requirement).
  `lowest_scores_in_city` takes an optional `zip` (2026-12-25) and answers
  with why each grade is a C or an F (`grade_reason`) and the health
  department's own number with its unit (`official_score_text`).
- **JSON API**: `https://dinescores.com/api/v1` (`functions/api/v1/[[path]].js`,
  logic in `functions/_lib/public_api.js`, OpenAPI in `functions/_lib/openapi.js`
  served at `/api/v1/openapi.json`).
- **Pages**: `/developers/` (docs and terms) and `/privacy/`, built by
  `scripts/seo/build_seo.mjs`; `llms.txt` points assistants at both.

Each MCP tool is a GET on the API through `handleApi`, so both share the edge
cache. Every API answer carries an `attribution` block (source, disclaimer,
terms). Tests: `node tests/test_public_api.mjs` (node:sqlite stands in for D1).

## Broad questions: the insights table (2026-12-29)

"What is the biggest opportunity to improve food safety in America over the
last 90 days", "which restaurants have the biggest problem with maintenance",
"what would you fix first at McDonald's": `/api/v1/insights/priorities`,
`/problems`, `/chain` and `/chains` (`functions/_lib/insights.js`), one MCP
tool each. The answers are counted ahead of time by
`scripts/food_safety_insights.py` into the D1 table `insights` (one JSON row
per question, read by primary key), rebuilt on Mondays by
`.github/workflows/food-safety-insights.yml`; run it by hand to refresh.

- **What counts**: each kitchen's latest graded inspection in the window (90
  or 365 days), follow-ups, schools and hospitals left out, and departments
  that publish scores without findings left out. A place counts once per
  problem; a serious finding weighs 5, moderate 2, minor 1, at most 10 a place.
- **Problem types**: 37 codes in six areas
  (`scripts/food_safety_problems.py`; public words, fixes and what people type
  for them in `functions/_lib/insight_problems.js`; a test keeps the two in
  step). Hand checks of 320 lines found roughly 85 to 90 in 100 right.
- **Chains**: 251, matched on the name (`scripts/food_safety_chains.py`). A
  chain is compared with the rate its own departments write up everyone they
  inspect, never with a raw national rate: departments differ several times
  over. A chain is called worse or better only when the 95% range clears 1.
- City answers use the last 365 days (a 90-day question gets a note).

## Cost and limits

- Queries are bounded: city lookups use `idx_restaurants_city` (cities are
  matched as `IN (title-cased, word-capitalised, as typed)` so the index stays
  usable), nearby uses a lat/lng box on `idx_restaurants_geo` (max 10 miles,
  2,000 rows scanned), ids the primary key. A name search with no city reads
  the names that start with the typed name or one of its words from `idx_restaurants_name_nocase`
  (at most 1,000 matches a word; until 2026-12-22 it scanned the whole table,
  about a second of D1 each) and is capped at 25 rows; the edge cache absorbs
  repeats, and its key keeps only the parameters the API reads.
- Rate limits (`functions/_lib/rate_limit.js`): 60/min per IP for the API,
  300/min for MCP (ChatGPT and Claude call from a few shared server IPs, so
  these count by address, not by IPv6 /64). An MCP JSON-RPC batch runs at most
  5 tool calls, one after another, and each counts against the limit.
  Override with Pages variables `PUBLIC_API_RATE_PER_MIN` / `MCP_RATE_PER_MIN`.
  The in-memory window is per isolate, so it is a brake, not a quota. For a
  network-wide limit, add a Workers Rate Limiting binding named
  `API_RATE_LIMITER` (wrangler.toml `[[ratelimits]]`); the code uses it when
  present and falls back otherwise.
- `address=` on `near` is geocoded by the US Census Bureau's free geocoder
  (no key; only the address text is sent; cached a day).

## Connecting it (no listing needed)

- Claude: Settings > Connectors > Add custom connector > `https://dinescores.com/mcp`.
- ChatGPT: Settings > Apps & Connectors > Advanced > Developer mode, then
  Create, URL `https://dinescores.com/mcp`, authentication None.
- Claude Code: `claude mcp add --transport http dinescores https://dinescores.com/mcp`.
- Gemini CLI / Cursor / VS Code: add a remote HTTP server with the same URL.
- A ChatGPT custom GPT can import `https://dinescores.com/api/v1/openapi.json`
  as an Action.

## Directory listings

Public listings name DineScores only: no personal name and no repository link (`docs/mcp/server.json` carries neither). What each needs:

| Directory | Where | Needs from the owner |
|---|---|---|
| Official MCP Registry (feeds many clients) | `registry.modelcontextprotocol.io`, name `com.dinescores/dinescores` | Nothing personal: the namespace is proven by HTTP, the Ed25519 public key in `static/.well-known/mcp-registry-auth` (served at `/.well-known/mcp-registry-auth`). Publish with `mcp-publisher login http --domain dinescores.com --private-key <hex>` then `mcp-publisher publish docs/mcp/server.json`. The private key is never committed; to publish an update, generate a new pair and replace the file. |
| Claude Connectors Directory | claude.ai/directory/manage > Submit new > MCP connector | The owner's paid Claude account; icon `https://dinescores.com/icon-512.png`, support contact `https://dinescores.com/contact/?topic=api` (if a form asks for an email, `contact@dinescores.com` only works once Cloudflare Email Routing forwards it: check first), docs `/developers/`, privacy `/privacy/` |
| ChatGPT app directory (now "plugins") | OpenAI Platform dashboard > Plugins | Identity verification of the publisher (verify as a business to publish as "DineScores" rather than a person), domain token at the generated well-known URL, terms URL (`/developers/#terms`), test prompts below |
| Gemini | No consumer directory; Gemini CLI and Gemini Enterprise take the URL directly | Nothing |
| Smithery, Glama, mcp.so | Indexes; most pick up the official registry | Optional |

### Listing copy

**Name**: DineScores

**Short description** (under 100 characters): US restaurant health inspection
grades (A/B/C/F) from official health department records.

**Long description**: Check a restaurant before you go. DineScores collects
health inspection results from official city, county and state health
departments across the US (over 1,000,000 restaurants and other food kitchens such as schools and hospitals, refreshed weekly) and
gives each an A, B, C or F grade. Ask for a restaurant's grade, what the
inspector found, its inspection history, the lowest scores in a city, or low
scores near an address. Or ask the big questions: what would improve food
safety most in the country, a state or a city, which chains struggle with
pests or maintenance, and what a chain should fix first. Every answer links the health department's own
report. Read-only, no sign-in.

**Test prompts (positive)**:
1. What's the health inspection grade for Pecan Lodge in Dallas?
2. What did the inspector find at the latest inspection of [a restaurant from step 1]?
3. Which restaurants near 1500 Marilla St, Dallas TX have low health scores?
4. What are the lowest-graded restaurants in Austin, Texas right now?
5. Does DineScores cover restaurants in Montana?
6. What are the lowest restaurant health scores near 75230 in Dallas?
7. What is the biggest opportunity to improve food safety in America over the last 90 days of inspections?
8. Which restaurants have the biggest problem with maintenance?
9. What would you recommend first if you wanted to help McDonald's improve food safety across all units?

**Test prompts (negative, the connector should not be used or should say
it does not cover it)**:
1. What's the best pizza in Dallas? (a review question, not an inspection one)
2. Health grade for a restaurant in London, UK (not covered)
3. Book a table at Pecan Lodge (no write actions)
