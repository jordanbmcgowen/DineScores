/**
 * The DineScores MCP server as Google's app directory reads it (Gemini and
 * Search's AI Mode): POST /mcp/google/v1.
 *
 * FROZEN once Google has reviewed it. Google keeps a copy of the tool list
 * taken at review and may disable an app whose list no longer matches, so
 * the names, titles, descriptions, schemas, annotations and instructions
 * below stay as they are (tests/test_mcp_google.mjs holds them to
 * tests/fixtures/mcp_google_v1.json). To change one, copy this to a v2 at
 * /mcp/google/v2 and submit that as a new version of the app. Everything is
 * written out here rather than imported from mcp.js, so an edit to /mcp
 * cannot reach it. What a tool ANSWERS may change; the list may not.
 *
 * It differs from /mcp where Google's rules do
 * (developers.google.com/connected-apps/mcp/server-optimization):
 *  - nine tools: `search` and `fetch` repeat two others for ChatGPT
 *  - the instructions say what DineScores is, not which tool to call
 *  - answers are text only (Google does not read structuredContent) and
 *    short: ten places by default, without the fields a sentence never needs
 */
import { callTool } from '../mcp.js';
import { normalizeState } from './public_api.js';

const READ_ONLY = { readOnlyHint: true, destructiveHint: false, idempotentHint: true, openWorldHint: false };
const LIST_LIMIT = { def: 10, max: 25 };
const HISTORY_MAX = 12;
const CITIES_MAX = 60;

const STATE = 'US state as a two-letter code or full name, e.g. "TX" or "Texas".';
const CITY = 'US city name without the state, e.g. "Dallas".';
const DAYS = def => ({ type: 'integer', enum: [90, 365], description: `Length of the period counted, in days. Default ${def}.` });
const CHAIN_TYPE = {
  type: 'string',
  enum: ['restaurant', 'coffee_dessert', 'grocery', 'convenience', 'retail', 'hotel', 'all'],
  description: 'Kind of chain ranked: restaurants, coffee, bakery and dessert chains, grocery stores, gas station and convenience stores, drug, dollar and big-box stores, hotels, or all of them. Default restaurant.',
};
const limit = (what, def, max) => ({ type: 'integer', minimum: 1, maximum: max, description: `Number of ${what} returned. Default ${def}.` });
const tool = (name, title, description, properties, required = []) => ({
  name, title, description,
  inputSchema: { type: 'object', properties, ...(required.length ? { required } : {}), additionalProperties: false },
  annotations: { title, ...READ_ONLY },
});

export const GOOGLE_INSTRUCTIONS = `DineScores has restaurant health inspection results from official US city, county and state health departments: over 1,000,000 restaurants and other food kitchens such as schools and hospitals, refreshed weekly. It is read-only and covers the United States only.

Each place has a DineScores grade: A (90 to 100, Safe), B (80 to 89, Caution), C (70 to 79, Warning) or F (below 70, Avoid). The score blends the last three inspections, the newest counting most. Live pests, sewage, a closure or a failed inspection make the grade an F whatever the score.

A grade summarizes what inspectors recorded on the days they visited. It is DineScores' own grade, not the health department's rating, a review of the food or a guarantee. An F means the department failed the visit only where the reason says so. Each record carries its inspection date, the department that inspected, a DineScores page and, where the department publishes one, its own report.

Country, city and chain comparisons are counted weekly from recent inspections. Chains are compared with other kitchens inspected by the same departments, because departments differ in how strictly they write things up.`;

export const GOOGLE_TOOLS = [
  tool('search_restaurants', 'Search restaurants by name',
    'Finds US restaurants by name and returns each one\'s health inspection grade, score, latest inspection date, address and DineScores id. Matches places whose name contains every word given. With no city, only names that start with one of the words are matched, so a city gives fuller results.',
    {
      name: { type: 'string', description: 'Restaurant name or part of it, e.g. "Joe\'s Pizza".' },
      city: { type: 'string', description: CITY },
      state: { type: 'string', description: STATE },
      limit: limit('restaurants', LIST_LIMIT.def, LIST_LIMIT.max),
    }, ['name']),
  tool('get_restaurant', 'Get a restaurant\'s inspection report',
    'Returns one restaurant\'s inspection record: its grade and the reason for a C or an F, every finding from the latest inspection with its severity (Serious, Moderate or Minor) and the inspector\'s notes, earlier inspections with their dates and scores, and a link to the health department\'s report.',
    { id: { type: 'string', description: 'DineScores restaurant id: 16 hexadecimal characters, the "id" field of any restaurant in a search, nearby or lowest-grades result.' } },
    ['id']),
  tool('find_restaurants_near', 'Find restaurant grades near a location',
    'Returns restaurants around a point, nearest first, each with its health inspection grade and distance in miles. The point is either latitude and longitude together, or a US street address. Results can be narrowed to certain grades, such as C and F for low scores nearby.',
    {
      latitude: { type: 'number', minimum: -90, maximum: 90, description: 'Latitude in decimal degrees, e.g. 32.7767. Used together with longitude.' },
      longitude: { type: 'number', minimum: -180, maximum: 180, description: 'Longitude in decimal degrees, negative in the US, e.g. -96.7970. Used together with latitude.' },
      address: { type: 'string', description: 'US street address with city and state, e.g. "1500 Marilla St, Dallas, TX". Used when no coordinates are given.' },
      radius_miles: { type: 'number', minimum: 0.05, maximum: 10, description: 'Search distance in miles. Default 1.' },
      grades: { type: 'array', items: { type: 'string', enum: ['A', 'B', 'C', 'F'] }, description: 'Grades to include, e.g. ["C", "F"]. Default: every grade.' },
      recent_only: { type: 'boolean', description: 'true limits results to places inspected in the last 18 months. Default false.' },
      limit: limit('restaurants', LIST_LIMIT.def, LIST_LIMIT.max),
    }),
  tool('lowest_scores_in_city', 'Lowest health grades in a city',
    'Returns the restaurants with the lowest health inspection grades in one US city, or in one ZIP code of it, from inspections in the last 18 months. F grades come first, then C. Each has the reason for its grade and, where published, the health department\'s own score.',
    {
      city: { type: 'string', description: CITY },
      state: { type: 'string', description: `${STATE} Tells apart cities that share a name.` },
      zip: { type: 'string', description: 'Five-digit ZIP code within the city, e.g. "75230".' },
      limit: limit('restaurants', LIST_LIMIT.def, LIST_LIMIT.max),
    }, ['city']),
  tool('food_safety_priorities', 'Biggest food safety opportunities',
    'Ranks the food safety problems inspectors cite across the United States, one state or one city by their impact. For each problem it gives the share of kitchens cited, how much more common it is at C and F kitchens than at A kitchens, and what fixes it.',
    {
      state: { type: 'string', description: `${STATE} Default: the whole country.` },
      city: { type: 'string', description: `${CITY} Needs state.` },
      days: DAYS(90),
      limit: limit('problems', 8, 20),
    }),
  tool('worst_for_problem', 'Restaurants and chains cited most for a problem',
    'Returns the restaurants whose latest inspection carried the most findings of one kind of problem, nationwide, in a state or in a city. Nationwide answers also list the chains cited for it more often than other kitchens under the same departments.',
    {
      problem: { type: 'string', description: 'A problem area (temperature, contamination, hygiene, pests, maintenance or records) or something more specific in plain words, e.g. "roaches", "hand sinks", "cold holding" or "broken equipment".' },
      state: { type: 'string', description: `${STATE} Default: the whole country.` },
      city: { type: 'string', description: `${CITY} Needs state.` },
      days: DAYS(90),
      chain_type: CHAIN_TYPE,
      limit: limit('restaurants and of chains', LIST_LIMIT.def, LIST_LIMIT.max),
    }, ['problem']),
  tool('chain_food_safety_report', 'A chain\'s food safety report',
    'Summarizes the recent inspections of one restaurant or store chain across all its US locations: how many hold each grade, the problems that weigh most, where the chain does worse or better than other kitchens inspected by the same departments, and its locations graded C or F. Covers about 250 national and regional chains.',
    {
      chain: { type: 'string', description: 'Chain name, e.g. "McDonald\'s".' },
      state: { type: 'string', description: `${STATE} Adds the chain's numbers in that state and lists only its locations there.` },
      days: DAYS(365),
      limit: limit('locations graded C or F', LIST_LIMIT.def, LIST_LIMIT.max),
    }, ['chain']),
  tool('compare_chains', 'Compare chains on food safety',
    'Ranks US restaurant or store chains from worst to best or best to worst, on the share of their locations graded C or F or on how often one problem is cited. Each chain is measured against other kitchens inspected by the same departments.',
    {
      order: { type: 'string', enum: ['worst', 'best'], description: 'Which end of the ranking comes first. Default worst.' },
      problem: { type: 'string', description: 'A problem area (temperature, contamination, hygiene, pests, maintenance or records) or a specific problem, e.g. "roaches". Default: the share of locations graded C or F.' },
      chain_type: CHAIN_TYPE,
      days: DAYS(365),
      limit: limit('chains', LIST_LIMIT.def, LIST_LIMIT.max),
    }),
  tool('get_coverage', 'Which places DineScores covers',
    'Returns where DineScores has inspection data. With no state, every state and its number of places. With a state, its largest cities. With a state and a city, that city alone.',
    {
      state: { type: 'string', description: STATE },
      city: { type: 'string', description: `${CITY} Needs state.` },
    }),
];

// ---------------------------------------------------------------- answers

const text = payload => ({ content: [{ type: 'text', text: JSON.stringify(payload) }] });
const failed = message => ({ content: [{ type: 'text', text: message }], isError: true });

const capped = (value, { def, max }) => {
  const n = Math.trunc(Number(value));
  return Number.isFinite(n) && n >= 1 ? Math.min(n, max) : def;
};

/** A record without empty fields. */
const compact = o => Object.fromEntries(Object.entries(o).filter(([, v]) =>
  v !== null && v !== undefined && v !== '' && !(Array.isArray(v) && !v.length)));

/** One place in a list: what an answer about it says or links. */
function placeRow(r) {
  return compact({
    id: r.id, name: r.name, address: r.address, city: r.city, state: r.state, zip: r.zip,
    facility_type: r.facility_type === 'restaurant' ? null : r.facility_type,
    distance_miles: r.distance_miles,
    grade: r.grade, grade_label: r.grade_label, score: r.score,
    grade_reason: r.grade_reason && r.grade_reason.text, grade_note: r.grade_reason ? null : r.grade_note,
    latest_inspection_date: r.latest_inspection_date,
    inspection_date_precision: r.inspection_date_precision === 'day' ? null : r.inspection_date_precision,
    official_score_text: r.official_score_text, inspected_by: r.inspected_by,
    dinescores_url: r.dinescores_url,
    official_report_url: r.official_report_kind === 'record' ? r.official_report_url : null,
  });
}

/** A list of places; how a department publishes is said once, not per place. */
function placeList(body) {
  return compact({
    count: body.count, note: body.note,
    results: body.results.map(placeRow),
    source_notes: [...new Set(body.results.map(r => r.source_note).filter(Boolean))],
    source: body.attribution && body.attribution.cite_as,
  });
}

function record(body) {
  const r = body.restaurant;
  const past = r.inspection_history || [];
  return compact({
    ...placeRow(r),
    issue_types: r.issue_types,
    findings: r.violations.map(v => compact({
      severity: v.severity, finding: v.finding, inspector_notes: v.inspector_notes === v.finding ? null : v.inspector_notes,
    })),
    findings_note: r.violations.length ? null : 'No findings are on file for the latest inspection. Some departments publish scores without findings.',
    inspections_on_file: r.inspections_on_file,
    inspection_history: past.slice(0, HISTORY_MAX).map(h => compact({
      date: h.date, score: h.score, type: h.type, result: h.result, report_url: h.report_url,
    })),
    official_report_url: r.official_report_url, official_report_kind: r.official_report_kind,
    source_note: r.source_note,
    source: body.attribution && body.attribution.cite_as,
    disclaimer: body.attribution && body.attribution.disclaimer,
  });
}

const fold = v => String(v || '').toLowerCase().replace(/^saint /, 'st ').replace(/[^a-z0-9]+/g, '');

function coverage(body, { state, city }) {
  if (!state) {
    return compact({
      total_places: body.total_restaurants,
      states: body.states.map(s => compact({ state: s.state_name, places: s.restaurants, latest_inspection: s.latest_inspection })),
    });
  }
  // body.states is every state; body.cities the asked one's
  const own = body.states.find(s => s.state === normalizeState(state));
  const row = c => compact({ city: c.city, places: c.restaurants, graded_a: c.grade_a, graded_f: c.grade_f, latest_inspection: c.latest_inspection });
  const out = {
    state: own ? compact({ state: own.state_name, places: own.restaurants, latest_inspection: own.latest_inspection }) : null,
    note: own ? null : 'DineScores has no inspection data for this state.',
  };
  if (!own) return compact(out);
  if (city) {
    const hit = body.cities.find(c => fold(c.city) === fold(city));
    return compact({
      ...out, city: hit ? row(hit) : null,
      note: hit ? null : 'This city is not among those with 25 or more places on file. A smaller town may still be covered: its restaurants are found by name.',
    });
  }
  const cities = [...body.cities].sort((a, b) => b.restaurants - a.restaurants);
  return compact({
    ...out, cities: cities.slice(0, CITIES_MAX).map(row),
    note: `${cities.length > CITIES_MAX ? `The ${CITIES_MAX} largest of ${cities.length} cities. ` : ''}Towns with fewer than 25 places are covered but not listed.`,
  });
}

function insight(body) {
  const { top_three_by_state: _map, attribution, ...rest } = body;
  return { ...rest, ...(attribution ? { source: attribution.cite_as } : {}) };
}

const LISTS = new Set(['search_restaurants', 'find_restaurants_near', 'lowest_scores_in_city']);
const OWN_LIMIT = { food_safety_priorities: { def: 8, max: 20 } };

export async function callGoogleTool(name, args, context) {
  if (name === 'get_coverage' && args.city && !args.state) return failed('A city needs its state too: many city names repeat.');
  const answer = await callTool(name, { ...args, limit: capped(args.limit, OWN_LIMIT[name] || LIST_LIMIT) }, context);
  if (answer.isError) return failed(answer.content[0].text);
  const body = answer.structuredContent;
  if (LISTS.has(name)) return text(placeList(body));
  if (name === 'get_restaurant') return text(record(body));
  if (name === 'get_coverage') return text(coverage(body, args));
  return text(insight(body));
}

export const GOOGLE_PROFILE = {
  path: '/mcp/google/v1', instructions: GOOGLE_INSTRUCTIONS, tools: GOOGLE_TOOLS, callTool: callGoogleTool,
};
