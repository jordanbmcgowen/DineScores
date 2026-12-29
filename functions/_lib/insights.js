/**
 * The broad food safety questions: what inspectors cite most in the country,
 * a state or a city; which places and chains are cited hardest for one
 * problem; and what a chain should fix first.
 *
 * Nothing is counted here. scripts/food_safety_insights.py counts once a week
 * and writes the `insights` table (scope, key -> JSON); a request reads one
 * to three of its rows by primary key, plus the named places by id, so their
 * grades are today's. Used by /api/v1/insights/* and, through it, the MCP
 * tools.
 */
import {
  ApiError, clampInt, cityVariants, normalizeState, publicRestaurant,
} from './public_api.js';
import { STATE_NAMES } from './seo.js';
import { AREAS, PROBLEMS, describe, resolveProblem } from './insight_problems.js';

export const DAYS = [90, 365];
export const CHAIN_KINDS = {
  restaurant: 'restaurants',
  coffee_dessert: 'coffee, bakery and dessert chains',
  grocery: 'grocery stores',
  convenience: 'gas station and convenience stores',
  retail: 'drug, dollar and big-box stores',
  hotel: 'hotels',
};
export const INSIGHT_LIMITS = {
  priorities: { def: 8, max: 20 },
  places: { def: 10, max: 25 },
  chains: { def: 10, max: 50 },
  units: { def: 10, max: 40 },
};

const HOW = 'Each kitchen counts once, by its latest full inspection in the window. Findings are sorted into problem types by their wording (roughly 85 to 90 in 100 land in the right one). Impact weighs each finding as the grade does: serious 5 points, moderate 2, minor 1. Schools, hospitals and child care are left out, and so are departments that publish scores without findings.';
const PEERS = 'Departments write up inspections very differently, so each chain is compared with other kitchens inspected by the same departments: a ratio of 1.0 is the same as its neighbors, 1.5 is cited half again as often. Chains are matched by name, franchised and company-run together. This is what inspectors recorded, not proof that a chain is safe or unsafe.';

const bad = (code, message) => new ApiError(400, code, message);
const pct = x => (Number.isFinite(x) ? Math.round(x * 1000) / 10 : null);
const n0 = x => Number(x).toLocaleString('en-US');

// ---------------------------------------------------------------- reading

async function readRows(db, pairs) {
  const out = new Map();
  if (!pairs.length) return out;
  let results;
  try {
    ({ results } = await db.prepare(
      `SELECT scope, key, body FROM insights WHERE ${pairs.map(() => '(scope = ? AND key = ?)').join(' OR ')}`
    ).bind(...pairs.flat()).all());
  } catch (e) {
    if (/no such table/i.test(String(e && e.message))) {
      throw new ApiError(503, 'insights_unavailable', 'The food safety insights are being rebuilt. Please try again later.');
    }
    throw e;
  }
  for (const r of results || []) out.set(`${r.scope} ${r.key}`, JSON.parse(r.body));
  return out;
}

/** The first of `keys` with a row, for the window asked, else the other one. */
async function firstRow(db, scope, keys, days) {
  const order = [days, ...DAYS.filter(d => d !== days)];
  const pairs = order.flatMap(d => keys.map(k => [scope, `${k}|${d}`]));
  const rows = await readRows(db, pairs);
  for (const d of order) {
    for (const k of keys) {
      const body = rows.get(`${scope} ${k}|${d}`);
      if (body) return { body, days: d, key: k };
    }
  }
  return null;
}

async function readMeta(db) {
  const meta = (await readRows(db, [['meta', 'meta']])).get('meta meta');
  if (!meta) throw new ApiError(503, 'insights_unavailable', 'The food safety insights are being rebuilt. Please try again later.');
  return meta;
}

export function parseDays(value, def) {
  if (value === null || value === undefined || value === '') return def;
  const n = Number(value);
  if (!Number.isFinite(n) || n <= 0) throw bad('invalid_days', 'days is 90 or 365');
  return n <= 180 ? 90 : 365;
}

/** Where the question is about: {keys, label, state, city}. */
function place({ state, city }) {
  const st = normalizeState(state);
  if (st === null) throw bad('invalid_state', 'state must be a US state name or two-letter code');
  const c = String(city || '').trim();
  if (c && !st) throw bad('missing_state', 'Add state= to the city: many city names repeat');
  if (c) {
    const names = [...new Set(cityVariants(c).map(v => v.toLowerCase()))].slice(0, 8);
    return { keys: names.map(v => `${st.toLowerCase()}/${v}`), label: `${c}, ${st}`, state: st, city: c };
  }
  if (st) return { keys: [st.toLowerCase()], label: STATE_NAMES[st], state: st, city: null };
  return { keys: ['us'], label: 'United States', state: null, city: null };
}

const windowNote = (asked, got) => (asked === got ? null
  : `There is no ${asked}-day answer for this, so this covers the last ${got} days.`);

const PLACE_COLUMNS = 'id,name,address,city,state,zip,lat,lng,inspection_date,original_score,risk_score,weighted_score,' +
  'vetted_grade,infractions,inspection_count,source,source_url,kind';

/** The places by id as they stand today: Map(id -> short public record). */
async function placesById(db, ids) {
  const out = new Map();
  if (!ids.length) return out;
  const { results } = await db.prepare(
    `SELECT ${PLACE_COLUMNS} FROM restaurants WHERE id IN (${ids.map(() => '?').join(',')})`
  ).bind(...ids).all();
  for (const row of results || []) {
    const r = publicRestaurant(row);
    out.set(row.id, {
      id: r.id, name: r.name, address: r.address, city: r.city, state: r.state, zip: r.zip,
      grade: r.grade, grade_label: r.grade_label, score: r.score,
      latest_inspection_date: r.latest_inspection_date, inspected_by: r.inspected_by,
      dinescores_url: r.dinescores_url, official_report_url: r.official_report_url,
    });
  }
  return out;
}

const labels = codes => (codes || []).filter(c => PROBLEMS[c]).map(c => PROBLEMS[c].label);

/** Stored list entries joined to today's records; one that is gone (merged or
 * closed) is dropped, and one inspected again since says so. */
function joinPlaces(list, rows, extra) {
  const out = [];
  for (const x of list) {
    const r = rows.get(x.id);
    if (!r) continue;
    out.push({
      ...r, ...extra(x),
      ...(r.latest_inspection_date > x.day ? { inspected_again_since: true, counted_inspection_date: x.day } : {}),
    });
  }
  return out;
}

const versus = r => ({
  places_cited: r.cited, percent_of_places: pct(r.share), percent_expected: pct(r.peer_share),
  times_expected: r.ratio, likely_range: [r.low, r.high],
  compared_with_neighbors: r.low > 1.05 ? 'worse' : r.high < 0.95 ? 'better' : 'about the same',
});

// ---------------------------------------------------------------- answers

/** What to fix first, in the country, a state or a city. */
export async function foodSafetyPriorities(db, { state, city, days, limit }) {
  const where = place({ state, city });
  const asked = parseDays(days, 90);
  const n = clampInt(limit, INSIGHT_LIMITS.priorities);
  const [hit, meta] = [await firstRow(db, 'overview', where.keys, asked), await readMeta(db)];
  if (!hit) {
    throw new ApiError(404, 'not_enough_inspections',
      `Fewer than 100 kitchens in ${where.label} have a recent inspection with findings on file${where.city ? '. Ask for the whole state instead.' : ' (some departments publish scores only).'}`);
  }
  const o = hit.body;
  const low = o.grades.C + o.grades.F;
  const priorities = o.problems.slice(0, n).map((p, i) => ({
    rank: i + 1,
    ...describe(p.problem),
    kitchens_cited: p.cited,
    percent_of_kitchens: pct(p.share),
    percent_of_impact: pct(p.points_share),
    kitchens_with_a_serious_finding: p.serious,
    percent_of_c_and_f_kitchens: pct(p.low_share),
    percent_of_a_kitchens: pct(p.a_share),
    ...(p.problem === 'holding_temps' ? { cited_for_cold_food: p.cold, cited_for_hot_food: p.hot } : {}),
    ...(p.states_top3 !== undefined ? { states_where_it_is_in_the_top_three: p.states_top3 } : {}),
  }));
  const first = priorities[0];
  const lead = first && `The biggest opportunity in ${where.city || where.state ? where.label : 'the United States'}: ${first.label.toLowerCase()}. `
    + `Inspectors cited it at ${first.percent_of_kitchens}% of the ${n0(o.places)} kitchens inspected in the last ${hit.days} days`
    + `${low >= 30 ? `, ${first.percent_of_c_and_f_kitchens}% of those graded C or F and ${first.percent_of_a_kitchens}% of those graded A` : ''}.`;
  return {
    question: { place: where.label, days: hit.days, note: windowNote(asked, hit.days) },
    answer: lead || null,
    as_of: meta.as_of,
    inspections_from: o.from, inspections_to: o.to,
    kitchens: o.places, departments: o.departments,
    ...(o.states ? { states_compared: o.states } : {}),
    grades: o.grades, percent_with_no_finding: pct(o.none_cited / o.places),
    priorities,
    areas: o.areas.map(a => ({ code: a.area, label: AREAS[a.area].label, percent_of_kitchens: pct(a.share), percent_of_impact: pct(a.points_share) })),
    ...(o.state_top ? { top_three_by_state: Object.fromEntries(Object.entries(o.state_top).map(([st, codes]) => [st, codes])) } : {}),
    how_counted: HOW,
  };
}

function parseKind(value) {
  const k = String(value || '').trim().toLowerCase().replace(/[\s-]+/g, '_');
  if (!k) return 'restaurant';
  if (k === 'all') return null;
  if (!CHAIN_KINDS[k]) throw bad('invalid_chain_type', `chain_type is one of ${Object.keys(CHAIN_KINDS).join(', ')}, all`);
  return k;
}

function wantProblem(value) {
  const code = resolveProblem(value);
  if (!code) {
    throw bad('unknown_problem', `No such problem. Areas: ${Object.keys(AREAS).join(', ')}. Problems: ${Object.keys(PROBLEMS).join(', ')}.`);
  }
  return code;
}

const rankedChains = (list, kind) => list.filter(r => !kind || r.kind === kind);

/** Who is cited hardest for one problem: places, and chains nationwide. */
export async function worstForProblem(db, { problem, state, city, days, chainType, limit }) {
  if (!String(problem || '').trim()) throw bad('missing_problem', `problem is an area (${Object.keys(AREAS).join(', ')}) or a problem code or word such as "roaches"`);
  const code = wantProblem(problem);
  const where = place({ state, city });
  const asked = parseDays(days, 90);
  const kind = parseKind(chainType);
  const n = clampInt(limit, INSIGHT_LIMITS.places);
  // a city's lists are by area
  const listCode = where.city && PROBLEMS[code] ? PROBLEMS[code].area : code;
  const [hit, ranks, meta] = [
    await firstRow(db, 'worst', where.keys.map(k => `${listCode}|${k}`), asked),
    where.state ? null : await firstRow(db, 'chains', [code], asked),
    await readMeta(db),
  ];
  if (!hit && !ranks) {
    throw new ApiError(404, 'not_enough_inspections', `Not enough recent inspections with findings on file in ${where.label} for ${describe(code).label.toLowerCase()}.`);
  }
  const stored = hit ? hit.body.list.slice(0, n) : [];
  const rows = await placesById(db, stored.map(x => x.id));
  const out = {
    question: { problem: describe(code), place: where.label, days: hit ? hit.days : ranks.days, note: hit ? windowNote(asked, hit.days) : null },
    as_of: meta.as_of,
    kitchens: hit ? hit.body.places : null,
    kitchens_cited: hit ? hit.body.cited_places : null,
    percent_of_kitchens: hit ? pct(hit.body.cited_places / hit.body.places) : null,
    places: joinPlaces(stored, rows, x => ({
      findings: x.findings, impact_points: x.points, problems: labels(x.problems),
      ...(x.found && x.found.length ? { what_inspectors_wrote: x.found } : {}),
    })),
    places_note: 'The kitchens whose latest inspection carried the most findings of this kind, weighted by how serious each was. Departments differ in how much they write up'
      + `${where.state ? '' : ', so no department has more than three places on the national list'}. ${listCode !== code ? `City lists are kept by area, so this one covers all of ${AREAS[listCode].label.toLowerCase()}.` : ''}`.trimEnd(),
  };
  if (ranks) {
    const list = rankedChains(ranks.body.list, kind);
    const row = r => ({ chain: r.name, chain_id: r.chain, places: r.places, ...versus(r) });
    out.chains = {
      type: kind ? CHAIN_KINDS[kind] : 'all chains', days: ranks.days, chains_compared: list.length,
      cited_more_than_neighbors: list.slice(0, n).filter(r => r.low > 1.05).map(row),
      cited_less_than_neighbors: [...list].sort((a, b) => a.high - b.high).slice(0, Math.min(n, 5)).filter(r => r.high < 0.95).map(row),
      how_compared: PEERS,
    };
  }
  out.how_counted = HOW;
  return out;
}

/** Every chain on file against its neighbors, by C and F grades or one problem. */
export async function compareChains(db, { problem, chainType, order, days, limit }) {
  const code = String(problem || '').trim() ? wantProblem(problem) : 'all';
  const kind = parseKind(chainType);
  const asked = parseDays(days, 365);
  const n = clampInt(limit, INSIGHT_LIMITS.chains);
  const o = String(order || 'worst').trim().toLowerCase();
  if (o !== 'worst' && o !== 'best') throw bad('invalid_order', 'order is worst or best');
  const [hit, meta] = [await firstRow(db, 'chains', [code], asked), await readMeta(db)];
  if (!hit) throw new ApiError(404, 'not_enough_inspections', 'No chain has enough recent inspections to compare on that problem.');
  let list = rankedChains(hit.body.list, kind);
  const total = list.length;
  if (o === 'best') list = [...list].sort((a, b) => a.high - b.high || a.ratio - b.ratio);
  return {
    question: {
      compared_on: code === 'all' ? { code: 'all', label: 'Share of locations graded C or F' } : describe(code),
      order: o, chain_type: kind ? CHAIN_KINDS[kind] : 'all chains', days: hit.days, note: windowNote(asked, hit.days),
    },
    as_of: meta.as_of,
    chains_compared: total,
    chains: list.slice(0, n).map((r, i) => {
      const { places_cited: cited, percent_of_places: share, ...rest } = versus(r);
      return {
        rank: i + 1, chain: r.name, chain_id: r.chain, places: r.places,
        ...(code === 'all' ? { places_graded_c_or_f: cited, percent_graded_c_or_f: share } : { places_cited: cited, percent_of_places: share }),
        ...rest,
      };
    }),
    how_ranked: `${o === 'best' ? 'Best' : 'Worst'} first by the cautious end of likely_range, so a small chain does not lead on a few places by chance.`,
    how_compared: PEERS,
    how_counted: HOW,
  };
}

const chainKey = v => String(v || '').toLowerCase().replace(/[’‘'`.]/g, '').replace(/&/g, ' and ').replace(/[^a-z0-9]+/g, ' ')
  .replace(/^the /, '').trim();

/** The chain asked for among the ones on file: its slug, or null. */
export function resolveChain(value, chains) {
  const asked = chainKey(value);
  if (!asked) return null;
  const flat = asked.replace(/ /g, '');
  const all = Object.entries(chains).map(([slug, [name]]) => ({ slug, key: chainKey(name), id: slug.replace(/-/g, '') }));
  const exact = all.find(c => c.id === flat || c.key === asked || c.key.replace(/ /g, '') === flat);
  if (exact) return exact.slug;
  if (flat.length < 3) return null;
  // "Mc Donalds restaurants", "Chilis Grill & Bar", "Freddy's", "Culver"
  const near = all.filter(c => {
    const k = c.key.replace(/ /g, '');
    return (k.length >= 4 && (flat.startsWith(k) || flat.startsWith(c.id))) || k.startsWith(flat) || c.id.startsWith(flat);
  }).sort((a, b) => b.key.length - a.key.length);
  return near.length === 1 || (near.length && flat.startsWith(near[0].key.replace(/ /g, ''))) ? near[0].slug : null;
}

function suggest(value, chains) {
  const words = chainKey(value).split(' ').filter(w => w.length > 2);
  return Object.values(chains).filter(([name]) => words.some(w => chainKey(name).includes(w))).slice(0, 5).map(([name]) => name);
}

/** One chain: how it compares, what to fix first, where. */
export async function chainReport(db, { chain, state, days, limit }) {
  if (!String(chain || '').trim()) throw bad('missing_chain', 'chain is a chain\'s name, e.g. "McDonald\'s"');
  const st = normalizeState(state);
  if (st === null) throw bad('invalid_state', 'state must be a US state name or two-letter code');
  const asked = parseDays(days, 365);
  const n = clampInt(limit, INSIGHT_LIMITS.units);
  const meta = await readMeta(db);
  const slug = resolveChain(chain, meta.chains);
  if (!slug) {
    const near = suggest(chain, meta.chains);
    throw new ApiError(404, 'unknown_chain', `No report for "${String(chain).slice(0, 60)}": DineScores compares ${Object.keys(meta.chains).length} chains with 40 or more recent inspections.`
      + `${near.length ? ` Did you mean ${near.join(', ')}?` : ' Search single locations by name instead.'}`);
  }
  const hit = await firstRow(db, 'chain', [slug], asked);
  if (!hit) throw new ApiError(404, 'unknown_chain', 'No report for that chain.');
  const c = hit.body;
  const rows = await placesById(db, c.units.map(u => u.id));
  const units = joinPlaces(c.units, rows, u => ({ main_problems: labels(u.top) })).filter(u => !st || u.state === st);
  const problem = p => ({
    ...describe(p.problem), ...versus(p), percent_of_impact: pct(p.points_share), places_with_a_serious_finding: p.serious,
  });
  const fix = c.problems.slice(0, 3).map(problem);
  // Worse than the neighbors and big enough to matter, most extra first
  const worse = c.problems.filter(p => p.low > 1.05 && p.cited >= 10 && p.extra_points > 0)
    .sort((a, b) => b.extra_points - a.extra_points).slice(0, 5).map(problem);
  const first = fix[0];
  const inState = st ? c.by_state.find(s => s.state === st) : null;
  const stateRow = s => ({
    state: s.state, places: s.places, graded_c_or_f: s.low, expected_c_or_f: s.expected_low,
    impact_vs_neighbors: s.points_ratio, main_problems: labels(s.top),
  });
  return {
    question: { chain: c.name, chain_id: slug, days: hit.days, note: windowNote(asked, hit.days), ...(st ? { state: st } : {}) },
    answer: first && `Start with this at ${c.name}: ${first.label.toLowerCase()}. It carries the most weight of anything inspectors cited there (${first.percent_of_impact}% of the chain's impact, `
      + `${n0(first.places_cited)} of ${n0(c.places)} locations). `
      + (worse.length ? `Where ${c.name} does worst against other kitchens under the same inspectors: ${worse[0].label.toLowerCase()} (${worse[0].times_expected} times the expected rate).`
        : `No problem stands out as clearly worse than at other kitchens under the same inspectors.`),
    as_of: meta.as_of,
    inspections_from: c.from, inspections_to: c.to,
    places: c.places, states: c.states, departments: c.departments,
    grades: c.grades, percent_with_no_finding: pct(c.none_cited / c.places),
    graded_c_or_f: { ...versus({ ...c.low, cited: c.low.places }) },
    impact_vs_neighbors: c.points_ratio,
    fix_first: fix,
    worse_than_neighbors: worse,
    better_than_neighbors: c.problems.filter(p => p.high < 0.8 && p.peer_share >= 0.05).sort((a, b) => a.ratio - b.ratio).slice(0, 3).map(problem),
    areas: c.areas.map(a => ({ code: a.area, label: AREAS[a.area].label, ...versus(a) })),
    ...(st ? { state_detail: inState ? stateRow(inState) : null, state_note: inState ? null : `Fewer than 10 ${c.name} locations in ${STATE_NAMES[st]} have a recent inspection with findings on file.` }
      : { states_furthest_above_neighbors: c.by_state.filter(s => s.points_ratio > 1).slice(0, 8).map(stateRow) }),
    locations_graded_c_or_f: units.slice(0, n),
    locations_note: `Up to 40 of the chain's ${n0(c.low.places)} C and F locations are kept, F first.`,
    how_compared: PEERS,
    how_counted: HOW,
  };
}
