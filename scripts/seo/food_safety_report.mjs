/**
 * /reports/food-safety-2026/: what inspectors found nationwide, as a page
 * reporters and searchers can quote, with its tables as CSV files.
 *
 * Every number comes from data/reports/food-safety-2026.json, which
 * scripts/food_safety_report.py counts again each week while late reports for
 * the year arrive; the page says when it was last updated.
 * The sentences read their numbers from it too: a recount needs no rewriting.
 * Words follow the brand book: "finding" and "cited for", "grade", no ranking
 * of chains or states (chains are listed by name, states by name).
 */
import { SITE, esc, evAttrs, formatDate, gradeBadge, renderPage, stateName, STATE_NAMES } from '../../functions/_lib/seo.js';
import { AREAS, PROBLEMS } from '../../functions/_lib/insight_problems.js';
import { GRADE_LABELS } from '../../src/gradeLabels.js';
import { LIGHT } from '../../src/designTokens.js';
import { US_STATES } from './us_states.mjs';

export const REPORT_NAME = '2026 Food Safety Report';
export const REPORT_PATH = '/reports/food-safety-2026/';
// The day the page went public. Its sitemap date is the data's own as_of.
export const REPORT_PUBLISHED = '2026-12-29';

const FOOD_CODE = 'https://www.fda.gov/media/194741/download';
const ADOPTION = 'https://www.fda.gov/media/195946/download';
const FDA_DELIS = 'https://www.fda.gov/media/194826/download';
const FDA_RESTAURANTS = 'https://www.fda.gov/media/169390/download';
const CDC_OUTBREAKS = 'https://www.cdc.gov/mmwr/volumes/72/ss/ss7206a1.htm';
// The page that says "1 in 6"; CDC_FACTS still gives the same 48 million. The
// CDC's 2025 study (9.9 million) counts six germs and does not replace the total.
const CDC_BURDEN = 'https://archive.cdc.gov/www_cdc_gov/foodborneburden/2011-foodborne-estimates.html';
const CDC_FACTS = 'https://www.cdc.gov/food-safety/data-research/facts-stats/index.html';

// Two or three words for a table cell; the full wording is PROBLEMS[code].label.
const SHORT = {
  holding_temps: 'Holding temperatures', sanitizing: 'Sanitizer and dishwashing', food_contact_surfaces: 'Dirty food-contact surfaces',
  hand_sinks: 'Hand sinks', food_protection: 'Unprotected food', equipment_repair: 'Broken or worn equipment',
  nonfood_surfaces: 'Grease and buildup', utensil_storage: 'Utensil storage', floors_walls: 'Floors, walls and ceilings',
  plumbing: 'Leaks and plumbing', certified_manager: 'No certified manager', date_marking: 'Date labels', thermometers: 'Faulty or no thermometer',
};
const short = code => SHORT[code] || PROBLEMS[code].label;
const MOSTLY = {
  hand_sinks: 'hand sinks', employee_practices: 'staff drinks, jewelry and belongings', pest_entry: 'door gaps', flies: 'flies',
  floors_walls: 'floors and walls', nonfood_surfaces: 'grease and buildup', equipment_repair: 'worn equipment', plumbing: 'plumbing',
  certified_manager: 'no certified manager', labeling: 'unlabeled food', permits_signs: 'permits and signs', staff_training: 'food handler cards',
  food_protection: 'uncovered or badly stored food', sanitizing: 'sanitizer', food_contact_surfaces: 'dirty food-contact surfaces', utensil_storage: 'utensil storage',
  employee_illness: 'no sick-worker policy', other_pests: 'other signs of pests', procedures: 'written procedures',
};

// The map's fills say which problem leads in a state and nothing about how good
// it is, so they stay clear of the grades' green, yellow, orange and red. Each
// set was checked for color-blind readers, every pair against every other; the
// state's letters and the table carry the same facts without color. A problem
// keeps its color when a recount moves states: [class, light, its text, dark, its text].
const MAP_COLORS = {
  holding_temps: ['m1', '#1e40af', '#fff', '#3b6df5', '#fff'],
  sanitizing: ['m2', '#a23bdc', '#fff', '#a32fae', '#fff'],
  hand_sinks: ['m3', '#f075aa', '#0f172a', '#f85da5', '#0f172a'],
  food_protection: ['m4', '#6b1a42', '#fff', '#ecc8fc', '#0f172a'],
  food_contact_surfaces: ['m5', '#58a6dc', '#0f172a', '#38b0ff', '#0f172a'],
};
const OTHER_COLOR = ['m0', '#cbd5e1', '#0f172a', '#334155', '#fff'];
const mapClass = code => (MAP_COLORS[code] || OTHER_COLOR)[0];
const mapVars = i => [...Object.values(MAP_COLORS), OTHER_COLOR].map(c => `--${c[0]}:${c[i]};--${c[0]}t:${c[i + 1]}`).join(';');
// too small to hold two letters: a labeled square in the Atlantic stands in
const MAP_SIDE = ['VT', 'NH', 'MA', 'RI', 'CT', 'NJ', 'DE', 'MD', 'DC'];

const n0 = v => Number(v).toLocaleString('en-US');
const pct = (v, d = 1) => `${(100 * v).toFixed(d)}%`;
const times = r => r.toFixed(1);
const list = a => (a.length < 2 ? a.join('') : `${a.slice(0, -1).join(', ')} and ${a[a.length - 1]}`);
const oneIn = v => ['', 'one', 'two', 'three', 'four', 'five', 'six', 'seven', 'eight', 'nine', 'ten'][Math.round(1 / v)] || String(Math.round(1 / v));
const upper = s => s.charAt(0).toUpperCase() + s.slice(1);
const roundTo = (v, step) => n0(Math.round(v / step) * step);

// A document, not a dashboard: one white sheet, a reading column beside its
// contents, figures and tables that are numbered, captioned and sourced so
// they can be quoted. The cover's strip is the grade mix itself, to scale.
const CSS = `<style>
body{background:var(--surface)}html.dark body{background:var(--page)}
.cover{margin-top:-16px;padding:48px 0 0;background:var(--on-light);color:var(--on-dark);box-shadow:0 0 0 100vmax var(--on-light);clip-path:inset(0 -100vmax)}
.cover h1{font-size:clamp(40px,7vw,60px);line-height:1.05;letter-spacing:-.03em;margin:0;text-wrap:balance}
.cover .sub{font-size:20px;line-height:28px;margin:16px 0 0;max-width:620px;text-wrap:pretty}
.cover .when{font-size:14px;line-height:20px;margin:24px 0 40px}
.strip{display:flex;height:16px;margin:0 calc(50% - 50vw)}.strip i{display:block}
.stripk{display:flex;flex-wrap:wrap;gap:8px 32px;list-style:none;margin:0;padding:16px 0 0;font-size:14px;line-height:24px}.stripk li{display:flex;align-items:center;gap:8px;font-variant-numeric:tabular-nums}
.rep{display:grid;grid-template-columns:minmax(0,1fr);padding-top:32px}
.rep .text{min-width:0}.rep p{margin:0 0 16px;line-height:26px;text-wrap:pretty}
.rep h2{font-size:28px;line-height:32px;font-weight:800;letter-spacing:-.02em;margin:64px 0 16px;scroll-margin-top:24px;text-wrap:balance}.rep #summary{margin-top:0}.rep sup{line-height:0;font-size:12px}
.rep h3{font-size:20px;line-height:28px;font-weight:700;margin:32px 0 8px}
.toc{font-size:14px;line-height:20px}.toc ol{list-style:none;margin:0;padding:0}.toc a{display:block;padding:6px 0;text-decoration:none;color:var(--mut)}.toc a:hover{color:var(--fg);text-decoration:underline}
.toc strong{display:block;margin-bottom:8px;font-size:14px}.toc-wide{display:none}
details.toc{margin:0 0 32px;border-block:1px solid var(--line)}details.toc summary{min-height:48px;display:flex;align-items:center;justify-content:space-between;font-weight:700;cursor:pointer;list-style:none}details.toc summary::-webkit-details-marker{display:none}details.toc summary::after{content:"Show";font-weight:400;color:var(--mut)}details.toc[open] summary::after{content:"Hide"}details.toc ol{padding-bottom:12px}details.toc a{padding:12px 0}
@media(min-width:900px){.rep{grid-template-columns:184px minmax(0,1fr);gap:56px;padding-top:56px}.toc-wide{display:block}.toc-wide nav{position:sticky;top:32px}details.toc{display:none}}
.keys{margin:24px 0 0;padding:0;list-style:none}.keys li{display:grid;grid-template-columns:96px minmax(0,1fr);gap:0 24px;padding:16px 0;border-top:1px solid var(--line)}.keys li:last-child{border-bottom:1px solid var(--line)}
.keys b{font-family:"Bricolage Grotesque Variable","Inter Variable",system-ui,sans-serif;font-size:32px;line-height:36px;font-weight:800;letter-spacing:-.02em;font-variant-numeric:tabular-nums}.keys strong{display:block;line-height:24px}.keys span span{display:block;line-height:24px;color:var(--mut);text-wrap:pretty}
@media(max-width:480px){.keys li{grid-template-columns:76px minmax(0,1fr);gap:0 16px}.keys b{font-size:28px}}
figure{margin:32px 0;padding:0}figcaption{margin:0 0 16px}figcaption b,.src{display:block;font-size:14px;line-height:20px}figcaption b{font-weight:400;color:var(--mut)}figcaption strong{display:block;font-size:16px;line-height:24px}figcaption span{display:block;font-size:14px;line-height:20px;color:var(--mut);margin-top:4px}
figure{border-top:2px solid var(--ink);padding-top:12px}.src{font-size:12px;line-height:16px;color:var(--mut);margin-top:12px}
.rep table{font-size:14px;line-height:20px}.rep th{font-size:12px;line-height:16px;font-weight:600;vertical-align:bottom;padding:8px 12px 8px 0;border-bottom:1px solid var(--ink)}.rep td{padding:10px 12px 10px 0}.rep th:last-child,.rep td:last-child{padding-right:0}.rep tbody th{font-size:14px;line-height:20px;color:var(--fg);border-bottom:1px solid var(--line);vertical-align:top;padding:10px 12px 10px 0}
.rep .n{text-align:right;font-variant-numeric:tabular-nums;white-space:nowrap}.rep .n+td:not(.n,.c),.rep .n+th:not(.n,.c){padding-left:12px}.rep tr.sum>*{font-weight:700;border-bottom:0}.rep tr.sum>*{border-top:1px solid var(--ink)}td .g{margin-right:8px;vertical-align:middle}
.scroll{overflow-x:auto;position:relative}.side{display:none;font-size:12px;line-height:16px;color:var(--mut);margin-bottom:8px}@media(max-width:720px){.side{display:block}}.sr{position:absolute;width:1px;height:1px;overflow:hidden;clip-path:inset(50%)}
.key{display:flex;flex-wrap:wrap;gap:4px 24px;font-size:14px;line-height:20px;margin:0 0 12px;padding:0;list-style:none}.key li{display:inline-flex;align-items:center;gap:8px}.key i{width:12px;height:12px;flex:none}
.bars{list-style:none;margin:0;padding:0;font-size:14px;line-height:20px}.bars li{display:grid;grid-template-columns:216px minmax(0,1fr) 52px;gap:0 12px;align-items:center;padding:6px 0}.bars.two li{grid-template-columns:216px minmax(0,1fr) 52px 52px}.bars .hd{font-size:12px;line-height:16px;color:var(--mut);border-bottom:1px solid var(--line);align-items:end}.bars .v{text-align:right;font-variant-numeric:tabular-nums}.bars .v b{font-weight:700}
.track{display:flex;height:16px}.track i{display:block;height:16px}
.i-any{background:color-mix(in srgb,var(--ink) 28%,var(--surface))}.i-serious{background:var(--grade-f)}.i-ink{background:var(--ink)}
.dot{position:relative;height:20px}.dot::before{content:"";position:absolute;inset:9.5px 0 auto;height:1px;background:var(--line)}.dot u{position:absolute;top:8px;height:4px;background:color-mix(in srgb,var(--ink) 28%,var(--surface))}.dot i{position:absolute;top:3px;width:14px;height:14px;margin-left:-7px;border-radius:50%}.d-chain{background:var(--ink)}.d-other{background:var(--surface);border:3px solid var(--ink-muted)}html.dark .d-other{background:var(--page)}.key i.d-chain,.key i.d-other{width:14px;height:14px;border-radius:50%}
@media(max-width:560px){.bars li{grid-template-columns:minmax(0,1fr) 52px;padding:8px 0}.bars.two li{grid-template-columns:minmax(0,1fr) 52px 52px}.bars .track,.bars .dot{grid-column:1/-1;grid-row:2;margin-top:4px}.bars .hd .track,.bars .hd .x{display:none}}
.st{min-width:640px}.st td .p{display:block;color:var(--mut);font-variant-numeric:tabular-nums}.mx{min-width:640px}.mx th,.mx td{padding-inline:4px!important}.mx tr>:first-child,.st tr>:first-child{position:sticky;left:0;z-index:1;background:var(--surface)}html.dark .mx tr>:first-child,html.dark .st tr>:first-child{background:var(--page)}.mx tr>:first-child{padding-left:0!important;padding-right:12px!important;min-width:136px}.mx .c{text-align:center;font-variant-numeric:tabular-nums}.mx td{vertical-align:middle;color:var(--mut)}.mx td.c{padding:2px 1px!important;border-bottom:0}.mx tbody th,.mx tbody td.n{border-bottom:0}
.h{display:block;padding:6px 0;border-radius:4px;text-align:center;font-weight:700;font-size:14px;line-height:20px;color:var(--ink);background:color-mix(in srgb,var(--ink) 5%,var(--surface))}td .h{min-width:60px}td .h.same{font-weight:400;color:var(--mut)}.h.less2{background:color-mix(in srgb,var(--grade-a) 55%,var(--surface))}.h.less1{background:color-mix(in srgb,var(--grade-a) 22%,var(--surface))}.h.more1{background:color-mix(in srgb,var(--grade-f) 22%,var(--surface))}.h.more2{background:color-mix(in srgb,var(--grade-f) 55%,var(--surface))}.key .h{width:28px;height:20px;padding:0;flex:none}
.map{${mapVars(1)}}html.dark .map{${mapVars(3)}}
.us{display:block;width:100%;height:auto}.us path{stroke:var(--surface);stroke-width:1.5;stroke-linejoin:round}html.dark .us path{stroke:var(--page)}.us g[data-s]{cursor:pointer}.us text{font-size:15px;font-weight:600;text-anchor:middle;dominant-baseline:central;pointer-events:none}.us .nodata{fill:url(#nodata)}.us .nodata+text{fill:var(--mut)}#nodata path{stroke:var(--ink-muted);stroke-width:1.5}.us path.on,html.dark .us path.on{fill:none;stroke:var(--ink);stroke-width:3.5;pointer-events:none}.us .out{fill:var(--ink)!important}
${[...Object.values(MAP_COLORS), OTHER_COLOR].map(([c]) => `.us .${c}{fill:var(--${c})}.us .${c}+text{fill:var(--${c}t)}.key .${c}{background:var(--${c})}`).join('')}.key .nd{background:repeating-linear-gradient(45deg,var(--ink-muted) 0 1px,transparent 1px 4px)}
.pick{display:grid;grid-template-columns:184px minmax(0,1fr);gap:16px 24px;margin:0 0 16px;padding:16px 0;border-block:1px solid var(--line);font-size:14px;line-height:20px}.pick[hidden]{display:none}.pick label{display:block;font-size:12px;line-height:16px;color:var(--mut);margin-bottom:4px}.pick select{font:inherit;font-size:16px;font-weight:600;width:100%;height:44px;padding:0 8px;color:var(--ink);background:var(--surface);border:1px solid var(--ink-muted);border-radius:8px}.pick ol{list-style:none;margin:0;padding:0;display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:4px 12px;min-height:92px;align-content:start}.pick ol b{display:block;font-size:20px;line-height:24px;font-variant-numeric:tabular-nums}.pick .kit{grid-column:1/-1;color:var(--mut)}
@media(max-width:720px){.pick{grid-template-columns:minmax(0,1fr)}.us .sq,.us .tiny{display:none}.us text{font-size:27px}}
@media(max-width:560px){.pick ol{grid-template-columns:minmax(0,1fr);min-height:112px}.pick ol li:not(.kit){display:grid;grid-template-columns:48px minmax(0,1fr)}.pick ol b{font-size:16px;line-height:20px}}
details.all{margin:0 0 32px;border-bottom:1px solid var(--line)}details.all summary{min-height:48px;display:flex;align-items:center;font-weight:700;cursor:pointer;gap:8px;border-top:1px solid var(--line);list-style:none}details.all summary::-webkit-details-marker{display:none}details.all summary::after{content:"Show";font-weight:400;color:var(--mut);margin-left:auto}details.all[open] summary::after{content:"Hide"}details.all figure{border-top:0;margin-top:8px}
.tests{padding-left:20px;margin:0 0 16px}.tests li{margin:4px 0;line-height:24px}
.rep dl{margin:0}.rep dt{font-weight:700;margin-top:16px;line-height:24px}.rep dd{margin:0;line-height:24px}
.quote{padding:16px;border-radius:16px;background:color-mix(in srgb,var(--ink) 6%,var(--surface));overflow-wrap:anywhere}.dl{display:flex;flex-wrap:wrap;gap:8px;margin:16px 0 24px}.dl button{font-family:inherit;cursor:pointer}
.refs{padding-left:20px;font-size:14px;line-height:20px}.refs li{margin:8px 0;overflow-wrap:anywhere}
@media print{html.dark{${Object.entries(LIGHT).map(([k, v]) => `--${k}:${v}`).join(';')};color-scheme:light}html body,html.dark body{background:none}header,footer,.toc,.dl,.side{display:none!important}*{print-color-adjust:exact;-webkit-print-color-adjust:exact}.rep{display:block}.rep h2,.rep h3,figcaption{break-after:avoid}figure,.keys li,tr{break-inside:avoid}figure.long{break-inside:auto}.pick,details.all summary{display:none!important}.scroll{overflow:visible}}
</style>`;

/** The differences a chain's row prints: [{area, ratio, share, mostly}]. */
export function chainSays(row, says) {
  return Object.keys(AREAS).filter(a => row.checks[a] && row.checks[a].says === says)
    .map(a => ({ area: a, ...row.checks[a] }))
    .sort((x, y) => (says === 'more' ? y.ratio - x.ratio : x.ratio - y.ratio));
}

const COLUMNS = { low: 'C or F grades', temperature: 'Food temps', contamination: 'Clean surfaces', hygiene: 'Staff hygiene', pests: 'Pests', maintenance: 'Upkeep', records: 'Paperwork' };

// A cell of the chain table: green where a chain is cited less often than
// other kitchens under the same departments, red where more, darker for a
// bigger gap (owner, 2026-12-29). Only a difference that passed every test is
// colored, and the number is always printed, so color never says it alone.
export function heat(v) {
  if (!v?.says) return 'same';
  const shown = Number(times(v.ratio));
  return v.says === 'more' ? (shown >= 1.5 ? 'more2' : 'more1') : (shown <= 0.5 ? 'less2' : 'less1');
}

function chainRow(row) {
  const cell = k => {
    const v = row.checks[k];
    return `<td class="c"><span class="h ${heat(v)}">${v?.says ? `${times(v.ratio)}<span class="sr"> times as often</span>` : '<span aria-hidden="true">&ndash;</span><span class="sr">no clear difference</span>'}</span></td>`;
  };
  return `<tr class="chain"><th scope="row">${esc(row.name)}</th><td class="n">${n0(row.inspections)}</td>${Object.keys(COLUMNS).map(cell).join('')}</tr>`;
}

const problem = (d, code) => d.us.problems.find(p => p.problem === code);

export function reportPage(d) {
  const us = d.us;
  const n = d.kitchens;
  const low = us.grades.C + us.grades.F;
  const hold = problem(d, 'holding_temps');
  const wash = problem(d, 'handwashing');
  const ill = problem(d, 'employee_illness');
  const gaps = problem(d, 'pest_entry');
  // The ten with the most weight, listed by how many kitchens had a serious
  // finding of that kind (owner, 2026-12-29). The most serious problem left out
  // of the ten is named in the text, so the list does not read as complete.
  const bySerious = (a, b) => b.serious - a.serious;
  const top = us.problems.slice(0, 10).sort(bySerious);
  const outside = us.problems.slice(10).sort(bySerious)[0];
  const max = Math.max(...top.map(p => p.share));
  const chains = d.kinds.list.find(k => k.kind === 'restaurant');
  const named = d.chains.list;
  const lowMore = named.filter(c => c.checks.low?.says === 'more');
  const lowFewer = named.filter(c => c.checks.low?.says === 'fewer');
  const same = named.filter(c => !Object.values(c.checks).some(v => v.says));
  const cooler = named.filter(c => c.checks.temperature?.says === 'fewer');
  const over = named.flatMap(c => chainSays(c, 'more').map(m => ({ name: c.name, ...m })));
  const places = d.states.length;
  const hasDc = d.states.some(s => s.state === 'DC');
  const where = hasDc ? `${places - 1} states and Washington, DC` : `${places} states`;
  const missing = Object.keys(STATE_NAMES).filter(s => s !== 'DC' && !d.states.some(x => x.state === s)).map(stateName);
  // until the year is over the page names the newest inspection it counts
  const through = d.as_of < `${d.year}-12-31` ? d.us.to : `${d.year}-12-31`;
  const dates = `Jan 1 to ${formatDate(through)}`;
  const updated = esc(formatDate(d.as_of));
  const million = (us.findings / 1e6).toFixed(1);
  const about = roundTo(n, 1000);
  const file = d.on_file;
  const onFile = file.kitchens >= 1e6 ? 'more than a million kitchens' : `${roundTo(file.kitchens, 1000)} kitchens`;
  const title = `${REPORT_NAME}: what inspectors found at ${about} US kitchens | DineScores`;
  const description = `The latest health inspection of ${about} US restaurants and food stores: the most common violations, what to fix first, and how ${named.length} chains compare.`;

  // Figures and tables number themselves in the order they appear.
  const count = { Figure: 0, Table: 0 };
  const source = `<span class="src">Source: DineScores analysis of public inspection records, ${esc(dates)}, updated ${updated}.</span>`;
  const exhibit = (kind, heading, note, inner, { long = false, src = source } = {}) => `<figure${long ? ' class="long"' : ''}><figcaption><b>${kind} ${count[kind] += 1}</b><strong>${heading}</strong>${note ? `<span>${note}</span>` : ''}</figcaption>${inner}${src}</figure>`;
  const table = (heads, rows, { cls = '', caption }) => `${cls ? '<span class="side">Scroll the table sideways to see every column.</span>' : ''}<div class="scroll"><table${cls ? ` class="${cls}"` : ''}><caption class="sr">${caption}</caption><thead><tr>${heads.map(([h, c]) => `<th scope="col"${c ? ` class="${c}"` : ''}>${h}</th>`).join('')}</tr></thead><tbody>\n${rows.join('\n')}\n</tbody></table></div>`;

  const grades = table([['Grade'], ['Kitchens', 'n'], ['Share', 'n']],
    ['A', 'B', 'C', 'F'].map(g => `<tr><td>${gradeBadge(g)}${GRADE_LABELS[g]}</td><td class="n">${n0(us.grades[g])}</td><td class="n">${pct(us.grades[g] / n)}</td></tr>`), { caption: 'Kitchens by grade' });
  const bars = `<ul class="key"><li><i class="i-serious"></i>With a serious finding</li><li><i class="i-any"></i>With lesser findings only</li></ul>
<ol class="bars two"><li class="hd" aria-hidden="true"><span>Problem</span><span class="track"></span><span class="v">Cited</span><span class="v">Serious</span></li>${top.map(p => `<li><span>${esc(short(p.problem))}</span><span class="track"><i class="i-serious" style="width:${(100 * p.serious / n / max).toFixed(1)}%"></i><i class="i-any" style="width:${(100 * (p.cited - p.serious) / n / max).toFixed(1)}%"></i></span><span class="v"><b>${pct(p.share)}</b></span><span class="v">${pct(p.serious / n)}</span></li>`).join('')}</ol>`;
  const fixes = table([['Problem'], ['What fixes it']],
    top.slice(0, 5).map(p => `<tr><th scope="row">${esc(PROBLEMS[p.problem].label)}</th><td>${esc(PROBLEMS[p.problem].fix)}</td></tr>`), { caption: 'The five leading problems and what fixes them' });
  const hands = `<ul class="bars">${[['Cited at routine inspections (this report)', wash.share, 1], ['FDA specialists, grocery delis, 2019&ndash;2022', 0.62, 0], ['FDA specialists, fast food, 2017&ndash;2018', 0.59, 0], ['FDA specialists, full service, 2017&ndash;2018', 0.74, 0]]
    .map(([l, v, dp]) => `<li><span>${l}</span><span class="track"><i class="i-ink" style="width:${(100 * v).toFixed(1)}%"></i></span><span class="v"><b>${pct(v, dp)}</b></span></li>`).join('')}</ul>`;
  const reach = Math.ceil(20 * Math.max(...Object.values(chains.checks).flatMap(c => [c.share, c.expected]))) / 20;
  const dots = `<ul class="key"><li><i class="d-chain"></i>Restaurant chains</li><li><i class="d-other"></i>Other kitchens, same departments</li></ul>
<ul class="bars two"><li class="hd" aria-hidden="true"><span></span><span class="track"></span><span class="v">Chains</span><span class="v">Others</span></li>${['low', ...Object.keys(AREAS)].map((a) => {
    const c = chains.checks[a];
    const at = v => (100 * v / reach).toFixed(1);
    return `<li><span>${a === 'low' ? 'Graded C or F' : esc(AREAS[a].label)}</span><span class="dot"><u style="left:${at(Math.min(c.share, c.expected))}%;width:${at(Math.abs(c.share - c.expected))}%"></u><i class="d-other" style="left:${at(c.expected)}%"></i><i class="d-chain" style="left:${at(c.share)}%"></i></span><span class="v"><b>${pct(c.share)}</b></span><span class="v">${pct(c.expected)}</span></li>`;
  }).join('')}</ul>`;
  const matrix = `<ul class="key">${[['less2', 'Half as often or less'], ['less1', 'Less often'], ['same', 'No clear difference'], ['more1', 'More often'], ['more2', '1.5 times as often or more']].map(([c, l]) => `<li><span class="h ${c}"></span>${l}</li>`).join('')}</ul>`
    + table([['Chain'], ['Kitchens', 'n'], ...Object.values(COLUMNS).map(c => [c, 'c'])], named.map(chainRow), { cls: 'mx', caption: 'Restaurant chains against other kitchens under the same departments' });
  const overTable = table([['Chain'], ['Cited more often for'], ['Times as often', 'n'], ['Mostly']],
    over.map(m => `<tr class="over"><th scope="row">${esc(m.name)}</th><td>${esc(AREAS[m.area].label)}</td><td class="n">${times(m.ratio)}</td><td>${esc(upper((m.mostly || []).map(([c]) => MOSTLY[c] || PROBLEMS[c].label.toLowerCase()).join('; ')))}</td></tr>`), { cls: 'st', caption: 'Where a chain was cited more often' });
  const minus = v => `&minus;${n0(v)}`;
  const counted = table([['Kitchens'], ['Number', 'n']], [
    `<tr><td>On file at DineScores, ${updated}</td><td class="n">${n0(file.kitchens)}</td></tr>`,
    ...[['Schools, child care, hospitals and care homes', file.institution],
      [`No inspection in ${d.year}`, file.older],
      ['No grade yet', file.ungraded],
      [`Latest ${d.year} visit was a follow-up, which checks only a few items`, file.followup],
      [`Department publishes scores but not findings (${n0(d.left_out.departments)} departments)`, d.left_out.kitchens],
    ].filter(([, v]) => v).map(([l, v]) => `<tr><td>${l}</td><td class="n">${minus(v)}</td></tr>`),
    `<tr class="sum"><td>Counted in this report</td><td class="n">${n0(n)}</td></tr>`,
  ], { caption: 'From kitchens on file to kitchens in this report' });
  const states = table([['State'], ['Kitchens', 'n'], ['First'], ['Second'], ['Third']],
    d.states.map(s => [s, s.state === 'DC' ? 'Washington, DC' : stateName(s.state)]).sort((a, b) => a[1].localeCompare(b[1]))
      .map(([s, name]) => `<tr><th scope="row">${esc(name)}</th><td class="n">${n0(s.kitchens)}</td>${s.top.map(([c, v]) => `<td><span class="p">${pct(v, 0)}</span>${esc(short(c))}</td>`).join('')}</tr>`), { cls: 'st', caption: 'Leading problems by state' });

  const byState = Object.fromEntries(d.states.map(s => [s.state, s]));
  const nameOf = s => (s === 'DC' ? 'Washington, DC' : stateName(s));
  const lead = {};
  for (const s of d.states) { const c = mapClass(s.top[0][0]); (lead[c] ||= []).push(s.state); }
  const legend = Object.entries(MAP_COLORS).filter(([, [c]]) => lead[c]).sort((a, b) => lead[b[1][0]].length - lead[a[1][0]].length).map(([code, [c]]) => [c, short(code)]);
  if (lead.m0) legend.push(['m0', 'Another problem']);
  // letters are hidden on a phone where they would not fit the state
  const tiny = ['SC', 'WV', 'IN', 'KY', 'TN', 'VA', 'MS', 'AL', 'OH', 'HI', 'NC', 'FL', 'LA', 'AR', 'ME', 'MD', 'MI', 'WI', 'IL', 'IA', 'PA'];
  const shape = s => {
    const [x, y, path] = US_STATES[s], st = byState[s], cls = st ? mapClass(st.top[0][0]) : 'nodata', i = MAP_SIDE.indexOf(s);
    const label = i < 0 ? `<text x="${x}" y="${y}"${tiny.includes(s) ? ` class="tiny${s === 'HI' ? ' out' : ''}"` : ''}>${s}</text>` : `<g class="sq"><rect x="968" y="${206 + 28 * i}" width="40" height="24" class="${cls}"/><text x="988" y="${218 + 28 * i}">${s}</text></g>`;
    return `<g data-s="${s}"><title>${esc(nameOf(s))}: ${st ? esc(short(st.top[0][0]).toLowerCase()) : 'too few inspections'}</title><path class="${cls}" d="${path}"/>${label}</g>`;
  };
  const mapped = Object.keys(US_STATES).sort((a, b) => MAP_SIDE.includes(a) - MAP_SIDE.includes(b) || a.localeCompare(b));
  const threeOf = top => top.map(([c, v]) => [short(c), pct(v, 0)]);
  const pickData = { US: ['United States', n0(n), threeOf(us.problems.slice(0, 3).map(p => [p.problem, p.share]))], ...Object.fromEntries(mapped.map(s => [s, byState[s] ? [nameOf(s), n0(byState[s].kitchens), threeOf(byState[s].top)] : [nameOf(s)]])) };
  const panel = ([, kitchens, top]) => (top ? top.map(([l, v]) => `<li><b>${v}</b>${esc(l)}</li>`).join('') + `<li class="kit">Share of ${kitchens} kitchens cited, in order of weight</li>` : '<li class="kit">Too few inspections with findings to include.</li>');
  const [first, second] = legend.filter(([c]) => c !== 'm0');
  const headWord = first[1] === SHORT.holding_temps ? 'Food temperature' : first[1];
  const stateHead = `${esc(headWord)} leads in ${lead[first[0]].length} of ${places} places, ${esc(second[1].toLowerCase())} in ${lead[second[0]].length}`;
  const stateMap = `<div class="map"><ul class="key">${legend.map(([c, l]) => `<li><i class="${c}"></i>${esc(l)} (${lead[c].length})</li>`).join('')}${missing.length ? `<li><i class="nd"></i>Too few inspections (${missing.length})</li>` : ''}</ul>
<div class="pick" hidden><div><label for="st-pick">Pick a state here or on the map</label><select id="st-pick">${Object.entries(pickData).sort((a, b) => (b[0] === 'US') - (a[0] === 'US') || a[1][0].localeCompare(b[1][0])).map(([k, [name]]) => `<option value="${k}">${esc(name)}</option>`).join('')}</select></div><ol aria-live="polite">${panel(pickData.US)}</ol></div>
<svg class="us" viewBox="0 0 1010 610" role="img" aria-label="Map of the United States. Each state is colored by its leading problem; the table below lists the same facts."><defs><pattern id="nodata" width="7" height="7" patternUnits="userSpaceOnUse" patternTransform="rotate(45)"><path d="M0 0v7"/></pattern></defs>${mapped.map(shape).join('\n')}<path class="on" d=""/></svg></div>
<script>(function(){var D=${JSON.stringify(pickData)},m=document.querySelector('.map'),p=m.querySelector('.pick'),s=p.querySelector('select'),o=p.querySelector('ol'),on=m.querySelector('.on');
function li(b,t){var e=document.createElement('li');if(b){var x=document.createElement('b');x.textContent=b;e.append(x)}else e.className='kit';e.append(t);return e}
function show(k){var d=D[k],g=m.querySelector('[data-s="'+k+'"]>path');s.value=k;on.setAttribute('d',g?g.getAttribute('d'):'');o.replaceChildren.apply(o,d[2]?d[2].map(function(t){return li(t[1],t[0])}).concat(li('','Share of '+d[1]+' kitchens cited, in order of weight')):[li('','Too few inspections with findings to include.')])}
function at(e){var g=e.target.closest('[data-s]');return g&&g.dataset.s}
var kept='US';p.hidden=false;s.onchange=function(){show(kept=s.value)};
m.querySelector('svg').addEventListener('click',function(e){show(kept=at(e)||'US')});
m.querySelector('svg').addEventListener('pointerover',function(e){if(e.pointerType==='mouse')show(at(e)||kept)});
m.querySelector('svg').addEventListener('pointerleave',function(){show(kept)});
addEventListener('beforeprint',function(){document.querySelector('details.all').open=true})})()</script>`;

  const contents = [['summary', 'Summary'], ['grades', 'Grades'], ['opportunity', 'Food temperatures'], ['problems', 'The ten leading problems'], ['missed', 'What inspections miss'],
    ['pests', 'Pests'], ['chains', 'Chains and other kitchens'], ['named', `${named.length} chains compared`], ['states', 'State by state'], ['method', 'Method and limits'], ['cite', 'Citation and data']];
  const links = `<ol>${contents.map(([id, t]) => `<li><a href="#${id}">${t}</a></li>`).join('')}</ol>`;

  const body = `${CSS}<div class="cover">
<h1>${REPORT_NAME}</h1>
<p class="sub">What health inspectors found at ${n0(n)} American restaurants and food stores</p>
<p class="when">Published by DineScores<br>Inspections from ${esc(dates)}<br>Last updated ${updated}, with the reports received by then${through < `${d.year}-12-31` ? `. The full year follows in January ${d.year + 1}.` : ''}</p>
<div class="strip" role="img" aria-label="Grades: ${['A', 'B', 'C', 'F'].map(g => `${g} ${pct(us.grades[g] / n)}`).join(', ')}">${['A', 'B', 'C', 'F'].map(g => `<i class="g-${g}" style="flex:${us.grades[g]} 0 0"></i>`).join('')}</div>
</div>
<div class="rep"><div class="toc toc-wide"><nav aria-label="Contents"><strong>Contents</strong>${links}</nav></div>
<div class="text"><details class="toc"><summary>Contents</summary><nav aria-label="Contents">${links}</nav></details>
<h2 id="summary">Summary</h2>
<p>About 1 in 6 Americans, or 48 million people, get sick from food each year, and 3,000 die, the CDC estimates.<sup><a href="#ref-1">1</a>, <a href="#ref-2">2</a></sup> That counts all the food Americans eat, at home and out, not only restaurant meals. For restaurants and food stores, inspections are how the public can see who is guarding against it.</p>
<p>DineScores collects the health inspections that state, county and city departments publish, and has records for ${onFile}. This report covers the ${n0(n)} restaurants and food stores that had a full inspection in ${d.year} and whose department publishes what it found. It sorts their ${million} million findings by the problem behind them.</p>
<p>There is no national restaurant grade. Each health department scores in its own way: some take points off 100, some add them up, and some only say pass or fail. DineScores puts them all on one scale from 0 to 100, so a kitchen in one city can be read beside one in another. How serious a finding is follows the three tiers of the FDA Food Code,<sup><a href="#ref-3">3</a></sup> the model rules that nearly every state has adopted in some edition.<sup><a href="#ref-4">4</a></sup> The points and the letter grades are our own, because the FDA sets none. Departments still differ in how strict they are, so chains are compared only with other kitchens under the same departments.</p>
<p>Most kitchens do well. The biggest opportunity to make eating out safer is an old one: keeping cold food cold.</p>
<ul class="keys">
<li><b>${pct(us.grades.A / n, 0)}</b><span><strong>Most kitchens are graded A.</strong><span>${pct(low / n, 0)} are graded C or F, and ${pct(us.none_cited / n, 0)} had nothing cited at all.</span></span></li>
<li><b>${pct(hold.share, 0)}</b><span><strong>Food temperature is the leading problem.</strong><span>About one kitchen in ${oneIn(hold.share)} was cited for cold food not kept cold or hot food not kept hot.</span></span></li>
<li><b>${pct(wash.share, 0)}</b><span><strong>Poor handwashing is seldom written up.</strong><span>FDA specialists found it at 62% of grocery store delis in 2019 to 2022.<sup><a href="#ref-5">5</a></sup> In their latest restaurant study, from 2017 and 2018, it was 59% of fast-food and 74% of full-service restaurants.<sup><a href="#ref-6">6</a></sup></span></span></li>
<li><b>${pct(chains.checks.low.share, 0)}</b><span><strong>Few chain restaurants are graded C or F.</strong><span>It is ${pct(chains.checks.low.expected, 0)} at other kitchens under the same departments. Chains are cited more often for upkeep.</span></span></li>
<li><b>${pct(us.rodents_or_roaches / n, 0)}</b><span><strong>Rats, mice and roaches are uncommon, but the gaps that let them in are ${timesAsMany(gaps.cited / us.rodents_or_roaches)} as common.</strong><span>Open doors, gaps and torn screens were cited at ${pct(gaps.share)} of kitchens, against ${pct(us.rodents_or_roaches / n)} for the pests.</span></span></li>
</ul>
<h2 id="grades">Most kitchens do well</h2>
<p>Where a department publishes its own score, DineScores starts from it. Where it does not, the score is 100 less the points for each finding. A score of 90 or more is an A, 80 to 89 a B, 70 to 79 a C, and anything lower an F. Live pests, sewage or a closure make it an F whatever the score. <a href="/about/">How grades work</a> has the full rules.</p>
<p>On that scale ${pct(us.grades.A / n, 0)} of kitchens are graded A. A good grade does not mean a clean sheet. ${pct(us.serious_any / n, 0)} of kitchens had at least one serious finding, the kind that can directly make someone sick, and ${pct(us.none_cited / n, 0)} had nothing cited at all.</p>
${exhibit('Table', 'Kitchens by grade', '', grades)}
<h2 id="opportunity">The biggest opportunity is food temperature</h2>
<p>About one kitchen in ${oneIn(hold.share)} (${pct(hold.share)}, or ${n0(hold.cited)}) was cited for cold food that was not kept cold or hot food that was not kept hot. At ${pct(hold.serious / hold.cited, 0)} of them the finding was serious. Weighed by how often it is found and how serious it is, it matters more than any other problem.</p>
<p>It is mostly a cooler problem. Where the inspector's words say which, cold food was cited at ${n0(hold.cold)} kitchens and hot food at ${n0(hold.hot)}.</p>
<p>Temperature findings also go with low grades: ${pct(hold.low_share, 0)} of kitchens graded C or F had one, against ${pct(hold.a_share, 0)} of kitchens graded A. Part of that is built in, since a serious finding lowers the grade.</p>
<p>The problem is national. It leads in ${d.state_first.holding_temps} of the ${places} places we could compare (${where}) and is in the top three in ${hold.states_top3}.</p>
<h2 id="problems">The ten leading problems</h2>
<p>These ten carry the most weight, which combines how often a problem is found with how serious the findings are. They are listed by the share of kitchens with a serious finding.${outside ? ` The most serious problem outside the ten is ${esc(PROBLEMS[outside.problem].label).toLowerCase()}, at ${pct(outside.serious / n)}.` : ''}</p>
${exhibit('Figure', 'Food temperature has the most serious findings', 'Share of kitchens cited for each problem, in order of serious findings', bars)}
<h3>What to fix first</h3>
<p>For an operator with limited time, the first five problems on that list are the place to start.</p>
${exhibit('Table', 'The five leading problems and what fixes them', '', fixes, { src: '' })}
<h2 id="missed">What inspections miss</h2>
<p>An inspector sees a short slice of a kitchen's week. Two of the most important risks seldom show up in that time.</p>
<p>The first is handwashing. ${pct(wash.share)} of kitchens were cited for staff not washing their hands. The FDA sends its own specialists to watch, and they see far more. In its newest study, released in September 2026, they found handwashing done wrong at 62% of 438 grocery store delis visited from 2019 to 2022.<sup><a href="#ref-5">5</a></sup> Its latest restaurant study, of 851 restaurants in 2017 and 2018, found the same at 59% of fast-food and 74% of full-service restaurants.<sup><a href="#ref-6">6</a></sup> A clean report says little about handwashing.</p>
${exhibit('Figure', 'Handwashing problems are far more common than citations suggest', 'Share of kitchens where handwashing was not done properly', hands, { src: `<span class="src">Sources: DineScores analysis of public inspection records; FDA.<sup>5, 6</sup> They were measured differently: the FDA studies were set up to observe risks such as handwashing. The deli and restaurant studies were separate, and the FDA advises against comparing one with the other.</span>` })}
<p>The second is staff working while sick. ${pct(ill.share)} of kitchens were cited over staff illness, and most of the findings we checked were about paperwork: no written sick-worker policy or no plan for cleaning up vomit. Yet the CDC found that a sick or infectious worker played a part in about 40% of the outbreaks at restaurants and other food businesses from 2017 to 2019 where investigators could tell what went wrong.<sup><a href="#ref-7">7</a></sup></p>
<p>Both FDA studies found temperature to be the most common risk, so on that point they agree with ordinary inspections.</p>
<h2 id="pests">Pests are uncommon, but the gaps that let them in are not</h2>
<p>Inspectors cited rats, mice, roaches or their droppings at ${pct(us.rodents_or_roaches / n)} of kitchens, about one in ${n0(Math.round(n / us.rodents_or_roaches))}. ${upper(timesAsMany(gaps.cited / us.rodents_or_roaches))} as many (${pct(gaps.share)}) were cited for the open doors, gaps and torn screens that let pests in, which cost little to fix.</p>
<h2 id="chains">Chains grade better but fall behind on upkeep</h2>
<p>${pct(chains.checks.low.share)} of restaurant chain kitchens are graded C or F. At kitchens outside the chains we track, inspected by the same departments, it is ${pct(chains.checks.low.expected)}. Chains are also cited less often for food temperatures and for paperwork. The exception is upkeep: they are cited for floors, grease, leaks and worn equipment ${times(chains.checks.maintenance.ratio)} times as often.</p>
${exhibit('Figure', 'Upkeep is the one area where chains are cited more', `Share of kitchens cited, by area. ${n0(chains.inspections)} restaurant chain kitchens, and what the same departments cite at other kitchens`, dots)}
<p>A chain's short menu is easier to keep safe than a full-service kitchen's, so this does not show that independent restaurants are careless. "Other kitchens" are places whose name matches no chain on our list: mostly independents, with some small chains and food stores.</p>
<h2 id="named">How ${named.length} restaurant chains compare</h2>
<p>The ${named.length} chains below had at least 500 recent inspections each. Health departments differ widely in how much they write up, so each chain is compared with every other kitchen inspected by the same departments. A difference is shown only when it passes all four of these tests:</p>
<ol class="tests">
<li>It is too large to be chance, allowing for the ${d.chains.comparisons} comparisons made here.</li>
<li>It is at least a quarter more often, or a fifth less often.</li>
<li>It holds against the other restaurant chains too, not just against all kitchens.</li>
<li>It holds with any one health department left out.</li>
</ol>
<p>${lowMore.length ? `${esc(list(lowMore.map(c => c.name)))} had C or F grades more often than other kitchens.` : 'No chain had C or F grades more often than other kitchens by enough to pass.'} ${lowFewer.length ? `${numberWord(lowFewer.length)} had them clearly less often: ${esc(list(lowFewer.map(c => c.name)))}.` : ''} ${cooler.length ? `Food temperatures were cited less often at ${cooler.length} chains.` : ''}</p>
${exhibit('Table', 'How often each chain is cited, compared with other kitchens', 'Green means a chain is cited less often than other kitchens under the same departments, red means more often, and a stronger color means a bigger gap. 0.5 is half as often; 1.5 is one and a half times as often', matrix, { long: true })}
${over.length ? exhibit('Table', 'Where a chain was cited more often', 'Every difference in this direction that passed the four tests', overTable) : ''}
<p>${same.length ? `For ${same.length} chains no column shows a clear difference. That does not mean nothing was found there, only that they were cited about as often as others or differed too little to be sure. ` : ''}Company-run and franchised locations are counted together.</p>
<h2 id="states">State by state</h2>
<p>Each state is colored by its leading problem, the one that carries the most weight there. The color does not say how common the problem is, and the states are not compared with each other: departments follow different codes, visit on different schedules and write up different things, so a higher number can mean a stricter department.${missing.length ? ` ${esc(list(missing))} had too few inspections with findings to include.` : ''}</p>
${exhibit('Figure', stateHead, 'The leading problem in each state, with the number of places in parentheses', stateMap)}
<details class="all"><summary>Every state in a table</summary>${exhibit('Table', 'The three leading problems in each state', 'In order of weight, with the share of kitchens cited', states, { long: true })}</details>
<h2 id="method">Method and limits</h2>
<h3>Which kitchens are counted</h3>
<p>Each kitchen counts once, by its latest full inspection from January 1 to December 31, ${d.year}, and by the grade it had then. The records come from ${n0(us.departments)} state, county and city health departments and other agencies.</p>
${exhibit('Table', 'From kitchens on file to kitchens in this report', '', counted, { src: '' })}
<h3>Late reports</h3>
<p>Departments post their reports days, and sometimes months, after a visit. We count ${d.year} again every week and add the inspections that arrived late, so these numbers can still move a little. This version was updated ${updated}.</p>
<h3>How findings are sorted</h3>
<p>Software sorts each finding by its wording into one of ${Object.keys(PROBLEMS).length} problems. We checked about 650 of them one at a time, and roughly 85 to 90 in 100 were sorted right. ${pct(us.unsorted / us.findings)} fit no problem and are counted as other.</p>
<h3>Terms</h3>
<dl>
<dt>Serious finding</dt><dd>The kind of finding that can directly make someone sick, which the FDA Food Code calls a priority item.</dd>
<dt>Weight</dt><dd>5 points for a serious finding, 2 for a moderate one and 1 for a minor one, with at most 10 for one problem at one kitchen. These are the points DineScores grades use.</dd>
<dt>Chain</dt><dd>A kitchen whose name matches one on our list. A location filed under its owner's company name is missed.</dd>
</dl>
<h3>What these numbers cannot tell you</h3>
<p>They count what inspectors wrote down, not how many people got sick. They cover one year, so they show no trend. They are not a sample of every US kitchen, because places whose departments publish nothing online are missing. And they show that a chain or a grade goes with a problem, not why.</p>
<h3>Independence</h3>
<p>DineScores is not affiliated with any health department, and no restaurant pays to be listed, graded or left out.</p>
<h2 id="cite">Citation and data</h2>
<p>These numbers are free to quote and republish with a link to this page.</p>
<p class="quote">DineScores, "${REPORT_NAME}," updated ${updated}, ${SITE.replace('https://', '')}${REPORT_PATH}</p>
<div class="dl">${[['problems.csv', 'Problems (CSV)'], ['chains.csv', 'Chains (CSV)'], ['states.csv', 'States (CSV)']].map(([f, t]) => `<a class="btn-2" href="${REPORT_PATH}${f}" download${evAttrs('report_download', { file: f })}>${t}</a>`).join('')}<button type="button" class="btn-2" onclick="print()">Print or save as PDF</button></div>
<h3>Questions and corrections</h3>
<p>Reporters can ask for a state, a city or a chain that is not here. A company that sees a mistake can tell us: we check it against the official record and correct this page. Use the <a href="/contact/">contact page</a> or write to contact@dinescores.com. To look up one restaurant, <a href="/">open the map</a> or <a href="/inspections/">browse by city</a>.</p>
<h3>References</h3>
<ol class="refs">
<li id="ref-1">Centers for Disease Control and Prevention. <a href="${CDC_BURDEN}">Burden of Foodborne Illness: Findings</a>. 2011 estimates, the CDC's only total for all causes (archived page).</li>
<li id="ref-2">Centers for Disease Control and Prevention. <a href="${CDC_FACTS}">Facts About Food Poisoning</a>. November 2025.</li>
<li id="ref-3">US Food and Drug Administration. <a href="${FOOD_CODE}">Food Code 2026</a>, definitions of priority, priority foundation and core items. September 2026.</li>
<li id="ref-4">US Food and Drug Administration. <a href="${ADOPTION}">Food Code Adoption Status Annual Report 2025</a>. September 2026.</li>
<li id="ref-5">US Food and Drug Administration. <a href="${FDA_DELIS}">FDA Report on the Occurrence of Foodborne Illness Risk Factors in Retail Food Store Delis, 2019&ndash;2022</a>. August 2026.</li>
<li id="ref-6">US Food and Drug Administration. <a href="${FDA_RESTAURANTS}">FDA Report on the Occurrence of Foodborne Illness Risk Factors in Fast-Food and Full-Service Restaurants, 2017&ndash;2018</a>. 2023.</li>
<li id="ref-7">Centers for Disease Control and Prevention. <a href="${CDC_OUTBREAKS}">Foodborne Illness Outbreaks at Retail Food Establishments, 2017&ndash;2019</a>. MMWR Surveillance Summaries 72(6), June 2, 2023.</li>
</ol>
</div></div>`;
  const url = SITE + REPORT_PATH;
  const org = { '@type': 'Organization', name: 'DineScores', url: `${SITE}/` };
  return renderPage({
    title, description, path: REPORT_PATH, body,
    structured: [
      // the trail for search engines; on the page the cover takes its place
      {
        '@context': 'https://schema.org', '@type': 'BreadcrumbList',
        itemListElement: [['Home', `${SITE}/`], [REPORT_NAME, url]].map(([name, item], i) => ({ '@type': 'ListItem', position: i + 1, name, item })),
      },
      { '@context': 'https://schema.org', '@type': 'Report', headline: REPORT_NAME, description, url, datePublished: REPORT_PUBLISHED, dateModified: d.as_of, author: org, publisher: org },
      {
        '@context': 'https://schema.org', '@type': 'Dataset', name: `DineScores ${REPORT_NAME}: findings by problem, chain and state`, description, url,
        creator: org, isAccessibleForFree: true, license: `${SITE}/developers/#terms`, temporalCoverage: `${d.year}-01-01/${through}`,
        distribution: ['problems', 'chains', 'states'].map(f => ({ '@type': 'DataDownload', encodingFormat: 'text/csv', contentUrl: `${url}${f}.csv` })),
      },
    ],
  });
}

/** 2.76 as 'nearly three times', 3.05 as 'about three times', 2.4 as 'more than twice'. */
export function timesAsMany(v) {
  const word = w => (w === 2 ? 'twice' : `${numberWord(w).toLowerCase()} times`);
  const low = Math.floor(v);
  if (v - low <= 0.05) return `about ${word(low)}`;
  if (low + 1 - v <= 0.05) return `about ${word(low + 1)}`;
  return low + 1 - v <= 0.3 ? `nearly ${word(low + 1)}` : `more than ${word(low)}`;
}

function numberWord(v) {
  return ['Zero', 'One', 'Two', 'Three', 'Four', 'Five', 'Six', 'Seven', 'Eight', 'Nine', 'Ten'][v] || String(v);
}

const csv = rows => `${rows.map(r => r.map(v => (v == null ? '' : /[",\n]/.test(String(v)) ? `"${String(v).replace(/"/g, '""')}"` : v)).join(',')).join('\n')}\n`;

/** The page's tables as files: { 'problems.csv': text, ... }. */
export function reportCsvs(d) {
  const n = d.kitchens;
  const areas = Object.keys(AREAS);
  const SAYS = { more: 'more often', fewer: 'less often' };
  return {
    'problems.csv': csv([
      ['problem', 'area', 'kitchens_cited', 'share_of_kitchens', 'kitchens_with_a_serious_finding', 'share_of_weight', 'share_of_C_and_F_kitchens', 'share_of_A_kitchens', 'what_fixes_it'],
      ...d.us.problems.map(p => [PROBLEMS[p.problem].label, AREAS[PROBLEMS[p.problem].area].label, p.cited, (p.cited / n).toFixed(4), p.serious, p.points_share, p.low_share, p.a_share, PROBLEMS[p.problem].fix]),
    ]),
    'chains.csv': csv([
      ['chain', 'kitchens', 'departments', 'measure', 'share', 'share_expected_at_other_kitchens_same_departments', 'times_as_often', 'times_as_often_as_other_chains', 'passes_every_test'],
      ...d.chains.list.flatMap(c => ['low', ...areas].filter(k => c.checks[k]).map(k => {
        const v = c.checks[k];
        return [c.name, c.inspections, c.departments, k === 'low' ? 'Graded C or F' : AREAS[k].label, v.share, v.expected, v.ratio, v.against_chains, SAYS[v.says] || 'no'];
      })),
    ]),
    'states.csv': csv([
      ['state', 'kitchens', 'first_problem', 'share', 'second_problem', 'share', 'third_problem', 'share'],
      ...d.states.map(s => [s.state, s.kitchens, ...s.top.flatMap(([c, v]) => [PROBLEMS[c].label, v])]),
    ]),
  };
}
