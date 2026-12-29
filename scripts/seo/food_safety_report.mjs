/**
 * /reports/food-safety-2026/: what inspectors found nationwide, as a page
 * reporters and searchers can quote, with its tables as CSV files.
 *
 * Every number comes from data/reports/food-safety-2026.json, counted once by
 * scripts/food_safety_report.py and committed, so a quoted number never moves.
 * The sentences read their numbers from it too: a recount needs no rewriting.
 * Words follow the brand book: "finding" and "cited for", "grade", no ranking
 * of chains or states (chains are listed by name, states by name).
 */
import { SITE, esc, evAttrs, formatDate, gradeBadge, renderPage, stateName, STATE_NAMES } from '../../functions/_lib/seo.js';
import { AREAS, PROBLEMS } from '../../functions/_lib/insight_problems.js';
import { GRADE_LABELS } from '../../src/gradeLabels.js';

export const REPORT_PATH = '/reports/food-safety-2026/';
// The day the page went public, and its sitemap date.
export const REPORT_PUBLISHED = '2026-12-29';

const FDA = 'https://www.fda.gov/media/169390/download';
const CDC_OUTBREAKS = 'https://www.cdc.gov/mmwr/volumes/72/ss/ss7206a1.htm';
const CDC_FACTS = 'https://www.cdc.gov/food-safety/data-research/facts-stats/index.html';

// Two or three words for a table cell; the full wording is PROBLEMS[code].label.
const SHORT = {
  holding_temps: 'Holding temperatures', sanitizing: 'Sanitizer and dishwashing', food_contact_surfaces: 'Dirty food-contact surfaces',
  hand_sinks: 'Hand sinks', food_protection: 'Unprotected food', equipment_repair: 'Broken or worn equipment',
  nonfood_surfaces: 'Grease and buildup', utensil_storage: 'Utensil storage', floors_walls: 'Floors, walls and ceilings',
  plumbing: 'Leaks and plumbing', certified_manager: 'No certified manager', date_marking: 'Date labels',
};
const short = code => SHORT[code] || PROBLEMS[code].label;
const AREA_WORDS = {
  temperature: 'food temperatures', contamination: 'clean surfaces and food protection', hygiene: 'handwashing and staff hygiene',
  pests: 'pests and the gaps that let them in', maintenance: 'building and equipment upkeep', records: 'training, labels and paperwork',
};
const MOSTLY = {
  hand_sinks: 'hand sinks', employee_practices: 'staff drinks, jewelry and belongings', pest_entry: 'door gaps', flies: 'flies',
  floors_walls: 'floors and walls', nonfood_surfaces: 'grease and buildup', equipment_repair: 'worn equipment', plumbing: 'plumbing',
  certified_manager: 'no certified manager', labeling: 'unlabeled food', permits_signs: 'permits and signs', staff_training: 'food handler cards',
  food_protection: 'uncovered or badly stored food', sanitizing: 'sanitizer', food_contact_surfaces: 'dirty food-contact surfaces', utensil_storage: 'utensil storage',
  employee_illness: 'no sick-worker policy', other_pests: 'other signs of pests', procedures: 'written procedures',
};

const n0 = v => Number(v).toLocaleString('en-US');
const pct = (v, d = 1) => `${(100 * v).toFixed(d)}%`;
const times = r => r.toFixed(1);
const list = a => (a.length < 2 ? a.join('') : `${a.slice(0, -1).join(', ')} and ${a[a.length - 1]}`);
const oneIn = v => ['', 'one', 'two', 'three', 'four', 'five', 'six', 'seven', 'eight', 'nine', 'ten'][Math.round(1 / v)] || String(Math.round(1 / v));
const upper = s => s.charAt(0).toUpperCase() + s.slice(1);
const roundTo = (v, step) => n0(Math.round(v / step) * step);

const CSS = `<style>
.rep h2{margin-top:40px}.rep p,.rep li{max-width:720px}.dek{font-size:18px;line-height:28px}
.tiles{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:12px;margin:20px 0}
.tile{background:var(--card);border:1px solid var(--line);border-radius:16px;padding:14px 16px}.tile b{display:block;font-family:"Bricolage Grotesque Variable","Inter Variable",system-ui,sans-serif;font-size:32px;line-height:36px;font-weight:800;letter-spacing:-.02em}.tile span{display:block;margin-top:4px;font-size:14px;line-height:20px;color:var(--mut)}
.fig{background:var(--card);border:1px solid var(--line);border-radius:16px;padding:16px;margin:16px 0}.fig h3{font-size:16px;line-height:24px;margin:0 0 2px}.fig .mut{font-size:14px;line-height:20px;margin:0 0 12px}
.key{display:flex;flex-wrap:wrap;gap:4px 16px;font-size:14px;line-height:20px;margin:0 0 12px;padding:0;list-style:none}.key li{display:inline-flex;align-items:center;gap:6px}.key i{width:12px;height:12px;border-radius:3px;flex:none}
.mix{display:flex;gap:2px;height:28px}.mix i{display:block;border-radius:4px;min-width:4px}.mixk{display:grid;grid-template-columns:repeat(auto-fit,minmax(130px,1fr));gap:8px 16px;list-style:none;margin:12px 0 0;padding:0;font-size:14px;line-height:20px}.mixk li{display:flex;gap:8px;align-items:center}
.bars{display:grid;gap:12px;list-style:none;margin:0;padding:0}.bars li{max-width:none;display:grid;grid-template-columns:minmax(0,1fr) auto;gap:2px 12px;font-size:14px;line-height:20px}.bars .v{font-weight:700;font-variant-numeric:tabular-nums;text-align:right}.bars .v small{font-size:12px;font-weight:400;color:var(--mut)}
.track{grid-column:1/-1;display:flex;gap:2px;height:12px}.track i{display:block;height:12px;border-radius:0 4px 4px 0}.track i:not(:last-child){border-radius:0}
.i-any{background:var(--ink-muted)}.i-serious{background:var(--grade-f)}.i-chain{background:var(--ink)}.i-other{background:color-mix(in srgb,var(--ink) 32%,var(--surface))}
.pair{grid-column:1/-1;display:grid;gap:2px}.pair span{display:grid;grid-template-columns:minmax(0,1fr) 48px;align-items:center;gap:8px;font-size:12px;line-height:16px;font-variant-numeric:tabular-nums}.pair i{display:block;height:10px;border-radius:0 4px 4px 0}
ol.first{padding-left:22px}ol.first li{margin:12px 0}ol.first span{display:block;color:var(--mut)}
.scroll{overflow-x:auto}.num{font-variant-numeric:tabular-nums;white-space:nowrap}td ul{margin:0;padding:0;list-style:none}td li+li{margin-top:4px}td small{color:var(--mut);font-size:12px}
.dl{display:flex;flex-wrap:wrap;gap:8px;margin:12px 0}.quote{background:var(--card);border:1px solid var(--line);border-radius:16px;padding:12px 16px;overflow-wrap:anywhere}
details.more-t>summary{cursor:pointer;min-height:44px;display:flex;align-items:center;font-weight:700;text-decoration:underline;text-underline-offset:3px}
@media(max-width:640px){table.ch,table.ch tbody,table.ch tr,table.ch td{display:block}table.ch thead{position:absolute;width:1px;height:1px;overflow:hidden;clip-path:inset(50%)}table.ch tr{padding:12px 0;border-bottom:1px solid var(--line)}table.ch td{border:0;padding:2px 0}table.ch td[data-l]::before{content:attr(data-l);display:block;font-size:12px;color:var(--mut);margin-top:4px}table.ch td.none{display:none}}
</style>`;

/** The differences a chain's row prints: [{area, ratio, share, mostly}]. */
export function chainSays(row, says) {
  return Object.keys(AREAS).filter(a => row.checks[a] && row.checks[a].says === says)
    .map(a => ({ area: a, ...row.checks[a] }))
    .sort((x, y) => (says === 'more' ? y.ratio - x.ratio : x.ratio - y.ratio));
}

function chainRow(row) {
  const low = row.checks.low;
  const more = chainSays(row, 'more');
  const fewer = chainSays(row, 'fewer');
  const cell = (label, items) => `<td data-l="${label}"${items.length ? '' : ' class="none"'}>${items.length ? `<ul>${items.join('')}</ul>` : '&nbsp;'}</td>`;
  const lowItem = low && low.says === 'fewer' ? [`<li>C or F grades <span class="num">(${times(low.ratio)} times)</span></li>`] : [];
  const lowMore = low && low.says === 'more' ? [`<li>C or F grades <span class="num">(${times(low.ratio)} times)</span></li>`] : [];
  return `<tr><td><strong>${esc(row.name)}</strong><br><small class="num">${n0(row.inspections)} kitchens</small></td>`
    + cell('More often than other kitchens', [...lowMore, ...more.map(m => `<li>${esc(upper(AREA_WORDS[m.area]))} <span class="num">(${times(m.ratio)} times)</span><br><small>mostly ${esc((m.mostly || []).map(([c]) => MOSTLY[c] || PROBLEMS[c].label.toLowerCase()).join('; '))}</small></li>`)])
    + cell('Less often than other kitchens', [...lowItem, ...fewer.map(m => `<li>${esc(upper(AREA_WORDS[m.area]))} <span class="num">(${times(m.ratio)} times)</span></li>`)])
    + '</tr>';
}

const problem = (d, code) => d.us.problems.find(p => p.problem === code);

export function reportPage(d) {
  const us = d.us;
  const n = d.kitchens;
  const low = us.grades.C + us.grades.F;
  const hold = problem(d, 'holding_temps');
  const wash = problem(d, 'handwashing');
  const ill = problem(d, 'employee_illness');
  const top = us.problems.slice(0, 10);
  const max = Math.max(...top.map(p => p.share));
  const chains = d.kinds.list.find(k => k.kind === 'restaurant');
  const named = d.chains.list;
  const lowMore = named.filter(c => c.checks.low?.says === 'more');
  const lowFewer = named.filter(c => c.checks.low?.says === 'fewer');
  const differs = c => Object.values(c.checks).some(v => v.says);
  const same = named.filter(c => !differs(c));
  const upkeep = named.filter(c => c.checks.maintenance?.says === 'more');
  const paper = named.filter(c => c.checks.records?.says === 'more');
  const cooler = named.filter(c => c.checks.temperature?.says === 'fewer');
  const places = d.states.length;
  const hasDc = d.states.some(s => s.state === 'DC');
  const where = hasDc ? `${places - 1} states and Washington, DC` : `${places} states`;
  const missing = Object.keys(STATE_NAMES).filter(s => s !== 'DC' && !d.states.some(x => x.state === s)).map(stateName);
  const dates = `${formatDate(us.from)} to ${formatDate(us.to)}`;
  const million = (us.findings / 1e6).toFixed(1);
  const about = roundTo(n, 1000);
  const title = `Food safety report 2026: what inspectors found at ${about} US kitchens | DineScores`;
  const description = `The latest health inspection of ${about} US restaurants and food stores: the most common violations, what to fix first, and how 40 chains compare.`.replace('40 chains', `${named.length} chains`);
  const areaRow = a => {
    const c = chains.checks[a];
    return `<li><span>${esc(AREAS[a].label)}</span><span></span><span class="pair"><span><i class="i-chain" style="width:${(100 * c.share / 0.55).toFixed(1)}%"></i>${pct(c.share)}</span><span><i class="i-other" style="width:${(100 * c.expected / 0.55).toFixed(1)}%"></i>${pct(c.expected)}</span></span></li>`;
  };
  const body = `${CSS}<div class="rep">
<h1>What health inspectors found in America's kitchens in 2026</h1>
<p class="mut">By DineScores. Published ${esc(formatDate(REPORT_PUBLISHED))}. Inspections from ${esc(dates)}.</p>
<p class="dek">DineScores read the latest health inspection of ${n0(n)} restaurants and food stores and sorted ${million} million findings by the problem behind them. Most kitchens do well. The biggest opportunity to make eating out safer is an old one: keeping cold food cold.</p>
<div class="tiles">
<div class="tile"><b>${pct(us.grades.A / n, 0)}</b><span>of kitchens are graded A</span></div>
<div class="tile"><b>${pct(low / n, 0)}</b><span>are graded C or F</span></div>
<div class="tile"><b>${pct(us.serious_any / n, 0)}</b><span>had at least one serious finding</span></div>
<div class="tile"><b>${pct(us.none_cited / n, 0)}</b><span>had nothing cited at all</span></div>
</div>
<h2 id="grades">Most kitchens do well</h2>
<figure class="fig" style="margin-inline:0"><h3>Grades of ${n0(n)} kitchens</h3><p class="mut">DineScores grades, which put every department's inspections on one scale. <a href="/about/">How grades work</a>.</p>
<div class="mix" role="img" aria-label="${['A', 'B', 'C', 'F'].map(g => `${g} ${pct(us.grades[g] / n)}`).join(', ')}">${['A', 'B', 'C', 'F'].map(g => `<i class="g-${g}" style="flex:${us.grades[g]} 0 0"></i>`).join('')}</div>
<ul class="mixk">${['A', 'B', 'C', 'F'].map(g => `<li>${gradeBadge(g)}<span><strong>${GRADE_LABELS[g]}</strong> ${pct(us.grades[g] / n)}<br>${n0(us.grades[g])}</span></li>`).join('')}</ul></figure>
<h2 id="opportunity">The biggest opportunity: food temperatures</h2>
<p>About one kitchen in ${oneIn(hold.share)} (${pct(hold.share)}, or ${n0(hold.cited)}) was cited for cold food that was not kept cold or hot food that was not kept hot. At ${pct(hold.serious / hold.cited, 0)} of them the finding was serious. Weighed by how often it is found and how serious it is, it matters more than any other problem.</p>
<ul>
<li><strong>It is mostly the cooler.</strong> Where the inspector's words say which, cold food was cited at ${n0(hold.cold)} kitchens and hot food at ${n0(hold.hot)}.</li>
<li><strong>It goes with low grades.</strong> ${pct(hold.low_share, 0)} of kitchens graded C or F were cited for it, against ${pct(hold.a_share, 0)} of kitchens graded A. Part of that is built in, since a serious finding lowers the grade.</li>
<li><strong>It is nearly everywhere.</strong> It is the leading problem in ${d.state_first.holding_temps} of the ${places} places we could compare (${where}), and in the top three in ${hold.states_top3}.</li>
</ul>
<p>What fixes it: ${esc(PROBLEMS.holding_temps.fix.charAt(0).toLowerCase() + PROBLEMS.holding_temps.fix.slice(1))}</p>
<h2 id="problems">The ten problems that matter most</h2>
<figure class="fig" style="margin-inline:0"><h3>Share of kitchens cited for each problem</h3><p class="mut">In order of weight: how often a problem is found and how serious the findings are, so a rarer but riskier problem can come first.</p>
<ul class="key"><li><i class="i-serious"></i>Kitchens with a serious finding</li><li><i class="i-any"></i>Kitchens with lesser findings only</li></ul>
<ol class="bars">${top.map(p => `<li><span>${esc(PROBLEMS[p.problem].label)}</span><span class="v">${pct(p.share)} <small>(${pct(p.serious / n)} serious)</small></span><span class="track"><i class="i-serious" style="width:${(100 * p.serious / n / max).toFixed(1)}%"></i><i class="i-any" style="width:${(100 * (p.cited - p.serious) / n / max).toFixed(1)}%"></i></span></li>`).join('')}</ol></figure>
<h3>What to fix first</h3>
<ol class="first">${top.slice(0, 5).map(p => `<li><strong>${esc(PROBLEMS[p.problem].label)}</strong><span>${esc(PROBLEMS[p.problem].fix)}</span></li>`).join('')}</ol>
<h2 id="missed">What an inspection rarely catches</h2>
<p><strong>Handwashing.</strong> Only ${pct(wash.share)} of kitchens were cited for staff not washing their hands. When the <a href="${FDA}">FDA sent its own specialists</a> to 851 restaurants in 2017 and 2018, it found handwashing done wrong at 59% of fast-food and 74% of full-service restaurants. An inspector sees a short slice of a kitchen's week, so a clean report says little about handwashing.</p>
<p><strong>Sick workers.</strong> ${pct(ill.share)} of kitchens were cited over staff illness, and most of the findings we checked were about paperwork: no written sick-worker policy or no plan for cleaning up vomit. Yet the <a href="${CDC_OUTBREAKS}">CDC found</a> that a sick or infectious worker played a part in about 40% of the outbreaks at restaurants and other food businesses from 2017 to 2019 where investigators could tell what went wrong.</p>
<p>The same FDA study also found temperatures to be the most common risk, so on that point ordinary inspections and a dedicated study agree. The <a href="${CDC_FACTS}">CDC estimates</a> that 48 million Americans get sick from food each year and 3,000 die.</p>
<h2 id="pests">Pests are rare, and the gaps that let them in are not</h2>
<p>Inspectors cited rats, mice, roaches or their droppings at ${pct(us.rodents_or_roaches / n)} of kitchens, about one in ${n0(Math.round(n / us.rodents_or_roaches))}. More than twice as many (${pct(problem(d, 'pest_entry').share)}) were cited for the open doors, gaps and torn screens that let pests in, which cost little to fix.</p>
<h2 id="chains">Chains grade better, and wear out more</h2>
<p>${pct(chains.checks.low.share)} of restaurant chain kitchens are graded C or F. At kitchens outside the chains we track, inspected by the same departments, it is ${pct(chains.checks.low.expected)}. Chains are also cited less often for food temperatures and for paperwork. The exception is upkeep: they are cited for floors, grease, leaks and worn equipment ${times(chains.checks.maintenance.ratio)} times as often.</p>
<figure class="fig" style="margin-inline:0"><h3>Share of kitchens cited, by area</h3><p class="mut">${n0(chains.inspections)} restaurant chain kitchens, and what the same departments cite at other kitchens.</p>
<ul class="key"><li><i class="i-chain"></i>Restaurant chains</li><li><i class="i-other"></i>Other kitchens, same departments</li></ul>
<ul class="bars">${Object.keys(AREAS).map(areaRow).join('')}</ul></figure>
<p>A chain's short menu is easier to keep safe than a full-service kitchen's, so this does not show that independent restaurants are careless. "Other kitchens" are places whose name matches no chain on our list: mostly independents, with some small chains and food stores.</p>
<h2 id="named">How ${named.length} restaurant chains compare</h2>
<p>These are the ${named.length} restaurant chains with at least 500 recent inspections, in alphabetical order. Each is compared with every other kitchen inspected by the same departments, because departments differ widely in how much they write up. A difference is listed only when it passes every one of these tests:</p>
<ul>
<li>it is too large to be chance, allowing for the ${d.chains.comparisons} comparisons made here</li>
<li>it is at least a quarter more often, or a fifth less often</li>
<li>it holds against the other restaurant chains too, not just against all kitchens</li>
<li>it holds with any one health department left out</li>
</ul>
<p>${lowMore.length ? `${esc(list(lowMore.map(c => c.name)))} had C or F grades more often than other kitchens.` : `<strong>No chain had C or F grades more often than other kitchens by enough to pass.</strong>`} ${lowFewer.length ? `${numberWord(lowFewer.length)} had them clearly less often: ${esc(list(lowFewer.map(c => c.name)))}.` : ''}</p>
<ul>
${cooler.length ? `<li><strong>Food temperatures:</strong> ${cooler.length} chains were cited less often, among them ${esc(list(cooler.slice().sort((a, b) => a.checks.temperature.ratio - b.checks.temperature.ratio).slice(0, 4).map(c => c.name)))}.</li>` : ''}
${upkeep.length ? `<li><strong>Upkeep:</strong> ${esc(list(upkeep.map(c => c.name)))} were cited more often than other kitchens and other chains.</li>` : ''}
${paper.length ? `<li><strong>Training, labels and paperwork:</strong> ${esc(list(paper.map(c => c.name)))} were cited more often.</li>` : ''}
${same.length ? `<li><strong>No clear difference:</strong> ${esc(list(same.map(c => c.name)))}. That does not mean nothing was found there, only that they were cited about as often as others or differed too little to be sure.</li>` : ''}
</ul>
<div class="card scroll"><table class="ch"><thead><tr><th>Chain</th><th>Cited more often for</th><th>Cited less often for</th></tr></thead><tbody>
${named.filter(differs).map(chainRow).join('\n')}
</tbody></table></div>
<p class="mut">"1.5 times" means the chain's kitchens were cited one and a half times as often as other kitchens under the same departments; "0.5 times" means half as often. Company-run and franchised locations are counted together.</p>
<h2 id="states">The leading problems in each state</h2>
<p>States are not ranked here. Departments follow different codes, visit on different schedules and write up different things, so a higher number can mean a stricter department.${missing.length ? ` ${esc(list(missing))} had too few inspections with findings to include.` : ''}</p>
<details class="more-t"><summary>See the top three problems in ${where}</summary>
<div class="card scroll"><table><thead><tr><th>State</th><th>Kitchens</th><th>Top three problems, by weight</th></tr></thead><tbody>
${d.states.map(s => [s, s.state === 'DC' ? 'Washington, DC' : stateName(s.state)]).sort((a, b) => a[1].localeCompare(b[1])).map(([s, name]) => `<tr><td>${esc(name)}</td><td class="num">${n0(s.kitchens)}</td><td>${s.top.map(([c, v]) => `${esc(short(c))} <small class="num">${pct(v, 0)}</small>`).join(', ')}</td></tr>`).join('\n')}
</tbody></table></div></details>
<h2 id="method">How we counted</h2>
<ul>
<li><strong>One visit a kitchen.</strong> Each place counts once, by its latest full inspection in the 12 months to ${esc(formatDate(d.as_of))}. Follow-up visits are left out, and so are schools, hospitals, child care and care homes.</li>
<li><strong>Official records only.</strong> The inspections come from ${n0(us.departments)} state, county and city health departments and other agencies that publish them. ${n0(d.left_out.departments)} more publish scores without findings, and their ${n0(d.left_out.kitchens)} kitchens are left out.</li>
<li><strong>Sorted by software.</strong> Each finding is sorted by its wording into one of ${Object.keys(PROBLEMS).length} problems. We checked about 650 of them one at a time: roughly 85 to 90 in 100 were sorted right. ${pct(us.unsorted / us.findings)} fit no problem and are counted as other.</li>
<li><strong>Serious</strong> means the kind of finding that can directly make someone sick, which the food code calls a priority item.</li>
<li><strong>Weight</strong> adds 5 points for a serious finding, 2 for a moderate one and 1 for a minor one, with at most 10 for one problem at one kitchen. These are the points DineScores grades use.</li>
<li><strong>Chains are matched by name</strong>, so a location filed under its owner's company name is missed.</li>
</ul>
<h3>What these numbers cannot tell you</h3>
<ul>
<li>They count what inspectors wrote down, not how many people got sick.</li>
<li>They cover one year, so they show no trend.</li>
<li>They are not a sample of every US kitchen: places whose departments publish nothing online are missing.</li>
<li>They show that a chain or a grade goes with a problem, not why.</li>
</ul>
<p>DineScores is independent. It is not affiliated with any health department, and no restaurant pays to be listed, graded or left out.</p>
<h2 id="cite">Use these numbers</h2>
<p>Free to quote and republish with a link to this page.</p>
<p class="quote">DineScores, "What health inspectors found in America's kitchens in 2026," ${esc(formatDate(REPORT_PUBLISHED))}, ${SITE.replace('https://', '')}${REPORT_PATH}</p>
<div class="dl">${[['problems.csv', 'Problems (CSV)'], ['chains.csv', 'Chains (CSV)'], ['states.csv', 'States (CSV)']].map(([f, t]) => `<a class="btn-2" href="${REPORT_PATH}${f}" download${evAttrs('report_download', { file: f })}>${t}</a>`).join('')}</div>
<p>Reporters can ask for a state, a city or a chain that is not here, and a company that sees a mistake can tell us: we check it against the official record and correct this page. Use the <a href="/contact/">contact page</a> or write to contact@dinescores.com. To look up one restaurant, <a href="/">open the map</a> or <a href="/inspections/">browse by city</a>.</p>
</div>`;
  const url = SITE + REPORT_PATH;
  const org = { '@type': 'Organization', name: 'DineScores', url: `${SITE}/` };
  return renderPage({
    title, description, path: REPORT_PATH, body,
    breadcrumbs: [{ name: 'Home', path: '/' }, { name: 'Food safety report 2026', path: REPORT_PATH }],
    structured: [
      { '@context': 'https://schema.org', '@type': 'Report', headline: "What health inspectors found in America's kitchens in 2026", description, url, datePublished: REPORT_PUBLISHED, author: org, publisher: org },
      {
        '@context': 'https://schema.org', '@type': 'Dataset', name: 'DineScores food safety report 2026: findings by problem, chain and state', description, url,
        creator: org, isAccessibleForFree: true, license: `${SITE}/developers/#terms`, temporalCoverage: `${us.from}/${us.to}`,
        distribution: ['problems', 'chains', 'states'].map(f => ({ '@type': 'DataDownload', encodingFormat: 'text/csv', contentUrl: `${url}${f}.csv` })),
      },
    ],
  });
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
