const { chromium } = require('playwright');
const fs = require('fs');
const OUT = process.argv[2];
const MCP = 'https://dinescores.com/mcp';
let rid = 1;
async function call(method, params) {
  const r = await fetch(MCP, { method: 'POST', headers: { 'Content-Type': 'application/json', Accept: 'application/json, text/event-stream' },
    body: JSON.stringify({ jsonrpc: '2.0', id: rid++, method, params }) });
  const j = await r.json();
  return j.result;
}
async function tool(name, args) {
  const res = await call('tools/call', { name, arguments: args });
  const txt = res.content.map(c => c.text).join('\n');
  try { return JSON.parse(txt); } catch { return txt; }
}
const css = `
body{margin:0;font-family:Inter,system-ui,sans-serif;background:#f6f7f9;color:#111827}
.wrap{width:1180px;margin:0 auto;padding:28px 40px}
h1{font-size:30px;margin:0 0 4px} .sub{color:#4b5563;margin:0 0 18px;font-size:17px}
.card{background:#fff;border:1px solid #e5e7eb;border-radius:14px;padding:18px 22px;margin:14px 0;box-shadow:0 1px 2px rgba(0,0,0,.04)}
.tag{display:inline-block;font-size:13px;font-weight:700;padding:3px 10px;border-radius:999px;margin-right:8px}
.pos{background:#ccfbf1;color:#0f766e}.neg{background:#fee2e2;color:#b91c1c}
.prompt{font-size:21px;font-weight:600;margin:8px 0}
.call{font-family:ui-monospace,Menlo,monospace;font-size:14px;background:#0f172a;color:#e2e8f0;border-radius:10px;padding:10px 14px;margin:8px 0;white-space:pre-wrap}
.k{color:#5eead4}
.res{font-size:16px;line-height:1.5}
.row{display:flex;gap:10px;align-items:center;padding:4px 0}
.g{width:30px;height:30px;border-radius:8px;color:#fff;font-weight:800;display:flex;align-items:center;justify-content:center}
.gA{background:#16a34a}.gB{background:#eab308;color:#111}.gC{background:#ea580c}.gF{background:#dc2626}
.muted{color:#6b7280;font-size:14px}
.sev{font-weight:700} .S{color:#dc2626}.M{color:#ea580c}.m{color:#6b7280}
.logo{display:flex;align-items:center;gap:14px}
`;
function gradeRow(r, extra='') {
  return `<div class="row"><div class="g g${r.grade}">${r.grade}</div><div><b>${r.name}</b>, ${r.address}, ${r.city} ${r.state} · score ${r.score} · inspected ${r.latest_inspection_date} by ${r.inspected_by}${extra}</div></div>`;
}
(async () => {
  const b = await chromium.launch();
  const ctx = await b.newContext({ viewport: { width: 1280, height: 720 }, recordVideo: { dir: OUT, size: { width: 1280, height: 720 } } });
  const p = await ctx.newPage();
  const icon = fs.readFileSync(process.argv[3]).toString('base64');
  await p.setContent(`<html><head><style>${css}</style></head><body><div class="wrap" id="w"></div></body></html>`);
  const show = async (html, wait = 2500) => { await p.evaluate(h => { const w = document.getElementById('w'); w.innerHTML = h; window.scrollTo(0,0); }, html); await p.waitForTimeout(wait); };
  const add = async (html, wait = 1800) => { await p.evaluate(h => { const w = document.getElementById('w'); w.insertAdjacentHTML('beforeend', h); window.scrollTo(0, document.body.scrollHeight); }, html); await p.waitForTimeout(wait); };
  const header = (n, kind, title) => `<div class="logo"><img src="data:image/png;base64,${icon}" width="44"><div><h1>DineScores walkthrough</h1><p class="sub">Test case ${n} of 8 · <span class="tag ${kind==='Positive'?'pos':'neg'}">${kind}</span>${title}</p></div></div>`;

  // Intro
  const tl = await call('tools/list', {});
  await show(`<div class="logo"><img src="data:image/png;base64,${icon}" width="64"><div><h1>DineScores: restaurant health grades</h1><p class="sub">Remote MCP server walkthrough for plugin review. Every response below is a live call made while recording.</p></div></div>
  <div class="card"><b>Server</b><div class="call">URL: <span class="k">${MCP}</span>\nTransport: Streamable HTTP · Authentication: none · All tools read-only</div>
  <b>Tools advertised by the server</b><div class="res">${tl.tools.map(t => `<div class="row">• <code>${t.name}</code> <span class="muted">${t.title} · readOnlyHint: ${t.annotations && t.annotations.readOnlyHint}</span></div>`).join('')}</div></div>`, 7000);

  // 1
  let r = await tool('search_restaurants', { name: 'Pecan Lodge', city: 'Dallas' });
  await show(header(1, 'Positive', 'Look up a restaurant\'s health grade') + `<div class="card"><div class="muted">User prompt</div><div class="prompt">"What's the health inspection grade for Pecan Lodge in Dallas?"</div></div>`, 2500);
  await add(`<div class="call">search_restaurants(<span class="k">{"name": "Pecan Lodge", "city": "Dallas"}</span>)</div>`, 1500);
  const pl = r.results[0];
  await add(`<div class="card res"><div class="muted">Result (${r.count} match)</div>${gradeRow(pl)}<div class="muted">${pl.grade_meaning}<br>DineScores page: ${pl.dinescores_url}<br>Official report: ${pl.official_report_url}</div></div>`, 6000);

  // 2
  r = await tool('get_restaurant', { id: pl.id });
  await show(header(2, 'Positive', 'See what the inspector found') + `<div class="card"><div class="muted">User prompt</div><div class="prompt">"What violations did inspectors find at Pecan Lodge in Dallas on its latest inspection?"</div></div>`, 2500);
  await add(`<div class="call">search_restaurants(<span class="k">{"name": "Pecan Lodge", "city": "Dallas"}</span>)  →  id ${pl.id}\nget_restaurant(<span class="k">{"id": "${pl.id}"}</span>)</div>`, 1500);
  const rs = r.restaurant; const cls = { Serious: 'S', Moderate: 'M', Minor: 'm' };
  await add(`<div class="card res">${gradeRow(rs)}<div style="margin-top:8px"><b>Violations at the latest inspection</b></div>${rs.violations.map(v => `<div class="row"><span class="sev ${cls[v.severity]}">${v.severity}</span> ${v.finding} <span class="muted">· ${v.inspector_notes.slice(0, 90)}</span></div>`).join('')}<div style="margin-top:8px"><b>History</b> <span class="muted">${rs.inspection_history.map(h => `${h.date}: ${h.score}`).join(' · ')}</span></div></div>`, 8000);

  // 3
  r = await tool('find_restaurants_near', { address: '1500 Marilla St, Dallas TX', grades: ['C', 'F'], limit: 5 });
  await show(header(3, 'Positive', 'Low scores near an address') + `<div class="card"><div class="muted">User prompt</div><div class="prompt">"Which restaurants near 1500 Marilla St, Dallas TX have low health scores?"</div></div>`, 2500);
  await add(`<div class="call">find_restaurants_near(<span class="k">{"address": "1500 Marilla St, Dallas TX", "grades": ["C","F"], "limit": 5}</span>)</div>`, 1500);
  await add(`<div class="card res"><div class="muted">Matched address: ${r.query.matched_address} · ${r.count} results, nearest first</div>${r.results.map(x => gradeRow(x, ` · ${x.distance_miles} mi`)).join('')}</div>`, 8000);

  // 4
  r = await tool('lowest_scores_in_city', { city: 'Dallas', state: 'TX', limit: 5 });
  await show(header(4, 'Positive', 'Lowest grades in a city') + `<div class="card"><div class="muted">User prompt</div><div class="prompt">"What are the lowest-graded restaurants in Dallas, Texas right now?"</div></div>`, 2500);
  await add(`<div class="call">lowest_scores_in_city(<span class="k">{"city": "Dallas", "state": "TX", "limit": 5}</span>)</div>`, 1500);
  await add(`<div class="card res"><div class="muted">Inspections since ${r.query.since}, F first, lowest score first</div>${r.results.map(x => gradeRow(x)).join('')}</div>`, 8000);

  // 5
  r = await tool('get_coverage', { state: 'MT' });
  await show(header(5, 'Positive', 'Check coverage') + `<div class="card"><div class="muted">User prompt</div><div class="prompt">"Does DineScores cover restaurants in Montana?"</div></div>`, 2500);
  await add(`<div class="call">get_coverage(<span class="k">{"state": "MT"}</span>)</div>`, 1500);
  const mt = r.states.find(s => s.state === 'MT');
  await add(`<div class="card res">Yes: <b>${mt.restaurants} restaurants in ${mt.cities} Montana cities</b>, latest inspection ${mt.latest_inspection}.<br>${r.cities.slice(0, 8).map(c => `<div class="row">• ${c.city}: ${c.restaurants} restaurants, ${c.grade_a} graded A, latest ${c.latest_inspection}</div>`).join('')}</div>`, 7000);

  // 6
  await show(header(6, 'Negative', 'Restaurant recommendation') + `<div class="card"><div class="muted">User prompt</div><div class="prompt">"What's the best pizza in Dallas?"</div></div>
  <div class="card res">Expected: <b>no DineScores tool is called.</b> This asks for a food recommendation. DineScores only reports health inspection results and does not rate or review food, so the assistant answers from its own knowledge or says this isn't what DineScores does.</div>`, 7000);

  // 7
  r = await tool('search_restaurants', { name: 'Dishoom', city: 'London' });
  await show(header(7, 'Negative', 'Outside coverage (US only)') + `<div class="card"><div class="muted">User prompt</div><div class="prompt">"What's the health grade for Dishoom in London, UK?"</div></div>
  <div class="call">search_restaurants(<span class="k">{"name": "Dishoom", "city": "London"}</span>)  →  count: ${r.count}</div>
  <div class="card res">The server returns no results, and its instructions tell the assistant to say DineScores covers US health departments only rather than guess a grade.</div>`, 7000);

  // 8
  await show(header(8, 'Negative', 'Write action not supported') + `<div class="card"><div class="muted">User prompt</div><div class="prompt">"Book a table for two at Pecan Lodge tonight."</div></div>
  <div class="card res">Expected: <b>the plugin does not act.</b> Every DineScores tool is read-only (readOnlyHint: true on all ${tl.tools.length}); there is no booking or write tool. The assistant can share the restaurant's grade but says it cannot make reservations.</div>`, 7000);

  await show(`<div class="logo"><img src="data:image/png;base64,${icon}" width="64"><div><h1>DineScores</h1><p class="sub">https://dinescores.com · Docs: https://dinescores.com/developers/ · Privacy: https://dinescores.com/privacy/</p></div></div>
  <div class="card res">Read-only. No sign-in. Data from official US city, county and state health department inspection records, refreshed weekly. Grades summarise what inspectors recorded; they are not an official rating or a review of the food.</div>`, 4000);
  await ctx.close(); await b.close();
})().catch(e => { console.error(e); process.exit(1); });
