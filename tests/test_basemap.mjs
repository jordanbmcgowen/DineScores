// node tests/test_basemap.mjs — the merged OpenFreeMap light/dark style.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { buildBasemapStyle, basemapVisibility, OFM_TILEJSON_URL, OFM_GLYPHS_URL }
  from '../src/basemap/style.js';

const load = f => JSON.parse(readFileSync(new URL(`../src/basemap/${f}`, import.meta.url)));
const light = load('openfreemap-positron.json');
const dark = load('openfreemap-dark.json');

for (const isDark of [false, true]) {
  const style = buildBasemapStyle(light, dark, isDark);
  assert.equal(style.version, 8);
  assert.equal(style.glyphs, OFM_GLYPHS_URL);
  assert.equal(style.layers.length, light.layers.length + dark.layers.length);
  // ids are unique and every layer's source exists
  assert.equal(new Set(style.layers.map(l => l.id)).size, style.layers.length);
  for (const l of style.layers) if (l.source) assert.ok(style.sources[l.source], l.id);
  // one vector source, on the TileJSON URL, with attribution
  const vec = Object.values(style.sources).filter(s => s.type === 'vector');
  assert.equal(vec.length, 1);
  assert.equal(vec[0].url, OFM_TILEJSON_URL);
  assert.match(vec[0].attribution, /OpenStreetMap/);
  // only the chosen flavor is visible
  for (const l of style.layers) {
    if (l.layout.visibility === 'visible') assert.ok(l.id.startsWith(isDark ? 'dark-' : 'light-'), l.id);
  }
  // toggling gives exactly the other build's visibility
  const other = buildBasemapStyle(light, dark, !isDark);
  const want = Object.fromEntries(other.layers.map(l => [l.id, l.layout.visibility]));
  for (const [id, vis] of basemapVisibility(style.layers, !isDark)) assert.equal(vis, want[id], id);
}

// a layer the source style hides stays hidden in both themes
const hiddenLight = { ...light, layers: [{ id: 'x', type: 'background', layout: { visibility: 'none' } }] };
const s = buildBasemapStyle(hiddenLight, dark, false);
assert.equal(s.layers[0].layout.visibility, 'none');
assert.deepEqual(basemapVisibility(s.layers, false)[0], ['light-x', 'none']);
// custom (non-basemap) layers are never touched
assert.deepEqual(basemapVisibility([{ id: 'clusters' }], true), []);

// the vendored styles only use fonts and hosts OpenFreeMap serves
for (const st of [light, dark]) {
  assert.match(st.sprite, /^https:\/\/tiles\.openfreemap\.org\//);
  for (const src of Object.values(st.sources)) {
    for (const u of [src.url, ...(src.tiles || [])].filter(Boolean)) assert.match(u, /^https:\/\/tiles\.openfreemap\.org\//);
  }
}
console.log('basemap tests passed');
