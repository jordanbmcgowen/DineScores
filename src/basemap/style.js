// Basemap: OpenFreeMap vector tiles (https://openfreemap.org), free with no
// key and no request quota. Replaced CARTO's raster tiles on 2026-11-28:
// CARTO's free commercial tier is 1M tile requests a month from 2026-12-01
// and $500/month past that.
//
// Both flavors (positron = light, dark) live in ONE style and the theme
// toggle only flips layer visibility: map.setStyle() would tear down every
// custom source, layer and marker. The two OpenFreeMap styles share the same
// vector source, sprite and glyphs, so the second flavor costs no extra tile
// downloads; hidden layers are never drawn.
//
// The style JSONs next to this file are vendored copies of
// https://tiles.openfreemap.org/styles/{positron,dark} (minified). The source
// URL points at OpenFreeMap's TileJSON, which names the current weekly
// planet build, so the tiles stay current without touching these files.
// Pure (no maplibre import) so `node tests/test_basemap.mjs` can check it.

export const OFM_TILEJSON_URL = 'https://tiles.openfreemap.org/planet';
export const OFM_GLYPHS_URL = 'https://tiles.openfreemap.org/fonts/{fontstack}/{range}.pbf';
export const OFM_ATTRIBUTION =
  '<a href="https://openfreemap.org" target="_blank" rel="noopener">OpenFreeMap</a> '
  + '<a href="https://www.openmaptiles.org/" target="_blank" rel="noopener">&copy; OpenMapTiles</a> '
  + 'Data from <a href="https://www.openstreetmap.org/copyright" target="_blank" rel="noopener">OpenStreetMap</a>';

const PREFIX = { light: 'light-', dark: 'dark-' };

function prefixed(layers, prefix, visible) {
  return layers.map(layer => {
    const hiddenInSource = layer.layout?.visibility === 'none';
    return {
      ...layer,
      id: prefix + layer.id,
      metadata: { ...(layer.metadata || {}), 'ds:hiddenInSource': hiddenInSource },
      layout: { ...(layer.layout || {}), visibility: visible && !hiddenInSource ? 'visible' : 'none' },
    };
  });
}

// Merge the light and dark styles into one. `dark` picks the flavor shown
// first. Sources are taken from the light style (both styles carry the same
// two) with the vector source pointed at the TileJSON URL.
export function buildBasemapStyle(lightStyle, darkStyle, dark) {
  const sources = {};
  for (const [id, src] of Object.entries({ ...darkStyle.sources, ...lightStyle.sources })) {
    sources[id] = src.type === 'vector'
      ? { type: 'vector', url: OFM_TILEJSON_URL, attribution: OFM_ATTRIBUTION }
      : { ...src };
  }
  return {
    version: 8,
    sprite: lightStyle.sprite,
    glyphs: OFM_GLYPHS_URL,
    sources,
    layers: [
      ...prefixed(lightStyle.layers, PREFIX.light, !dark),
      ...prefixed(darkStyle.layers, PREFIX.dark, dark),
    ],
  };
}

// The visibility every basemap layer should have for a theme, as
// [layerId, 'visible' | 'none'] pairs. Layers the source style hides stay
// hidden in both themes.
export function basemapVisibility(styleLayers, dark) {
  const out = [];
  for (const layer of styleLayers) {
    const isLight = layer.id.startsWith(PREFIX.light);
    const isDark = layer.id.startsWith(PREFIX.dark);
    if (!isLight && !isDark) continue;
    const hidden = layer.metadata?.['ds:hiddenInSource'];
    const show = !hidden && (dark ? isDark : isLight);
    out.push([layer.id, show ? 'visible' : 'none']);
  }
  return out;
}
