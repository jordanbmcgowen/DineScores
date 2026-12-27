import React, { useEffect, useRef, useState } from 'react';
import { reopenedLabel } from '../reopened.js';
import maplibregl from 'maplibre-gl';
import { gradeMeta } from './GradeBadge.jsx';
import { GRADE_LABELS } from '../gradeLabels.js';
import { LIGHT as TOKENS, tokenColor, gradeFill, GRADE_UNRATED_FILL } from '../designTokens.js';
import { inkMetrics, opticalShift, opticalWeightFor } from '../letterCentering.js';
import LocateControl, { LOCATE_ZOOM, PHONE_LOCATE_ZOOM, openZoom, isPhoneWidth } from '../locateControl.js';
import { nextDensity } from '../pinDensity.js';
import { cellsGeojson, cellDonutProps, cellDonutCenter, AGGREGATE_MAX_ZOOM, donutPosKey, mergeOverlapping } from '../mapCells.js';
import { buildBasemapStyle, basemapVisibility, OFM_GLYPHS_URL } from '../basemap/style.js';
import positronStyle from '../basemap/openfreemap-positron.json';
import darkStyle from '../basemap/openfreemap-dark.json';

// Basemap: OpenFreeMap vector tiles, free with no key (see src/basemap/style.js).
// Keep the OpenFreeMap / OpenMapTiles / OpenStreetMap attribution.
function basemapStyle(dark) {
  return buildBasemapStyle(positronStyle, darkStyle, dark);
}

// Label/halo colors for the restaurant-name text, per theme
const NAME_COLORS = {
  light: { text: tokenColor('ink-muted'), halo: tokenColor('surface') },
  dark: { text: tokenColor('ink', true), halo: tokenColor('surface', true) },
};

// Cluster ring segments, one per grade, in the grade's one color (the design
// tokens, src/designTokens.js: the same fill as the pins and tiles). The keys
// are internal names (safe = A, good = B, caution = C, avoid = F) kept from
// the first grade words; mapCells.js and the cluster properties share them.
// What a reader sees or hears is the word in src/gradeLabels.js.
const DONUT_COLORS = { safe: gradeFill('A'), good: gradeFill('B'), caution: gradeFill('C'), avoid: gradeFill('F'), unrated: GRADE_UNRATED_FILL };
const DONUT_KEYS = ['safe', 'good', 'caution', 'avoid'];
// The count in a donut's middle, in the display face (single quotes: it sits
// inside a style attribute)
const DONUT_FONT = "'Bricolage Grotesque Variable', system-ui, sans-serif";

// Clustering runs all the way to max zoom: restaurants stacked at one
// street address (casinos, food halls) stay a counted donut forever instead
// of collapsing into what looks like a single restaurant. Neighbours a few
// doors apart (10-20 m) need z18-19 before a 40 px cluster radius lets them
// go, so both limits sit at street-and-building level. The map's maxZoom
// stays fractionally below CLUSTER_MAX_ZOOM + 1 so no zoom level ever
// renders the raw splat, and the GeoJSON source's own maxzoom must be above
// CLUSTER_MAX_ZOOM or clustering stops at the source's last tile.
const CLUSTER_MAX_ZOOM = 19;
// Space kept between two donuts (px); closer, they merge into one
const DONUT_GAP = 6;

// The records' layers, hidden while the map shows cells (src/mapCells.js)
const RECORD_LAYERS = ['clusters', 'selected-halo', 'unclustered-point', 'unclustered-name', 'pin-blocker', 'donut-blocker', 'unclustered-letter'];
const MAP_MAX_ZOOM = 19.9;

/**
 * Grade markers are a hybrid: the colored disc + white ring is a MapLibre
 * circle layer (true vector — the edge is shader-smooth at every radius),
 * and only the grade LETTER is a pre-rendered bitmap glyph on top. Map-font
 * SDF glyphs degrade badly at small text sizes (an 8px SDF "A" rasterizes
 * as a triangle-ish blob), while a canvas-drawn letter survives scaling.
 * Rendering the disc in the bitmap too made its silhouette look rough when
 * minified — hence the split.
 */
const LETTER_BASE = 24; // logical px of the letter glyph box at icon-size 1
                        // (kept tight around the glyph — the box doubles as
                        // the letter's collision footprint)

// The capital's height at icon-size 1 (letterSizeExpr scales it to 0.625 of
// the disc's width), and the font that draws it.
const LETTER_CAP = 18;
const LETTER_FONT = '"Bricolage Grotesque Variable", system-ui, -apple-system, sans-serif';

// Rows of a canvas that hold ink (alpha at least half): a drawn glyph's height
function inkHeight(rgba, width, height) {
  let y0 = -1;
  let y1 = -1;
  for (let y = 0; y < height; y++) {
    for (let x = 0; x < width; x++) {
      if (rgba[(y * width + x) * 4 + 3] >= 128) {
        if (y0 < 0) y0 = y;
        y1 = y;
        break;
      }
    }
  }
  return y0 < 0 ? 0 : y1 - y0 + 1;
}

// The pins' letters are drawn once, when the map loads, which can be before
// the display font has arrived: draw them again in it once it has.
function refreshLetterIcons(map) {
  if (typeof document === 'undefined' || !document.fonts || !document.fonts.load) return;
  document.fonts.load(`800 26px ${LETTER_FONT.split(',')[0]}`, GRADE_LETTERS.join('')).then(() => {
    for (const letter of GRADE_LETTERS) {
      if (!map.hasImage || !map.hasImage(`letter-${letter}`)) return;
      map.updateImage(`letter-${letter}`, makeLetterIcon(letter).data);
    }
  }).catch(() => {});
}

function makeLetterIcon(letter) {
  // Drawn at 6 canvas px per logical px (it was 3): MapLibre scales the
  // icon up to fill the disc (icon-size reaches ~1.9), and at 3 the letters
  // came out soft on a phone. Positions also snap to whole canvas pixels, so
  // the finer grid keeps the centring below a tenth of a pixel.
  const pr = 6;
  const s = LETTER_BASE * pr;
  const canvas = document.createElement('canvas');
  canvas.width = s;
  canvas.height = s;
  const ctx = canvas.getContext('2d', { willReadFrequently: true });
  // White on every disc but B's yellow, which needs dark ink to be read.
  ctx.fillStyle = gradeMeta(letter).ink || TOKENS['on-dark'];
  // The brand's display face, as on the tiles and the card (brand book,
  // 2026-12-22; until then each device drew the letter in its own system
  // font). Sized by measuring: the capital is LETTER_CAP logical px tall
  // whatever font ends up drawing it (the system font stands in until
  // Bricolage has loaded, see refreshLetterIcons).
  ctx.textAlign = 'center';
  ctx.textBaseline = 'middle';
  const probe = 26 * pr;
  ctx.font = `800 ${probe}px ${LETTER_FONT}`;
  ctx.fillText('H', s / 2, s / 2);
  const cap = inkHeight(ctx.getImageData(0, 0, s, s).data, s, s);
  ctx.clearRect(0, 0, s, s);
  const fontPx = cap ? probe * (LETTER_CAP * pr) / cap : probe;
  ctx.font = `800 ${fontPx}px ${LETTER_FONT}`;
  // Draw, read where the ink landed, move it so the letter is centred by eye
  // (src/letterCentering.js), and check again: text snaps to whole pixels
  // vertically, so one correction can land half a pixel off. The device's
  // own system font draws the letter (SF Pro, Segoe UI, Roboto ...), so the
  // correction is measured here, on the device. Until 2026-12-10 a fixed
  // nudge left B, C and F up and to the left on the disc (F by 3 px).
  let x = s / 2;
  let y = s / 2;
  let best = null;
  for (let pass = 0; pass < 3; pass++) {
    ctx.clearRect(0, 0, s, s);
    ctx.fillText(letter, x, y);
    const { dx, dy } = opticalShift(inkMetrics(ctx.getImageData(0, 0, s, s).data, s, s), s / 2, s / 2, opticalWeightFor(letter));
    const err = Math.hypot(dx, dy);
    if (!best || err < best.err) best = { x, y, err };
    if (err < 0.5) break;
    x += dx;
    y += dy;
  }
  if (best.x !== x || best.y !== y) {
    ctx.clearRect(0, 0, s, s);
    ctx.fillText(letter, best.x, best.y);
  }
  return { data: ctx.getImageData(0, 0, s, s), pixelRatio: pr };
}

const GRADE_LETTERS = ['A', 'B', 'C', 'F', '?'];

// Stacking hierarchy for markers that touch: the worse the grade, the more
// the user needs to see it. Higher priority paints on top (circle-sort-key)
// and wins the letter collision (symbol-sort-key, where LOWER places first).
const GRADE_PRIORITY = { F: 4, C: 3, B: 2, A: 1, '?': 0 };

// Marker radius by zoom, times a density factor — markers grow when few
// restaurants are in view and shrink (to a still-readable floor) when the
// viewport is packed. The letter's icon-size derives from the same numbers
// so the glyph always fills ~70% of its disc.
const RADIUS_STOPS = [[8, 9], [11, 12.5], [13.5, 16], [16, 19]];

function circleRadiusExpr(density) {
  return ['interpolate', ['linear'], ['zoom'],
    ...RADIUS_STOPS.flatMap(([z, r]) => [z, r * density])];
}

function letterSizeExpr(density) {
  // The capital is LETTER_CAP (18) logical px tall at icon-size 1
  return ['interpolate', ['linear'], ['zoom'],
    ...RADIUS_STOPS.flatMap(([z, r]) => [z, (r * density * 1.25) / LETTER_CAP])];
}

const NAME_TEXT_SIZE = 11.5;

// Restaurant-name font, in order of preference. A glyph request that fails
// fails the WHOLE restaurants tile it belongs to, and MapLibre then overzooms
// the last tile that did load: CARTO (the basemap until 2026-11-28) stopped serving 'Montserrat Bold'
// (404, found 2026-11-27), so every tile from z13 up (where names started then)
// errored and the map kept showing z12's clusters at street level (a "34"
// donut over a block of 10 restaurants, never splitting into pins).
// pickNameFont probes the candidates once and falls back to no names at all,
// so a missing font can only ever cost the labels, never the markers.
const GLYPHS_URL = OFM_GLYPHS_URL;
const NAME_FONT_CANDIDATES = ['Noto Sans Bold', 'Noto Sans Regular'];
// Names show from this zoom on, beside every pin they fit next to. It was 13
// until 2026-12-15, when the owner asked for names a few levels higher (a
// city, not a region: at 10 a phone shows about 50 km). Below it, none.
const NAME_MIN_ZOOM = 10;
const NAME_TEXT_FIELD = ['step', ['zoom'], '', NAME_MIN_ZOOM, ['get', 'label']];

// Donuts are HTML markers, outside MapLibre's label collision, so names were
// placed under them (half a name peeking out of a donut). Each drawn donut
// gets an invisible blocker symbol of its size on 'donut-blockers', which the
// names must keep clear of. Blocker image: 8 px, scaled to the donut.
const BLOCKER_IMG = 8;

async function pickNameFont() {
  for (const font of NAME_FONT_CANDIDATES) {
    try {
      const url = GLYPHS_URL.replace('{fontstack}', encodeURIComponent(font)).replace('{range}', '0-255');
      const res = await fetch(url);
      if (res.ok) return font;
    } catch { /* offline or blocked: try the next one */ }
  }
  return null;
}

// Soft brand-colored halo behind the selected restaurant's marker
function haloRadiusExpr(density) {
  return ['interpolate', ['linear'], ['zoom'],
    ...RADIUS_STOPS.flatMap(([z, r]) => [z, r * density + 7])];
}

// Name labels sit just outside the disc edge (radial offset is in ems)
function nameOffsetExpr(density) {
  return ['interpolate', ['linear'], ['zoom'],
    ...RADIUS_STOPS.flatMap(([z, r]) => [z, (r * density + 5) / NAME_TEXT_SIZE])];
}

// Each pin's keep-out square for the names: the disc, a pixel short of its
// white rim, so a name (offset r + 5 with 3 px of padding) still fits beside
// its own disc but never lands on a neighbour's, lettered or not.
function pinBlockerSizeExpr(density) {
  return ['interpolate', ['linear'], ['zoom'],
    ...RADIUS_STOPS.flatMap(([z, r]) => [z, (2 * (r * density + 1)) / BLOCKER_IMG])];
}

// Marker radius in px at an exact zoom (the JS twin of circleRadiusExpr),
// used to size cluster donuts to at least match individual markers.
function radiusAtZoom(zoom, density) {
  const s = RADIUS_STOPS;
  let r = s[s.length - 1][1];
  if (zoom <= s[0][0]) r = s[0][1];
  else {
    for (let i = 1; i < s.length; i++) {
      if (zoom <= s[i][0]) {
        const [z0, r0] = s[i - 1];
        const [z1, r1] = s[i];
        r = r0 + ((r1 - r0) * (zoom - z0)) / (z1 - z0);
        break;
      }
    }
  }
  return r * density;
}

function donutSegment(start, end, r, r0, color) {
  if (end - start === 1) end -= 0.00001;
  const a0 = 2 * Math.PI * (start - 0.25);
  const a1 = 2 * Math.PI * (end - 0.25);
  const x0 = Math.cos(a0), y0 = Math.sin(a0);
  const x1 = Math.cos(a1), y1 = Math.sin(a1);
  const largeArc = end - start > 0.5 ? 1 : 0;
  return `<path d="M ${r + r0 * x0} ${r + r0 * y0} L ${r + r * x0} ${r + r * y0} ` +
    `A ${r} ${r} 0 ${largeArc} 1 ${r + r * x1} ${r + r * y1} ` +
    `L ${r + r0 * x1} ${r + r0 * y1} A ${r0} ${r0} 0 ${largeArc} 0 ${r + r0 * x0} ${r + r0 * y0}" ` +
    `fill="${color}"/>`;
}

/**
 * Build a donut-chart DOM element for a cluster: ring segments sized by the
 * cluster's grade distribution, total count in the middle. The ring makes a
 * cluster's health mix legible without zooming; exact numbers are in the
 * aria-label/tooltip.
 */
// A cluster stands in for SEVERAL restaurants, so it must never look smaller
// than the individual markers around it: its radius is the count tier or the
// current marker radius + a bit, whichever is larger.
function donutRadius(total, minR) {
  const tier = total >= 500 ? 32 : total >= 100 ? 26 : total >= 25 ? 21 : 16;
  return Math.max(tier, Math.round(minR));
}

function createDonutChart(props, dark, minR) {
  const counts = {
    safe: props.safe || 0,
    good: props.good || 0,
    caution: props.caution || 0,
    avoid: props.avoid || 0,
  };
  const total = props.point_count;
  counts.unrated = Math.max(0, total - counts.safe - counts.good - counts.caution - counts.avoid);

  const r = donutRadius(total, minR);
  const r0 = Math.round(r * 0.62);
  const w = r * 2;

  let html = `<svg width="${w}" height="${w}" viewBox="0 0 ${w} ${w}" ` +
    `style="display:block; filter: drop-shadow(0 1px 3px rgb(0 0 0 / 0.35));">`;
  let offset = 0;
  for (const key of [...DONUT_KEYS, 'unrated']) {
    if (!counts[key]) continue;
    html += donutSegment(offset / total, (offset + counts[key]) / total, r, r0, DONUT_COLORS[key]);
    offset += counts[key];
  }
  const centerBg = tokenColor('surface-raised', dark);
  const centerFg = tokenColor('ink', dark);
  const label = total >= 10000 ? `${Math.round(total / 1000)}k`
    : total >= 1000 ? `${(total / 1000).toFixed(1)}k` : String(total);
  html += `<circle cx="${r}" cy="${r}" r="${r0}" fill="${centerBg}"/>` +
    `<text x="${r}" y="${r}" text-anchor="middle" dominant-baseline="central" ` +
    `style="font: 800 ${r >= 26 ? 14 : 12}px ${DONUT_FONT}; fill:${centerFg};">${label}</text></svg>`;

  const el = document.createElement('div');
  el.innerHTML = html;
  el._dsRadius = r; // so a zoom/density change can tell the donut is stale
  el.style.cursor = 'pointer';
  el.setAttribute('role', 'button');
  el.setAttribute('aria-label',
    `${total} restaurants: ${counts.safe} A (${GRADE_LABELS.A}), ${counts.good} B (${GRADE_LABELS.B}), ` +
    `${counts.caution} C (${GRADE_LABELS.C}), ${counts.avoid} F (${GRADE_LABELS.F})` +
    `${counts.unrated ? `, ${counts.unrated} unrated` : ''}. ` +
    'Tap to zoom in or list them.');
  el.title = el.getAttribute('aria-label');
  return el;
}

/**
 * Full-bleed MapLibre map. Markers are colored by vetted grade AND carry the
 * grade letter, so color is never the only encoding. Clusters render as
 * grade-distribution donuts. Clicking a marker opens the inspection panel
 * directly (no intermediate popup).
 *
 * Camera behavior is deliberately split from data:
 *   - the data effect updates markers whenever `restaurants` changes, and never
 *     moves the camera (so viewport-driven data loading can't fight the user);
 *   - the fit effect re-frames the map only when `fitSignal` changes (a city,
 *     metro or place change — an intentional move to a new area), while
 *     `narrowSignal` (grade/issue/search changes) at most zooms OUT to the
 *     nearest match and otherwise leaves the camera alone. When `fitBox`
 *     ({w,s,e,n}, a place's bounding box) is set, the fit frames THAT box
 *     rather than the loaded records, so a place frames correctly even when
 *     none (or only a few) of its records have loaded yet;
 *   - `flyTo` ({lng, lat, zoom, key}) centers the camera once per key. With
 *     `locate: true` (and the fix's `accuracy`) it is the open on the user's
 *     own location: a phone goes to street level (openZoom in
 *     src/locateControl.js), centered in the part of the map the header and
 *     the sheet leave, and a sharper fix moments later zooms in the rest of
 *     the way once, unless the user moved the map. When it arrives before
 *     the first fit, it wins over that initial nationwide framing.
 * `onViewportChange({ zoom, bounds, center })` fires (debounced) after the
 * user pans or zooms, and once when the map loads, so the parent can
 * lazy-load whatever is now in view and remember the view.
 * `initialView` ({ center, zoom }, read once) opens the map there instead of
 * the nationwide view, and the first fit is skipped.
 * `onGeolocate({ lat, lng })` fires when the GPS button gets a fix (the
 * control moves the camera itself; the parent just learns the position).
 * `onGeolocateError(kind)` fires when a tap on it found no location
 * ('denied' | 'unavailable' | 'unsupported'), so the parent can say why.
 * `userPos` ({ lat, lng }) places the pulsing you-are-here dot — a custom
 * marker, so it shows for the automatic on-load fix too.
 * `dark` switches the basemap flavor, label colors, and donut centers live.
 * `cells` (src/mapCells.js, or null) switches the map to the database's
 * true totals: donuts drawn from grid cells, the records' pins and donuts
 * hidden. App passes them while the records in view are only a sample.
 * `locateRef` (a ref) receives a function that does what a tap on the GPS
 * button does, for App's "Show restaurants near me" prompt.
 */
export default function RestaurantMap({
  restaurants, onMarkerClick, onBackgroundClick, onStackClick, onViewportChange,
  fitSignal, fitBox = null, narrowSignal, flyTo, selectedId, dark = false,
  onGeolocate, onGeolocateError, userPos, cells = null, locateRef = null,
  initialView = null,
}) {
  const mapContainer = useRef(null);
  const mapRef = useRef(null);
  const restaurantsRef = useRef(restaurants);
  const fitBoxRef = useRef(fitBox); // read by the fit effect (same render as fitSignal)
  fitBoxRef.current = fitBox;
  const onViewportChangeRef = useRef(onViewportChange);
  const onBackgroundClickRef = useRef(onBackgroundClick);
  onBackgroundClickRef.current = onBackgroundClick;
  const onStackClickRef = useRef(onStackClick);
  onStackClickRef.current = onStackClick;
  const onGeolocateRef = useRef(onGeolocate);
  onGeolocateRef.current = onGeolocate;
  const onGeolocateErrorRef = useRef(onGeolocateError);
  onGeolocateErrorRef.current = onGeolocateError;
  const [mapLoaded, setMapLoaded] = useState(false);
  const donutsRef = useRef({ byPos: {} });
  const densityRef = useRef(1.0);
  const darkRef = useRef(dark); // read live by donut redraws (closures below)
  darkRef.current = dark;
  const gpsCenteredRef = useRef(false);
  const visibleInsetRef = useRef(() => null);
  // The open on the user's fix, while a sharper fix may still zoom it in:
  // { zoom } until it reaches street level, the user moves the map or
  // anything else moves the camera.
  const openFixRef = useRef(null);
  const cellsModeRef = useRef(false); // donuts from `cells`, not the records
  const syncDonutsRef = useRef(null);
  const userMarkerRef = useRef(null);
  const didInitialFitRef = useRef(false);
  const fitDoneRef = useRef(undefined); // the fitSignal the fit effect last ran for
  const narrowInitRef = useRef(true);
  const initialViewRef = useRef(initialView); // read once, at creation
  restaurantsRef.current = restaurants;
  onViewportChangeRef.current = onViewportChange;

  // Initialize map (once)
  useEffect(() => {
    if (mapRef.current) return;

    // A view restored from this tab (src/mapSession.js) opens where the
    // user left, and the first fit is skipped as if GPS had centered it.
    const start = initialViewRef.current;
    if (start) gpsCenteredRef.current = true;
    const map = new maplibregl.Map({
      container: mapContainer.current,
      style: basemapStyle(darkRef.current),
      center: start ? start.center : [-96.9, 36.5],
      zoom: start ? start.zoom : 4,
      maxZoom: MAP_MAX_ZOOM,
      attributionControl: { compact: true },
    });

    // The strips of the map hidden under the sidebar, the header rail, and
    // the mobile sheet; null when they would cover most of a tiny map.
    const visibleInset = () => {
      const el = map.getContainer();
      const desktop = window.innerWidth >= 768;
      const inset = desktop
        ? { left: 432, top: 112, right: 8, bottom: 8 }
        : { left: 0, top: 148, right: 0, bottom: 104 };
      if (inset.left + inset.right > el.clientWidth * 0.8
        || inset.top + inset.bottom > el.clientHeight * 0.8) return null;
      return inset;
    };
    visibleInsetRef.current = visibleInset;
    // A drag, pinch, wheel or zoom button: the user has the camera now
    map.on('movestart', e => { if (e.originalEvent) openFixRef.current = null; });

    map.addControl(new maplibregl.NavigationControl({ showCompass: false }), 'bottom-right');
    // GPS button: zooms to the user and follows them live until they pan.
    // It draws no dot of its own; the userPos marker (below) is the single
    // you-are-here dot, fed by both the on-load watch and this control.
    const locateControl = new LocateControl({
      // A phone's tap goes as close as its open does
      getZoom: () => (isPhoneWidth(window.innerWidth) ? PHONE_LOCATE_ZOOM : LOCATE_ZOOM),
      onFix: pos => {
        openFixRef.current = null; // the control has the camera
        // Every fix moves the dot at once (App only re-sorts the list after
        // ~25m of movement, so userPos alone would lag the followed camera).
        if (userMarkerRef.current) userMarkerRef.current.setLngLat([pos.lng, pos.lat]);
        // The control has moved the camera to the user: a fix that lands
        // before the map loads must not be undone by the initial
        // nationwide framing
        gpsCenteredRef.current = true;
        if (onGeolocateRef.current) onGeolocateRef.current({ lat: pos.lat, lng: pos.lng });
      },
      onError: kind => {
        if (onGeolocateErrorRef.current) onGeolocateErrorRef.current(kind);
      },
      // Center the user in the part of the map they can actually see
      getOffset: () => {
        const inset = visibleInset();
        return inset
          ? [(inset.left - inset.right) / 2, (inset.top - inset.bottom) / 2]
          : [0, 0];
      },
    });
    map.addControl(locateControl, 'bottom-right');
    if (locateRef) locateRef.current = () => locateControl.locate();

    map.on('load', () => setMapLoaded(true));

    // Debounced viewport reporting. Bounds cover only the part of the map
    // the user can actually SEE — the strips hidden under the sidebar, the
    // header rail, and the mobile sheet are excluded, so the results list
    // mirrors the visible map exactly.
    const visibleBounds = () => {
      const el = map.getContainer();
      const w = el.clientWidth;
      const h = el.clientHeight;
      const inset = visibleInset();
      if (!inset) {
        const b = map.getBounds();
        return { w: b.getWest(), s: b.getSouth(), e: b.getEast(), n: b.getNorth() };
      }
      const p1 = map.unproject([inset.left, h - inset.bottom]);
      const p2 = map.unproject([w - inset.right, inset.top]);
      return {
        w: Math.min(p1.lng, p2.lng), s: Math.min(p1.lat, p2.lat),
        e: Math.max(p1.lng, p2.lng), n: Math.max(p1.lat, p2.lat),
      };
    };
    let moveTimer;
    const reportView = () => {
      const cb = onViewportChangeRef.current;
      if (!cb) return;
      const c = map.getCenter();
      cb({ zoom: map.getZoom(), bounds: visibleBounds(), center: [c.lng, c.lat] });
    };
    map.on('moveend', () => {
      clearTimeout(moveTimer);
      moveTimer = setTimeout(reportView, 350);
    });
    // The opening view counts too: a restored view loads its area without
    // waiting for the first pan.
    map.on('load', () => { clearTimeout(moveTimer); moveTimer = setTimeout(reportView, 0); });

    mapRef.current = map;
    if (typeof window !== 'undefined') window.__dsMap = map; // support/debug handle
    return () => {
      clearTimeout(moveTimer);
      map.remove();
      mapRef.current = null;
    };
  }, []);

  // Data effect: update markers when the result set changes. Never fits.
  useEffect(() => {
    const map = mapRef.current;
    if (!map || !mapLoaded) return;

    const geojson = {
      type: 'FeatureCollection',
      features: restaurants
        .filter(r => r.lt && r.ln && r.lt !== 0 && r.ln !== 0)
        .map(r => ({
          type: 'Feature',
          geometry: { type: 'Point', coordinates: [r.ln, r.lt] },
          properties: {
            id: r.i,
            name: r.n || '',
            // The pin's name label; a reopening clearance adds a second line.
            label: reopenedLabel(r) ? `${r.n || ''}\n${reopenedLabel(r)}` : (r.n || ''),
            grade: GRADE_LETTERS.includes(r.vg) ? r.vg : '?',
            color: gradeMeta(r.vg).dot,
            priority: GRADE_PRIORITY[GRADE_LETTERS.includes(r.vg) ? r.vg : '?'],
          },
        })),
    };

    if (map.getSource('restaurants')) {
      // Donut markers persist across setData: they are cached by map
      // position (not cluster_id), so the next sourcedata pass morphs
      // their contents in place instead of blinking them out and back.
      map.getSource('restaurants').setData(geojson);
      return;
    }

    for (const letter of GRADE_LETTERS) {
      const { data, pixelRatio } = makeLetterIcon(letter);
      map.addImage(`letter-${letter}`, data, { pixelRatio });
    }
    refreshLetterIcons(map);

    map.addSource('restaurants', {
      type: 'geojson',
      data: geojson,
      cluster: true,
      // Radius ≈ one marker diameter: restaurants that would physically
      // overlap stay grouped as a donut instead of stacking. Clustering
      // never switches off (see CLUSTER_MAX_ZOOM) — a same-address stack
      // remains a counted donut at max zoom, and clicking it lists the
      // individual restaurants in the sidebar.
      clusterMaxZoom: CLUSTER_MAX_ZOOM,
      maxzoom: CLUSTER_MAX_ZOOM + 1, // the default (18) would cap clustering at 17
      clusterRadius: 40,
      // Aggregate the grade mix per cluster so donuts can render it.
      clusterProperties: {
        safe: ['+', ['case', ['==', ['get', 'grade'], 'A'], 1, 0]],
        good: ['+', ['case', ['==', ['get', 'grade'], 'B'], 1, 0]],
        caution: ['+', ['case', ['==', ['get', 'grade'], 'C'], 1, 0]],
        avoid: ['+', ['case', ['==', ['get', 'grade'], 'F'], 1, 0]],
      },
    });

    // Anchor layer for clusters: effectively invisible, but being *rendered*
    // means queryRenderedFeatures returns exactly the clusters at the current
    // zoom — querySourceFeatures would leak stale clusters from cached tiles
    // of other zoom levels, leaving orphaned donuts behind after zooming.
    map.addLayer({
      id: 'clusters',
      type: 'circle',
      source: 'restaurants',
      filter: ['has', 'point_count'],
      paint: { 'circle-radius': 1, 'circle-opacity': 0.01 },
    });

    // Halo behind the currently-selected marker (filter swaps per selection)
    map.addLayer({
      id: 'selected-halo',
      type: 'circle',
      source: 'restaurants',
      filter: ['==', ['get', 'id'], '___none'],
      paint: {
        'circle-radius': haloRadiusExpr(densityRef.current),
        'circle-color': TOKENS.brand,
        'circle-opacity': 0.30,
        'circle-stroke-color': TOKENS.brand,
        'circle-stroke-width': 2,
        'circle-stroke-opacity': 0.65,
      },
    });

    // Individual markers: vector disc (smooth at any radius) + bitmap letter.
    // When markers still touch (adjacent storefronts at street level), the
    // hierarchy keeps it readable: worse grades paint on top of better ones,
    // and letters collision-cull — the worst grade's letter always survives,
    // so text never overlaps text.
    map.addLayer({
      id: 'unclustered-point',
      type: 'circle',
      source: 'restaurants',
      filter: ['!', ['has', 'point_count']],
      layout: {
        'circle-sort-key': ['get', 'priority'],
      },
      paint: {
        'circle-color': ['get', 'color'],
        'circle-radius': circleRadiusExpr(densityRef.current),
        'circle-stroke-width': 2,
        'circle-stroke-color': TOKENS['on-dark'],
      },
    });
    const names = NAME_COLORS[darkRef.current ? 'dark' : 'light'];

    // Three symbol layers, placed top first (MapLibre places the topmost
    // layer's labels first and later layers keep clear of them):
    //   1. 'unclustered-letter': the grade letters, so a name never costs a
    //      pin its letter (one combined symbol did: a letter that touched a
    //      neighbour's name was dropped and the disc showed blank);
    //   2. 'donut-blocker' and 'pin-blocker': invisible squares the size of
    //      each drawn donut and each disc (a disc whose letter lost to a
    //      touching neighbour's has no letter to keep names off it);
    //   3. 'unclustered-name': the names, each beside its own disc, from
    //      NAME_MIN_ZOOM up, only where they clear every letter, disc, donut
    //      and other name. The basemap's labels come after all of them.
    // The blockers come after the letters, so they never cost a pin its
    // letter. Layers are added bottom first: names, blockers, letters.
    map.addLayer({
      id: 'unclustered-name',
      type: 'symbol',
      source: 'restaurants',
      filter: ['!', ['has', 'point_count']],
      layout: {
        'symbol-sort-key': ['-', 4, ['get', 'priority']],
        'text-field': NAME_TEXT_FIELD,
        'text-font': [NAME_FONT_CANDIDATES[0]],
        'text-size': NAME_TEXT_SIZE,
        'text-variable-anchor': ['left', 'right', 'top', 'bottom'],
        'text-radial-offset': nameOffsetExpr(densityRef.current),
        'text-justify': 'auto',
        'text-max-width': 9,
        'text-padding': 3,
      },
      paint: {
        'text-color': names.text,
        'text-halo-color': names.halo,
        'text-halo-width': 1.6,
      },
    });

    if (!map.hasImage('donut-blocker')) {
      map.addImage('donut-blocker', {
        width: BLOCKER_IMG, height: BLOCKER_IMG,
        data: new Uint8Array(BLOCKER_IMG * BLOCKER_IMG * 4),
      });
    }
    map.addLayer({
      id: 'pin-blocker',
      type: 'symbol',
      source: 'restaurants',
      filter: ['!', ['has', 'point_count']],
      layout: {
        'icon-image': 'donut-blocker',
        'icon-size': pinBlockerSizeExpr(densityRef.current),
        'icon-allow-overlap': true,
        'icon-padding': 0,
      },
      paint: { 'icon-opacity': 0 },
    });
    map.addSource('donut-blockers', { type: 'geojson', data: { type: 'FeatureCollection', features: [] } });
    map.addLayer({
      id: 'donut-blocker',
      type: 'symbol',
      source: 'donut-blockers',
      layout: {
        'icon-image': 'donut-blocker',
        // The donut's diameter, its drop shadow included
        'icon-size': ['/', ['*', 2, ['+', ['get', 'r'], 2]], BLOCKER_IMG],
        'icon-allow-overlap': true,
        'icon-padding': 0,
      },
      paint: { 'icon-opacity': 0 },
    });

    // The grade letter of each pin, over its disc
    map.addLayer({
      id: 'unclustered-letter',
      type: 'symbol',
      source: 'restaurants',
      filter: ['!', ['has', 'point_count']],
      layout: {
        'icon-image': ['concat', 'letter-', ['get', 'grade']],
        'icon-size': letterSizeExpr(densityRef.current),
        // Lower sort key places first and wins the collision — invert
        // priority so F letters beat the A's they overlap.
        'symbol-sort-key': ['-', 4, ['get', 'priority']],
        'icon-padding': 0,
      },
    });
    // Confirm the name font is served; switch to the next one, or drop the
    // names, if not (see pickNameFont). The first candidate is the normal case
    // and costs one cached request.
    pickNameFont().then(font => {
      if (!map.getLayer('unclustered-name') || font === NAME_FONT_CANDIDATES[0]) return;
      if (font) map.setLayoutProperty('unclustered-name', 'text-font', [font]);
      else map.setLayoutProperty('unclustered-name', 'text-field', '');
    });

    // Clusters render as HTML donut markers (grade distribution + count),
    // synced to the current clustering and sized to the current markers.
    // The cache is keyed by QUANTIZED MAP POSITION, not cluster_id: every
    // setData (each background-sync merge) reassigns all cluster_ids, so
    // id-keyed donuts blink out and back on every merge. A position key
    // survives re-clustering, and the donut at that spot just has its
    // contents redrawn in place as its count converges.

    // The names' keep-out squares follow the donuts as drawn (merged ones
    // included); the source is set only when that set changes, so a pan,
    // which moves no donut on the map, costs nothing.
    let blockerSig = '';
    const syncBlockers = (groups, minR) => {
      const feats = groups.map(g => ({
        type: 'Feature',
        geometry: { type: 'Point', coordinates: [g.lng, g.lat] },
        properties: { r: donutRadius(g.total, minR) },
      }));
      const sig = feats.map(f => `${f.geometry.coordinates[0].toFixed(6)},${f.geometry.coordinates[1].toFixed(6)},${f.properties.r}`).join('|');
      if (sig === blockerSig) return;
      blockerSig = sig;
      const src = map.getSource('donut-blockers');
      if (src) src.setData({ type: 'FeatureCollection', features: feats });
    };

    const updateDonuts = () => {
      const cache = donutsRef.current.byPos;
      const seen = {};
      const seenClusters = {};
      // Cells mode: every rendered cell feature is a donut, a cluster of
      // cells or a lone cell (src/mapCells.js); records mode: clusters only
      const cellsMode = cellsModeRef.current && !!map.getLayer('cell-anchor');
      let feats = [];
      try {
        feats = map.queryRenderedFeatures({ layers: [cellsMode ? 'cell-anchor' : 'clusters'] });
      } catch (e) { return; }
      const zb = Math.round(map.getZoom());
      // Donuts must read as ≥ the individual markers beside them
      const minR = radiusAtZoom(map.getZoom(), densityRef.current) + 3;
      const items = [];
      for (const f of feats) {
        const raw = f.properties;
        // A lone cell is a feature, not a cluster; a tile buffer can return
        // the same one twice
        const fid = raw.cluster ? `c${raw.cluster_id}` : `k${raw.k}`;
        if ((!cellsMode && !raw.cluster) || seenClusters[fid]) continue;
        seenClusters[fid] = true;
        const p = cellsMode ? cellDonutProps(raw) : raw;
        const coords = cellsMode ? cellDonutCenter(raw, f.geometry.coordinates) : f.geometry.coordinates;
        const pt = map.project(coords);
        items.push({
          id: raw.cluster ? raw.cluster_id : null, x: pt.x, y: pt.y, lng: coords[0], lat: coords[1],
          total: p.point_count || 0, safe: p.safe || 0, good: p.good || 0,
          caution: p.caution || 0, avoid: p.avoid || 0,
        });
      }
      // Donuts that would overlap become one (src/mapCells.js), so groups
      // merge as they meet while zooming out instead of piling up
      const groups = mergeOverlapping(items, t => donutRadius(t, minR), DONUT_GAP);
      if (!cellsMode) syncBlockers(groups, minR);
      for (const g of groups) {
        const merged = g.ids.length > 1;
        const props = {
          point_count: g.total, safe: g.safe, good: g.good, caution: g.caution, avoid: g.avoid,
          cluster_id: merged ? null : g.ids[0],
        };
        const coords = [g.lng, g.lat];
        const key = donutPosKey(coords, zb, seen, cellsMode ? 'g' : 'r');
        const sig = `${props.point_count}|${props.safe || 0}|${props.good || 0}|${props.caution || 0}|` +
          `${props.avoid || 0}|${donutRadius(props.point_count, minR)}`;
        let entry = cache[key];
        if (entry) {
          // Same spot: keep the marker, refresh position and contents in
          // place (no remove+add — that's the blink this cache avoids).
          entry.marker.setLngLat(coords);
          if (entry.sig !== sig) {
            const el = entry.marker.getElement();
            const next = createDonutChart(props, darkRef.current, minR);
            el.replaceChildren(...next.children);
            el._dsRadius = next._dsRadius;
            el.title = next.title;
            el.setAttribute('aria-label', next.title);
            entry.sig = sig;
          }
        } else {
          const el = createDonutChart(props, darkRef.current, minR);
          entry = cache[key] = {
            marker: new maplibregl.Marker({ element: el }).setLngLat(coords),
            sig,
          };
          const ent = entry; // click reads LIVE cluster id/coords from the entry
          el.addEventListener('click', () => {
            if (ent.cells) {
              // A cells donut: zoom toward it. A lone cell (or cells merged
              // on screen) has no expansion zoom; its records take over once
              // they are complete in view.
              if (ent.clusterId == null) {
                map.easeTo({
                  center: ent.coords,
                  zoom: Math.min(Math.max(map.getZoom() + 2, 9), AGGREGATE_MAX_ZOOM),
                });
                return;
              }
              Promise.resolve(map.getSource('cells').getClusterExpansionZoom(ent.clusterId))
                .then(zoom => map.easeTo({ center: ent.coords, zoom: Math.min(zoom, AGGREGATE_MAX_ZOOM) }))
                .catch(() => {});
              return;
            }
            const src = map.getSource('restaurants');
            const id = ent.clusterId;
            if (id == null) {
              // Clusters merged on screen: zoom in until they part
              map.easeTo({ center: ent.coords, zoom: Math.min(map.getZoom() + 1.5, CLUSTER_MAX_ZOOM) });
              return;
            }
            // v4 returns Promises (the callback forms are gone)
            Promise.resolve(src.getClusterExpansionZoom(id)).then(zoom => {
              if (zoom <= CLUSTER_MAX_ZOOM) {
                map.easeTo({ center: ent.coords, zoom });
                return;
              }
              // Terminal stack: these restaurants share one location and no
              // amount of zoom separates them — center on it and hand the
              // member list to the sidebar instead.
              map.easeTo({
                center: ent.coords,
                zoom: Math.max(map.getZoom(), 16.5),
              });
              Promise.resolve(src.getClusterLeaves(id, 1000, 0)).then(leaves => {
                const ids = new Set(leaves.map(l => l.properties.id));
                const records = restaurantsRef.current.filter(r => ids.has(r.i));
                if (records.length && onStackClickRef.current) onStackClickRef.current(records);
              }).catch(() => {});
            }).catch(() => {});
          });
          entry.marker.addTo(map);
          // addTo() stamps a generic "Map marker" aria-label — replace it
          // with the descriptive one (grade mix + count, mirrored in title).
          el.setAttribute('aria-label', el.title);
        }
        entry.clusterId = props.cluster_id;
        entry.coords = coords;
        entry.cells = cellsMode;
        seen[key] = true;
      }
      for (const key of Object.keys(cache)) {
        if (!seen[key]) {
          cache[key].marker.remove();
          delete cache[key];
        }
      }
    };

    // Density-adaptive marker size: count the individual markers currently
    // rendered and rescale so sparse views get big, tappable markers and
    // packed views shrink them only as far as legibility allows. The size
    // changes only once the count is well past a band's edge (src/pinDensity.js):
    // at the edge itself every small camera move flipped all pins between two
    // sizes, over and over (2026-12-18).
    const updateDensity = () => {
      let feats = [];
      try {
        feats = map.queryRenderedFeatures({ layers: ['unclustered-point'] });
      } catch (e) { return; }
      const next = nextDensity(feats.length, densityRef.current);
      if (next !== densityRef.current) {
        densityRef.current = next;
        map.setPaintProperty('unclustered-point', 'circle-radius', circleRadiusExpr(next));
        map.setLayoutProperty('unclustered-letter', 'icon-size', letterSizeExpr(next));
        map.setLayoutProperty('unclustered-name', 'text-radial-offset', nameOffsetExpr(next));
        map.setLayoutProperty('pin-blocker', 'icon-size', pinBlockerSizeExpr(next));
        map.setPaintProperty('selected-halo', 'circle-radius', haloRadiusExpr(next));
      }
    };

    // 'sourcedata' covers initial load and every setData; move/zoom events
    // cover cluster recomposition. ('render' alone misses source loads that
    // complete while the map is idle — it stops firing between frames.)
    const syncDonuts = () => {
      const srcId = cellsModeRef.current && map.getSource('cells') ? 'cells' : 'restaurants';
      if (map.getSource(srcId) && map.isSourceLoaded(srcId)) {
        updateDonuts();
        updateDensity();
      }
    };
    syncDonutsRef.current = syncDonuts;
    map.on('sourcedata', e => {
      if ((e.sourceId === 'restaurants' || e.sourceId === 'cells') && e.isSourceLoaded) syncDonuts();
    });
    map.on('move', syncDonuts);
    map.on('moveend', syncDonuts);
    // 'idle' is the settle point after a zoom: during the transition the
    // renderer briefly shows BOTH the old and new zoom's tiles, so a pass
    // triggered mid-transition caches donuts for clusters that are about
    // to be evicted — and no sourcedata/move event fires on the eviction
    // itself. The idle pass sees only the final clusters and sweeps any
    // stale donuts (their counts otherwise linger from the previous zoom).
    map.on('idle', syncDonuts);

    // Interactions (cluster donuts carry their own click handlers)
    map.on('click', 'unclustered-point', e => {
      const props = e.features[0].properties;
      const r = restaurantsRef.current.find(x => x.i === props.id);
      if (r && onMarkerClick) onMarkerClick(r);
    });
    // A click on empty map (no marker under the pointer) dismisses the
    // preview card — same dismissal gesture as Google Maps.
    map.on('click', e => {
      let hits = [];
      try {
        hits = map.queryRenderedFeatures(e.point, { layers: ['unclustered-point'] });
      } catch { /* layer not ready */ }
      if (hits.length === 0 && onBackgroundClickRef.current) onBackgroundClickRef.current();
    });
    map.on('mouseenter', 'unclustered-point', () => { map.getCanvas().style.cursor = 'pointer'; });
    map.on('mouseleave', 'unclustered-point', () => { map.getCanvas().style.cursor = ''; });
  }, [restaurants, mapLoaded, onMarkerClick]);

  // Cells mode (src/mapCells.js): the database's true totals while the
  // records in view are only a sample. The cells have their own clustered
  // source, summed per cluster; the records' layers hide, so no pin or donut
  // of the sample shows beside them. Runs after the data effect above, which
  // creates the records' layers on the same first pass.
  const shownCellsRef = useRef(null);
  useEffect(() => {
    const map = mapRef.current;
    if (!map || !mapLoaded || !map.getSource('restaurants')) return;
    const on = !!(cells && cells.length);
    if (on && shownCellsRef.current !== cells) {
      shownCellsRef.current = cells;
      const data = cellsGeojson(cells);
      if (map.getSource('cells')) {
        map.getSource('cells').setData(data);
      } else {
        map.addSource('cells', {
          type: 'geojson',
          data,
          cluster: true,
          clusterRadius: 45,
          clusterMaxZoom: 12,
          maxzoom: 13,
          clusterProperties: {
            total: ['+', ['get', 'n']],
            safe: ['+', ['get', 'a']],
            good: ['+', ['get', 'b']],
            caution: ['+', ['get', 'c']],
            avoid: ['+', ['get', 'f']],
            // Position times count, for the donut's weighted centre
            wy: ['+', ['get', 'wy']],
            wx: ['+', ['get', 'wx']],
          },
        });
        // Invisible anchor, like 'clusters': rendered so queryRenderedFeatures
        // returns exactly this zoom's cells and clusters of cells
        map.addLayer({
          id: 'cell-anchor',
          type: 'circle',
          source: 'cells',
          paint: { 'circle-radius': 1, 'circle-opacity': 0.01 },
        });
      }
    }
    cellsModeRef.current = on;
    if (map.getLayer('cell-anchor')) map.setLayoutProperty('cell-anchor', 'visibility', on ? 'visible' : 'none');
    for (const id of RECORD_LAYERS) {
      if (map.getLayer(id)) map.setLayoutProperty(id, 'visibility', on ? 'none' : 'visible');
    }
    if (syncDonutsRef.current) syncDonutsRef.current();
  }, [cells, mapLoaded]);

  // Selection follows whichever restaurant is previewed/open: halo behind
  // its disc, and its letter jumps to top collision priority so the marker
  // the user just clicked never shows as a letterless disc.
  useEffect(() => {
    const map = mapRef.current;
    if (!map || !mapLoaded || !map.getLayer('selected-halo')) return;
    const id = selectedId || '___none';
    map.setFilter('selected-halo', ['==', ['get', 'id'], id]);
    const sortKey = ['case', ['==', ['get', 'id'], id], -1, ['-', 4, ['get', 'priority']]];
    map.setLayoutProperty('unclustered-letter', 'symbol-sort-key', sortKey);
    map.setLayoutProperty('unclustered-name', 'symbol-sort-key', sortKey);
  }, [selectedId, mapLoaded, restaurants]);

  // Theme effect: swap basemap flavor and label colors in place (never
  // map.setStyle — that would tear down every custom layer and marker).
  // Dropping the donut cache forces the next sync pass (the repaint these
  // property changes trigger ends in 'idle') to rebuild donuts with the
  // new center colors.
  useEffect(() => {
    const map = mapRef.current;
    if (!map || !mapLoaded) return;
    for (const [id, visibility] of basemapVisibility(map.getStyle().layers, dark)) {
      map.setLayoutProperty(id, 'visibility', visibility);
    }
    const names = NAME_COLORS[dark ? 'dark' : 'light'];
    if (map.getLayer('unclustered-name')) {
      map.setPaintProperty('unclustered-name', 'text-color', names.text);
      map.setPaintProperty('unclustered-name', 'text-halo-color', names.halo);
    }
    const cache = donutsRef.current.byPos;
    for (const key of Object.keys(cache)) {
      cache[key].marker.remove();
      delete cache[key];
    }
    map.triggerRepaint();
  }, [dark, mapLoaded]);

  // You-are-here dot: one custom marker kept on the latest fix (App merges
  // the on-load watch and the GPS button into userPos). Styling and the
  // halo live in index.css; pointer-events:none there keeps the
  // dot from stealing taps on restaurant markers underneath it.
  useEffect(() => {
    const map = mapRef.current;
    if (!map || !mapLoaded || !userPos) return;
    if (userMarkerRef.current) {
      userMarkerRef.current.setLngLat([userPos.lng, userPos.lat]);
      return;
    }
    const el = document.createElement('div');
    el.className = 'user-location-dot';
    userMarkerRef.current = new maplibregl.Marker({ element: el })
      .setLngLat([userPos.lng, userPos.lat])
      .addTo(map);
    // addTo() stamps a generic "Map marker" aria-label — replace it
    el.setAttribute('role', 'img'); // a label needs a role to be read
    el.setAttribute('aria-label', 'Your current location');
    el.title = 'Your current location';
  }, [userPos, mapLoaded]);

  // GPS effect: center on the user once per flyTo key. If it lands before
  // the initial nationwide fit, it takes precedence over that fit.
  useEffect(() => {
    const map = mapRef.current;
    if (!map || !mapLoaded || !flyTo || !flyTo.key) return;
    gpsCenteredRef.current = true;
    openFixRef.current = null;
    if (flyTo.locate) {
      const zoom = openFixZoom(map, flyTo.lat, flyTo.accuracy);
      map.easeTo({ center: [flyTo.lng, flyTo.lat], zoom, offset: openFixOffset(), duration: 900 });
      if (isPhoneWidth(window.innerWidth) && zoom < PHONE_LOCATE_ZOOM) openFixRef.current = { zoom };
      return;
    }
    map.easeTo({ center: [flyTo.lng, flyTo.lat], zoom: flyTo.zoom || 12.5, duration: 900 });
  }, [flyTo, mapLoaded]);

  // The open's zoom for this map and fix, and on a phone the shift that
  // centers the user between the header and the sheet
  function openFixZoom(map, lat, accuracy) {
    const el = map.getContainer();
    return openZoom({
      phone: isPhoneWidth(window.innerWidth), lat, accuracy,
      side: Math.min(el.clientWidth, el.clientHeight),
    });
  }
  function openFixOffset() {
    if (!isPhoneWidth(window.innerWidth)) return [0, 0];
    const inset = visibleInsetRef.current();
    return inset ? [(inset.left - inset.right) / 2, (inset.top - inset.bottom) / 2] : [0, 0];
  }

  // A coarse first fix (Wi-Fi or a cell tower) opened a phone wider than
  // street level: when the precise watch's fix allows half a level more,
  // zoom in once on it. Only while nothing else has moved the camera.
  useEffect(() => {
    const map = mapRef.current;
    const open = openFixRef.current;
    if (!map || !mapLoaded || !open || !userPos || map.isMoving()) return;
    const zoom = openFixZoom(map, userPos.lat, userPos.accuracy);
    if (zoom < open.zoom + 0.5) return;
    openFixRef.current = zoom < PHONE_LOCATE_ZOOM ? { zoom } : null;
    map.easeTo({ center: [userPos.lng, userPos.lat], zoom, offset: openFixOffset(), duration: 700 });
  }, [userPos, mapLoaded]);

  // Narrow effect: grade/issue/search filters must not throw the user back
  // to a nationwide view. If matches are already on screen, the camera stays
  // put; otherwise zoom out just far enough to bring the nearest match into
  // view (never zooming in — that would feel like the map acting on its own).
  useEffect(() => {
    const map = mapRef.current;
    if (!map || !mapLoaded) return;
    if (narrowInitRef.current) { narrowInitRef.current = false; return; }
    // An area picked in this same render is framed by the fit effect (it
    // runs after this one): zooming out toward a match first would only
    // start the camera off in the wrong direction
    if (fitDoneRef.current !== fitSignal) return;
    const pts = restaurantsRef.current.filter(r => r.lt && r.ln && r.lt !== 0 && r.ln !== 0);
    if (pts.length === 0) return;
    const b = map.getBounds();
    const inView = pts.some(r =>
      r.ln >= b.getWest() && r.ln <= b.getEast() &&
      r.lt >= b.getSouth() && r.lt <= b.getNorth());
    if (inView) return;
    const c = map.getCenter();
    const cosLat = Math.cos((c.lat * Math.PI) / 180);
    let best = null, bestD = Infinity;
    for (const r of pts) {
      const d = (r.lt - c.lat) ** 2 + ((r.ln - c.lng) * cosLat) ** 2;
      if (d < bestD) { bestD = d; best = r; }
    }
    const bounds = new maplibregl.LngLatBounds([c.lng, c.lat], [c.lng, c.lat])
      .extend([best.ln, best.lt]);
    const desktop = window.innerWidth >= 768;
    map.fitBounds(bounds, {
      padding: desktop
        ? { top: 150, left: 460, right: 60, bottom: 60 }
        : { top: 140, left: 50, right: 50, bottom: 140 },
      maxZoom: map.getZoom(), // only ever zoom OUT to reveal the match
      duration: 600,
    });
  }, [narrowSignal, mapLoaded]);

  // Fit effect: re-frame only on an intentional new result set (fitSignal).
  useEffect(() => {
    const map = mapRef.current;
    if (!map || !mapLoaded) return;
    // The very first fit is just the default framing — skip it if the map
    // already centered on the user's own location. Later fitSignal changes
    // are explicit filter/search actions and still win.
    const isInitialFit = !didInitialFitRef.current;
    didInitialFitRef.current = true;
    fitDoneRef.current = fitSignal;
    // An area picked before the map loaded (fitSignal past 0) still wins
    if (isInitialFit && gpsCenteredRef.current && !fitSignal) return;
    openFixRef.current = null; // an area or search frames the map now
    const desktop = window.innerWidth >= 768;
    const padding = desktop
      ? { top: 150, left: 440, right: 40, bottom: 40 }
      : { top: 130, left: 30, right: 30, bottom: 130 };

    // A place is a geographic area, not a set of records: frame its box so
    // the camera lands on it even when its roster is still loading from D1
    // (or is empty). Small beach towns need a tighter zoom cap than a city.
    const box = fitBoxRef.current;
    if (box) {
      map.fitBounds(new maplibregl.LngLatBounds([box.w, box.s], [box.e, box.n]), {
        padding, maxZoom: 16, duration: 600,
      });
      return;
    }

    const pts = restaurantsRef.current.filter(r => r.lt && r.ln && r.lt !== 0 && r.ln !== 0);
    if (pts.length === 0) return;

    // Frame the central 96% of points so a few far-flung records (e.g. mobile
    // vendors registered at out-of-state addresses) don't skew the camera —
    // every record still renders on the map.
    const lngs = pts.map(r => r.ln).sort((a, b) => a - b);
    const lats = pts.map(r => r.lt).sort((a, b) => a - b);
    const lo = arr => arr[Math.floor(arr.length * 0.02)];
    const hi = arr => arr[Math.ceil(arr.length * 0.98) - 1];
    const bounds = new maplibregl.LngLatBounds([lo(lngs), lo(lats)], [hi(lngs), hi(lats)]);
    map.fitBounds(bounds, { padding, maxZoom: 13, duration: 600 });
  }, [fitSignal, mapLoaded]);

  return <div ref={mapContainer} className="w-full h-full" />;
}
