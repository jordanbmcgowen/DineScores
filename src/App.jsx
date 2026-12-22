import React, { useEffect, useState, useMemo, useCallback, useRef } from 'react';
import { ensureVettedFields, coordsPlausible } from './grading.js';
import { bboxParam } from './areaGrid.js';
import { probeApi, fetchBboxFromApi, fetchAreaFromApi, fetchRestaurantDetail, fetchMapCells, fetchMapCellTile } from './api.js';
import {
  showCells, filterCells, countInBounds, boxCovered, composeCells, cellLevelForZoom, tilesForBounds,
  tilesCover, trimTiles, CELL_LEVELS, FINE_ONLY_ZOOM,
} from './mapCells.js';
import { PLACES, PLACE_BY_ID, PLACES_ENVELOPE, inBox, placeContains } from './places.js';
import { indexCities, mergeCities, median, areaLabel as cityAreaLabel } from './areaSearch.js';
import GradeBadge from './components/GradeBadge.jsx';
import RestaurantMap from './components/RestaurantMap.jsx';
import InspectionModal from './components/InspectionModal.jsx';
import FilterBar from './components/FilterBar.jsx';
import BottomSheet from './components/BottomSheet.jsx';
import SearchBar from './components/SearchBar.jsx';
import NearMeAlert from './components/NearMeAlert.jsx';
import BrandMark from './components/BrandMark.jsx';
import { lowScoresNear, lowScoreAt, NEAR_RADIUS_M } from './nearMe.js';
import { LAZY_LIMIT, trimLazy, makeProtector, viewLoadBox, boxAround, fillMissingCoords } from './recordPool.js';
import { newestByArea } from './sourceLag.js';
import { reopenedLabel } from './reopened.js';
import { facilityKindLabel } from './facilityKind.js';
import { track, setUserProperties, restaurantParams, cleanSearchTerm, deepLinkVia } from './analytics.js';
import { formatInspectionDate } from './datePrecision.js';
import { readMapSession, writeMapSession, reportIdFromHash, nearFromHash, NEAR_ZOOM } from './mapSession.js';

// A picked city or metro with fewer pins loaded than this is framed again
// once its roster arrives from D1
const REFRAME_BELOW = 20;

// Below this zoom the embedded overview is enough; above it, lazy-load the
// uncapped records for whatever is in view from the D1 API.
const VIEWPORT_ZOOM = 9;

// What the GPS button says when a tap finds no location (see locateControl.js)
const LOCATE_MESSAGES = {
  denied: 'Location is blocked for this site. On an iPhone: Settings, Privacy & Security, Location Services, then your browser (Safari Websites or Chrome): While Using. Then tap the location button again.',
  unavailable: "Couldn't find your location. Make sure Location Services is on, then try again.",
  unsupported: "This browser can't share your location.",
};

// sessionStorage, or null where the browser blocks it
const tabStorage = () => {
  try { return window.sessionStorage; } catch { return null; }
};

// What this tab's map was showing a moment ago (mapSession.js), read once per
// page load. A report link to another restaurant than the one open then
// (another site's link, the restaurant page's "Open on the map") starts
// fresh at that restaurant instead.
function restoredMapView() {
  if (typeof window === 'undefined') return null;
  // A restaurant page's "See nearby on the map" starts at that place
  if (nearFromHash(window.location.hash)) return null;
  const saved = readMapSession(tabStorage());
  if (!saved) return null;
  const linked = reportIdFromHash(window.location.hash);
  if (linked && linked !== saved.report) return null;
  return saved;
}

export default function App() {
  // Back from another page (or a reload) restores the view, filters and
  // search the user left, not the default view (owner, 2026-12-14)
  const restoredRef = useRef(undefined);
  if (restoredRef.current === undefined) restoredRef.current = restoredMapView();
  const restored = restoredRef.current;
  // "See nearby on the map" from a restaurant page (#near/<id>/<lat>,<lng>):
  // the map opens at street level on that place with its pin marked and the
  // card closed, so its neighbours and their grades are what shows
  // (2026-12-22: Google visitors read one restaurant page for 22 s and left).
  const nearRef = useRef(undefined);
  if (nearRef.current === undefined) {
    nearRef.current = typeof window === 'undefined' ? null : nearFromHash(window.location.hash);
  }
  const nearLink = nearRef.current;
  const [allData, setAllData] = useState([]);
  // The pool behind `allData`: the embedded records first, then whatever was
  // loaded on demand, oldest first. Merges and trims work on this ref so two
  // loads landing in the same tick both see each other (recordPool.js).
  const poolRef = useRef([]);
  const embeddedCountRef = useRef(0);
  const commitPool = useCallback(next => { poolRef.current = next; setAllData(next); }, []);
  // Each area's newest published inspection, from the embedded set only (it
  // keeps every city's newest records); see sourceLag.js.
  const [sourceAreas, setSourceAreas] = useState(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState(null);
  const [searchTerm, setSearchTerm] = useState(() => restored?.q || '');
  const [debouncedSearch, setDebouncedSearch] = useState(() => restored?.q || '');
  // `preview` is the restaurant picked on the map or list (its pin keeps a
  // halo); `selectedRestaurant` is the full-report modal, which every pick
  // opens at once. Closing the report clears both.
  const [preview, setPreview] = useState(null);
  const [selectedRestaurant, setSelectedRestaurant] = useState(null);
  // Co-located stack (one address, many restaurants): the list temporarily
  // shows just its members until dismissed.
  const [stack, setStack] = useState(null); // { records }
  const [sheetCollapseKey, setSheetCollapseKey] = useState(0);
  const [sheetExpandKey, setSheetExpandKey] = useState(0);
  // True while the user is actively typing in the search box: the mobile
  // results sheet and floating preview slide away so the suggestions own
  // the screen.
  const [searchOpen, setSearchOpen] = useState(false);
  // Default ordering: most recent inspections; upgraded to nearest-first the
  // moment a GPS fix lands (unless the user has picked a sort themselves).
  const [sortBy, setSortBy] = useState(() => restored?.sort || 'date-desc');
  const sortTouchedRef = useRef(!!(restored?.sort && restored.sortTouched));

  // Filters
  const [cityFilter, setCityFilter] = useState(() => restored?.area.city || 'all');
  // The picked city's state ('TX'), so Arlington TX is not Arlington VA;
  // null for a city of the loaded records with no state
  const [cityStateFilter, setCityStateFilter] = useState(() => (restored?.area.city ? restored.area.state : null));
  const [metroFilter, setMetroFilter] = useState(() => restored?.area.metro || null);
  // A named area that is not a city in the data (Seaside, WaterColor, ...):
  // a place id from places.js, matched on coordinates. Mutually exclusive
  // with city/metro, like city is with metro.
  const [placeFilter, setPlaceFilter] = useState(
    () => (restored?.area.place && PLACE_BY_ID[restored.area.place] ? restored.area.place : null));
  const activePlace = placeFilter ? PLACE_BY_ID[placeFilter] || null : null;
  // The selected city's key in loadedAreasRef ('c:<city>|<state>')
  const cityKey = cityFilter !== 'all' ? `c:${cityFilter}|${cityStateFilter || ''}` : null;
  // Bumped when an area is picked (and again when a sparse one's roster
  // arrives): the map frames the area. Clearing the area leaves the camera.
  const [fitKey, setFitKey] = useState(0);
  // The database's city index (/api/cities), what the search box offers
  const [cityIndex, setCityIndex] = useState(null);
  const [gradeFilter, setGradeFilter] = useState(() => restored?.grades || []);

  // Progressive loading from the D1 API when it is reachable
  const [mapView, setMapView] = useState(null); // { zoom, bounds:{w,s,e,n} }
  const mapViewRef = useRef(null);
  const [apiReady, setApiReady] = useState(false);
  const [dbTotal, setDbTotal] = useState(null); // true database size, from the API
  const [loadingArea, setLoadingArea] = useState(null); // city/metro being fetched
  const apiAvailableRef = useRef(false);
  const knownIdsRef = useRef(new Set());
  const coveredBoxesRef = useRef([]); // boxes fully fetched (not row-capped)
  // Bumped whenever coveredBoxesRef changes, so "is the view complete?" recomputes
  const [coverTick, setCoverTick] = useState(0);
  // The database's true totals per grid cell, for the zoomed-out map (mapCells.js)
  const [mapCells, setMapCells] = useState(null);
  // Finer cells for the area on screen (mapCells.js): loaded tiles by key,
  // the ones being asked for, and when each failed (asked again a minute on)
  const cellTilesRef = useRef(new Map());
  const tileAskRef = useRef(new Set());
  const tileFailRef = useRef(new Map());
  const [tileTick, setTileTick] = useState(0);
  const inFlightRef = useRef(new Set());
  const loadedAreasRef = useRef(new Set()); // cities/metros fully loaded
  // The last around-the-user load: where it was asked from, and for which cells
  const nearFetchRef = useRef(null);
  const nearCellsRef = useRef(null);

  // Open the map on the user's own location (mobile-first): watch the GPS
  // from load, center there when the fix is near covered data, and keep the
  // map's you-are-here dot on the latest position.
  const [userPos, setUserPos] = useState(null);
  const [flyTo, setFlyTo] = useState(null);
  // Set when a fix came from the map's own GPS button — that control moves
  // the camera itself, so the auto-center effect must stand down.
  const gpsFromControlRef = useRef(false);
  // Set when the user picks a city, metro or place: the camera is theirs
  // now, so a location fix that lands later must not fly it back to them
  // (owner, 2026-12-11: an iPhone's first fix can take seconds, and picking
  // Austin from Dallas ended on Dallas). The GPS button still moves it.
  // A restored view counts too: the user left the map there.
  const areaPickedRef = useRef(!!restored || !!nearLink);
  // A restored area keeps the restored camera: its roster arriving must not
  // re-frame it (cleared by the next area pick)
  const keepRestoredViewRef = useRef(!!restored);
  // The on-open location ask: 'asking', 'found', or 'failed' (denied, no fix,
  // or no answer at all), which offers "Show restaurants near me" instead
  const [openLocate, setOpenLocate] = useState('asking');
  const [locatePromptClosed, setLocatePromptClosed] = useState(false);
  // Where the next GPS-button result came from, for the 'locate' event
  const locateViaRef = useRef('button');
  // RestaurantMap fills this with "do what a tap on the GPS button does"
  const locateRef = useRef(null);

  // Theme: 'auto' follows the OS until the user flips the header toggle,
  // after which their choice is persisted. index.html applies the same
  // logic pre-hydration so first paint never flashes the wrong theme.
  const [themePref, setThemePref] = useState(() => {
    try { return localStorage.getItem('ds-theme') || 'auto'; } catch { return 'auto'; }
  });
  const [systemDark, setSystemDark] = useState(
    () => window.matchMedia('(prefers-color-scheme: dark)').matches);
  useEffect(() => {
    const mq = window.matchMedia('(prefers-color-scheme: dark)');
    const onChange = e => setSystemDark(e.matches);
    mq.addEventListener('change', onChange);
    return () => mq.removeEventListener('change', onChange);
  }, []);
  const dark = themePref === 'auto' ? systemDark : themePref === 'dark';
  useEffect(() => {
    document.documentElement.classList.toggle('dark', dark);
    // Keep the browser/OS chrome (status bar, tab strip) matching the app
    document.querySelectorAll('meta[name="theme-color"]')
      .forEach(m => m.setAttribute('content', dark ? '#0f172a' : '#ffffff'));
    setUserProperties({ theme: dark ? 'dark' : 'light' });
  }, [dark]);
  const toggleTheme = useCallback(() => {
    setThemePref(prev => {
      const wasDark = prev === 'auto'
        ? window.matchMedia('(prefers-color-scheme: dark)').matches
        : prev === 'dark';
      const next = wasDark ? 'light' : 'dark';
      try { localStorage.setItem('ds-theme', next); } catch { /* storage blocked */ }
      track('theme_toggle', { theme: next });
      return next;
    });
  }, []);

  // Debounce search
  useEffect(() => {
    const timer = setTimeout(() => setDebouncedSearch(searchTerm), 300);
    return () => clearTimeout(timer);
  }, [searchTerm]);
  // Analytics: one 'search' per settled term (typing paused 1.5 s), so a
  // word typed letter by letter is one search, not seven.
  // (a search restored from this tab's last view was already counted)
  const lastTrackedSearchRef = useRef(restored?.q ? cleanSearchTerm(restored.q) || '' : '');
  useEffect(() => {
    const term = cleanSearchTerm(searchTerm);
    if (!term || term === lastTrackedSearchRef.current) return;
    const timer = setTimeout(() => {
      lastTrackedSearchRef.current = term;
      track('search', { search_term: term });
    }, 1500);
    return () => clearTimeout(timer);
  }, [searchTerm]);

  // Every accepted fix re-sorts the nearest-first list and moves the map
  // dot, so take a new one only after ~25m of real movement — raw GPS
  // jitter would otherwise churn the whole result list every second.
  const lastPosRef = useRef(null);
  const applyUserPos = useCallback(pos => {
    const last = lastPosRef.current;
    if (last) {
      const dLat = pos.lat - last.lat;
      const dLng = (pos.lng - last.lng) * Math.cos((pos.lat * Math.PI) / 180);
      // A much sharper fix in the same spot still counts: the low-score
      // alert waits for an accurate one before it says "you're at".
      const sharper = pos.accuracy > 0 && (!(last.accuracy > 0) || pos.accuracy < last.accuracy - 20);
      if (Math.hypot(dLat, dLng) * 111320 < 25 && !sharper) return; // degrees → meters
    }
    lastPosRef.current = pos;
    setUserPos(pos);
  }, []);

  // On open: ask for the location once, quickly, then watch it precisely.
  // Until 2026-12-08 this was a single high-accuracy watch whose errors were
  // dropped: an iPhone that answered "unavailable" (they do, now and then, on
  // a first ask), timed out on a GPS fix indoors, or never showed the prompt
  // left the map on the whole country with no word and no way back but the
  // small GPS button (Jordan's phone, 2026-12-07). Now a coarse fix (Wi-Fi or
  // cell tower, or one from the last two minutes) centers the map, a failed
  // ask is retried once, the precise watch follows for the at-restaurant
  // alert, and when nothing works within twelve seconds a phone shows
  // "Show restaurants near me" (a tap re-asks, which re-prompts where the
  // browser allows it, and explains a block). A computer shows nothing: there
  // the silence is usually the browser's own location prompt still waiting,
  // and a fix that comes late still centers the map (owner, 2026-12-18). Each
  // outcome is a 'locate' event with via 'load': whether a fix was found,
  // never where.
  useEffect(() => {
    let settled = false;
    const settle = result => {
      if (settled) return;
      settled = true;
      track('locate', { result, via: 'load' });
      setOpenLocate(result === 'found' ? 'found' : 'failed');
    };
    if (!navigator.geolocation) { settle('unsupported'); return undefined; }
    let watchId = null;
    let retryTimer = null;
    let tries = 0;
    const onPos = pos => {
      settle('found');
      applyUserPos({ lat: pos.coords.latitude, lng: pos.coords.longitude, accuracy: pos.coords.accuracy });
    };
    // High accuracy so the low-score alert can tell neighbours apart. The
    // watch only runs while the page is open.
    const startWatch = () => {
      if (watchId !== null) return;
      watchId = navigator.geolocation.watchPosition(onPos, err => {
        if (err && err.code === 1) settle('denied');
      }, { enableHighAccuracy: true, timeout: 20000, maximumAge: 60000 });
    };
    const quick = () => navigator.geolocation.getCurrentPosition(
      pos => { onPos(pos); startWatch(); },
      err => {
        if (err && err.code === 1) { settle('denied'); return; }
        tries += 1;
        if (tries < 2) { retryTimer = setTimeout(quick, 1500); return; }
        startWatch(); // a slow GPS may still answer the watch
        settle(err && err.code === 3 ? 'timeout' : 'unavailable');
      },
      { enableHighAccuracy: false, timeout: 10000, maximumAge: 120000 },
    );
    quick();
    // A prompt nobody answered, or a browser that never asked
    const noAnswer = setTimeout(() => settle('no_answer'), 12000);
    return () => {
      clearTimeout(noAnswer);
      clearTimeout(retryTimer);
      if (watchId !== null) navigator.geolocation.clearWatch(watchId);
    };
  }, [applyUserPos]);

  // Once we know where the user is, "nearest first" is the most useful
  // default ordering — but never override a sort they chose explicitly.
  useEffect(() => {
    if (userPos && !sortTouchedRef.current) setSortBy('distance');
  }, [userPos]);

  // The map's GPS button got a fix: the GeolocateControl flies the camera
  // there itself, so just record the position (it powers the you-are-here
  // dot, "Nearest first" sorting, and the distance on preview cards).
  const handleGeolocate = useCallback(pos => {
    if (!gpsFromControlRef.current) track('locate', { result: 'found', via: locateViaRef.current });
    gpsFromControlRef.current = true;
    applyUserPos(pos);
  }, [applyUserPos]);

  // A tap on the GPS button found no location: say why, briefly. The button
  // stays live, so the fix is a settings change and one more tap away.
  const [locateNotice, setLocateNotice] = useState(null); // { text, key }
  const handleGeolocateError = useCallback(kind => {
    track('locate', { result: kind || 'unavailable', via: locateViaRef.current });
    locateViaRef.current = 'button';
    setLocateNotice({ text: LOCATE_MESSAGES[kind] || LOCATE_MESSAGES.unavailable, key: Date.now() });
  }, []);
  useEffect(() => {
    if (!locateNotice) return;
    const timer = setTimeout(() => setLocateNotice(null), 12000);
    return () => clearTimeout(timer);
  }, [locateNotice]);
  // "Show restaurants near me" (offered when the on-open ask found nothing):
  // the same as a tap on the GPS button, called inside the tap itself so
  // the browser sees the user asking
  const locateFromPrompt = useCallback(() => {
    setLocatePromptClosed(true);
    locateViaRef.current = 'prompt';
    if (locateRef.current) locateRef.current();
  }, []);

  // "Near me": the list and map show only recent C/F grades within half a
  // mile of the user, nearest first. Location is read only while the page
  // is open (the watch above); nothing is stored or sent anywhere.
  const [nearMe, setNearMe] = useState(false);
  const toggleNearMe = useCallback(() => {
    if (nearMe) { setNearMe(false); track('near_me', { action: 'off' }); return; }
    if (!navigator.geolocation) { handleGeolocateError('unsupported'); return; }
    setNearMe(true);
    track('near_me', { action: 'on' });
    if (!lastPosRef.current) {
      navigator.geolocation.getCurrentPosition(
        pos => applyUserPos({
          lat: pos.coords.latitude, lng: pos.coords.longitude, accuracy: pos.coords.accuracy,
        }),
        err => {
          handleGeolocateError(err && err.code === 1 ? 'denied' : 'unavailable');
          setNearMe(false);
        },
        { enableHighAccuracy: true, timeout: 15000, maximumAge: 60000 },
      );
    }
  }, [nearMe, applyUserPos, handleGeolocateError]);
  // Any other filter or a search is a different question: Near me steps aside
  const otherFilters = `${cityFilter}|${cityStateFilter}|${metroFilter}|${placeFilter}|${gradeFilter.join('')}|${debouncedSearch}`;
  const otherFiltersRef = useRef(otherFilters);
  useEffect(() => {
    if (otherFiltersRef.current === otherFilters) return;
    otherFiltersRef.current = otherFilters;
    setNearMe(false);
  }, [otherFilters]);

  // Turning Near me on frames the user's surroundings
  useEffect(() => {
    if (nearMe && userPos) {
      setFlyTo({ lng: userPos.lng, lat: userPos.lat, zoom: 15, key: Date.now() });
    }
    // Only when the mode turns on or the first fix lands, not on every move
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [nearMe, !!userPos]);

  // The at-restaurant alert. A dismissed restaurant stays quiet for the rest
  // of the browser session.
  const [dismissedAlerts, setDismissedAlerts] = useState(() => {
    try { return new Set(JSON.parse(sessionStorage.getItem('ds-alert-dismissed') || '[]')); }
    catch { return new Set(); }
  });
  const dismissAlert = useCallback(id => {
    setDismissedAlerts(prev => {
      const next = new Set(prev).add(id);
      try { sessionStorage.setItem('ds-alert-dismissed', JSON.stringify([...next])); } catch { /* storage blocked */ }
      return next;
    });
  }, []);
  const atAlert = useMemo(
    () => lowScoreAt(allData, userPos, { dismissed: dismissedAlerts }),
    [allData, userPos, dismissedAlerts]);
  // A short buzz the first time each alert appears (Android; iOS ignores it)
  const buzzedRef = useRef(new Set());
  useEffect(() => {
    const id = atAlert?.r?.i;
    if (!id || buzzedRef.current.has(id)) return;
    buzzedRef.current.add(id);
    track('near_me_alert_shown', restaurantParams(atAlert.r));
    try { navigator.vibrate?.(200); } catch { /* not supported */ }
  }, [atAlert]);

  // Center on the user only when we actually cover their area (~within
  // 100km of any loaded restaurant) — recentring onto an empty map would
  // be worse than the default nationwide view. A phone opens at street level
  // as far as the fix's accuracy allows, a computer at 12.5 as before
  // (`locate`, RestaurantMap; owner, 2026-12-22).
  useEffect(() => {
    if (!userPos || flyTo || allData.length === 0) return;
    if (gpsFromControlRef.current) return; // GPS button already moved the camera
    if (areaPickedRef.current) return; // the user went to an area of their own
    const near = allData.some(r =>
      r.lt && r.ln &&
      Math.abs(r.lt - userPos.lat) < 0.9 &&
      Math.abs(r.ln - userPos.lng) < 0.9);
    if (near) {
      setFlyTo({
        lng: userPos.lng, lat: userPos.lat, accuracy: userPos.accuracy, locate: true, key: Date.now(),
      });
    }
  }, [userPos, allData, flyTo]);

  // Load data
  useEffect(() => {
    async function load() {
      setLoading(true);
      try {
        // Embedded data.js is the only bulk source: it is refreshed weekly by
        // CI and deployed with the site. The D1 API layers uncapped records
        // on top once probed.
        if (window.DATA && Array.isArray(window.DATA) && window.DATA.length > 0) {
          const seeded = window.DATA.map(ensureVettedFields);
          for (const r of seeded) if (r.i) knownIdsRef.current.add(r.i);
          embeddedCountRef.current = seeded.length;
          commitPool(seeded);
          setSourceAreas(newestByArea(seeded));
          openDeepLink(seeded);
          openNearLink(seeded);
        } else {
          setError('Failed to load restaurant data. Please refresh.');
        }
      } catch (err) {
        console.error('Data load failed:', err);
        setError('Failed to load restaurant data. Please refresh.');
      } finally {
        setLoading(false);
        // Remove loading overlay
        const overlay = document.getElementById('loading-overlay');
        if (overlay) {
          overlay.classList.add('fade-out');
          setTimeout(() => overlay.remove(), 500);
        }
      }
    }
    load();
    // Probe the D1 API once; when reachable it reports the true database
    // size (the search pill's count) and switches on the lazy loaders below:
    // the area in view, the area around the user, a selected city or place.
    //
    // NEVER load the whole database here. Until 2026-11-28 a background sync
    // streamed every record into memory after the first paint. At 500k
    // restaurants that was 185 MB of JSON per visit and a 3.8 GB page: every
    // iPhone browser killed the tab within 20 seconds of opening the site
    // ("Can't open this page"), with no interaction at all.
    probeApi().then(probe => {
      if (!probe) return;
      apiAvailableRef.current = true;
      setApiReady(true);
      setDbTotal(probe.total);
      setCityIndex(indexCities(probe.cities));
      // The zoomed-out map's true totals (one small, edge-cached request)
      fetchMapCells().then(cells => { if (cells) setMapCells(cells); });
    });
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  // What the user is using right now, read by the pool trim below
  const poolUseRef = useRef({});
  poolUseRef.current = {
    city: cityFilter !== 'all' ? cityFilter : null,
    state: cityFilter !== 'all' ? cityStateFilter : null,
    metro: metroFilter,
    place: activePlace,
    areaKey: metroFilter ? `m:${metroFilter}` : cityKey
      || (activePlace ? `p:${activePlace.id}` : null),
    ids: [preview?.i, selectedRestaurant?.i].filter(Boolean),
  };

  // Merge lazily-loaded records into the pool (dedup by id). The on-demand
  // part of the pool is capped (recordPool.js): past the limit the
  // oldest-loaded records the user is not using are dropped, and the areas
  // they came from load again on the next visit.
  const mergeRecords = useCallback((records) => {
    const fresh = [];
    const known = [];
    for (const r of records) {
      if (!r.i) continue;
      if (!knownIdsRef.current.has(r.i)) {
        knownIdsRef.current.add(r.i);
        fresh.push(ensureVettedFields(r));
      } else if (r.lt && r.ln && coordsPlausible(r.lt, r.ln, r.s)) {
        known.push(r);
      }
    }
    // A held record with no pin (an embedded one D1 has pinned since) takes
    // the load's coordinates
    const pinned = known.length ? fillMissingCoords(poolRef.current, known) : null;
    if (!fresh.length) {
      if (pinned) commitPool(pinned);
      return;
    }
    let next = [...(pinned || poolRef.current), ...fresh];
    if (next.length - embeddedCountRef.current > LAZY_LIMIT) {
      const use = poolUseRef.current;
      const view = mapViewRef.current;
      const { pool, evicted } = trimLazy(next, embeddedCountRef.current, {
        protect: makeProtector({
          boxes: [
            // The area in view, once zoomed in enough for viewport loads (a
            // nationwide view would protect everything)
            view && view.zoom >= VIEWPORT_ZOOM ? viewLoadBox(view.bounds) : null,
            // What the at-restaurant alert and Near me read
            boxAround(lastPosRef.current, NEAR_RADIUS_M + 300),
          ],
          city: use.city,
          state: use.state,
          metro: use.metro,
          inPlace: use.place ? (lat, lng) => placeContains(use.place, lat, lng) : null,
          ids: new Set(use.ids),
        }),
      });
      if (evicted.length) {
        next = pool;
        for (const r of evicted) knownIdsRef.current.delete(r.i);
        // Dropped areas must load again when revisited. The area in view
        // was protected (viewLoadBox), so a view that was complete stays
        // complete: the map keeps its pins instead of going back to cells.
        coveredBoxesRef.current = view && view.zoom >= VIEWPORT_ZOOM
          && boxCovered(coveredBoxesRef.current, view.bounds)
          ? [view.bounds] : [];
        setCoverTick(t => t + 1);
        loadedAreasRef.current = new Set(
          [...loadedAreasRef.current].filter(k => k === use.areaKey));
        // The box around the user was kept, the rest of its cells maybe not:
        // ask again once they move
        nearFetchRef.current = null;
        nearCellsRef.current = null;
      }
    }
    commitPool(next);
  }, [commitPool]);

  // Selecting a city or metro eagerly loads its COMPLETE roster (lite records,
  // one time per area) so the view isn't limited to the embedded per-city cap.
  useEffect(() => {
    const area = metroFilter ? { metro: metroFilter }
      : (cityFilter !== 'all' ? { city: cityFilter, state: cityStateFilter } : null);
    if (!area || !apiAvailableRef.current) return;
    const key = metroFilter ? `m:${metroFilter}` : cityKey;
    if (loadedAreasRef.current.has(key)) return;
    loadedAreasRef.current.add(key);
    const label = area.metro || cityAreaLabel(area.city, area.state);
    // A town the browser holds only a few pins of (any city of the index can
    // be picked now, not just the big ones) had little to frame: frame it
    // again once its roster is in.
    const inArea = area.metro ? r => r.m === area.metro
      : r => r.c === area.city && (!area.state || r.s === area.state);
    let held = 0;
    for (const r of poolRef.current) {
      if (r.lt && r.ln && inArea(r) && ++held >= REFRAME_BELOW) break;
    }
    setLoadingArea(label);
    fetchAreaFromApi(area).then(records => {
      mergeRecords(records);
      setLoadingArea(prev => (prev === label ? null : prev));
      if (records.length === 0) loadedAreasRef.current.delete(key); // allow retry
      else if (held < REFRAME_BELOW && poolUseRef.current.areaKey === key && !keepRestoredViewRef.current) {
        setFitKey(k => k + 1);
      }
    }).catch(() => {
      loadedAreasRef.current.delete(key);
      setLoadingArea(prev => (prev === label ? null : prev));
    });
  }, [cityFilter, cityStateFilter, cityKey, metroFilter, mergeRecords, apiReady]);

  // Selecting a place eagerly loads everything inside its bounding box, so
  // the full D1 roster appears (the embedded per-city cap leaves most of a
  // small beach town to the API). The box then counts as viewport-covered.
  useEffect(() => {
    const place = activePlace;
    if (!place || !apiAvailableRef.current) return;
    const key = `p:${place.id}`;
    if (loadedAreasRef.current.has(key)) return;
    loadedAreasRef.current.add(key);
    setLoadingArea(place.label);
    fetchBboxFromApi(place.bbox).then(({ records, truncated }) => {
      mergeRecords(records);
      setLoadingArea(prev => (prev === place.label ? null : prev));
      if (!truncated) { coveredBoxesRef.current.push(place.bbox); setCoverTick(t => t + 1); }
      if (records.length === 0) loadedAreasRef.current.delete(key); // allow retry
    }).catch(() => {
      loadedAreasRef.current.delete(key);
      setLoadingArea(prev => (prev === place.label ? null : prev));
    });
  }, [activePlace, mergeRecords, apiReady]);

  // A lite record was opened and its full detail fetched: upgrade it in place.
  const upgradeRecord = useCallback((full) => {
    const rec = ensureVettedFields(full);
    commitPool(poolRef.current.map(x => (x.i === rec.i ? { ...x, ...rec } : x)));
  }, [commitPool]);

  // Shareable deep link: #r/<id> opens that restaurant's full report on load
  // (fetched from the API when it isn't in the embedded dataset). The report
  // the user had open before a reload or Back opens where the map was left.
  function openDeepLink(seeded) {
    const id = reportIdFromHash(window.location.hash);
    if (!id) return;
    const sameAsRestored = restored?.report === id;
    const openRec = (rec) => {
      setPreview(rec);
      setSelectedRestaurant(rec);
      track('view_report', { ...restaurantParams(rec), via: deepLinkVia(document.referrer, window.location.host) });
      if (rec.lt && rec.ln && !sameAsRestored) setFlyTo({ lng: rec.ln, lat: rec.lt, zoom: 16, key: Date.now() });
    };
    const rec = seeded.find(x => x.i === id);
    if (rec) {
      openRec(rec);
    } else {
      fetchRestaurantDetail(id).then(full => {
        if (!full) return;
        const vetted = ensureVettedFields(full);
        mergeRecords([vetted]);
        openRec(vetted);
      });
    }
  }

  // "See nearby on the map": mark the place's pin (the halo `preview` draws)
  // and, when the link carried no position, fly there once it is known. The
  // link is then cleared from the address bar, so a reload or Back returns
  // to the map as the user leaves it, not to the link.
  function openNearLink(seeded) {
    const near = nearRef.current;
    if (!near) return;
    window.history.replaceState(null, '', window.location.pathname + window.location.search);
    const mark = (rec) => {
      setPreview(rec);
      track('view_nearby', { ...restaurantParams(rec), via: deepLinkVia(document.referrer, window.location.host) });
      if (near.lat == null && rec.lt && rec.ln) setFlyTo({ lng: rec.ln, lat: rec.lt, zoom: NEAR_ZOOM, key: Date.now() });
    };
    const rec = seeded.find(x => x.i === near.id);
    if (rec) {
      mark(rec);
    } else {
      fetchRestaurantDetail(near.id).then(full => {
        if (!full) return;
        const vetted = ensureVettedFields(full);
        mergeRecords([vetted]);
        mark(vetted);
      });
    }
  }

  // The open report is a page of its own in the browser's history: opening
  // one adds an entry (#r/<id>, copy-pasteable), so the phone's Back button
  // or swipe closes the report and leaves the map, its zoom, filters and
  // list exactly as they were (owner, 2026-12-14: Back used to leave the
  // site, and coming back started over). Until then the hash was swapped in
  // place and Back skipped past the map.
  const reportEntryRef = useRef(false); // the current #r/ entry is one we added
  const hadReportRef = useRef(false);
  useEffect(() => {
    const id = selectedRestaurant?.i;
    const shown = reportIdFromHash(window.location.hash);
    // Until a report has been open, a #r/ link is still being opened
    // (openDeepLink, after the data loads): leave it
    if (!id && !hadReportRef.current) return;
    hadReportRef.current = true;
    if (id) {
      if (shown === id) return; // opened from the link itself, or by Forward
      const url = `${window.location.pathname}${window.location.search}#r/${id}`;
      if (reportEntryRef.current || shown) {
        window.history.replaceState({ dsReport: id }, '', url); // one report replaces another
      } else {
        window.history.pushState({ dsReport: id }, '', url);
        reportEntryRef.current = true;
      }
    } else if (shown) {
      if (reportEntryRef.current) {
        reportEntryRef.current = false;
        window.history.back(); // drop the report's entry: Forward can reopen it
      } else {
        window.history.replaceState(null, '', window.location.pathname + window.location.search);
      }
    }
  }, [selectedRestaurant]);

  // Back (or Forward) moved between the map and a report
  useEffect(() => {
    const onPop = () => {
      const id = reportIdFromHash(window.location.hash);
      if (!id) {
        reportEntryRef.current = false;
        setSelectedRestaurant(null);
        setPreview(null);
        return;
      }
      const rec = poolRef.current.find(x => x.i === id);
      if (!rec) return;
      reportEntryRef.current = true;
      setPreview(rec);
      setSelectedRestaurant(prev => (prev?.i === id ? prev : rec));
    };
    window.addEventListener('popstate', onPop);
    return () => window.removeEventListener('popstate', onPop);
  }, []);

  // Remember this tab's view (camera, filters, search, area, sort, open
  // card) in sessionStorage, so a reload, or coming back from a restaurant
  // page or another site, lands where the user left (owner, 2026-12-14).
  // It stays on the device, ends with the tab and is never sent anywhere.
  useEffect(() => {
    if (!mapView?.center) return;
    writeMapSession(tabStorage(), {
      center: mapView.center,
      zoom: mapView.zoom,
      grades: gradeFilter,
      area: {
        city: cityFilter !== 'all' ? cityFilter : null,
        state: cityFilter !== 'all' ? cityStateFilter : null,
        metro: metroFilter,
        place: placeFilter,
      },
      sort: sortBy,
      sortTouched: sortTouchedRef.current,
      q: debouncedSearch,
      report: selectedRestaurant?.i || null,
    });
  }, [mapView, gradeFilter, cityFilter, cityStateFilter,
      metroFilter, placeFilter, sortBy, debouncedSearch, selectedRestaurant]);

  const closeReport = useCallback(() => {
    setSelectedRestaurant(null);
    setPreview(null);
  }, []);

  // Viewport changed: remember it, and (when zoomed in) lazy-load its records.
  const handleViewportChange = useCallback(({ zoom, bounds, center }) => {
    setMapView({ zoom, bounds, center });
    mapViewRef.current = { zoom, bounds, center };
    if (!apiAvailableRef.current || zoom < VIEWPORT_ZOOM) return;

    // Pad the box ~18% so small pans don't re-fetch
    const padX = (bounds.e - bounds.w) * 0.18;
    const padY = (bounds.n - bounds.s) * 0.18;
    const box = {
      w: bounds.w - padX, s: bounds.s - padY,
      e: bounds.e + padX, n: bounds.n + padY,
    };
    const contains = (a, b) => a.w <= b.w && a.s <= b.s && a.e >= b.e && a.n >= b.n;
    if (coveredBoxesRef.current.some(c => contains(c, box))) return;

    const key = [box.w, box.s, box.e, box.n].map(v => v.toFixed(3)).join(',');
    if (inFlightRef.current.has(key)) return;
    inFlightRef.current.add(key);

    fetchBboxFromApi(box).then(({ records, truncated, box: asked }) => {
      inFlightRef.current.delete(key);
      mergeRecords(records);
      // Only mark fully covered when the API returned everything in the box
      // (the grid-snapped one it was asked for, which contains `box`); a
      // capped result means denser-than-one-page, so allow a tighter refetch.
      if (!truncated) {
        coveredBoxesRef.current.push(asked || box);
        if (coveredBoxesRef.current.length > 60) coveredBoxesRef.current.shift();
        setCoverTick(t => t + 1);
      }
    }).catch(() => { inFlightRef.current.delete(key); });
  }, [mergeRecords]);

  // Make sure every restaurant around the user is loaded (the embedded file
  // keeps only each city's newest), so neither the alert nor the Near me
  // list misses a low scorer. One ~1 km box per ~300 m of movement.
  useEffect(() => {
    if (!userPos || !apiReady) return;
    const last = nearFetchRef.current;
    if (last) {
      const dLat = userPos.lat - last.lat;
      const dLng = (userPos.lng - last.lng) * Math.cos((userPos.lat * Math.PI) / 180);
      if (Math.hypot(dLat, dLng) * 111320 < 300) return;
    }
    nearFetchRef.current = userPos;
    const dLat = (NEAR_RADIUS_M + 300) / 111320;
    const dLng = dLat / Math.max(0.2, Math.cos((userPos.lat * Math.PI) / 180));
    // The request is the grid cell(s) around this box (areaGrid.js), never
    // the box itself: the server must not learn where the user stands. A
    // move that stays inside the same cells asks for nothing new.
    const want = bboxParam({
      w: userPos.lng - dLng, s: userPos.lat - dLat, e: userPos.lng + dLng, n: userPos.lat + dLat,
    });
    if (nearCellsRef.current === want) return;
    nearCellsRef.current = want;
    fetchBboxFromApi({
      w: userPos.lng - dLng, s: userPos.lat - dLat, e: userPos.lng + dLng, n: userPos.lat + dLat,
    }).then(({ records }) => {
      mergeRecords(records);
      if (records.length === 0) nearCellsRef.current = null; // API down: retry on the next move
    }).catch(() => { nearFetchRef.current = null; nearCellsRef.current = null; });
  }, [userPos, apiReady, mergeRecords]);

  // What the search box offers besides the city index: the loaded records'
  // metro areas (50+ records) and cities (by city and state, for towns the
  // index leaves out), and every named place (places.js), even with no
  // record loaded: its roster lives in D1 and loads on selection.
  const areaOptions = useMemo(() => {
    const metros = new Map();
    const cities = new Map();
    const placeCounts = new Map();
    const tally = (map, key, init, r) => {
      let e = map.get(key);
      if (!e) map.set(key, e = { ...init, n: 0, lats: [], lngs: [], states: new Map() });
      e.n++;
      if (r.lt && r.ln) { e.lats.push(r.lt); e.lngs.push(r.ln); }
      if (r.s) e.states.set(r.s, (e.states.get(r.s) || 0) + 1);
    };
    for (const r of allData) {
      if (r.m) tally(metros, r.m, { metro: r.m }, r);
      if (r.c) tally(cities, `${r.c}|${r.s || ''}`, { city: r.c, state: r.s || null }, r);
      // Places are geographic: count by coordinates (envelope pre-check
      // keeps this to a handful of records per pass).
      if (r.lt && r.ln && inBox(PLACES_ENVELOPE, r.lt, r.ln)) {
        for (const p of PLACES) {
          if (placeContains(p, r.lt, r.ln)) placeCounts.set(p.id, (placeCounts.get(p.id) || 0) + 1);
        }
      }
    }
    // The median pin: a stray pin hundreds of miles off cannot move it
    const centre = e => ({ lat: median(e.lats), lng: median(e.lngs) });
    const topState = e => [...e.states].sort((a, b) => b[1] - a[1])[0]?.[0] || null;
    return {
      metros: [...metros.values()].filter(e => e.n >= 50).map(e => ({
        label: e.metro, metro: e.metro, state: topState(e), n: e.n, ...centre(e),
      })),
      cities: [...cities.values()].map(e => ({ city: e.city, state: e.state, n: e.n, ...centre(e) })),
      places: PLACES.map(p => ({
        label: p.label, place: p.id, state: p.state || null, aliases: p.aliases,
        n: placeCounts.get(p.id) || 0,
        lat: (p.bbox.s + p.bbox.n) / 2, lng: (p.bbox.w + p.bbox.e) / 2,
      })),
    };
  }, [allData]);
  const searchAreas = useMemo(() => ({
    cities: mergeCities(cityIndex, areaOptions.cities),
    metros: areaOptions.metros,
    places: areaOptions.places,
  }), [cityIndex, areaOptions]);

  // One call sets the whole area selection consistently: a city, a metro or
  // a place, never two at once. Picked from the search box's suggestions
  // (the city dropdown is gone since 2026-12-11).
  const selectArea = useCallback((opt) => {
    track('select_area', {
      area: opt.label || opt.metro || opt.city || '',
      area_type: opt.place ? 'place' : opt.metro ? 'metro' : 'city',
    });
    const isCity = !opt.place && !opt.metro && !!opt.city && opt.city !== 'all';
    setCityFilter(isCity ? opt.city : 'all');
    setCityStateFilter(isCity ? (opt.state || null) : null);
    setMetroFilter(opt.place ? null : (opt.metro || null));
    setPlaceFilter(opt.place || null);
    setFitKey(k => k + 1);
    areaPickedRef.current = true;
    keepRestoredViewRef.current = false;
    // The pick clears the search text: clear the debounced copy in the same
    // render, so the narrow effect does not run 300 ms later, mid-fit, and
    // pull the camera back toward where it started
    setDebouncedSearch('');
  }, []);

  // The search box's area pill: back to every area, camera where it is
  const clearArea = useCallback(() => {
    setCityFilter('all');
    setCityStateFilter(null);
    setMetroFilter(null);
    setPlaceFilter(null);
  }, []);

  // Filtered + sorted data
  const nearList = useMemo(
    () => (nearMe ? lowScoresNear(allData, userPos).map(x => x.r) : null),
    [nearMe, allData, userPos]);

  const filtered = useMemo(() => {
    // Near me replaces the other filters: it is its own question
    if (nearList) return nearList;
    let data = allData;

    // City filter
    if (cityFilter !== 'all') {
      data = data.filter(r => r.c === cityFilter && (!cityStateFilter || r.s === cityStateFilter));
    }
    // Metro filter
    if (metroFilter) {
      data = data.filter(r => r.m === metroFilter);
    }
    // Place filter: geographic, so coordless records can't qualify
    if (activePlace) {
      data = data.filter(r => r.lt && r.ln && placeContains(activePlace, r.lt, r.ln));
    }

    // Grade filter
    if (gradeFilter.length > 0) {
      data = data.filter(r => gradeFilter.includes(r.vg));
    }

    // Search
    if (debouncedSearch) {
      const q = debouncedSearch.toLowerCase();
      data = data.filter(r =>
        (r.n && r.n.toLowerCase().includes(q)) ||
        (r.a && r.a.toLowerCase().includes(q)) ||
        (r.z && r.z.includes(q))
      );
    }

    // Sort
    const sorted = [...data];
    switch (sortBy) {
      case 'distance': {
        if (!userPos) {
          sorted.sort((a, b) => (b.d || '').localeCompare(a.d || ''));
          break;
        }
        // Squared equirectangular distance — monotonic with true distance,
        // cheap enough to run over the whole result set. No coords sorts last.
        const cosLat = Math.cos((userPos.lat * Math.PI) / 180);
        const dist = r => (r.lt && r.ln)
          ? (r.lt - userPos.lat) ** 2 + ((r.ln - userPos.lng) * cosLat) ** 2
          : Infinity;
        sorted.sort((a, b) => dist(a) - dist(b));
        break;
      }
      case 'score-asc':
        sorted.sort((a, b) => (a.rs || 0) - (b.rs || 0));
        break;
      case 'score-desc':
        sorted.sort((a, b) => (b.rs || 0) - (a.rs || 0));
        break;
      case 'name-asc':
        sorted.sort((a, b) => (a.n || '').localeCompare(b.n || ''));
        break;
      default: // date-desc
        sorted.sort((a, b) => (b.d || '').localeCompare(a.d || ''));
    }

    return sorted;
  }, [nearList, allData, cityFilter, cityStateFilter, metroFilter, activePlace, gradeFilter, debouncedSearch, sortBy, userPos]);

  // The list and header count mirror the VISIBLE map exactly, at every zoom
  // (the map reports bounds that exclude the sidebar/header/sheet overlays).
  // Coordless records still surface during a text search — that's the only
  // way to reach them. The MAP always gets the full filtered set — it
  // clusters, so density isn't a problem.
  const visible = useMemo(() => {
    if (!mapView || nearList) return filtered;
    const { w, s, e, n } = mapView.bounds;
    return filtered.filter(r => (r.lt && r.ln)
      ? (r.ln >= w && r.ln <= e && r.lt >= s && r.lt <= n)
      : !!debouncedSearch);
  }, [filtered, mapView, debouncedSearch, nearList]);

  // Zoomed out, the records in view are only a sample (data.js keeps each
  // city's newest; the area in view loads from z9 and up to 5,000 rows a
  // box), so the map draws its donuts and the header counts from the
  // database's per-cell totals instead (mapCells.js), until every record in
  // view has loaded or the map is at street level. A question the cells
  // cannot answer (an area, a search, Near me) stays on records.
  const viewComplete = useMemo(
    () => !!mapView && boxCovered(coveredBoxesRef.current, mapView.bounds),
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [mapView, coverTick]);
  const narrowed = !!nearList || cityFilter !== 'all' || !!metroFilter || !!activePlace
    || !!debouncedSearch;
  // Would the map show cells here, given fine enough ones? Then the area on
  // screen asks for the finer level its zoom wants (one 1- or 2-degree tile
  // at a time, edge-cached; a tile is a few KB) and the map clusters them
  const cellZoom = mapView ? mapView.zoom : null;
  const cellsWanted = showCells({
    cells: mapCells, zoom: cellZoom, viewComplete, narrowed,
    viewportZoom: VIEWPORT_ZOOM, fineCovered: true,
  });
  const cellLevel = cellLevelForZoom(cellZoom);
  useEffect(() => {
    if (!cellsWanted || !mapView || cellLevel === 0) return;
    const { w, s, e, n } = mapView.bounds;
    const padX = (e - w) * 0.15, padY = (n - s) * 0.15;
    const want = tilesForBounds({ w: w - padX, s: s - padY, e: e + padX, n: n + padY }, cellLevel);
    const tiles = cellTilesRef.current;
    const now = Date.now();
    for (const t of want) { const have = tiles.get(t.key); if (have) have.used = now; }
    const ask = want.filter(t => !tiles.has(t.key) && !tileAskRef.current.has(t.key)
      && !(now - (tileFailRef.current.get(t.key) || 0) < 60000));
    if (!ask.length) return;
    for (const t of ask) tileAskRef.current.add(t.key);
    // One redraw for the whole view, not one per tile
    Promise.all(ask.map(t => fetchMapCellTile(t.level, t.ty, t.tx).then(cells => ({ t, cells }))))
      .then(results => {
        const at = Date.now();
        let added = 0;
        for (const { t, cells } of results) {
          tileAskRef.current.delete(t.key);
          if (cells) {
            tiles.set(t.key, { level: t.level, ty: t.ty, tx: t.tx, cells, used: at });
            tileFailRef.current.delete(t.key);
            added++;
          } else {
            tileFailRef.current.set(t.key, at);
          }
        }
        if (!added) return;
        const view = mapViewRef.current;
        trimTiles(tiles, new Set(view
          ? tilesForBounds(view.bounds, cellLevelForZoom(view.zoom)).map(t => t.key) : []));
        setTileTick(x => x + 1);
      });
  }, [cellsWanted, mapView, cellLevel]);
  const composedCells = useMemo(
    () => composeCells(mapCells, cellTilesRef.current),
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [mapCells, tileTick]);
  const fineCovered = useMemo(
    () => !!mapView && mapView.zoom >= FINE_ONLY_ZOOM
      && tilesCover(cellTilesRef.current, mapView.bounds, CELL_LEVELS.length - 1),
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [mapView, tileTick]);
  const cellsOn = showCells({
    cells: composedCells, zoom: cellZoom, viewComplete, narrowed,
    viewportZoom: VIEWPORT_ZOOM, fineCovered,
  });
  const shownCells = useMemo(
    () => (cellsOn ? filterCells(composedCells, gradeFilter) : null),
    [cellsOn, composedCells, gradeFilter]);
  const cellCount = useMemo(
    () => (shownCells ? countInBounds(shownCells, mapView ? mapView.bounds : null) : null),
    [shownCells, mapView]);

  // Camera signals: picking a city/metro/place re-frames the map to that
  // area (fitSignal, i.e. fitKey — a place fits to its own bounding box, so
  // it frames correctly even before any of its records have loaded);
  // clearing it leaves the camera alone. Grade and search changes only
  // ever zoom OUT to the nearest match if none is on screen (narrowSignal).
  // Sort and lazy-load merges never move the camera.
  const fitSignal = fitKey;
  const fitBox = activePlace ? activePlace.bbox : null;
  // The area currently narrowing the list: the search box's pill, empty
  // states and such
  const areaLabel = activePlace ? activePlace.label
    : (metroFilter || (cityFilter !== 'all' ? cityAreaLabel(cityFilter, cityStateFilter) : null));
  const narrowSignal = `${gradeFilter.join('')}|${debouncedSearch}`;

  // Full report, with where it was opened from
  const openReport = useCallback((rec, via) => {
    if (!rec) return;
    track('view_report', { ...restaurantParams(rec), via });
    setSelectedRestaurant(rec);
  }, []);

  // Marker tap → straight to the full report (2026-12-03: the preview card
  // that asked for one more tap is gone). `preview` still marks the pin.
  const handleMarkerClick = useCallback((restaurant) => {
    track('select_restaurant', { ...restaurantParams(restaurant), via: 'map' });
    setPreview(restaurant);
    // The sheet stays as it was: closing the card returns to the same list
    // and map (owner, 2026-12-14: opening a place reset the page).
    openReport(restaurant, 'map');
  }, [openReport]);

  const handleBackgroundClick = useCallback(() => {
    setPreview(prev => (prev ? null : prev));
    setStack(prev => (prev ? null : prev));
  }, []);

  // Terminal cluster (all one location): show its members in the list —
  // the sidebar on desktop, the raised bottom sheet on mobile.
  const handleStackClick = useCallback((records) => {
    const sorted = [...records].sort((a, b) => (a.n || '').localeCompare(b.n || ''));
    setPreview(null);
    setStack({ records: sorted });
    track('open_stack', { count: sorted.length });
    setSheetExpandKey(k => k + 1);
  }, []);

  // List card / search suggestion → full report. A search pick glides the
  // camera there; a list pick leaves the map and the sheet where they are
  // (`fly: 'ifHidden'` moves only when the place is off screen), so closing
  // the card goes straight back to the same list (owner, 2026-12-14).
  const focusRestaurant = useCallback((restaurant, { fly = true, via = 'list' } = {}) => {
    const rec = ensureVettedFields(restaurant);
    track('select_restaurant', { ...restaurantParams(rec), via });
    mergeRecords([rec]); // no-op if already loaded
    setPreview(rec);
    openReport(rec, via);
    if (fly === 'ifHidden') {
      const b = mapViewRef.current?.bounds;
      const inView = !b || !rec.lt || !rec.ln
        || (rec.lt >= b.s && rec.lt <= b.n && rec.ln >= b.w && rec.ln <= b.e);
      if (!inView) {
        setFlyTo(() => ({
          lng: rec.ln, lat: rec.lt,
          zoom: Math.max(15, mapViewRef.current?.zoom || 0),
          key: Date.now(),
        }));
      }
      return;
    }
    if (fly && rec.lt && rec.ln) {
      // A search or alert pick moves the map: lower the sheet so the place
      // shows when the card closes.
      setSheetCollapseKey(k => k + 1);
      // Deep enough that only same-address stacks remain grouped; a target
      // inside such a stack stays in its counted donut (the report
      // identifies it), otherwise it shows individually with a halo.
      setFlyTo(prev => ({
        lng: rec.ln, lat: rec.lt,
        zoom: Math.max(16.5, mapViewRef.current?.zoom || 0),
        key: Date.now(),
      }));
    }
  }, [mergeRecords, openReport]);

  // Esc dismisses the preview, then the stack (the modal handles its own Esc)
  useEffect(() => {
    if ((!preview && !stack) || selectedRestaurant) return;
    const onKey = e => {
      if (e.key !== 'Escape') return;
      if (preview) setPreview(null);
      else setStack(null);
    };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, [preview, stack, selectedRestaurant]);

  // Search suggestions rank nearest first, measured from the middle of the
  // map (where the user is looking), else from their own position.
  const searchOrigin = useMemo(() => {
    const b = mapView?.bounds;
    if (b) return { lat: (b.s + b.n) / 2, lng: (b.w + b.e) / 2 };
    return userPos ? { lat: userPos.lat, lng: userPos.lng } : null;
  }, [mapView, userPos]);

  const toggleGrade = useCallback((grade) => {
    setGradeFilter(prev => {
      const on = !prev.includes(grade);
      track('filter_grade', { grade, action: on ? 'on' : 'off' });
      return on ? [...prev, grade] : prev.filter(g => g !== grade);
    });
  }, []);

  // Small footer at the end of the results list: the static pages the map
  // itself never links to, the privacy policy above all.
  const siteLinks = (
    <nav aria-label="About DineScores" className="px-4 py-4 text-center text-[12px] font-semibold text-slate-400 dark:text-slate-500">
      <a href="/about/" className="hover:text-slate-700 dark:hover:text-slate-200">How grades work</a>
      <span aria-hidden="true"> · </span>
      <a href="/inspections/" className="hover:text-slate-700 dark:hover:text-slate-200">Browse by city</a>
      <span aria-hidden="true"> · </span>
      <a href="/alerts/" className="hover:text-slate-700 dark:hover:text-slate-200">Alerts</a>
      <span aria-hidden="true"> · </span>
      <a href="/privacy/" className="hover:text-slate-700 dark:hover:text-slate-200">Privacy</a>
      <span aria-hidden="true"> · </span>
      <a href="/contact/" className="hover:text-slate-700 dark:hover:text-slate-200">Contact</a>
    </nav>
  );

  // 'Nov 30, 2026'; 'Nov 2026' for a source that publishes only the month
  // (src/datePrecision.js: Huntsville TX's monthly lists)
  function formatDate(d, src) {
    if (!d) return 'N/A';
    return formatInspectionDate(d, src);
  }

  // Loading state — the HTML overlay handles it
  if (loading) return null;

  // Banner + scoped items while a co-located stack is open
  const listItems = stack ? stack.records : visible;
  // Zoomed out, the count is the database's (cells), not the sample's
  const shownTotal = !stack && cellCount != null ? cellCount : listItems.length;
  const countLabel = nearList
    ? `${listItems.length.toLocaleString()} low ${listItems.length === 1 ? 'score' : 'scores'} within ½ mi`
    : `${shownTotal.toLocaleString()} ${shownTotal === 1 ? 'location' : 'locations'}`;
  // Not once the user has zoomed in on an area by hand: they found their spot
  const showLocatePrompt = openLocate === 'failed' && !userPos && !locatePromptClosed
    && !selectedRestaurant && !searchOpen && !nearMe && !locateNotice
    && cityFilter === 'all' && !metroFilter && !activePlace
    && !(mapView && mapView.zoom >= VIEWPORT_ZOOM);
  const emptyState = nearList
    ? <NearMeEmpty locating={!userPos} />
    : <EmptyState areaLabel={areaLabel} />;
  const stackBanner = stack && (
    <div className="shrink-0 px-4 py-2.5 bg-brand-50/70 dark:bg-brand-900/20 border-b border-brand-100 dark:border-brand-900/40 flex items-center justify-between gap-2">
      <span className="text-xs font-bold text-brand-800 dark:text-brand-100 min-w-0 truncate">
        {stack.records.length} locations at {stack.records[0]?.a || 'this address'}
      </span>
      <button
        onClick={() => setStack(null)}
        className="shrink-0 inline-flex items-center gap-1 text-[11px] font-bold text-brand-700 dark:text-brand-100 hover:text-brand-900 dark:hover:text-white"
        aria-label="Back to all results"
      >
        <svg viewBox="0 0 20 20" width="12" height="12" fill="none">
          <path d="M6 6l8 8M14 6l-8 8" stroke="currentColor" strokeWidth="2" strokeLinecap="round"/>
        </svg>
        Show all
      </button>
    </div>
  );

  const sortSelect = (
    <select
      value={sortBy}
      onChange={e => { sortTouchedRef.current = true; setSortBy(e.target.value); track('sort_change', { sort: e.target.value }); }}
      className="text-xs font-semibold bg-transparent text-slate-500 dark:text-slate-400 border-0 outline-none cursor-pointer pr-1"
      aria-label="Sort results"
    >
      {userPos && <option value="distance">Nearest first</option>}
      <option value="date-desc">Recently inspected</option>
      <option value="score-asc">Worst score first</option>
      <option value="score-desc">Best score first</option>
      <option value="name-asc">Name A–Z</option>
    </select>
  );

  return (
    <div className="h-dvh relative overflow-hidden font-sans text-slate-900 dark:text-slate-100">
      {/* Map canvas */}
      <div className="absolute inset-0">
        <RestaurantMap
          restaurants={filtered}
          onMarkerClick={handleMarkerClick}
          onBackgroundClick={handleBackgroundClick}
          onStackClick={handleStackClick}
          onViewportChange={handleViewportChange}
          fitSignal={fitSignal}
          fitBox={fitBox}
          narrowSignal={narrowSignal}
          flyTo={flyTo}
          selectedId={preview?.i || selectedRestaurant?.i || null}
          dark={dark}
          onGeolocate={handleGeolocate}
          onGeolocateError={handleGeolocateError}
          userPos={userPos}
          cells={shownCells}
          locateRef={locateRef}
          initialView={restored ? { center: restored.center, zoom: restored.zoom }
            : nearLink?.lat != null ? { center: [nearLink.lng, nearLink.lat], zoom: NEAR_ZOOM } : null}
        />
      </div>

      {/* Floating header */}
      <div className="absolute top-0 inset-x-0 z-20 pt-safe pointer-events-none">
        <div className="px-3 md:px-4 pt-3 pb-2 flex items-center gap-2 pointer-events-auto">
          {/* Brand. Opens How grades work, which carries the running count
              of inspections in the database (owner, 2026-12-15). Phones get
              the shield alone, the same link; the map's view is kept in the
              tab (mapSession), so Back returns to it. */}
          <a
            href="/about/"
            aria-label="DineScores: how grades work"
            title="How grades work"
            className="hidden sm:flex items-center gap-2 h-11 pl-2.5 pr-4 rounded-full bg-slate-900 text-white hover:bg-slate-800 dark:bg-white dark:text-slate-900 dark:hover:bg-slate-100 shadow-xl shadow-slate-900/20 shrink-0 transition-colors"
          >
            <BrandMark className="w-6 h-6 text-brand-500 dark:text-brand-600" />
            <span className="font-display text-[18px] font-extrabold tracking-tight">Dine<span className="text-teal-400 dark:text-brand-600">Scores</span></span>
          </a>
          <a
            href="/about/"
            aria-label="DineScores: how grades work"
            title="How grades work"
            className="sm:hidden h-11 w-11 shrink-0 rounded-full bg-slate-900 dark:bg-white shadow-xl shadow-slate-900/20 flex items-center justify-center"
          >
            <BrandMark className="w-6 h-6 text-brand-500 dark:text-brand-600" />
          </a>

          {/* Search with suggestions. The idle pill shows total database
              coverage; the results list header stays viewport-scoped. */}
          <SearchBar
            value={searchTerm}
            onChange={setSearchTerm}
            count={dbTotal ?? allData.length}
            allData={allData}
            areas={searchAreas}
            area={areaLabel ? { label: areaLabel } : null}
            onClearArea={clearArea}
            origin={searchOrigin}
            onPickRestaurant={r => focusRestaurant(r, { via: 'search' })}
            onPickArea={selectArea}
            onSearchingChange={setSearchOpen}
          />

          {/* Light/dark toggle — follows the OS until first use */}
          <button
            onClick={toggleTheme}
            aria-label={dark ? 'Switch to light mode' : 'Switch to dark mode'}
            title={dark ? 'Switch to light mode' : 'Switch to dark mode'}
            className="h-11 w-11 shrink-0 rounded-full bg-white dark:bg-slate-800 shadow-xl shadow-slate-900/10 ring-1 ring-slate-900/5 dark:ring-white/10 flex items-center justify-center text-slate-500 hover:text-slate-800 dark:text-slate-300 dark:hover:text-white transition-colors"
          >
            {dark ? (
              <svg className="w-5 h-5" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" aria-hidden="true">
                <circle cx="12" cy="12" r="4.5" />
                <path d="M12 2.5v2.2M12 19.3v2.2M2.5 12h2.2M19.3 12h2.2M5.3 5.3l1.5 1.5M17.2 17.2l1.5 1.5M18.7 5.3l-1.5 1.5M6.8 17.2l-1.5 1.5" />
              </svg>
            ) : (
              <svg className="w-5 h-5" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
                <path d="M20.5 14.5A8.5 8.5 0 0 1 9.5 3.5a8.5 8.5 0 1 0 11 11z" />
              </svg>
            )}
          </button>
        </div>

        {/* Filter rail */}
        <FilterBar
          gradeFilter={gradeFilter}
          toggleGrade={toggleGrade}
          nearMe={nearMe}
          toggleNearMe={toggleNearMe}
        />
      </div>

      {/* Desktop results panel */}
      <aside className="hidden md:flex flex-col absolute left-4 top-[118px] bottom-4 w-[400px] z-10 rounded-[28px] bg-white/95 dark:bg-slate-900/95 backdrop-blur shadow-2xl ring-1 ring-slate-900/5 dark:ring-white/10 overflow-hidden">
        {stackBanner}
        <div className="px-4 h-11 border-b border-slate-100 dark:border-slate-800 flex items-center justify-between shrink-0">
          <span className="text-xs font-bold text-slate-500 dark:text-slate-400 tabular-nums flex items-center gap-2">
            {countLabel}
            {loadingArea && (
              <span className="inline-flex items-center gap-1 text-brand-600 dark:text-brand-500 normal-case">
                <span className="w-3 h-3 border-2 border-brand-200 border-t-brand-600 rounded-full animate-spin" />
                loading {loadingArea}…
              </span>
            )}
          </span>
          {sortSelect}
        </div>
        <div className="flex-1 overflow-y-auto">
          {listItems.slice(0, 100).map(r => (
            <RestaurantCard
              key={r.i}
              restaurant={r}
              formatDate={formatDate}
              onClick={() => focusRestaurant(r, { fly: stack ? false : 'ifHidden' })}
              selected={preview?.i === r.i || selectedRestaurant?.i === r.i}
            />
          ))}
          {shownTotal > 100 && listItems.length > 0 && (
            <p className="p-4 text-center text-xs text-slate-400">
              Showing {Math.min(100, listItems.length)} of {shownTotal.toLocaleString()}. Zoom in or search to narrow.
            </p>
          )}
          {listItems.length === 0 && emptyState}
          {siteLinks}
        </div>
      </aside>

      {/* Mobile bottom sheet (drag the header to resize) */}
      <BottomSheet
        collapseKey={sheetCollapseKey}
        expandKey={sheetExpandKey}
        hidden={searchOpen}
        header={
          <div className="w-full px-4 pb-2 flex items-center justify-between">
            <span className="font-display text-[17px] font-bold tracking-tight tabular-nums">
              {countLabel}
            </span>
            <span onClick={e => e.stopPropagation()} onTouchStart={e => e.stopPropagation()}>
              {sortSelect}
            </span>
          </div>
        }
      >
        {stackBanner}
        {listItems.slice(0, 50).map(r => (
          <RestaurantCard
            key={r.i}
            restaurant={r}
            formatDate={formatDate}
            onClick={() => focusRestaurant(r, { fly: stack ? false : 'ifHidden' })}
            selected={preview?.i === r.i}
          />
        ))}
        {listItems.length === 0 && emptyState}
        {siteLinks}
      </BottomSheet>


      {/* You appear to be in (or beside) a recent low scorer */}
      {atAlert && !selectedRestaurant && !searchOpen && (
        <NearMeAlert
          alert={atAlert}
          formatDate={formatDate}
          onOpen={() => focusRestaurant(atAlert.r, { via: 'alert' })}
          onDismiss={() => { track('near_me_alert_dismiss', restaurantParams(atAlert.r)); dismissAlert(atAlert.r.i); }}
        />
      )}

      {/* Inspection Modal */}
      {selectedRestaurant && (
        <InspectionModal
          restaurant={selectedRestaurant}
          onClose={closeReport}
          formatDate={formatDate}
          onUpgrade={upgradeRecord}
          sourceAreas={sourceAreas}
        />
      )}

      {/* The on-open location ask found nothing: offer it as a tap. Phones
          only (an iPhone that answered "unavailable" stayed on the whole
          country, 2026-12-07). On a computer it mostly meant the browser's
          own location prompt was still waiting, and a big pill over the map
          read as a glitch (owner, 2026-12-18); a late answer there still
          centers the map, and the GPS button is in reach. */}
      {showLocatePrompt && (
        <div className="md:hidden fixed inset-x-0 top-[calc(env(safe-area-inset-top)+132px)] z-30 flex justify-center pointer-events-none">
        <div className="pointer-events-auto flex items-center gap-1 rounded-full bg-white dark:bg-slate-800 shadow-xl shadow-slate-900/20 ring-1 ring-slate-900/5 dark:ring-white/10 animate-fade-in">
          <button
            type="button"
            onClick={locateFromPrompt}
            className="flex items-center gap-2 h-11 pl-4 pr-2 text-[15px] font-bold text-slate-900 dark:text-white whitespace-nowrap"
          >
            <svg className="w-5 h-5 text-brand-600 dark:text-brand-500" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2.2" strokeLinecap="round" aria-hidden="true">
              <circle cx="12" cy="12" r="3.5" />
              <path d="M12 2.5v3M12 18.5v3M2.5 12h3M18.5 12h3" />
              <circle cx="12" cy="12" r="7.5" />
            </svg>
            Show restaurants near me
          </button>
          <button
            type="button"
            onClick={() => setLocatePromptClosed(true)}
            aria-label="Not now"
            className="h-11 w-10 flex items-center justify-center text-slate-400 hover:text-slate-700 dark:hover:text-slate-200"
          >
            <svg viewBox="0 0 20 20" width="14" height="14" fill="none" aria-hidden="true">
              <path d="M6 6l8 8M14 6l-8 8" stroke="currentColor" strokeWidth="2" strokeLinecap="round"/>
            </svg>
          </button>
        </div>
        </div>
      )}

      {/* GPS button notice (location blocked or unavailable); tap to dismiss */}
      {locateNotice && (
        <button
          type="button"
          role="status"
          onClick={() => setLocateNotice(null)}
          className="fixed bottom-4 left-4 right-4 md:left-auto md:right-4 md:w-96 text-left rounded-2xl p-4 z-50 animate-slide-up bg-white/95 dark:bg-slate-800/95 backdrop-blur shadow-xl ring-1 ring-slate-900/5 dark:ring-white/10"
        >
          <p className="text-sm font-medium text-slate-700 dark:text-slate-200">{locateNotice.text}</p>
        </button>
      )}

      {/* Error banner */}
      {error && (
        <div className="fixed bottom-4 left-4 right-4 md:left-auto md:right-4 md:w-96 bg-red-50 dark:bg-red-900/60 border border-red-200 dark:border-red-800 rounded-2xl p-4 shadow-xl z-50 animate-slide-up">
          <p className="text-sm font-medium text-red-700 dark:text-red-200">{error}</p>
        </div>
      )}
    </div>
  );
}

function EmptyState({ areaLabel }) {
  return (
    <div className="p-10 text-center text-slate-400">
      <svg className="w-10 h-10 mx-auto mb-3 opacity-60" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.5">
        <circle cx="11" cy="11" r="7"/><path d="M20 20l-3-3"/>
      </svg>
      <p className="font-semibold text-slate-500 dark:text-slate-400">
        {areaLabel ? `No locations found in ${areaLabel}` : 'No locations found'}
      </p>
      <p className="text-xs mt-1">Try adjusting your search or filters</p>
    </div>
  );
}

function NearMeEmpty({ locating }) {
  return (
    <div className="p-10 text-center text-slate-400">
      <p className="font-semibold text-slate-500 dark:text-slate-400">
        {locating ? 'Finding your location…' : 'No recent C or F grades within half a mile'}
      </p>
      <p className="text-xs mt-1">
        {locating
          ? 'Allow location access to see low scores near you.'
          : 'Only inspections from the last 18 months count.'}
      </p>
    </div>
  );
}

// Paperwork (docs) is deliberately absent: not decision-relevant enough for
// the result cards. It still appears in the detail modal.
const CARD_TAGS = {
  pests: 'bg-red-50 text-red-700 dark:bg-red-500/10 dark:text-red-400',
  temp: 'bg-sky-50 text-sky-700 dark:bg-sky-500/10 dark:text-sky-400',
  hygiene: 'bg-violet-50 text-violet-700 dark:bg-violet-500/10 dark:text-violet-400',
  equipment: 'bg-slate-100 text-slate-600 dark:bg-slate-500/10 dark:text-slate-400',
};
const CARD_TAG_LABELS = {
  pests: 'Pests', temp: 'Temp', hygiene: 'Hygiene', equipment: 'Equipment',
};

function RestaurantCard({ restaurant: r, formatDate, onClick, selected }) {
  return (
    <button
      onClick={onClick}
      className={`w-full text-left px-4 py-3 border-b border-slate-100 dark:border-slate-800 hover:bg-slate-50 dark:hover:bg-slate-800/60 transition-colors flex items-start gap-3 ${
        selected ? 'bg-slate-100 dark:bg-slate-800' : ''
      }`}
    >
      <GradeBadge grade={r.vg} size="sm" />
      <div className="flex-1 min-w-0">
        <h3 className="font-display font-bold text-[16px] leading-snug tracking-tight truncate">{r.n}</h3>
        <p className="text-[13px] text-slate-500 dark:text-slate-400 truncate mt-0.5">
          {r.a}{r.c ? ` · ${r.c}` : ''}
        </p>
        <div className="flex items-center gap-1.5 mt-1.5 flex-wrap">
          <span className="text-[11px] text-slate-500 dark:text-slate-400 tabular-nums">
            Inspected {formatDate(r.d, r.src)}
          </span>
          {facilityKindLabel(r) && (
            <span className="text-[10px] px-1.5 py-0.5 rounded-md font-bold bg-slate-100 text-slate-700 dark:bg-slate-500/15 dark:text-slate-300">
              {facilityKindLabel(r)}
            </span>
          )}
          {reopenedLabel(r) && (
            <span className="text-[10px] px-1.5 py-0.5 rounded-md font-bold bg-emerald-50 text-emerald-700 dark:bg-emerald-500/10 dark:text-emerald-400">
              {reopenedLabel(r)}
            </span>
          )}
          {(r.inf || []).filter(cat => CARD_TAGS[cat]).slice(0, 3).map(cat => (
            <span key={cat} className={`text-[10px] px-1.5 py-0.5 rounded-md font-bold ${CARD_TAGS[cat]}`}>
              {CARD_TAG_LABELS[cat]}
            </span>
          ))}
        </div>
      </div>
    </button>
  );
}
