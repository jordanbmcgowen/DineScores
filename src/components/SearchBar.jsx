import React, { useDeferredValue, useEffect, useMemo, useRef, useState } from 'react';
import { gradeMeta, GradeLetter } from './GradeBadge.jsx';
import { facilityKindLabel } from '../facilityKind.js';
import { fetchSearchFromApi } from '../api.js';
import { matchAreas, namesArea } from '../areaSearch.js';
import { rankMatches, nearbyBbox, formatMiles } from '../searchRank.js';

const MAX_RESTAURANTS = 8;
const API_LIMIT = 25;

/**
 * Search box with instant suggestions: areas (every city of the database's
 * city index with its state, metro areas, places; see areaSearch.js), then
 * restaurants from the loaded records (instant) and the D1 API (covers
 * restaurants that aren't lazy-loaded yet), ranked together nearest to
 * `origin` first (see searchRank.js). Arrow keys + Enter work, and Enter on
 * a query that names an area ("dallas", "Austin, TX") picks it; plain typing
 * still live-filters the list/map exactly as before.
 *
 * It is the only way to pick an area since the city dropdown went
 * (2026-12-11). The picked area (`area`, { label }) sits in the box as a
 * pill; its x (or Backspace in an empty box) calls `onClearArea`.
 */
export default function SearchBar({
  value, onChange, count, allData, areas, area = null, onClearArea, origin = null,
  onPickRestaurant, onPickArea, onSearchingChange,
}) {
  const [open, setOpen] = useState(false);
  const [active, setActive] = useState(-1);
  const [apiItems, setApiItems] = useState([]);
  const boxRef = useRef(null);
  const inputRef = useRef(null);
  // Tracks a touch/pointer gesture so we can tell a tap from a scroll drag
  const dragRef = useRef({ x: 0, y: 0, moved: false });
  const q = value.trim().toLowerCase();

  // The scan below can cover the whole database (400k records once the
  // background sync lands), so it follows the typing instead of blocking it.
  const scanQ = useDeferredValue(q);
  // Rank from a rounded origin: a pan of a few metres must not re-scan.
  const oLat = origin ? Math.round(origin.lat * 100) / 100 : null;
  const oLng = origin ? Math.round(origin.lng * 100) / 100 : null;
  const rankOrigin = useMemo(
    () => (oLat == null ? null : { lat: oLat, lng: oLng }), [oLat, oLng]);

  // Instant local matches, nearest first
  const localItems = useMemo(
    () => rankMatches(allData, scanQ, rankOrigin, MAX_RESTAURANTS).map(x => x.r),
    [scanQ, allData, rankOrigin]);

  // Cities (with their state), metros and places, nearest the map first.
  // Places also match on their aliases and on any word ("water" →
  // WaterColor, WaterSound; "30a" → the corridor).
  const areaItems = useMemo(
    () => (areas ? matchAreas(q, areas, rankOrigin) : []),
    [q, areas, rankOrigin]);

  // Full-database matches (debounced): the area around the origin first,
  // and the whole country as well so a name with no nearby match is found.
  useEffect(() => {
    if (q.length < 2) { setApiItems([]); return; }
    let cancelled = false;
    const timer = setTimeout(() => {
      const box = nearbyBbox(rankOrigin);
      Promise.all([
        box ? fetchSearchFromApi(q, API_LIMIT, box) : Promise.resolve([]),
        fetchSearchFromApi(q, 10),
      ]).then(([near, anywhere]) => {
        if (!cancelled) setApiItems([...near, ...anywhere]);
      });
    }, 300);
    return () => { cancelled = true; clearTimeout(timer); };
  }, [q, rankOrigin]);

  // One ranking over both sources (rankMatches keeps each id once, and
  // drops API rows that answered an earlier query).
  const restaurantItems = useMemo(
    () => rankMatches([...localItems, ...apiItems.filter(r => r.i)], q, rankOrigin, MAX_RESTAURANTS),
    [localItems, apiItems, q, rankOrigin]);

  const items = useMemo(() => [
    ...areaItems.map(o => ({
      kind: 'area',
      key: o.place ? `a:p:${o.place}` : o.metro ? `a:m:${o.metro}` : `a:c:${o.city}|${o.state || ''}`,
      area: o,
    })),
    ...restaurantItems.map(({ r, dist }) => ({ kind: 'restaurant', key: r.i, r, dist })),
  ], [areaItems, restaurantItems]);

  const showDropdown = open && q.length >= 2 && items.length > 0;

  // Tell the parent when the user is actively searching, so the mobile
  // results sheet and preview card can slide out of the way and let the
  // suggestion dropdown own the screen.
  const searching = open && q.length >= 1;
  useEffect(() => {
    onSearchingChange?.(searching);
  }, [searching, onSearchingChange]);

  const pick = (item) => {
    setOpen(false);
    setActive(-1);
    if (item.kind === 'area') {
      onChange('');
      onPickArea(item.area);
      // Drop a phone's keyboard so the map shows the area just picked
      inputRef.current?.blur();
    } else {
      // The typed words stay in the box (owner, 2026-12-14): closing the
      // card returns to the same search, one tap from its other matches.
      onPickRestaurant(item.r);
      inputRef.current?.blur();
    }
  };

  const onKeyDown = (e) => {
    // Backspace in an empty box takes the area pill out, like a tag
    if (e.key === 'Backspace' && !value && area) {
      onClearArea?.();
      return;
    }
    if (!showDropdown) {
      if (e.key === 'Escape') onChange('');
      return;
    }
    // Enter (a phone's Go) on a query that names an area outright picks it:
    // "dallas" then Enter is Dallas, TX
    if (e.key === 'Enter' && active < 0 && items[0]?.kind === 'area' && namesArea(q, items[0].area)) {
      e.preventDefault();
      pick(items[0]);
      return;
    }
    if (e.key === 'ArrowDown') {
      e.preventDefault();
      setActive(prev => (prev + 1) % items.length);
    } else if (e.key === 'ArrowUp') {
      e.preventDefault();
      setActive(prev => (prev <= 0 ? items.length - 1 : prev - 1));
    } else if (e.key === 'Enter' && active >= 0) {
      e.preventDefault();
      pick(items[active]);
    } else if (e.key === 'Escape') {
      setOpen(false);
      setActive(-1);
    }
  };

  // Close when clicking anywhere outside
  useEffect(() => {
    const onDown = (e) => {
      if (boxRef.current && !boxRef.current.contains(e.target)) setOpen(false);
    };
    document.addEventListener('pointerdown', onDown);
    return () => document.removeEventListener('pointerdown', onDown);
  }, []);

  return (
    <div ref={boxRef} className="relative z-30 flex-1 min-w-0 max-w-xl">
      {/* The box: icon, the picked area's pill, the input, clear / count */}
      <div
        className="w-full h-11 flex items-center gap-2 pl-3.5 pr-1.5 bg-white dark:bg-slate-800 rounded-full shadow-xl shadow-slate-900/10 ring-1 ring-slate-900/5 dark:ring-white/10 focus-within:ring-2 focus-within:ring-slate-900 dark:focus-within:ring-white cursor-text"
        onPointerDown={e => {
          // A tap on the box's padding, icon or pill goes to the input
          if (e.target.closest('button, input')) return;
          e.preventDefault();
          inputRef.current?.focus();
        }}
      >
        <svg className="w-4 h-4 shrink-0 text-slate-400 pointer-events-none" viewBox="0 0 20 20" fill="none" aria-hidden="true">
          <circle cx="8.5" cy="8.5" r="5.5" stroke="currentColor" strokeWidth="1.8"/>
          <path d="M13 13l4 4" stroke="currentColor" strokeWidth="1.8" strokeLinecap="round"/>
        </svg>
        {area && (
          <span className="shrink-0 max-w-[55%] h-7 pl-2.5 pr-0.5 -ml-0.5 inline-flex items-center gap-0.5 rounded-full bg-slate-900 text-white dark:bg-white dark:text-slate-900 text-[13px] font-bold">
            <svg className="w-3 h-3 shrink-0 opacity-70" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2.6" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
              <path d="M20 10c0 6-8 12-8 12s-8-6-8-12a8 8 0 0 1 16 0Z"/><circle cx="12" cy="10" r="3"/>
            </svg>
            <span className="truncate pl-0.5">{area.label}</span>
            <button
              type="button"
              onClick={() => { onClearArea?.(); inputRef.current?.blur(); }}
              className="w-6 h-6 shrink-0 rounded-full flex items-center justify-center hover:bg-white/15 dark:hover:bg-slate-900/10"
              aria-label={`Clear ${area.label}: show every area`}
              title="Show every area"
            >
              <svg viewBox="0 0 20 20" width="12" height="12" fill="none" aria-hidden="true">
                <path d="M6 6l8 8M14 6l-8 8" stroke="currentColor" strokeWidth="2.2" strokeLinecap="round"/>
              </svg>
            </button>
          </span>
        )}
        <input
          ref={inputRef}
          type="search"
          enterKeyHint="search"
          placeholder={area ? 'Search' : 'Search restaurants or cities'}
          aria-label={area ? `Search restaurants in ${area.label}` : 'Search restaurants or cities'}
          role="combobox"
          aria-expanded={showDropdown}
          aria-autocomplete="list"
          className="flex-1 min-w-0 h-full bg-transparent text-slate-900 dark:text-white outline-none text-[15px] placeholder:text-slate-400"
          value={value}
          onChange={e => { onChange(e.target.value); setOpen(true); setActive(-1); }}
          onFocus={() => setOpen(true)}
          onKeyDown={onKeyDown}
        />
        {value ? (
          <button
            onClick={() => { onChange(''); setOpen(false); }}
            className="shrink-0 w-8 h-8 rounded-full flex items-center justify-center text-slate-400 hover:text-slate-600 dark:hover:text-slate-200"
            aria-label="Clear search"
          >
            <svg viewBox="0 0 20 20" width="16" height="16" fill="none">
              <path d="M6 6l8 8M14 6l-8 8" stroke="currentColor" strokeWidth="1.8" strokeLinecap="round"/>
            </svg>
          </button>
        ) : (
          <span className="hidden sm:inline shrink-0 pr-2 text-[11px] font-bold text-slate-500 dark:text-slate-400 tabular-nums whitespace-nowrap">
            {count.toLocaleString()}
          </span>
        )}
      </div>

      {showDropdown && (
        <div
          className="absolute z-50 top-[50px] inset-x-0 rounded-3xl bg-white dark:bg-slate-900 shadow-2xl ring-1 ring-slate-900/10 dark:ring-white/10 overflow-y-auto overscroll-contain max-h-[60vh] animate-fade-in"
          role="listbox"
          // Scrolling the results on mobile drops the keyboard so the list
          // has room; the input keeps its value and reopens on the next focus.
          onScroll={() => inputRef.current?.blur()}
        >
          {items.map((item, idx) => (
            <button
              key={item.key}
              role="option"
              aria-selected={idx === active}
              // Track the gesture so a scroll drag doesn't count as a tap:
              // record the start point, flag any real movement, and only
              // commit the pick on release when the finger stayed put.
              onPointerDown={e => { dragRef.current = { x: e.clientX, y: e.clientY, moved: false }; }}
              onPointerMove={e => {
                const d = dragRef.current;
                if (Math.abs(e.clientX - d.x) > 8 || Math.abs(e.clientY - d.y) > 8) d.moved = true;
              }}
              onPointerUp={e => {
                if (dragRef.current.moved) return;
                e.preventDefault();
                pick(item);
              }}
              onMouseEnter={() => setActive(idx)}
              className={`w-full text-left px-3.5 py-2.5 flex items-center gap-3 transition-colors ${
                idx === active ? 'bg-slate-50 dark:bg-slate-800/70' : ''
              }`}
            >
              {item.kind === 'area' ? (
                <>
                  <span className="w-8 h-8 shrink-0 rounded-lg bg-slate-100 dark:bg-slate-800 flex items-center justify-center text-slate-500 dark:text-slate-400">
                    <svg className="w-4 h-4" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round">
                      <path d="M20 10c0 6-8 12-8 12s-8-6-8-12a8 8 0 0 1 16 0Z"/><circle cx="12" cy="10" r="3"/>
                    </svg>
                  </span>
                  <span className="flex-1 min-w-0">
                    <span className="block font-bold text-[14px] truncate">{item.area.label}</span>
                    <span className="block text-[12px] text-slate-400 truncate">{areaDetail(item.area)}</span>
                  </span>
                </>
              ) : (
                <>
                  <span className={`w-8 h-8 shrink-0 rounded-lg flex items-center justify-center font-display font-extrabold text-xl leading-none ${gradeMeta(item.r.vg).tile}`}>
                    <GradeLetter grade={item.r.vg} />
                  </span>
                  <span className="flex-1 min-w-0">
                    <span className="block font-bold text-[14px] truncate">{item.r.n}</span>
                    <span className="block text-[12px] text-slate-400 truncate">
                      {facilityKindLabel(item.r) ? `${facilityKindLabel(item.r)} · ` : ''}{item.r.a}{item.r.c ? ` · ${item.r.c}` : ''}
                    </span>
                  </span>
                  {formatMiles(item.dist) && (
                    <span className="shrink-0 text-[12px] font-semibold text-slate-500 dark:text-slate-400 tabular-nums">
                      {formatMiles(item.dist)}
                    </span>
                  )}
                </>
              )}
            </button>
          ))}
        </div>
      )}
    </div>
  );
}

/** The line under an area suggestion: "City · 4,512 locations". */
function areaDetail(o) {
  if (o.place) return o.state ? `Place · ${o.state}` : 'Place';
  if (o.metro) return o.state ? `Metro area · ${o.state}` : 'Metro area';
  return o.counted && o.n ? `City · ${o.n.toLocaleString()} locations` : 'City';
}
