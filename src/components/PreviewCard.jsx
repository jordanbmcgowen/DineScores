import React from 'react';
import GradeBadge, { gradeMeta } from './GradeBadge.jsx';
import { reopenedLabel } from '../reopened.js';

const TAG_STYLE = {
  pests: 'bg-red-50 text-red-700 dark:bg-red-500/10 dark:text-red-400',
  temp: 'bg-sky-50 text-sky-700 dark:bg-sky-500/10 dark:text-sky-400',
  hygiene: 'bg-violet-50 text-violet-700 dark:bg-violet-500/10 dark:text-violet-400',
  equipment: 'bg-slate-100 text-slate-600 dark:bg-slate-500/10 dark:text-slate-400',
};
const TAG_LABEL = { pests: 'Pests', temp: 'Temp', hygiene: 'Hygiene', equipment: 'Equipment' };

function distanceMiles(userPos, r) {
  const dLat = (r.lt - userPos.lat) * 69.0;
  const dLng = (r.ln - userPos.lng) * 69.0 * Math.cos((userPos.lat * Math.PI) / 180);
  return Math.sqrt(dLat * dLat + dLng * dLng);
}

/**
 * Compact selection preview — the full report is one more tap away.
 * Two placements: `docked` renders as a block pinned at the top of the
 * desktop sidebar; the default floats over the live map (mobile, where
 * there is no sidebar).
 */
export default function PreviewCard({ restaurant: r, userPos, formatDate, onClose, onFullReport, docked = false }) {
  const meta = gradeMeta(r.vg);
  const dist = userPos && r.lt && r.ln ? distanceMiles(userPos, r) : null;
  const mapsUrl = `https://www.google.com/maps/search/?api=1&query=${encodeURIComponent(
    `${r.n} ${r.a} ${r.c}`)}`;

  return (
    <div className={docked
      ? 'shrink-0 bg-slate-50 dark:bg-slate-800/50 border-b border-slate-200 dark:border-slate-800 animate-fade-in'
      : 'md:hidden absolute z-30 bottom-[110px] left-3 right-3 animate-slide-up pb-safe'}>
      <div className={docked
        ? ''
        : 'rounded-3xl bg-white dark:bg-slate-900 shadow-2xl shadow-slate-900/25 ring-1 ring-slate-900/5 dark:ring-white/10 overflow-hidden'}>
        <div className="p-3.5 flex items-start gap-3">
          <GradeBadge grade={r.vg} size="sm" />
          <div className="flex-1 min-w-0">
            <div className="flex items-start justify-between gap-2">
              <h3 className="font-display font-bold text-[18px] leading-snug tracking-tight truncate">{r.n}</h3>
              <button
                onClick={onClose}
                aria-label="Close preview"
                className="shrink-0 w-9 h-9 -mt-1.5 -mr-1.5 flex items-center justify-center rounded-full text-slate-400 hover:text-slate-600 hover:bg-slate-100 dark:hover:bg-slate-800 dark:hover:text-slate-200"
              >
                <svg viewBox="0 0 20 20" width="13" height="13" fill="none">
                  <path d="M6 6l8 8M14 6l-8 8" stroke="currentColor" strokeWidth="1.8" strokeLinecap="round"/>
                </svg>
              </button>
            </div>
            <p className="text-[13px] text-slate-500 dark:text-slate-400 truncate mt-0.5">
              {r.a}{r.c ? ` · ${r.c}` : ''}
            </p>
            <div className="flex items-center gap-1.5 mt-1.5 flex-wrap">
              <span className={`text-[10px] px-1.5 py-0.5 rounded-md font-black uppercase tracking-wide ${meta.soft} ring-1`}>
                {meta.label}
              </span>
              {dist != null && (
                <span className="text-[11px] font-semibold text-slate-400 tabular-nums">
                  {dist < 10 ? dist.toFixed(1) : Math.round(dist)} mi
                </span>
              )}
              <span className="text-[11px] text-slate-400 tabular-nums">
                Inspected {formatDate(r.d)}
              </span>
              {reopenedLabel(r) && (
                <span className="text-[10px] px-1.5 py-0.5 rounded-md font-bold bg-emerald-50 text-emerald-700 dark:bg-emerald-500/10 dark:text-emerald-400">
                  {reopenedLabel(r)}
                </span>
              )}
              {(r.inf || []).filter(cat => TAG_STYLE[cat]).slice(0, 2).map(cat => (
                <span key={cat} className={`text-[10px] px-1.5 py-0.5 rounded-md font-bold ${TAG_STYLE[cat]}`}>
                  {TAG_LABEL[cat]}
                </span>
              ))}
            </div>
          </div>
        </div>
        <div className="px-3.5 pb-3.5 flex items-center gap-2">
          <button
            onClick={onFullReport}
            className="flex-1 h-11 rounded-2xl bg-slate-900 hover:bg-slate-800 text-white dark:bg-white dark:text-slate-900 dark:hover:bg-slate-100 text-[14px] font-bold transition-colors"
          >
            Full report
          </button>
          <a
            href={mapsUrl}
            target="_blank"
            rel="noopener noreferrer"
            aria-label={`Directions to ${r.n}`}
            className="h-11 px-4 rounded-2xl ring-1 ring-slate-200 dark:ring-slate-700 text-[13px] font-bold text-slate-600 dark:text-slate-300 hover:bg-slate-50 dark:hover:bg-slate-800 flex items-center gap-1.5 transition-colors"
          >
            <svg className="w-3.5 h-3.5" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round">
              <path d="M9 18l6-6-6-6"/>
            </svg>
            Directions
          </a>
        </div>
      </div>
    </div>
  );
}
