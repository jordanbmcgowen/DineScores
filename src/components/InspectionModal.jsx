import React, { useState, useEffect, useRef } from 'react';
import { fetchHistoryFromApi, fetchRestaurantDetail, fetchFollowupsFromApi } from '../api.js';
import { reopenedDate, reopenedLabel } from '../reopened.js';
import { facilityKindLabel } from '../facilityKind.js';
import { inspectionForGrade, inspectionTimeline, ungradedFollowups } from '../inspectionTimeline.js';
import { gradeMeta, GradeLetter } from './GradeBadge.jsx';
import { findingTitle, severityLabel } from '../findingText.js';
import { inspectionFindings, defaultInspectionId, emptyFindingsNote, inspectorNotes, findingCount } from '../findings.js';
import { detailsSource, agencyStart } from '../detailsRequest.js';
import { sourceLag } from '../sourceLag.js';
import { track, restaurantParams } from '../analytics.js';

// Issue-type tiles on the card, keyed by the record's `inf` categories.
const ISSUE_TILES = {
  pests: {
    label: 'Pests', hint: 'Signs of pests',
    tile: 'bg-red-50 dark:bg-red-500/10', ink: 'text-red-700 dark:text-red-300',
    icon: <><ellipse cx="12" cy="13" rx="4.5" ry="6" /><path d="M12 7V4M9 9 5 7M15 9l4-2M7.5 13H4M16.5 13H20M9 17l-3 3M15 17l3 3" /></>,
  },
  temp: {
    label: 'Temperature', hint: 'Held too warm or cold',
    tile: 'bg-sky-50 dark:bg-sky-500/10', ink: 'text-sky-700 dark:text-sky-300',
    icon: <path d="M14 14.76V3.5a2.5 2.5 0 0 0-5 0v11.26a4.5 4.5 0 1 0 5 0z" />,
  },
  hygiene: {
    label: 'Hygiene', hint: 'Handwashing, cleaning',
    tile: 'bg-violet-50 dark:bg-violet-500/10', ink: 'text-violet-700 dark:text-violet-300',
    icon: <path d="M12 2.7 6.3 8.4a8 8 0 1 0 11.4 0z" />,
  },
  equipment: {
    label: 'Equipment', hint: 'Repairs or upkeep',
    tile: 'bg-slate-100 dark:bg-slate-800', ink: 'text-slate-600 dark:text-slate-300',
    icon: <path d="M14.7 6.3a4 4 0 0 0-5.4 5.4L3 18l3 3 6.3-6.3a4 4 0 0 0 5.4-5.4l-2.5 2.5-2.5-.5-.5-2.5z" />,
  },
  docs: {
    label: 'Paperwork', hint: 'Permits, certificates',
    tile: 'bg-amber-50 dark:bg-amber-500/10', ink: 'text-amber-700 dark:text-amber-300',
    icon: <><rect x="5" y="3" width="14" height="18" rx="2" /><path d="M9 8h6M9 12h6M9 16h4" /></>,
  },
};

const SEVERITY_PILL = {
  CRITICAL: 'bg-red-50 text-red-700 dark:bg-red-500/15 dark:text-red-300',
  WARNING: 'bg-orange-50 text-orange-700 dark:bg-orange-500/15 dark:text-orange-300',
  INFO: 'bg-slate-100 text-slate-600 dark:bg-slate-800 dark:text-slate-300',
};

// Share/close float over the grade header and, once scrolled, over the
// panels, so they carry their own dark glass on every grade.
const FLOAT_BUTTON = 'bg-black/25 text-white hover:bg-black/40 backdrop-blur-md';

const gradeForScore = s => (s >= 90 ? 'A' : s >= 80 ? 'B' : s >= 70 ? 'C' : 'F');

/**
 * Turn the raw inspection history into a one-glance story: a trend label
 * and a plain-English verdict for the grade bars. Pure presentation —
 * grading itself is unchanged.
 */
function trendInfo(history) {
  const grades = history.map(h => gradeForScore(h.rs || 0)); // newest first
  const n = grades.length;
  const aCount = grades.filter(g => g === 'A').length;
  const rank = { A: 3, B: 2, C: 1, F: 0 };
  const latest = grades[0];
  const prior = grades.slice(1);

  if (grades.every(g => g === 'A')) {
    return { label: 'Consistently clean', tone: 'A', sentence: `Rated A on all ${n} inspections on file.` };
  }
  if (latest === 'F') {
    return { label: 'Failed last scored inspection', tone: 'F', sentence: `${aCount} of ${n} inspections rated A.` };
  }
  if (latest === 'A' && prior.length > 0 && prior[0] !== 'A') {
    return { label: 'Improving', tone: 'A', sentence: 'Latest inspection passed after earlier issues.' };
  }
  if (prior.length > 0 && rank[latest] < rank[prior[0]]) {
    return { label: 'Declining', tone: latest, sentence: `Latest inspection rated ${latest}, down from ${prior[0]}.` };
  }
  if (latest === 'A') {
    return { label: 'Mostly clean', tone: 'A', sentence: `${aCount} of ${n} inspections rated A, including the latest.` };
  }
  return { label: 'Mixed record', tone: latest, sentence: `${aCount} of ${n} inspections rated A.` };
}

export default function InspectionModal({ restaurant: r, onClose, formatDate, onUpgrade, sourceAreas }) {
  const formatShort = d => {
    const t = d ? new Date(`${String(d).slice(0, 10)}T12:00:00`) : null;
    return t && !isNaN(t) ? t.toLocaleDateString('en-US', { month: 'short', year: '2-digit' }) : '';
  };
  const lag = sourceLag(r, sourceAreas);
  const [history, setHistory] = useState([]);
  const [loadingHistory, setLoadingHistory] = useState(false);
  const [expandedSummary, setExpandedSummary] = useState(null);
  const [detail, setDetail] = useState(null);
  const [loadingDetail, setLoadingDetail] = useState(false);
  const [copied, setCopied] = useState(false);
  const [followupResult, setFollowupResult] = useState(null);
  // The inspection "What they found" shows; null = the latest scored visit.
  const [selectedId, setSelectedId] = useState(null);
  const findingsRef = useRef(null);
  const restaurantId = r?.i;
  useEffect(() => {
    if (!restaurantId) return;
    let active = true;
    fetchFollowupsFromApi(restaurantId).then(items => {
      if (active) setFollowupResult({ restaurantId, items });
    });
    return () => { active = false; };
  }, [restaurantId]);

  // Lite records (bulk-loaded from the API) omit the `vs` key entirely.
  // Fetch the full record before showing findings, so we never display
  // "no violations on file" for a restaurant whose details simply haven't
  // been transferred yet.
  const isLite = r && r.vs === undefined;
  useEffect(() => {
    setDetail(null);
    if (!r || !isLite) return;
    setLoadingDetail(true);
    let cancelled = false;
    fetchRestaurantDetail(r.i).then(full => {
      if (cancelled) return;
      setLoadingDetail(false);
      if (full) {
        setDetail(full);
        if (onUpgrade) onUpgrade(full);
      }
    }).catch(() => { if (!cancelled) setLoadingDetail(false); });
    return () => { cancelled = true; };
  }, [r, isLite, onUpgrade]);

  // Inspection history sources, best first: the D1-backed API (full history
  // with violations), then the embedded score history
  // (r.h = [[date, score], ...]) shipped in data.js.
  useEffect(() => {
    if (!r) return;
    setExpandedSummary(null);
    setSelectedId(null);
    setLoadingHistory(true);
    const embeddedHistory = () =>
      (Array.isArray(r.h) ? r.h : [])
        .filter(entry => Array.isArray(entry) && entry[0])
        .map(([date, rs, flag]) => ({ id: `${r.i}_${date}${flag === 'r' ? '_reopen' : ''}`, date, rs: rs || 0,
          type: flag === 'r' ? 'Reopening' : '' }));
    (async () => {
      const h = await fetchHistoryFromApi(r.i);
      setHistory(h && h.length > 0 ? h : embeddedHistory());
      setLoadingHistory(false);
    })();
  }, [r]);

  // Close on Escape
  useEffect(() => {
    const onKey = e => { if (e.key === 'Escape') onClose(); };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, [onClose]);

  if (!r) return null;

  const summaries = (detail ? detail.vs : r.vs) || [];
  const summariesReady = !isLite || !!detail;
  const infractions = (detail ? detail.inf : r.inf) || [];
  const grade = r.vg;
  const meta = gradeMeta(grade);
  const officialUrl = detail?.url ?? r.url;
  const allFollowups = followupResult?.restaurantId === restaurantId ? followupResult.items : [];
  const latestClearance = allFollowups.find(f => f.date >= (r.d || ''));
  // A clearance newer than every scored visit is the visit the grade counts
  // (2026-12-10: a C after the closure).
  const reopenedLatest = !!reopenedDate(r) && reopenedDate(r) === r.d;
  const followups = ungradedFollowups(history, allFollowups, reopenedLatest ? [r.d] : []);
  // The header tag: the fetched follow-up, else the record's own `ro` / `fx`.
  const kindLabel = facilityKindLabel(r);   // 'School', 'Hospital' ... for a kitchen that is not a restaurant
  const reopenTag = reopenedLabel(latestClearance
    ? { d: r.d, [latestClearance.status === 'violations_corrected' ? 'fx' : 'ro']: latestClearance.date }
    : r);
  const mapsUrl = `https://www.google.com/maps/search/?api=1&query=${encodeURIComponent(
    `${r.n} ${r.a} ${r.c}`)}`;

  const share = () => {
    const url = `${window.location.origin}/#r/${r.i}`;
    track('share', { ...restaurantParams(r), method: navigator.share ? 'share_sheet' : 'copy_link' });
    if (navigator.share) {
      navigator.share({ title: `${r.n} — DineScores`, url }).catch(() => {});
    } else if (navigator.clipboard) {
      navigator.clipboard.writeText(url).then(() => {
        setCopied(true);
        setTimeout(() => setCopied(false), 1800);
      }).catch(() => {});
    }
  };

  const plural = (n, w) => `${n} ${w}${n === 1 ? '' : 's'}`;
  const tiles = infractions.filter(cat => ISSUE_TILES[cat]);
  const inspections = r.ic || history.length || 1;
  const timeline = inspectionTimeline(history, followups);
  const latestScoredIndex = timeline.findIndex(insp => !insp.ungraded);
  const scored = timeline.filter(insp => !insp.ungraded);
  const latestId = defaultInspectionId(timeline);
  const selected = scored.find(insp => insp.id === selectedId) || scored[0] || null;
  const selectedIsLatest = !selected || selected.id === latestId;
  // Every line cited on the selected visit, from the history API's stored
  // lines; the record's summaries (latest visit, at most five) stand in
  // while history loads, when it cannot load, or for embedded-only history.
  const gradeReport = inspectionForGrade(scored, r.d, r.rs, officialUrl);
  const latestLines = Array.isArray(gradeReport?.v) ? gradeReport.v : null;
  const selectedIsGradeReport = selected?.id === gradeReport?.id;
  const findings = selected && Array.isArray(selected.v)
    ? inspectionFindings(selected.v, selectedIsGradeReport ? summaries : [])
    : selectedIsGradeReport ? summaries : null;
  const notes = selected && Array.isArray(selected.v) ? inspectorNotes(selected.v) : [];
  const latestFindings = latestLines ? inspectionFindings(latestLines, summaries) : summaries;
  const latestNote = gradeReport && latestLines && findingCount(latestLines) === 0
    ? emptyFindingsNote(gradeReport)
    : reopenedLatest && summaries.length === 0 ? 'reopened'
      : summaries.length === 0 && Number(r.rs) < 100 ? 'unpublished' : 'clean';
  const serious = latestFindings.filter(v => v.severity === 'CRITICAL').length;
  // A department that publishes scores only: say so, and how to ask for the
  // report (src/detailsRequest.js; owner, 2026-12-10).
  const detailsWhere = detailsSource({ src: detail?.src ?? r.src, url: officialUrl });
  const headline = !summariesReady
    ? null
    : latestFindings.length === 0
      ? latestNote === 'reopened' ? 'Cleared to reopen'
        : latestNote === 'unpublished'
          ? detailsWhere?.how === 'request' ? 'Findings not published online' : 'See the official record for details'
          : 'No violations listed'
      : serious > 0
        ? `Last scored visit: ${plural(serious, 'serious issue')}`
        : `Last scored visit: ${plural(latestFindings.length, 'issue')}, none serious`;
  const selectInspection = (id, via) => {
    if (id === (selected && selected.id)) return;
    setSelectedId(id);
    setExpandedSummary(null);
    track('select_inspection', { ...restaurantParams(r), via, latest: id === latestId ? 1 : 0 });
    if (via === 'history' && findingsRef.current) {
      findingsRef.current.scrollIntoView({ behavior: 'smooth', block: 'start' });
    }
  };

  return (
    <div className="fixed inset-0 z-[9999] flex items-end md:items-center justify-center">
      {/* Backdrop */}
      <div
        className="absolute inset-0 bg-slate-950/50 backdrop-blur-sm animate-fade-in"
        onClick={onClose}
      />

      {/* Panel */}
      <div
        role="dialog"
        aria-modal="true"
        aria-label={`Inspection details for ${r.n}`}
        className="relative bg-slate-100 dark:bg-slate-950 w-full md:max-w-xl max-h-[92dvh] md:max-h-[88vh] rounded-t-[28px] md:rounded-[28px] shadow-2xl flex flex-col overflow-hidden animate-slide-up md:animate-scale-in"
      >
        {/* Share / close float over the grade header */}
        <div className="absolute top-4 right-4 z-10 flex items-center gap-2">
          <button
            onClick={share}
            className={`h-9 px-3 flex items-center gap-1.5 rounded-full transition-colors text-[12px] font-bold ${FLOAT_BUTTON}`}
            aria-label={`Share a link to ${r.n}`}
          >
            <svg className="w-3.5 h-3.5" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round">
              <circle cx="18" cy="5" r="3"/><circle cx="6" cy="12" r="3"/><circle cx="18" cy="19" r="3"/>
              <path d="m8.6 13.5 6.8 4M15.4 6.5l-6.8 4"/>
            </svg>
            {copied ? 'Copied!' : 'Share'}
          </button>
          <button
            onClick={onClose}
            className={`w-9 h-9 flex items-center justify-center rounded-full transition-colors ${FLOAT_BUTTON}`}
            aria-label="Close"
          >
            <svg className="w-4 h-4" viewBox="0 0 20 20" fill="none">
              <path d="M6 6l8 8M14 6l-8 8" stroke="currentColor" strokeWidth="1.8" strokeLinecap="round"/>
            </svg>
          </button>
        </div>

        <div className="overflow-y-auto flex-1 overscroll-contain">
          {/* Grade header: the grade owns the top of the card */}
          <header className={`relative overflow-hidden px-5 md:px-6 pt-5 pb-14 ${meta.hero}`}>
            <span
              aria-hidden="true"
              className="pointer-events-none select-none absolute -right-6 -top-10 font-display font-extrabold text-[220px] leading-none opacity-[0.16]"
            >
              {grade || '–'}
            </span>
            <div className="relative inline-flex items-center gap-2 rounded-full bg-white/25 dark:bg-black/15 pl-1 pr-3 py-1 text-[13px] font-bold">
              <span className="w-6 h-6 rounded-full bg-white text-slate-900 flex items-center justify-center font-display font-extrabold text-[13px]">
                <GradeLetter grade={grade} />
              </span>
              {meta.label}
            </div>
            {kindLabel && (
              <span className="relative ml-2 inline-flex items-center rounded-full bg-white/80 dark:bg-black/25 text-slate-800 dark:text-slate-100 px-3 py-1 text-[13px] font-bold align-middle">
                {kindLabel}
              </span>
            )}
            {reopenTag && (
              <span className="relative ml-2 inline-flex items-center rounded-full bg-white/80 dark:bg-black/25 text-emerald-800 dark:text-emerald-200 px-3 py-1 text-[13px] font-bold align-middle">
                {reopenTag}
              </span>
            )}
            <h2 className="relative font-display font-extrabold text-[30px] md:text-[34px] leading-[1.05] tracking-tight mt-3 pr-16 line-clamp-3">
              {r.n}
            </h2>
            <a
              href={mapsUrl}
              target="_blank"
              rel="noopener noreferrer"
              onClick={() => track('directions', { ...restaurantParams(r), via: 'address' })}
              className="relative block mt-2 text-[14px] font-medium opacity-90 hover:opacity-100 hover:underline truncate"
            >
              {r.a}, {r.c}{r.z ? ` ${r.z}` : ''}
            </a>
            <p className="relative mt-0.5 text-[13px] font-medium opacity-80 tabular-nums">
              {reopenedLatest ? 'Cleared to reopen' : 'Last scored'} {formatDate(r.d)} · {plural(inspections, 'inspection')} on file
            </p>
          </header>

          <div className="relative -mt-9 px-3 md:px-4 pb-4 space-y-3">
            {/* The health department posts late: say so, or an old date reads
                as "not inspected in months" */}
            {lag && (
              <p className="text-[12.5px] leading-snug text-amber-900 dark:text-amber-200 bg-amber-50 dark:bg-amber-500/15 ring-1 ring-amber-200 dark:ring-amber-500/25 rounded-2xl px-4 py-3 shadow-sm">
                This area's health department has published nothing newer than {formatDate(lag.newest)}, so a more recent visit may not show here yet.
              </p>
            )}

            {followups.length > 0 && (
              <Panel>
                <h3 className="font-display font-bold text-[19px] tracking-tight">
                  {followups.find(f => f.date >= (r.d || ''))?.label || 'Earlier follow-ups'}
                </h3>
                <p className="text-sm mt-1">These follow-ups did not issue a new score. The grade reflects scored inspections.</p>
                <ul className="mt-2 space-y-2">
                  {followups.map(f => <li key={f.id} className="text-sm">
                    <strong>{formatDate(f.date)}</strong>{' · '}
                    <a className="underline" href={f.report_url} target="_blank" rel="noopener noreferrer">Official follow-up report</a>
                    {' · '}<a className="underline" href={f.path}>Link to follow-up</a>
                  </li>)}
                </ul>
              </Panel>
            )}
            {/* Summary of the last scored visit, issues grouped by type */}
            <Panel>
              {headline ? (
                <h3 className="font-display font-bold text-[19px] tracking-tight">{headline}</h3>
              ) : (
                <div className="flex items-center gap-2 text-slate-400 text-sm">
                  <div className="w-4 h-4 border-2 border-slate-300 border-t-slate-600 rounded-full animate-spin" />
                  Loading the last visit…
                </div>
              )}
              {tiles.length > 0 && (
                <div className="grid grid-cols-2 gap-2.5 mt-3">
                  {tiles.map(cat => {
                    const t = ISSUE_TILES[cat];
                    return (
                      <div key={cat} className={`rounded-2xl px-3 py-2.5 flex items-center gap-2.5 min-w-0 ${t.tile}`}>
                        <svg className={`w-5 h-5 shrink-0 ${t.ink}`} viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
                          {t.icon}
                        </svg>
                        <div className="min-w-0">
                          <div className="font-bold text-[14px] leading-tight text-slate-900 dark:text-slate-100">{t.label}</div>
                          <div className={`text-[11.5px] font-medium leading-tight mt-0.5 ${t.ink}`}>{t.hint}</div>
                        </div>
                      </div>
                    );
                  })}
                </div>
              )}
            </Panel>

            {/* Track record and what they found, in one panel: the bars pick
                the visit (the latest scored one by default) and its findings
                list below them */}
            <div ref={findingsRef} className="scroll-mt-3">
            <Panel>
              <div className="flex items-baseline justify-between gap-3">
                <h3 className="font-display font-bold text-[19px] tracking-tight">What they found</h3>
                {history.length >= 2 ? (
                  <span className="text-[12px] font-bold text-slate-500 dark:text-slate-400 shrink-0">{trendInfo(scored).label}</span>
                ) : selected && (
                  <span className="text-[12px] font-bold text-slate-500 dark:text-slate-400 tabular-nums shrink-0">
                    {formatDate(selected.date)}
                  </span>
                )}
              </div>
              {history.length >= 2 && (
                <GradeBars
                  history={scored}
                  formatShort={formatShort}
                  selectedId={selected ? selected.id : null}
                  onSelect={id => selectInspection(id, 'track_record')}
                />
              )}
              {history.length >= 2 && (
                <p className="text-[12.5px] text-slate-500 dark:text-slate-400 mt-2">{trendInfo(scored).sentence}</p>
              )}
              <div className={history.length >= 2 ? 'mt-3 pt-3 border-t border-slate-100 dark:border-slate-800' : 'mt-1'}>
                {selected && history.length >= 2 && (
                  <p className="text-[13px] font-bold tabular-nums">
                    {formatDate(selected.date)}
                    {selectedIsLatest && (
                      <span className="ml-2 align-middle text-[10px] font-bold bg-slate-100 dark:bg-slate-700 text-slate-600 dark:text-slate-300 px-2 py-0.5 rounded-full">Latest</span>
                    )}
                  </p>
                )}
                {selected && (selected.type || selected.os != null) && (
                  <p className="mt-0.5 text-[12px] text-slate-500 dark:text-slate-400 truncate">
                    {[selected.type, selected.os != null && selected.os !== '' ? `Official score ${selected.os}` : '']
                      .filter(Boolean).join(' · ')}
                  </p>
                )}
                <div className="mt-1 -mx-1">
                  {findings && findings.length > 0 ? (
                    findings.map((item, idx) => {
                      const sev = SEVERITY_PILL[item.severity] || SEVERITY_PILL.INFO;
                      const isExpanded = expandedSummary === idx;
                      return (
                        <button
                          key={`${selected ? selected.id : 'latest'}-${idx}`}
                          onClick={() => {
                            if (expandedSummary !== idx) track('finding_expand', restaurantParams(r));
                            setExpandedSummary(prev => (prev === idx ? null : idx));
                          }}
                          aria-expanded={isExpanded}
                          className="w-full text-left px-1 py-2.5 border-t first:border-t-0 border-slate-100 dark:border-slate-800"
                        >
                          <div className="flex items-start gap-3">
                            <span className={`mt-0.5 shrink-0 text-[10.5px] font-bold uppercase tracking-wide px-2 py-1 rounded-lg ${sev}`}>
                              {severityLabel(item.severity)}
                            </span>
                            <p className="flex-1 min-w-0 text-[14.5px] font-semibold leading-snug">{findingTitle(item)}</p>
                            <svg className={`w-4 h-4 mt-1 shrink-0 text-slate-400 transition-transform ${isExpanded ? 'rotate-180' : ''}`} viewBox="0 0 20 20" fill="none">
                              <path d="M5 8l5 5 5-5" stroke="currentColor" strokeWidth="1.6" strokeLinecap="round" strokeLinejoin="round"/>
                            </svg>
                          </div>
                          {isExpanded && (
                            <div className="mt-2 p-3 bg-slate-50 dark:bg-slate-800/70 rounded-xl text-[12.5px] text-slate-600 dark:text-slate-300 leading-relaxed break-words whitespace-pre-wrap animate-fade-in">
                              <span className="font-bold text-slate-400 uppercase tracking-wider text-[10px] block mb-1">
                                {item.fromNote ? "From the inspector's notes" : "Inspector's report"}
                              </span>
                              {item.verbatim || item.text}
                            </div>
                          )}
                        </button>
                      );
                    })
                  ) : loadingDetail || (loadingHistory && !findings) ? (
                    <div className="flex items-center gap-2 text-slate-400 text-sm py-3 px-1">
                      <div className="w-4 h-4 border-2 border-slate-300 border-t-slate-600 rounded-full animate-spin" />
                      Loading findings…
                    </div>
                  ) : !summariesReady && selectedIsLatest ? (
                    <div className="py-4 px-1">
                      <p className="font-semibold text-sm text-slate-600 dark:text-slate-300">
                        Couldn't load the inspection findings.
                      </p>
                      <p className="text-xs mt-1 text-slate-500 dark:text-slate-400">
                        Check your connection and reopen this restaurant.
                      </p>
                    </div>
                  ) : !findings ? (
                    <div className="py-4 px-1">
                      <p className="font-semibold text-sm text-slate-600 dark:text-slate-300">
                        Couldn't load this visit's findings.
                      </p>
                      <p className="text-xs mt-1 text-slate-500 dark:text-slate-400">
                        Check your connection and reopen this restaurant.
                      </p>
                    </div>
                  ) : (selected ? emptyFindingsNote(selected) : latestNote) === 'clean' ? (
                    <div className="py-4 px-1">
                      <p className="font-semibold text-sm text-slate-600 dark:text-slate-300">
                        No violations cited on this visit.
                      </p>
                    </div>
                  ) : (selected ? emptyFindingsNote(selected) : latestNote) === 'reopened' ? (
                    <div className="py-4 px-1">
                      <p className="font-semibold text-sm text-slate-600 dark:text-slate-300">
                        The health department cleared this place to reopen.
                      </p>
                      <p className="text-xs mt-1 text-slate-500 dark:text-slate-400">
                        It published no score or findings for the visit, so DineScores counts it as a C, the grade a place reopens at after a closure.{' '}
                        <a className="underline font-semibold" href="/about/#reopenings">How reopenings are graded</a>
                      </p>
                    </div>
                  ) : detailsWhere?.how === 'request' ? (
                    <div className="py-4 px-1">
                      <p className="font-semibold text-sm text-slate-600 dark:text-slate-300">
                        This visit lost points, but the health department doesn't list what for online.
                      </p>
                      <p className="text-xs mt-1 text-slate-500 dark:text-slate-400">
                        To see what was cited, ask {detailsWhere.agency} for the inspection report through {detailsWhere.channel}.
                        {' '}Give the restaurant's name and address and the visit date ({formatDate((selected || gradeReport)?.date || r.d)}).{' '}
                        <a
                          className="underline font-semibold"
                          href={detailsWhere.url}
                          target="_blank"
                          rel="noopener noreferrer"
                          onClick={() => track('official_record', { ...restaurantParams(r), via: 'records_request' })}
                        >
                          Request the report ↗
                        </a>
                      </p>
                    </div>
                  ) : detailsWhere?.how === 'online' ? (
                    <div className="py-4 px-1">
                      <p className="font-semibold text-sm text-slate-600 dark:text-slate-300">
                        Details for this visit aren't on DineScores.
                      </p>
                      <p className="text-xs mt-1 text-slate-500 dark:text-slate-400">
                        {agencyStart(detailsWhere)} posts each inspection's findings on its own site: search for this restaurant there.{' '}
                        <a
                          className="underline font-semibold"
                          href={detailsWhere.url}
                          target="_blank"
                          rel="noopener noreferrer"
                          onClick={() => track('official_record', { ...restaurantParams(r), via: 'department_search' })}
                        >
                          Search {detailsWhere.agency}'s inspections ↗
                        </a>
                      </p>
                    </div>
                  ) : (
                    <div className="py-4 px-1">
                      <p className="font-semibold text-sm text-slate-600 dark:text-slate-300">
                        Details for this visit aren't on DineScores.
                      </p>
                      <p className="text-xs mt-1 text-slate-500 dark:text-slate-400">
                        The health department's own record may show what was cited.
                        {((selected && selected.url) || officialUrl) && (
                          <>
                            {' '}
                            <a
                              className="underline font-semibold"
                              href={(selected && selected.url) || officialUrl}
                              target="_blank"
                              rel="noopener noreferrer"
                              onClick={() => track('official_record', { ...restaurantParams(r), via: 'findings' })}
                            >
                              Open the official record ↗
                            </a>
                          </>
                        )}
                      </p>
                    </div>
                  )}
                </div>
                {notes.length > 0 && (
                  <div className="mt-3 pt-3 border-t border-slate-100 dark:border-slate-800">
                    <p className="font-bold text-slate-400 uppercase tracking-wider text-[10px] mb-1.5">Inspector's notes</p>
                    {notes.map((note, idx) => (
                      <p
                        key={`${selected ? selected.id : 'latest'}-note-${idx}`}
                        className="text-[13px] text-slate-600 dark:text-slate-300 leading-relaxed break-words whitespace-pre-wrap mb-1.5 last:mb-0"
                      >
                        {note}
                      </p>
                    ))}
                  </div>
                )}
              </div>
            </Panel>
            </div>

            {/* Inspection history */}
            <Panel>
              <h3 className="font-display font-bold text-[19px] tracking-tight">Every inspection</h3>
              {loadingHistory && timeline.length === 0 && (
                <div className="flex items-center gap-2 text-slate-400 text-sm py-3">
                  <div className="w-4 h-4 border-2 border-slate-300 border-t-slate-600 rounded-full animate-spin" />
                  Loading history…
                </div>
              )}
              <div className="mt-2 -mx-1">
                {timeline.map((insp, idx) => {
                  const g = insp.ungraded ? null : gradeForScore(insp.rs || 0);
                  const tile = g ? gradeMeta(g).tile : 'bg-slate-100 text-slate-500 dark:bg-slate-800 dark:text-slate-300';
                  // Per-inspection official record when the API provides one;
                  // otherwise the restaurant-level source link still applies.
                  const recordUrl = insp.ungraded ? insp.report_url : (insp.url || (insp.id === gradeReport?.id ? officialUrl : null));
                  const isSelected = !insp.ungraded && selected && insp.id === selected.id;
                  // A scored visit opens its findings above; a follow-up has none.
                  const Left = insp.ungraded ? 'div' : 'button';
                  const leftProps = insp.ungraded ? {} : {
                    type: 'button',
                    onClick: () => selectInspection(insp.id, 'history'),
                    'aria-pressed': isSelected,
                    'aria-label': `Show what they found on ${formatDate(insp.date)}`,
                  };
                  return (
                    <div
                      key={`${insp.ungraded ? 'followup' : 'scored'}-${insp.id || idx}`}
                      className={`flex items-center justify-between gap-2 px-1 py-2 border-t first:border-t-0 border-slate-100 dark:border-slate-800 rounded-xl transition-colors ${isSelected && selectedId != null ? 'bg-slate-50 dark:bg-slate-800/60' : ''}`}
                    >
                      <Left {...leftProps} className="flex flex-1 items-center gap-3 min-w-0 text-left">
                        <span className={`w-9 h-9 shrink-0 rounded-xl flex items-center justify-center font-display font-extrabold text-base ${tile}`} aria-label={insp.ungraded ? 'Ungraded' : undefined}>
                          <GradeLetter grade={g} />
                        </span>
                        <div className="min-w-0">
                          <div className="font-semibold text-sm tabular-nums">
                            {formatDate(insp.date)}
                            {(idx === 0 || idx === latestScoredIndex) && (
                              <span className="ml-2 align-middle text-[10px] font-bold bg-slate-100 dark:bg-slate-800 text-slate-600 dark:text-slate-300 px-2 py-0.5 rounded-full">
                                {idx === 0 ? 'Latest' : 'Last scored'}
                              </span>
                            )}
                          </div>
                          {insp.ungraded ? (
                            <div className="text-[11.5px] text-slate-600 dark:text-slate-300">
                              Follow-up · {insp.label} · Ungraded
                            </div>
                          ) : (
                            <div className="text-[11.5px] text-slate-500 dark:text-slate-400 truncate">
                              {[insp.type, insp.os != null && insp.os !== '' ? `Official score ${insp.os}` : '', Array.isArray(insp.v)
                                ? (findingCount(insp.v) ? plural(findingCount(insp.v), 'finding')
                                  : emptyFindingsNote(insp) === 'clean' ? 'No findings'
                                    : emptyFindingsNote(insp) === 'reopened' ? 'Reopened after a closure: a C' : '')
                                : ''].filter(Boolean).join(' · ')}
                            </div>
                          )}
                        </div>
                      </Left>
                      {recordUrl && (
                        <a
                          href={recordUrl}
                          target="_blank"
                          rel="noopener noreferrer"
                          onClick={() => track('official_record', { ...restaurantParams(r), via: 'history' })}
                          aria-label={`Official ${insp.ungraded ? 'follow-up report' : 'inspection record'} for ${formatDate(insp.date)}`}
                          className="w-9 h-9 shrink-0 flex items-center justify-center rounded-xl text-slate-400 hover:text-slate-700 hover:bg-slate-100 dark:hover:text-white dark:hover:bg-slate-800 transition-colors"
                        >
                          <svg className="w-3.5 h-3.5" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round">
                            <path d="M18 13v6a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V8a2 2 0 0 1 2-2h6"/>
                            <path d="M15 3h6v6"/><path d="M10 14 21 3"/>
                          </svg>
                        </a>
                      )}
                    </div>
                  );
                })}
                {!loadingHistory && timeline.length === 0 && (
                  <div className="text-slate-400 py-3 px-1 text-sm">No history available.</div>
                )}
              </div>
            </Panel>

            <p className="px-2 text-[11.5px] text-slate-500 dark:text-slate-400">
              Data: {(detail?.src ?? r.src) || 'official health department records'}
              {' · '}
              <a
                className="underline"
                href={`/contact/?topic=grade&restaurant=${encodeURIComponent(r.i ? `https://dinescores.com/restaurant/${r.i}` : [r.n, r.c, r.s].filter(Boolean).join(', '))}`}
              >
                Think this grade is wrong?
              </a>
            </p>
          </div>
        </div>

        {/* Actions */}
        <div className="px-3 md:px-4 pt-3 pb-3 flex items-center gap-2.5 shrink-0 bg-slate-100/95 dark:bg-slate-950/95 border-t border-slate-200/70 dark:border-slate-800 pb-safe">
          {officialUrl && (
            <a
              href={officialUrl}
              target="_blank"
              rel="noopener noreferrer"
              onClick={() => track('official_record', { ...restaurantParams(r), via: 'button' })}
              className="flex-1 h-12 rounded-2xl bg-white dark:bg-slate-900 ring-1 ring-slate-200 dark:ring-slate-800 flex items-center justify-center text-[14px] font-bold text-slate-800 dark:text-slate-100 hover:bg-slate-50 dark:hover:bg-slate-800 transition-colors"
            >
              Official record ↗
            </a>
          )}
          <a
            href={mapsUrl}
            target="_blank"
            rel="noopener noreferrer"
            onClick={() => track('directions', { ...restaurantParams(r), via: 'button' })}
            className="flex-1 h-12 rounded-2xl bg-slate-900 dark:bg-white text-white dark:text-slate-900 flex items-center justify-center text-[14px] font-bold hover:bg-slate-800 dark:hover:bg-slate-100 transition-colors"
          >
            Directions
          </a>
        </div>
      </div>
    </div>
  );
}

function Panel({ children }) {
  return (
    <section className="rounded-3xl bg-white dark:bg-slate-900 ring-1 ring-slate-900/5 dark:ring-white/5 shadow-sm p-4 md:p-5">
      {children}
    </section>
  );
}

const BAR_HEIGHT = { A: 72, B: 56, C: 42, F: 28 };
const BAR_LIMIT = 8;                  // the newest eight visits get a bar

const barsOf = history => [...history].reverse().slice(-BAR_LIMIT); // oldest → newest

// The grade of each recent visit as a bar; tapping one shows its findings.
function GradeBars({ history, formatShort, selectedId, onSelect }) {
  const chron = barsOf(history);
  return (
    <div className="flex items-end gap-2 mt-3 h-[110px]" role="tablist" aria-label="Inspections, oldest to newest">
      {chron.map((h, i) => {
        // Month under every bar, the year only where it changes: "May 25"
        // under a bar reads as a day, and "May '25" does not fit eight bars.
        const t = new Date(`${String(h.date || '').slice(0, 10)}T12:00:00`);
        const ok = !isNaN(t);
        const year = ok ? t.getFullYear() : null;
        const prev = i > 0 ? new Date(`${String(chron[i - 1].date || '').slice(0, 10)}T12:00:00`).getFullYear() : null;
        const showYear = ok && (i === 0 || year !== prev);
        const g = gradeForScore(h.rs || 0);
        const on = h.id != null && h.id === selectedId;
        return (
          <div key={h.id || i} className="flex-1 min-w-0 flex flex-col items-center gap-1">
            <button
              type="button"
              role="tab"
              onClick={() => h.id != null && onSelect(h.id)}
              aria-label={`Show what they found on ${h.date}`}
              aria-selected={on}
              className={`w-full rounded-xl flex items-start justify-center pt-1 font-display font-extrabold text-[14px] transition-all ${gradeMeta(g).tile} ${on ? 'ring-2 ring-offset-2 ring-slate-900 dark:ring-white dark:ring-offset-slate-900' : 'opacity-70 hover:opacity-100'}`}
              style={{ height: BAR_HEIGHT[g] }}
              title={h.date}
            >
              {/* Top-aligned in its bar, so only the sideways nudge applies */}
              <GradeLetter grade={g} fallback="" trim={false} />
            </button>
            <span className={`text-[10.5px] leading-tight tabular-nums text-center max-w-full ${on ? 'font-extrabold text-slate-900 dark:text-white' : 'font-semibold text-slate-500 dark:text-slate-400'}`}>
              {ok ? t.toLocaleDateString('en-US', { month: 'short' }) : formatShort(h.date)}
              <span className={`block text-[9.5px] font-medium text-slate-400 dark:text-slate-500 ${showYear ? '' : 'invisible'}`}>{year || ' '}</span>
            </span>
          </div>
        );
      })}
    </div>
  );
}

