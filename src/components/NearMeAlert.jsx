import React from 'react';
import GradeBadge from './GradeBadge.jsx';

const SUMMARY_LIMIT = 2;

/**
 * Heads-up card when the user appears to be in (or beside) a restaurant with
 * a recent C or F. Worded as "may be" on purpose: GPS and geocoded pins are
 * both approximate, and the alert must never read as an accusation.
 */
export default function NearMeAlert({ alert, formatDate, onOpen, onDismiss }) {
  const { r, nextDoor, others } = alert;
  const failed = r.vg === 'F';
  const lead = nextDoor ? 'Next door' : 'You may be at';
  // The most serious findings first, plain wording only (lite records from
  // the API carry no summaries; the report has them).
  const items = (r.vs || [])
    .map(v => (typeof v === 'string' ? { text: v } : v))
    .filter(v => v && v.text && !v.text.endsWith('...'));
  const critical = items.filter(v => v.severity === 'CRITICAL');
  const summaries = (critical.length ? critical : items).slice(0, SUMMARY_LIMIT).map(v => v.text);

  return (
    <div
      role="alert"
      className="absolute z-40 left-3 right-3 md:left-auto md:right-4 md:w-96 top-[calc(env(safe-area-inset-top)_+_108px)] animate-slide-up"
    >
      {/* A neutral card: the grade tile carries the color (brand book:
          color is for grades and severity; this was tinted red or amber) */}
      <div className="rounded-2xl bg-surface-raised shadow-3 ring-1 ring-line overflow-hidden">
        <div className="p-3.5 flex items-start gap-3">
          <GradeBadge grade={r.vg} size="sm" />
          <div className="flex-1 min-w-0">
            <p className="text-[11px] leading-4 font-bold uppercase tracking-wider text-ink-muted">
              Heads up · {lead}
            </p>
            <h3 className="font-extrabold text-[16px] leading-snug truncate">{r.n}</h3>
            <p className="text-[14px] text-ink-muted mt-0.5">
              Graded {r.vg} on {formatDate(r.d, r.src)}
            </p>
            {summaries.length > 0 && (
              <p className="text-[14px] font-semibold text-ink mt-0.5">
                {summaries.join(' · ')}
              </p>
            )}
            {others > 0 && (
              <p className="text-[12px] text-ink-muted mt-0.5">
                {others} more low {others === 1 ? 'score' : 'scores'} right here
              </p>
            )}
          </div>
        </div>
        <div className="px-3.5 pb-3.5 flex items-center gap-2">
          <button
            onClick={onOpen}
            className="flex-1 h-11 md:h-9 rounded-full bg-ink hover:bg-ink/90 text-surface text-[14px] font-bold transition-colors"
          >
            See the report
          </button>
          <button
            onClick={onDismiss}
            className="h-11 md:h-9 px-4 rounded-full ring-1 ring-line text-[14px] font-bold text-ink hover:bg-ink/[0.06] transition-colors"
          >
            Dismiss
          </button>
        </div>
      </div>
    </div>
  );
}
