import React from 'react';
import { gradeMeta, GradeLetter } from './GradeBadge.jsx';

function Chip({ active, onClick, children, activeClass, label, pad = 'px-3.5' }) {
  return (
    <button
      onClick={onClick}
      aria-pressed={active}
      aria-label={label}
      title={label}
      // 44 px tall under a finger, 36 px under a mouse (brand book: size-touch
      // and size-control). Pressed, a chip with no color of its own turns to
      // ink; a grade chip takes its grade's fill.
      className={`shrink-0 inline-flex items-center justify-center ${pad} h-11 md:h-9 rounded-full text-[14px] font-bold transition-colors whitespace-nowrap ${
        active
          ? activeClass || 'bg-ink text-surface shadow-2'
          : 'bg-surface-raised text-ink ring-1 ring-line hover:bg-ink/[0.06] shadow-2'
      }`}
    >
      {children}
    </button>
  );
}

/**
 * Filter rail floating over the map, in the order people reach for it: low
 * scores near me, then the four grades. The Pests / Temperature / Hygiene /
 * Equipment chips that followed were removed on 2026-12-22 (owner's ask:
 * 7 of about 850 map visitors used them from Nov 27 to Dec 21, against 135
 * for the grade chips); the issue types still show on the card. On a phone the
 * grade chips are just their letter on the grade's color, narrow enough
 * that all four fit next to "Low scores near me" on a 375 px screen (with
 * the issue chips gone the rail ends at F, so its right edge no longer
 * fades); a narrower screen still scrolls it sideways. There is no location picker here
 * since 2026-12-11 (owner's ask): a city, metro or place is typed into the
 * search box, which shows the picked one as a pill.
 */
export default function FilterBar({
  gradeFilter, toggleGrade,
  nearMe = false, toggleNearMe,
}) {
  return (
    <div className="flex items-center gap-1 md:gap-2 overflow-x-auto no-scrollbar px-3 md:px-4 pb-1 pointer-events-auto">
      {/* Near me: recent C/F grades within half a mile of the user */}
      {toggleNearMe && (
        <Chip active={nearMe} onClick={toggleNearMe} activeClass="bg-grade-f text-on-dark shadow-2" pad="px-3 md:px-3.5">
          <span className="inline-flex items-center gap-1.5">
            <svg className="w-4 h-4" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2.2" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
              <path d="M12 21s-7-6.2-7-11.5A7 7 0 0 1 19 9.5C19 14.8 12 21 12 21z" />
              <circle cx="12" cy="9.5" r="2.5" />
            </svg>
            <span className="label-trim">Low scores near me</span>
          </span>
        </Chip>
      )}
      {/* Grade chips, one per letter */}
      {['A', 'B', 'C', 'F'].map(grade => {
        const meta = gradeMeta(grade);
        const active = gradeFilter.includes(grade);
        return (
          <Chip
            key={grade}
            active={active}
            onClick={() => toggleGrade(grade)}
            activeClass={`${meta.tile} shadow-2`}
            label={`Grade ${grade}: ${meta.label}`}
            pad="px-2 md:px-3.5"
          >
            <span className="inline-flex items-center gap-1.5">
              <span
                // 24 px tile, 16 px letter (owner, 2026-12-15: the 12 px
                // letter in a 20 px tile read small and high). On a phone
                // the tile is the chip's only content and sits in its
                // middle; beside the label it moves toward the chip's edge.
                // Pressed, the chip is the grade's fill, so the tile turns
                // inside out to stand out on it (white with a green A).
                className={`w-6 h-6 md:-ml-1.5 rounded-lg flex items-center justify-center font-display font-extrabold text-base leading-none ${
                  active ? meta.inverse : meta.tile
                }`}
                aria-hidden="true"
              >
                <GradeLetter grade={grade} />
              </span>
              <span className="hidden md:inline label-trim">{meta.label}</span>
            </span>
          </Chip>
        );
      })}
    </div>
  );
}
