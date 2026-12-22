import React from 'react';
import { displayLetterStyle } from '../letterCentering.js';
import { GRADE_LABELS, UNRATED_LABEL } from '../gradeLabels.js';

/**
 * Grade display vocabulary, used consistently across map, cards, and modal.
 * Grades are STATUS colors and are never shown by color alone — the letter
 * (and usually a label) always accompanies the color.
 */
export const GRADE_META = {
  A: {
    label: GRADE_LABELS.A,
    // Full-bleed header of the restaurant card; a shade deeper at night.
    // emerald-600 by day since 2026-12-22 (owner): white text on the
    // brighter 500 read at 2.5:1, hard in sunlight; now 3.8:1.
    hero: 'bg-emerald-600 text-white dark:bg-emerald-700',
    tile: 'bg-emerald-500 text-white',
    soft: 'bg-emerald-50 text-emerald-700 ring-emerald-600/20 dark:bg-emerald-500/10 dark:text-emerald-400 dark:ring-emerald-400/20',
    dot: '#10b981',
  },
  // B and C used to share one amber and one label, so an 89 looked exactly
  // like a 70. Each letter now has its own color and word (the words live in
  // src/gradeLabels.js). The yellow tile carries dark text (white on yellow
  // is unreadable).
  B: {
    label: GRADE_LABELS.B,
    hero: 'bg-yellow-400 text-slate-900 dark:bg-yellow-500',
    tile: 'bg-yellow-400 text-slate-900',
    soft: 'bg-yellow-50 text-yellow-800 ring-yellow-600/30 dark:bg-yellow-400/10 dark:text-yellow-300 dark:ring-yellow-300/20',
    dot: '#facc15',
    ink: '#1e293b',
  },
  C: {
    label: GRADE_LABELS.C,
    // One shade deeper than the tiles, day and night (2026-12-22, owner):
    // white text on orange-500 read at 2.8:1
    hero: 'bg-orange-600 text-white dark:bg-orange-700',
    tile: 'bg-orange-500 text-white',
    soft: 'bg-orange-50 text-orange-700 ring-orange-600/20 dark:bg-orange-500/10 dark:text-orange-400 dark:ring-orange-400/20',
    dot: '#f97316',
  },
  F: {
    label: GRADE_LABELS.F,
    hero: 'bg-red-500 text-white dark:bg-red-700',
    tile: 'bg-red-500 text-white',
    soft: 'bg-red-50 text-red-700 ring-red-600/20 dark:bg-red-500/10 dark:text-red-400 dark:ring-red-400/20',
    dot: '#ef4444',
  },
};

const FALLBACK = {
  label: UNRATED_LABEL,
  hero: 'bg-slate-500 text-white dark:bg-slate-700',
  tile: 'bg-slate-400 text-white',
  soft: 'bg-slate-100 text-slate-600 ring-slate-500/20 dark:bg-slate-500/10 dark:text-slate-400 dark:ring-slate-400/20',
  dot: '#94a3b8',
};

export function gradeMeta(grade) {
  return GRADE_META[grade] || FALLBACK;
}

/**
 * The grade letter inside a disc or tile, nudged so it looks centred rather
 * than merely box-centred (an F's weight sits up and left; see
 * src/letterCentering.js). Every disc and tile that shows a letter in the
 * display font uses it, as the flex item its tile centres: `.grade-letter`
 * (src/index.css) trims its line box to the capitals, so flexbox centres
 * the letter itself rather than the font's ascent and descent, which sat
 * the letters about a pixel high in the card's disc.
 */
export function GradeLetter({ grade, fallback = '–', className = '', trim = true }) {
  return (
    <span className={`${trim ? 'grade-letter ' : ''}${className}`} style={displayLetterStyle(grade)}>
      {grade || fallback}
    </span>
  );
}

/**
 * Square grade tile: just the letter. Numeric scores are deliberately not
 * shown anywhere in the UI — jurisdictions publish incompatible scales, so
 * the nationally-consistent letter is the only user-facing grade (numbers
 * still drive the grading behind the scenes).
 */
export default function GradeBadge({ grade, size = 'md' }) {
  const meta = gradeMeta(grade);
  // The letter fills about 60% of the tile: at 24 px in a 48 px tile it read
  // small and lost in the list (owner, 2026-12-15).
  const dims = size === 'sm'
    ? { box: 'w-12 h-12 rounded-2xl', letter: 'text-[30px]' }
    : { box: 'w-16 h-16 rounded-2xl', letter: 'text-[40px]' };

  return (
    <div className={`flex items-center justify-center shrink-0 ${dims.box} ${meta.tile} shadow-sm`}>
      <GradeLetter grade={grade} className={`font-display font-extrabold leading-none ${dims.letter}`} />
    </div>
  );
}
