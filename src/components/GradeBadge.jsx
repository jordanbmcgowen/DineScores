import React from 'react';
import { displayLetterStyle } from '../letterCentering.js';
import { GRADE_LABELS, UNRATED_LABEL } from '../gradeLabels.js';
import { gradeFill, gradeInk, GRADE_UNRATED_FILL } from '../designTokens.js';

/**
 * Grade display vocabulary, used consistently across map, cards, and modal.
 * Grades are STATUS colors and are never shown by color alone — the letter
 * (and usually a label) always accompanies the color.
 */
// One fill per grade, everywhere it shows (pin, donut, tile, chip, bar, card
// header), and the one text color that reads on it: white on A, C and F,
// dark on B, the one yellow (brand book, docs/design-system/, 2026-12-22;
// until then the card header was a shade deeper than the tiles, and each
// grade had a pale "soft" tint too). The colors are the design tokens
// (src/tokens.css, Tailwind's `grade-*`); the map's canvas reads the same
// values from src/designTokens.js. `inverse` is the pair turned inside out,
// for a letter disc that sits ON its grade's fill (the card header's pill,
// a pressed chip's tile).
export const GRADE_META = {
  A: {
    label: GRADE_LABELS.A,
    hero: 'bg-grade-a text-on-dark',
    tile: 'bg-grade-a text-on-dark',
    inverse: 'bg-on-dark text-grade-a',
    dot: gradeFill('A'),
    ink: gradeInk('A'),
  },
  // B and C used to share one amber and one label, so an 89 looked exactly
  // like a 70. Each letter has its own color and word (the words live in
  // src/gradeLabels.js). No yellow can carry white text and still be
  // yellow, so B takes dark text.
  B: {
    label: GRADE_LABELS.B,
    hero: 'bg-grade-b text-on-light',
    tile: 'bg-grade-b text-on-light',
    inverse: 'bg-on-light text-grade-b',
    dot: gradeFill('B'),
    ink: gradeInk('B'),
    light: true,
  },
  // A bright orange that stays clearly apart from the F red, with white
  // text (owner, 2026-12-22: a darker orange read as "too close to the
  // red", and dark text on orange was turned down).
  C: {
    label: GRADE_LABELS.C,
    hero: 'bg-grade-c text-on-dark',
    tile: 'bg-grade-c text-on-dark',
    inverse: 'bg-on-dark text-grade-c',
    dot: gradeFill('C'),
    ink: gradeInk('C'),
  },
  F: {
    label: GRADE_LABELS.F,
    hero: 'bg-grade-f text-on-dark',
    tile: 'bg-grade-f text-on-dark',
    inverse: 'bg-on-dark text-grade-f',
    dot: gradeFill('F'),
    ink: gradeInk('F'),
  },
};

const FALLBACK = {
  label: UNRATED_LABEL,
  hero: 'bg-grade-unrated text-on-dark',
  tile: 'bg-grade-unrated text-on-dark',
  inverse: 'bg-on-dark text-grade-unrated',
  dot: GRADE_UNRATED_FILL,
  ink: gradeInk(null),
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
    ? { box: 'w-12 h-12 rounded-xl', letter: 'text-[30px]' }
    : { box: 'w-16 h-16 rounded-2xl', letter: 'text-[40px]' };

  return (
    <div className={`flex items-center justify-center shrink-0 ${dims.box} ${meta.tile} shadow-1`}>
      <GradeLetter grade={grade} className={`font-display font-extrabold leading-none ${dims.letter}`} />
    </div>
  );
}
