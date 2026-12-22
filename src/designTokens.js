// DineScores design tokens as data.
//
// Generated from docs/design-system/tokens.json by
// scripts/design/build_tokens.py: do not edit by hand. The map's canvas
// (pins, donuts) and the pages built in functions/ and scripts/seo/ read
// these; components use the CSS variables in src/tokens.css through
// Tailwind's names (tailwind.config.js).

export const LIGHT = {
  'grade-a': '#12994a',
  'grade-b': '#facc15',
  'grade-c': '#e8650a',
  'grade-f': '#dc2626',
  'grade-unrated': '#64748b',
  'on-dark': '#ffffff',
  'on-light': '#0f172a',
  'page': '#f1f5f9',
  'surface': '#ffffff',
  'surface-raised': '#ffffff',
  'line': '#e2e8f0',
  'ink': '#0f172a',
  'ink-muted': '#475569',
  'brand': '#0d9488',
  'location': '#2563eb',
};

// Only what differs at night; read a color with tokenColor(name, dark)
export const DARK = {
  'page': '#020617',
  'surface': '#0f172a',
  'surface-raised': '#1e293b',
  'line': '#334155',
  'ink': '#f1f5f9',
  'ink-muted': '#94a3b8',
};

export function tokenColor(name, dark = false) {
  return (dark && DARK[name]) || LIGHT[name];
}

// The fill and the text color of each grade (and of a place with no
// letter yet). B is the one fill that takes dark text.
export const GRADE_FILL = { A: LIGHT['grade-a'], B: LIGHT['grade-b'], C: LIGHT['grade-c'], F: LIGHT['grade-f'] };
export const GRADE_UNRATED_FILL = LIGHT['grade-unrated'];
export const GRADE_INK = { A: LIGHT['on-dark'], B: LIGHT['on-light'], C: LIGHT['on-dark'], F: LIGHT['on-dark'] };

export function gradeFill(grade) {
  return GRADE_FILL[grade] || GRADE_UNRATED_FILL;
}

export function gradeInk(grade) {
  return GRADE_INK[grade] || LIGHT['on-dark'];
}
