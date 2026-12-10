// Grade letters sit in discs and tiles, and a letter centred on its box does
// not LOOK centred: an F's weight is its stem and top arm, so a box-centred F
// reads as up and to the left, and B and C lean left the same way. An A,
// whose weight sits low and in the middle, already looked right, which is
// how this was noticed (owner, 2026-12-10: "the A looks good, but the B, C,
// and F all don't look like they are centered in the circles").
//
// Each letter is placed so that a blend of its ink box centre and its ink
// centroid (centre of mass) sits on the disc's centre. The centroid alone
// over-corrects (an F pushed that far reads low and right); the box alone is
// what was there. 0.7 was picked by eye from 0.5 / 0.6 / 0.7 / 0.8 sheets,
// and keeps the A where it was.
export const OPTICAL_WEIGHT = 0.7;

// Ink box and centroid of a glyph drawn on a transparent canvas, from its
// RGBA pixels (alpha only). The box takes pixels at least half covered, so
// anti-aliasing fringe does not widen it; the centroid weighs every pixel by
// its coverage. Null when nothing was drawn.
export function inkMetrics(rgba, width, height) {
  let x0 = width, x1 = -1, y0 = height, y1 = -1;
  let sx = 0, sy = 0, sum = 0;
  for (let y = 0; y < height; y++) {
    for (let x = 0; x < width; x++) {
      const a = rgba[(y * width + x) * 4 + 3];
      if (!a) continue;
      sx += a * (x + 0.5);
      sy += a * (y + 0.5);
      sum += a;
      if (a >= 128) {
        if (x < x0) x0 = x;
        if (x > x1) x1 = x;
        if (y < y0) y0 = y;
        if (y > y1) y1 = y;
      }
    }
  }
  if (!sum || x1 < 0) return null;
  // A browser that blocks canvas reads (Firefox's fingerprinting
  // resistance, Brave's farbling) answers blank or noisy pixels. A letter
  // never fills its canvas, so ink reaching most of it is no reading: leave
  // the letter where it was drawn.
  if (x1 - x0 + 1 > 0.9 * width || y1 - y0 + 1 > 0.9 * height) return null;
  return {
    boxX: (x0 + x1 + 1) / 2,
    boxY: (y0 + y1 + 1) / 2,
    massX: sx / sum,
    massY: sy / sum,
  };
}

// How far to move a drawn glyph so its optical centre lands on (cx, cy).
export function opticalShift(ink, cx, cy, weight = OPTICAL_WEIGHT) {
  if (!ink) return { dx: 0, dy: 0 };
  const ox = weight * ink.massX + (1 - weight) * ink.boxX;
  const oy = weight * ink.massY + (1 - weight) * ink.boxY;
  return { dx: cx - ox, dy: cy - oy };
}

// The same correction for the HTML tiles and discs, which all draw the
// letter in the self-hosted Bricolage Grotesque (weight 800) and centre it
// with flexbox. The font is the same on every device, so the shift is a
// constant per letter, in em: measured at 200 px in Chromium with
// OPTICAL_WEIGHT (ink box and centroid of the flex-centred letter against
// the box centre). Bricolage's line box centres its capitals exactly, so the
// vertical part is the letter's shape alone. Re-measure if the font or its
// weight changes.
export const DISPLAY_LETTER_NUDGE_EM = {
  A: [0, -0.020],
  B: [0.007, -0.002],
  C: [0.010, -0.004],
  F: [0.023, 0.040],
};

export function displayLetterStyle(letter) {
  const n = DISPLAY_LETTER_NUDGE_EM[letter];
  if (!n) return undefined;
  return { display: 'inline-block', transform: `translate(${n[0]}em, ${n[1]}em)` };
}
