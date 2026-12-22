/**
 * The perfect-inspection badge (owner's ask, 2026-12-22): a note on the
 * restaurant page when its latest full inspection scored 100 with nothing
 * cited (src/perfectRecord.js), a kit the restaurant can share (an image
 * for Instagram or Facebook drawn in the browser, and a small badge for its
 * website), and that website badge as a live SVG (functions/badge/[file].js).
 *
 * Rules that keep it honest:
 *   - It states what the public record shows and is dated. Never "certified"
 *     or "official": the grade is DineScores' own, the records are the
 *     health department's.
 *   - Free, and never traded for anything. The website badge's link is
 *     rel="nofollow": Google lists links in widgets handed out across sites,
 *     and goods in exchange for links, as link spam.
 *   - The website badge is live: when the record stops being perfect it
 *     turns into a plain "health inspection record" badge, so a page that
 *     embeds it never shows stale praise.
 *
 * Drawn from the brand book (docs/design-system/): every color is a token
 * (src/designTokens.js), the grade's green is on the A tile and nowhere
 * else, teal is the logo's alone, the words are plain ("Nothing cited
 * on Dec 3"; a finding is never a "violation": that is the department's
 * word), and nothing has a gradient or a glow. The share image
 * is the night theme, like the brand pill and the site's share card.
 *
 * Exports no onRequest handler, so Pages routes nothing here.
 */
import { SITE, esc, formatDate, restaurantPath, displayName } from './seo.js';
import { perfectLabel } from '../../src/perfectRecord.js';
import { detailsSource } from '../../src/detailsRequest.js';
import { LIGHT, DARK } from '../../src/designTokens.js';
import { GLYPH_EM, GRADE_GLYPHS, WORDMARK } from './badge_glyphs.js';

export const BADGE_WIDTH = 300;
export const BADGE_HEIGHT = 88;

const SHIELD = 'M50 12.6 L80.4 22.8 L80.4 47 C80.4 68.6 67.6 82.4 50 89.8 C32.4 82.4 19.6 68.6 19.6 47 L19.6 22.8 Z';
const CHECK = 'M27.5 53 L42 67.5 L55.38 52.64';
const FORK = 'M-6.25 9 C-6.25 3.15 -7.2 3 -7.2 0 L-7.2 -2.4 L-6.85 -11.3 Q-6.85 -12.5 -5.65 -12.5 L-5.35 -12.5 Q-4.15 -12.5 -4.15 -11.3 L-3.8 -2.4 A1.05 1.05 0 0 0 -1.7 -2.4 L-1.35 -11.3 Q-1.35 -12.5 -0.15 -12.5 L0.15 -12.5 Q1.35 -12.5 1.35 -11.3 L1.7 -2.4 A1.05 1.05 0 0 0 3.8 -2.4 L4.15 -11.3 Q4.15 -12.5 5.35 -12.5 L5.65 -12.5 Q6.85 -12.5 6.85 -11.3 L7.2 -2.4 L7.2 0 C7.2 3 6.25 3.15 6.25 9 Z';

const MONTHS = ['January', 'February', 'March', 'April', 'May', 'June', 'July', 'August', 'September', 'October', 'November', 'December'];

/** 'December 2026' for '2026-12-14'. */
export function monthLabel(iso) {
  const m = /^(\d{4})-(\d{2})/.exec(String(iso || ''));
  return m && MONTHS[Number(m[2]) - 1] ? `${MONTHS[Number(m[2]) - 1]} ${m[1]}` : '';
}

/** True when the department publishes a score and no findings DineScores reads. */
function scoreOnly(row) {
  return Boolean(detailsSource({ source: row.source, source_url: row.source_url }));
}

/** The one-line fact the badge rests on: what happened, and when. */
export function perfectFact(row, record) {
  const date = formatDate(record.date, row.source);
  return scoreOnly(row) ? `Scored 100 out of 100 on ${date}` : `Nothing cited on ${date}`;
}

// The book's neutral wash (6% ink over the surface), as one color for the
// places CSS color-mix cannot reach: the share image's canvas.
function mix(top, under, share) {
  const ch = (hex, i) => parseInt(hex.slice(1 + 2 * i, 3 + 2 * i), 16);
  return '#' + [0, 1, 2].map(i => Math.round(ch(top, i) * share + ch(under, i) * (1 - share)).toString(16).padStart(2, '0')).join('');
}

/** The shield at (x, y), `size` across, in the logo's one teal. */
function shieldSvg(x, y, size) {
  const k = (size / 90).toFixed(4);
  return `<g transform="translate(${x} ${y}) scale(${k}) translate(-5 -6.2)"><path d="${SHIELD}" fill="${LIGHT.brand}" stroke="${LIGHT.brand}" stroke-width="12" stroke-linejoin="round"/><g transform="translate(2.2 -1.5)"><path d="${CHECK}" fill="none" stroke="${LIGHT['on-dark']}" stroke-width="12.5" stroke-linecap="round" stroke-linejoin="round"/><path transform="translate(60.07 47.44) rotate(42)" d="${FORK}" fill="${LIGHT['on-dark']}"/></g></g>`;
}

/** The wordmark as outlines, its baseline at (x, y): "Dine" in ink, "Scores" in teal. */
function wordmarkSvg(x, y, size) {
  const k = (size / GLYPH_EM).toFixed(4);
  return `<g transform="translate(${x} ${y}) scale(${k})"><path d="${WORDMARK.dine}" fill="${LIGHT.ink}"/><path d="${WORDMARK.scores}" fill="${LIGHT.brand}"/></g>`;
}

/** A grade tile at (x, y): the grade's fill, its letter at 0.625 of the tile, centered on its ink. */
function gradeTileSvg(x, y, size) {
  const glyph = GRADE_GLYPHS.A;
  const k = (size * 0.625) / GLYPH_EM;
  const [x0, y0, x1, y1] = glyph.box;
  const tx = (x + size / 2 - ((x0 + x1) / 2) * k).toFixed(2);
  const ty = (y + size / 2 - ((y0 + y1) / 2) * k).toFixed(2);
  return `<rect x="${x}" y="${y}" width="${size}" height="${size}" rx="${size / 4}" fill="${LIGHT['grade-a']}"/><path transform="translate(${tx} ${ty}) scale(${k.toFixed(4)})" d="${glyph.d}" fill="${LIGHT['on-dark']}"/>`;
}

/**
 * The website badge as an SVG. With a record it leads with the grade's
 * tile and says what the record shows and when; without one it is a plain
 * link badge under the shield. The grade letter and the wordmark are
 * outlines (functions/_lib/badge_glyphs.js) and the rest is the reader's
 * system font: an SVG shown through an <img> tag cannot load a web font.
 */
export function badgeSvg(row, record) {
  const perfect = Boolean(record);
  const title = perfect ? 'Perfect inspection' : 'Health inspection record';
  const streak = perfect && record.streak >= 2 ? `${record.streak} in a row` : '';
  const month = perfect ? monthLabel(record.date) : '';
  const second = perfect ? [streak, month].filter(Boolean).join(' · ') : 'Public health department records';
  const label = perfect
    ? `${perfectLabel(record)}, ${month}. See the record on DineScores.`
    : 'See our health inspection record on DineScores.';
  const font = "system-ui,-apple-system,'Segoe UI',Roboto,Helvetica,Arial,sans-serif";
  const lead = perfect ? gradeTileSvg(16, 16, 56) : shieldSvg(16, 16, 56);
  // The lockup on the last line: the small shield only where the big one
  // is not already the badge's lead.
  const wordSize = 14;
  const wordX = perfect ? 108 : 88;
  const wordEnd = wordX + (WORDMARK.advance * wordSize) / GLYPH_EM;
  const lockup = `${perfect ? shieldSvg(88, 60, 16) : ''}${wordmarkSvg(wordX, 73, wordSize)}`;
  return `<svg xmlns="http://www.w3.org/2000/svg" width="${BADGE_WIDTH}" height="${BADGE_HEIGHT}" viewBox="0 0 ${BADGE_WIDTH} ${BADGE_HEIGHT}" role="img" aria-label="${esc(label)}">
<title>${esc(label)}</title>
<rect x="0.5" y="0.5" width="${BADGE_WIDTH - 1}" height="${BADGE_HEIGHT - 1}" rx="16" fill="${LIGHT.surface}" stroke="${LIGHT.line}"/>
${lead}
<text x="88" y="33" font-family="${font}" font-size="16" font-weight="700" fill="${LIGHT.ink}">${esc(title)}</text>
<text x="88" y="51" font-family="${font}" font-size="12" font-weight="600" fill="${LIGHT['ink-muted']}">${esc(second)}</text>
${lockup}
<text x="${(wordEnd + 10).toFixed(1)}" y="73" font-family="${font}" font-size="12" font-weight="700" fill="${LIGHT.ink}" text-decoration="underline">See the record</text>
</svg>
`;
}

/** The HTML a restaurant pastes into its own site. */
export function embedCode(row) {
  const page = SITE + restaurantPath(row.id, row.name);
  return `<a href="${page}" rel="nofollow noopener" target="_blank"><img src="${SITE}/badge/${row.id}.svg" alt="Our health inspection record on DineScores" width="${BADGE_WIDTH}" height="${BADGE_HEIGHT}"></a>`;
}

/**
 * The card under the grade on a restaurant page, or '' without a record.
 * `rowLimit` is how many history rows the page read: a streak that runs to
 * the end of a full read is "at least" that long.
 */
export function perfectCardHtml(row, record, { ev = {}, rowLimit = 0, historyRows = 0 } = {}) {
  if (!record) return '';
  const name = displayName(row.name);
  const state = String(row.state || '').toUpperCase();
  const place = [row.city, state].filter(Boolean).join(', ');
  const date = formatDate(record.date, row.source);
  const fact = perfectFact(row, record);
  const atLeast = record.ranOut && rowLimit > 0 && historyRows >= rowLimit;
  const what = scoreOnly(row)
    ? `It scored 100 out of 100 on ${esc(date)}.`
    : `Nothing cited on ${esc(date)}.`;
  const run = record.streak >= 2
    ? ` That makes ${atLeast ? 'at least ' : ''}${record.streak} perfect inspections in a row, going back to ${esc(formatDate(record.since, row.source))}.`
    : '';
  const data = {
    name,
    place,
    fact,
    streak: record.streak,
    since: record.streak >= 2 ? monthLabel(record.since) : '',
    source: row.source || 'public health department',
  };
  return `<aside class="card perfect" id="perfect">
<p><strong>Perfect inspection.</strong> ${what}${run}</p>
<details class="follow-d" id="badge-box" data-badge="${esc(JSON.stringify(data))}" data-evp="${esc(JSON.stringify(ev))}">
<summary class="share-btn">Run this restaurant? Get the free badge</summary>
<div class="pf-kit">
<p><strong>Share it.</strong> An image for Instagram, Facebook, your Google Business Profile or your front counter.</p>
<p><img class="pf-prev" id="badge-preview" alt="Preview of the share image" width="270" height="270" hidden></p>
<p class="pf-row"><button type="button" class="cta" data-fmt="square">Get the square image</button> <button type="button" class="share-btn" data-fmt="story">Get the story image</button></p>
<p class="mut">On Google Maps: add the image as an update on your Google Business Profile, so people who find you there see it.</p>
<p><strong>Put it on your website.</strong> This badge links to your record and updates itself when the health department posts a new inspection.</p>
<p><img class="pf-badge" src="/badge/${esc(row.id)}.svg" alt="The website badge" width="${BADGE_WIDTH}" height="${BADGE_HEIGHT}" loading="lazy"></p>
<p><textarea class="pf-code" id="badge-code" readonly rows="5" aria-label="Code for your website">${esc(embedCode(row))}</textarea></p>
<p class="pf-row"><button type="button" class="share-btn" id="badge-copy">Copy the code</button> <span class="mut" id="badge-status" role="status" aria-live="polite"></span></p>
<p class="mut">The badge is free and is never for sale. It says what public health department records show. DineScores is independent and is not affiliated with any health department. <a href="/about/#perfect">How the badge works</a></p>
</div>
</details>
${KIT_SCRIPT}
</aside>`;
}

// The share image's colors: the book's night theme (the brand pill and the
// site's share card are dark too), every one a token.
const SHARE = {
  ground: DARK.surface,
  ink: DARK.ink,
  muted: DARK['ink-muted'],
  line: DARK.line,
  wash: mix(DARK.ink, DARK.surface, 0.06),
  gradeA: LIGHT['grade-a'],
  onDark: LIGHT['on-dark'],
  brand: LIGHT.brand,
};

// Draws the share image on a canvas in the visitor's browser (nothing is
// uploaded, no server renders an image), in the page's own two fonts, and
// a phone gets its share sheet where the browser offers one, a computer a
// download. Sizes are the book's type scale in units of 1/400 of the
// width (display 40, title-lg 32, title 28, heading 20, body 16, body-sm
// and label 14, caption 12); the grade letter is 0.625 of its tile.
const KIT_SCRIPT = `<script>
(function () {
  var box = document.getElementById('badge-box');
  if (!box) return;
  var D = {}, EV = {};
  try { D = JSON.parse(box.getAttribute('data-badge') || '{}'); EV = JSON.parse(box.getAttribute('data-evp') || '{}'); } catch (x) {}
  var C = ${JSON.stringify(SHARE)};
  var status = document.getElementById('badge-status');
  function ev(name, extra) { if (!window.gtag) return; var p = {}; for (var k in EV) p[k] = EV[k]; for (var j in (extra || {})) p[j] = extra[j]; gtag('event', name, p); }
  var DISPLAY = '"Bricolage Grotesque Variable", "Inter Variable", system-ui, sans-serif';
  var TEXT = '"Inter Variable", Inter, system-ui, -apple-system, "Segoe UI", sans-serif';
  var fontsReady = null;
  function fonts() {
    if (fontsReady) return fontsReady;
    if (!document.fonts || !document.fonts.load) return (fontsReady = Promise.resolve(false));
    fontsReady = Promise.all([document.fonts.load('800 40px ' + DISPLAY), document.fonts.load('700 20px ' + DISPLAY), document.fonts.load('600 16px ' + TEXT), document.fonts.load('700 16px ' + TEXT)]).then(function () { return true; }, function () { return false; });
    return fontsReady;
  }
  function rr(c, x, y, w, h, r) { c.beginPath(); c.moveTo(x + r, y); c.arcTo(x + w, y, x + w, y + h, r); c.arcTo(x + w, y + h, x, y + h, r); c.arcTo(x, y + h, x, y, r); c.arcTo(x, y, x + w, y, r); c.closePath(); }
  function mark(c, x, y, size) {
    c.save(); c.translate(x, y); c.scale(size / 90, size / 90); c.translate(-5, -6.2);
    var s = new Path2D('${SHIELD}');
    c.fillStyle = C.brand; c.strokeStyle = C.brand; c.lineWidth = 12; c.lineJoin = 'round'; c.fill(s); c.stroke(s);
    c.translate(2.2, -1.5); c.strokeStyle = C.onDark; c.lineWidth = 12.5; c.lineCap = 'round'; c.stroke(new Path2D('${CHECK}'));
    c.translate(60.07, 47.44); c.rotate(42 * Math.PI / 180); c.fillStyle = C.onDark; c.fill(new Path2D('${FORK}'));
    c.restore();
  }
  function wrap(c, text, max) {
    var words = String(text || '').split(/\\s+/), lines = [], line = '';
    for (var i = 0; i < words.length; i++) {
      var t = line ? line + ' ' + words[i] : words[i];
      if (line && c.measureText(t).width > max) { lines.push(line); line = words[i]; } else line = t;
    }
    if (line) lines.push(line);
    return lines;
  }
  // A grade tile: the grade's fill, its letter centered on the ink it draws.
  function tile(c, x, y, size) {
    rr(c, x, y, size, size, size / 4); c.fillStyle = C.gradeA; c.fill();
    c.font = '800 ' + Math.round(size * 0.625) + 'px ' + DISPLAY; c.fillStyle = C.onDark;
    var m = c.measureText('A'), l = m.actualBoundingBoxLeft || 0, r = m.actualBoundingBoxRight || m.width, up = m.actualBoundingBoxAscent || size * 0.41, dn = m.actualBoundingBoxDescent || 0;
    c.fillText('A', x + size / 2 - (r - l) / 2, y + size / 2 + (up - dn) / 2);
  }
  function draw(fmt) {
    var story = fmt === 'story';
    var W = 1080, H = story ? 1920 : 1080, U = W / 400, P = 28 * U;
    var cv = document.createElement('canvas'); cv.width = W; cv.height = H;
    var c = cv.getContext('2d');
    c.fillStyle = C.ground; c.fillRect(0, 0, W, H);
    c.textBaseline = 'alphabetic';
    // A story keeps clear of the app's own controls at the top and bottom.
    var top = story ? 96 * U : P, bottom = H - (story ? 128 * U : P), inner = W - 2 * P;
    // The lockup, and where to find the record.
    mark(c, P, top, 28 * U);
    var base = top + 20.6 * U;
    c.font = '800 ' + 20 * U + 'px ' + DISPLAY;
    if ('letterSpacing' in c) c.letterSpacing = (-0.4 * U) + 'px';
    c.fillStyle = C.ink; c.fillText('Dine', P + 36 * U, base);
    var dw = c.measureText('Dine').width; c.fillStyle = C.brand; c.fillText('Scores', P + 36 * U + dw, base);
    if ('letterSpacing' in c) c.letterSpacing = '0px';
    c.font = '700 ' + 14 * U + 'px ' + TEXT; c.fillStyle = C.muted;
    var site = 'dinescores.com'; c.fillText(site, W - P - c.measureText(site).width, base);
    // The source, at the foot.
    c.font = '600 ' + 12 * U + 'px ' + TEXT;
    var fine = wrap(c, 'From ' + D.source + ' records. DineScores is independent and is not affiliated with any health department.', inner).slice(0, 3);
    var fy = bottom - (fine.length - 1) * 16 * U - 3 * U;
    c.fillStyle = C.muted;
    for (var f = 0; f < fine.length; f++) c.fillText(fine[f], P, fy + f * 16 * U);
    var rule = fy - 12 * U - 12 * U;
    c.fillStyle = C.line; c.fillRect(P, rule, inner, Math.max(1, Math.round(U / 2)));
    // The middle: the grade's tile and the claim, the place, the fact.
    var T = (story ? 88 : 72) * U, headPx = (story ? 40 : 32) * U, headLine = (story ? 44 : 36) * U;
    var nameSize = 28, nameLine = 32, nameWeight = 800, names;
    c.font = nameWeight + ' ' + nameSize * U + 'px ' + DISPLAY; names = wrap(c, D.name, inner);
    if (names.length > 2) { nameSize = 20; nameLine = 28; nameWeight = 700; c.font = nameWeight + ' ' + nameSize * U + 'px ' + DISPLAY; names = wrap(c, D.name, inner).slice(0, 3); }
    var tag = D.streak >= 2 ? D.streak + ' in a row' + (D.since ? ' since ' + D.since : '') : '';
    var total = T + 20 * U + names.length * nameLine * U + (D.place ? 22 * U : 0) + 8 * U + 24 * U + (tag ? 30 * U : 0);
    var areaTop = top + 28 * U, y = areaTop + Math.max(16 * U, (rule - areaTop - total) / 2);
    tile(c, P, y, T);
    c.font = '800 ' + headPx + 'px ' + DISPLAY; c.fillStyle = C.ink;
    if ('letterSpacing' in c) c.letterSpacing = (-0.02 * headPx) + 'px';
    var hx = P + T + 16 * U, hy = y + (T - 2 * headLine) / 2 + headLine * 0.5 + headPx * 0.33;
    c.fillText('Perfect', hx, hy); c.fillText('inspection', hx, hy + headLine);
    y += T + 20 * U;
    c.font = nameWeight + ' ' + nameSize * U + 'px ' + DISPLAY;
    if ('letterSpacing' in c) c.letterSpacing = (-0.02 * nameSize * U) + 'px';
    for (var i = 0; i < names.length; i++) { c.fillText(names[i], P, y + nameLine * U * 0.5 + nameSize * U * 0.33); y += nameLine * U; }
    if ('letterSpacing' in c) c.letterSpacing = '0px';
    if (D.place) { c.font = '500 ' + 14 * U + 'px ' + TEXT; c.fillStyle = C.muted; c.fillText(D.place, P, y + 2 * U + 15 * U); y += 22 * U; }
    y += 8 * U;
    c.font = '600 ' + 16 * U + 'px ' + TEXT; c.fillStyle = C.ink; c.fillText(D.fact, P, y + 17.5 * U); y += 24 * U;
    if (tag) {
      c.font = '700 ' + 12 * U + 'px ' + TEXT;
      var tw = c.measureText(tag).width + 16 * U;
      rr(c, P, y + 8 * U, tw, 22 * U, 8 * U); c.fillStyle = C.wash; c.fill();
      c.fillStyle = C.muted; c.fillText(tag, P + 8 * U, y + 8 * U + 15.5 * U);
    }
    return cv;
  }
  function say(t) { if (status) status.textContent = t; }
  function deliver(cv, fmt) {
    cv.toBlob(function (blob) {
      if (!blob) { say("Couldn't make the image in this browser."); return; }
      var file = 'dinescores-perfect-inspection-' + fmt + '.png';
      var touch = window.matchMedia && matchMedia('(pointer:coarse)').matches;
      try {
        var f = new File([blob], file, { type: 'image/png' });
        if (touch && navigator.canShare && navigator.canShare({ files: [f] })) { navigator.share({ files: [f] }).catch(function () {}); return; }
      } catch (x) {}
      var a = document.createElement('a'); a.href = URL.createObjectURL(blob); a.download = file;
      document.body.appendChild(a); a.click(); a.remove();
      setTimeout(function () { URL.revokeObjectURL(a.href); }, 4000);
    }, 'image/png');
  }
  box.addEventListener('toggle', function () {
    if (!box.open) return;
    ev('badge_open', { via: 'restaurant_page' });
    fonts().then(function () {
      var img = document.getElementById('badge-preview');
      if (!img || !img.hidden) return;
      try { img.src = draw('square').toDataURL('image/png'); img.hidden = false; } catch (x) {}
    });
  });
  var buttons = box.querySelectorAll('button[data-fmt]');
  for (var b = 0; b < buttons.length; b++) buttons[b].addEventListener('click', function (e) {
    var fmt = e.currentTarget.getAttribute('data-fmt');
    ev('badge_download', { via: fmt });
    fonts().then(function () { try { deliver(draw(fmt), fmt); } catch (x) { say("Couldn't make the image in this browser."); } });
  });
  var copy = document.getElementById('badge-copy'), code = document.getElementById('badge-code');
  if (copy && code) copy.addEventListener('click', function () {
    ev('badge_embed_copy', { via: 'restaurant_page' });
    function done() { say('Copied.'); }
    if (navigator.clipboard && navigator.clipboard.writeText) navigator.clipboard.writeText(code.value).then(done, function () { code.select(); });
    else { code.select(); try { document.execCommand('copy'); done(); } catch (x) {} }
  });
})();
</script>`;
