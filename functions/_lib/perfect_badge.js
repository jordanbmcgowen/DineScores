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
 * Exports no onRequest handler, so Pages routes nothing here.
 */
import { SITE, esc, formatDate, restaurantPath, displayName } from './seo.js';
import { perfectLabel } from '../../src/perfectRecord.js';
import { detailsSource } from '../../src/detailsRequest.js';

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
  return scoreOnly(row) ? `Scored a perfect 100 on ${date}` : `Zero violations on ${date}`;
}

/**
 * The website badge as an SVG. With a record it says so and when; without
 * one it is a plain link badge. System fonts only: an SVG shown through an
 * <img> tag cannot load a web font.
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
  return `<svg xmlns="http://www.w3.org/2000/svg" width="${BADGE_WIDTH}" height="${BADGE_HEIGHT}" viewBox="0 0 ${BADGE_WIDTH} ${BADGE_HEIGHT}" role="img" aria-label="${esc(label)}">
<title>${esc(label)}</title>
<rect x="1.5" y="1.5" width="${BADGE_WIDTH - 3}" height="${BADGE_HEIGHT - 3}" rx="16" fill="#ffffff" stroke="#0d9488" stroke-width="3"/>
<g transform="translate(12 12) scale(0.711) translate(-5 -6.2)"><path d="${SHIELD}" fill="#0d9488" stroke="#0d9488" stroke-width="12" stroke-linejoin="round"/><g transform="translate(2.2 -1.5)"><path d="${CHECK}" fill="none" stroke="#ffffff" stroke-width="12.5" stroke-linecap="round" stroke-linejoin="round"/><path transform="translate(60.07 47.44) rotate(42)" d="${FORK}" fill="#ffffff"/></g></g>
<text x="88" y="35" font-family="${font}" font-size="20" font-weight="800" fill="#0f172a">${esc(title)}</text>
<text x="88" y="55" font-family="${font}" font-size="13.5" font-weight="600" fill="#475569">${esc(second)}</text>
<text x="88" y="74" font-family="${font}" font-size="12.5" font-weight="700" fill="#0d9488">See the record on DineScores</text>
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
    ? `It scored a perfect 100 on ${esc(date)}.`
    : `The inspector cited nothing on ${esc(date)}.`;
  const run = record.streak >= 2
    ? ` That makes ${atLeast ? 'at least ' : ''}${record.streak} perfect inspections in a row, going back to ${esc(formatDate(record.since, row.source))}.`
    : '';
  const data = {
    name,
    place,
    month: monthLabel(record.date),
    fact,
    streak: record.streak,
    source: row.source || 'public health department',
  };
  return `<aside class="card perfect" id="perfect">
<p><span class="pf-ic" aria-hidden="true">&#10003;</span> <strong>Perfect inspection.</strong> ${what}${run}</p>
<details class="follow-d" id="badge-box" data-badge="${esc(JSON.stringify(data))}" data-evp="${esc(JSON.stringify(ev))}">
<summary class="share-btn">Run this restaurant? Get the free badge</summary>
<div class="pf-kit">
<p><strong>Share it.</strong> An image for Instagram, Facebook, your Google Business Profile or your front counter.</p>
<p><img class="pf-prev" id="badge-preview" alt="Preview of the share image" width="270" height="270" hidden></p>
<p class="pf-row"><button type="button" class="cta" data-fmt="square">Get the square image</button> <button type="button" class="share-btn" data-fmt="story">Get the story image</button></p>
<p class="mut">On Google Maps: add the image as an update on your Google Business Profile, so people who find you there see it.</p>
<p><strong>Put it on your website.</strong> This badge links to your record and updates itself when the health department posts a new inspection.</p>
<p><img src="/badge/${esc(row.id)}.svg" alt="The website badge" width="${BADGE_WIDTH}" height="${BADGE_HEIGHT}" loading="lazy"></p>
<p><textarea class="pf-code" id="badge-code" readonly rows="5" aria-label="Code for your website">${esc(embedCode(row))}</textarea></p>
<p class="pf-row"><button type="button" class="share-btn" id="badge-copy">Copy the code</button> <span class="mut" id="badge-status" role="status" aria-live="polite"></span></p>
<p class="mut">The badge is free and is never for sale. It says what public health department records show. DineScores is independent, and this is not an official rating. <a href="/about/#perfect">How the badge works</a></p>
</div>
</details>
${KIT_SCRIPT}
</aside>`;
}

// Draws the share image on a canvas in the visitor's browser (nothing is
// uploaded, no server renders an image): the site's two fonts are loaded
// only when the kit is opened, and a phone gets its share sheet where the
// browser offers one, a computer a download.
const KIT_SCRIPT = `<script>
(function () {
  var box = document.getElementById('badge-box');
  if (!box) return;
  var D = {}, EV = {};
  try { D = JSON.parse(box.getAttribute('data-badge') || '{}'); EV = JSON.parse(box.getAttribute('data-evp') || '{}'); } catch (x) {}
  var status = document.getElementById('badge-status');
  function ev(name, extra) { if (!window.gtag) return; var p = {}; for (var k in EV) p[k] = EV[k]; for (var j in (extra || {})) p[j] = extra[j]; gtag('event', name, p); }
  var fontsReady = null;
  function fonts() {
    if (fontsReady) return fontsReady;
    if (!window.FontFace || !document.fonts) return (fontsReady = Promise.resolve(false));
    var a = new FontFace('DSDisplay', 'url(/fonts/bricolage-grotesque.woff2)', { weight: '200 800' });
    var b = new FontFace('DSText', 'url(/fonts/inter.woff2)', { weight: '100 900' });
    fontsReady = Promise.all([a.load(), b.load()]).then(function (l) { l.forEach(function (f) { document.fonts.add(f); }); return true; }).catch(function () { return false; });
    return fontsReady;
  }
  var DISPLAY = 'DSDisplay, system-ui, -apple-system, "Segoe UI", sans-serif';
  var TEXT = 'DSText, system-ui, -apple-system, "Segoe UI", sans-serif';
  function rr(c, x, y, w, h, r) { c.beginPath(); c.moveTo(x + r, y); c.arcTo(x + w, y, x + w, y + h, r); c.arcTo(x + w, y + h, x, y + h, r); c.arcTo(x, y + h, x, y, r); c.arcTo(x, y, x + w, y, r); c.closePath(); }
  function mark(c, x, y, size) {
    c.save(); c.translate(x, y); c.scale(size / 90, size / 90); c.translate(-5, -6.2);
    var s = new Path2D('${SHIELD}');
    c.fillStyle = '#14b8a6'; c.strokeStyle = '#14b8a6'; c.lineWidth = 12; c.lineJoin = 'round'; c.fill(s); c.stroke(s);
    c.translate(2.2, -1.5); c.strokeStyle = '#fff'; c.lineWidth = 12.5; c.lineCap = 'round'; c.stroke(new Path2D('${CHECK}'));
    c.translate(60.07, 47.44); c.rotate(42 * Math.PI / 180); c.fillStyle = '#fff'; c.fill(new Path2D('${FORK}'));
    c.restore();
  }
  function spaced(c, text, x, y, gap) { for (var i = 0; i < text.length; i++) { c.fillText(text[i], x, y); x += c.measureText(text[i]).width + gap; } }
  function wrap(c, text, max) {
    var words = String(text || '').split(/\\s+/), lines = [], line = '';
    for (var i = 0; i < words.length; i++) {
      var t = line ? line + ' ' + words[i] : words[i];
      if (line && c.measureText(t).width > max) { lines.push(line); line = words[i]; } else line = t;
    }
    if (line) lines.push(line);
    return lines;
  }
  function draw(fmt) {
    var W = 1080, H = fmt === 'story' ? 1920 : 1080, P = 72;
    var cv = document.createElement('canvas'); cv.width = W; cv.height = H;
    var c = cv.getContext('2d');
    var g = c.createLinearGradient(0, 0, W, H); g.addColorStop(0, '#0b1222'); g.addColorStop(0.55, '#0f172a'); g.addColorStop(1, '#0d1d2a');
    c.fillStyle = g; c.fillRect(0, 0, W, H);
    var r1 = c.createRadialGradient(W * 1.05, -H * 0.08, 0, W * 1.05, -H * 0.08, W * 0.9); r1.addColorStop(0, 'rgba(45,212,191,.30)'); r1.addColorStop(1, 'rgba(45,212,191,0)');
    c.fillStyle = r1; c.fillRect(0, 0, W, H);
    var r2 = c.createRadialGradient(-W * 0.1, H * 1.08, 0, -W * 0.1, H * 1.08, W * 0.8); r2.addColorStop(0, 'rgba(13,148,136,.28)'); r2.addColorStop(1, 'rgba(13,148,136,0)');
    c.fillStyle = r2; c.fillRect(0, 0, W, H);
    c.textBaseline = 'alphabetic';
    var top = fmt === 'story' ? 170 : 72;
    mark(c, P, top, 64);
    c.font = '800 44px ' + DISPLAY; c.fillStyle = '#fff'; c.fillText('Dine', P + 80, top + 47);
    var dw = c.measureText('Dine').width; c.fillStyle = '#2dd4bf'; c.fillText('Scores', P + 80 + dw, top + 47);
    if (D.month) {
      c.font = '600 26px ' + TEXT; var pw = c.measureText(D.month).width + 52;
      rr(c, W - P - pw, top + 6, pw, 52, 26); c.fillStyle = 'rgba(255,255,255,.08)'; c.fill(); c.strokeStyle = 'rgba(255,255,255,.18)'; c.lineWidth = 1.5; c.stroke();
      c.fillStyle = '#e2e8f0'; c.fillText(D.month, W - P - pw + 26, top + 41);
    }
    var y = fmt === 'story' ? 640 : 300;
    c.font = '700 30px ' + TEXT; c.fillStyle = '#5eead4'; spaced(c, 'HEALTH INSPECTION', P, y, 4.8);
    c.font = '800 148px ' + DISPLAY; c.fillStyle = '#fff'; c.fillText('Perfect', P - 6, y + 152);
    c.fillStyle = '#2dd4bf'; c.fillText('inspection.', P - 6, y + 290);
    y += 290;
    if (D.streak >= 2) {
      var chip = D.streak + ' in a row';
      c.font = '700 30px ' + TEXT; var cw = c.measureText(chip).width + 44;
      rr(c, P, y + 34, cw, 54, 27); c.fillStyle = '#0d9488'; c.fill(); c.fillStyle = '#fff'; c.fillText(chip, P + 22, y + 71);
      y += 74;
    }
    var size = 64, lines;
    do { c.font = '700 ' + size + 'px ' + DISPLAY; lines = wrap(c, D.name, W - 2 * P); size -= 6; } while (lines.length > 2 && size >= 40);
    size += 6;
    lines = lines.slice(0, 3);
    y += fmt === 'story' ? 120 : 96;
    c.fillStyle = '#fff';
    for (var i = 0; i < lines.length; i++) { c.fillText(lines[i], P, y); y += Math.round(size * 1.1); }
    c.font = '500 32px ' + TEXT; c.fillStyle = '#cbd5e1';
    var where = [D.place, D.fact].filter(Boolean).join('  \\u00b7  ');
    var wl = wrap(c, where, W - 2 * P);
    y += 2;
    for (var k = 0; k < wl.length && k < 2; k++) { c.fillText(wl[k], P, y); y += 44; }
    var fy = H - (fmt === 'story' ? 210 : 64);
    c.font = '500 20px ' + TEXT; c.fillStyle = '#64748b';
    var fine = wrap(c, 'From ' + D.source + ' records. DineScores is independent and this is not an official rating.', W - 2 * P);
    for (var f = fine.length - 1, ly = fy; f >= 0; f--, ly -= 28) c.fillText(fine[f], P, ly);
    fy -= fine.length * 28 + 22;
    c.font = '700 40px ' + DISPLAY; c.fillStyle = '#5eead4'; c.fillText('dinescores.com', P, fy);
    c.font = '500 26px ' + TEXT; c.fillStyle = '#94a3b8'; c.fillText("See the inspector's report", P, fy - 52);
    return cv;
  }
  function say(t) { if (status) status.textContent = t; }
  function deliver(cv, fmt) {
    cv.toBlob(function (blob) {
      if (!blob) { say('That did not work in this browser.'); return; }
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
    fonts().then(function () { try { deliver(draw(fmt), fmt); } catch (x) { say('That did not work in this browser.'); } });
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
