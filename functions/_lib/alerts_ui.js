/**
 * The grade alerts' HTML for the built pages: the follow form on each
 * restaurant page (functions/restaurant/[slug].js) and the /alerts/ page
 * (scripts/seo/build_seo.mjs), which confirms, lists and stops alerts with
 * the token in its URL fragment. The map's card has its own React form
 * (src/components/FollowAlerts.jsx) on the same API and the same browser
 * storage keys (src/alertsClient.js).
 *
 * The browser keeps the e-mail typed into a follow form and, once confirmed,
 * the alerts link's token (localStorage 'ds-alerts-email', 'ds-alerts-token'),
 * so the next follow needs no second confirmation; "Forget this browser" on
 * /alerts/ clears both. /privacy/ says so.
 */
import { esc } from './seo.js';

export const ALERT_EMAIL_KEY = 'ds-alerts-email';
export const ALERT_TOKEN_KEY = 'ds-alerts-token';

const BELL_SVG = '<svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true" style="vertical-align:-2px"><path d="M6 8a6 6 0 0 1 12 0c0 7 3 9 3 9H3s3-2 3-9"/><path d="M10.3 21a1.94 1.94 0 0 0 3.4 0"/></svg>';

/**
 * The follow form for one restaurant: its id, and its public facts for the GA
 * event. Folded behind a small "Alert me" button (owner, 2026-12-22: the
 * signup should be subtle).
 */
export function followFormHtml(restaurantId, ev = {}) {
  return `<details class="follow-d" id="follow-box"><summary class="share-btn">${BELL_SVG} Alert me if this grade changes</summary>
<form class="follow" id="follow-form" data-restaurant="${esc(restaurantId)}" data-evp="${esc(JSON.stringify(ev))}" novalidate>
<label for="follow-email"><strong>Email me if this grade changes</strong></label>
<div class="follow-row"><input type="email" id="follow-email" name="email" autocomplete="email" inputmode="email" placeholder="you@example.com" required maxlength="254"><button type="submit">Follow</button></div>
<div class="hp" aria-hidden="true"><label>Leave this empty <input name="website" tabindex="-1" autocomplete="off"></label></div>
<p class="follow-status mut" role="status" aria-live="polite">One email to confirm, then one when the grade changes. <a href="/privacy/#alerts">Privacy</a></p>
</form>
</details>
<script>
(function () {
  var f = document.getElementById('follow-form');
  if (!f) return;
  var email = f.querySelector('input[name=email]');
  var status = f.querySelector('.follow-status');
  var button = f.querySelector('button');
  function get(k) { try { return localStorage.getItem(k) || ''; } catch (e) { return ''; } }
  function set(k, v) { try { localStorage.setItem(k, v); } catch (e) {} }
  if (!email.value) email.value = get('${ALERT_EMAIL_KEY}');
  var box = document.getElementById('follow-box');
  if (box) box.addEventListener('toggle', function () {
    if (!box.open) return;
    email.focus();
    if (window.gtag) { var q = {}; try { q = JSON.parse(f.getAttribute('data-evp') || '{}'); } catch (x) {} q.via = 'restaurant_page'; gtag('event', 'follow_open', q); }
  });
  function say(text, bad) { status.textContent = text; status.className = 'follow-status' + (bad ? ' err' : ''); }
  f.addEventListener('submit', function (e) {
    e.preventDefault();
    var value = email.value.trim();
    if (!/^[^\\s@]+@[^\\s@]+\\.[^\\s@]+$/.test(value)) { say('Please enter a valid email address.', true); email.focus(); return; }
    button.disabled = true;
    say('Sending...');
    fetch('/api/alerts/follow', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Accept: 'application/json' },
      body: JSON.stringify({ email: value, restaurant: f.getAttribute('data-restaurant'), website: f.website.value, t: get('${ALERT_TOKEN_KEY}') })
    }).then(function (r) { return r.json().catch(function () { return { ok: false }; }); }).then(function (d) {
      button.disabled = false;
      if (!d || !d.ok) { say((d && d.error) || 'That did not work. Please try again in a minute.', true); return; }
      set('${ALERT_EMAIL_KEY}', value);
      say(d.status === 'active'
        ? 'Done. We will email ' + value + ' if this grade changes.'
        : 'Almost done: open the email we sent to ' + value + ' and confirm. Nothing is sent until you do.');
      if (window.gtag) { var p = {}; try { p = JSON.parse(f.getAttribute('data-evp') || '{}'); } catch (x) {} p.via = 'restaurant_page'; p.status = d.status; gtag('event', 'follow_restaurant', p); }
    }).catch(function () { button.disabled = false; say('That did not work. Please try again in a minute.', true); });
  });
})();
</script>`;
}

/**
 * The weekly area alert's form (functions/_lib/alert_areas.js): an address,
 * a distance and an e-mail, folded behind a small button like the follow
 * form. On the closures pages; `via` names the page for the GA event.
 */
export function areaFormHtml(via = 'closures_page') {
  return `<details class="follow-d" id="area-box"><summary class="share-btn">${BELL_SVG} Weekly alerts near an address</summary>
<form class="follow" id="area-form" novalidate>
<p class="follow-status mut" style="margin:0">Once a week, the restaurants near you that were closed or graded C or F. Only when there is something to report.</p>
<label for="area-address"><strong>Address</strong></label>
<input class="area-in" type="text" id="area-address" name="address" autocomplete="street-address" placeholder="123 Main St, Dallas, TX" required maxlength="200">
<label for="area-radius"><strong>Within</strong></label>
<select class="area-in" id="area-radius" name="radius"><option value="0.5">half a mile</option><option value="1" selected>1 mile</option><option value="3">3 miles</option></select>
<label for="area-email"><strong>Email</strong></label>
<div class="follow-row"><input type="email" id="area-email" name="email" autocomplete="email" inputmode="email" placeholder="you@example.com" required maxlength="254"><button type="submit">Sign up</button></div>
<div class="hp" aria-hidden="true"><label>Leave this empty <input name="website" tabindex="-1" autocomplete="off"></label></div>
<p class="follow-status mut" id="area-status" role="status" aria-live="polite">We keep a point rounded to about a block, never your address. <a href="/privacy/#alerts">Privacy</a></p>
</form>
</details>
<script>
(function () {
  var f = document.getElementById('area-form');
  if (!f) return;
  var status = document.getElementById('area-status');
  var button = f.querySelector('button');
  function get(k) { try { return localStorage.getItem(k) || ''; } catch (e) { return ''; } }
  function set(k, v) { try { localStorage.setItem(k, v); } catch (e) {} }
  if (!f.email.value) f.email.value = get('${ALERT_EMAIL_KEY}');
  function say(text, bad) { status.textContent = text; status.className = 'follow-status' + (bad ? ' err' : ''); }
  var box = document.getElementById('area-box');
  box.addEventListener('toggle', function () {
    if (box.open && window.gtag) gtag('event', 'area_alert_open', { via: ${JSON.stringify(via)} });
  });
  f.addEventListener('submit', function (e) {
    e.preventDefault();
    var email = f.email.value.trim(), address = f.address.value.trim();
    if (address.length < 5) { say('Please enter a street address, city and state.', true); f.address.focus(); return; }
    if (!/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email)) { say('Please enter a valid email address.', true); f.email.focus(); return; }
    button.disabled = true;
    say('Finding that address...');
    fetch('/api/alerts/area', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Accept: 'application/json' },
      body: JSON.stringify({ email: email, address: address, radius: f.radius.value, website: f.website.value, t: get('${ALERT_TOKEN_KEY}') })
    }).then(function (r) { return r.json().catch(function () { return { ok: false }; }); }).then(function (d) {
      button.disabled = false;
      if (!d || !d.ok) { say((d && d.error) || 'That did not work. Please try again in a minute.', true); return; }
      set('${ALERT_EMAIL_KEY}', email);
      f.address.value = '';
      say(d.status === 'active'
        ? 'Done. Every week we will email ' + email + ' about everything ' + (d.label || 'near that address') + '.'
        : 'Almost done: open the email we sent to ' + email + ' and confirm. Nothing is sent until you do.');
      if (window.gtag) gtag('event', 'area_alert', { via: ${JSON.stringify(via)}, status: d.status, radius: Number(f.radius.value) });
    }).catch(function () { button.disabled = false; say('That did not work. Please try again in a minute.', true); });
  });
})();
</script>`;
}

/** The /alerts/ page's body: everything is drawn by its script from the URL fragment. */
export const ALERTS_PAGE_BODY = `
<h1>Your grade alerts</h1>
<div id="alerts-app" aria-live="polite">
<noscript><p>This page needs JavaScript to read your alerts link.</p></noscript>
<p class="mut" id="alerts-msg">Loading&hellip;</p>
</div>
<h2>How alerts work</h2>
<p>On any restaurant's page, or its card on the map, enter your email under "Get an email if this grade changes". We send one email to confirm, and after that one email when that restaurant's DineScores grade changes (for example from a B to a C, or back to an A), with what the inspector found. On a <a href="/closures/">closures page</a> you can also ask for a weekly email about every restaurant within half a mile, 1 or 3 miles of an address that was closed or graded C or F. Nothing else: no newsletter, no marketing, and your email is never shared. Every alert has a link to stop it. <a href="/privacy/#alerts">Privacy</a> &middot; <a href="/about/">How grades work</a></p>
<script>
(function () {
  var app = document.getElementById('alerts-app');
  var EK = '${ALERT_EMAIL_KEY}', TK = '${ALERT_TOKEN_KEY}';
  function get(k) { try { return localStorage.getItem(k) || ''; } catch (e) { return ''; } }
  function set(k, v) { try { localStorage.setItem(k, v); } catch (e) {} }
  function forget() { try { localStorage.removeItem(EK); localStorage.removeItem(TK); } catch (e) {} }
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]; }); }
  var params = {};
  location.hash.replace(/^#/, '').split('&').forEach(function (kv) { var i = kv.indexOf('='); if (i > 0) params[kv.slice(0, i)] = kv.slice(i + 1); });
  var mode = params.confirm ? 'confirm' : 'manage';
  var token = params.confirm || params.t || get(TK);
  if (location.hash) history.replaceState(null, '', location.pathname);
  if (!/^[a-f0-9]{64}$/.test(token || '')) {
    app.innerHTML = '<p>Open the link in one of our alert emails to see and manage your alerts here. To follow a restaurant, open its page on DineScores and enter your email under "Get an email if this grade changes".</p>';
    return;
  }
  var armed = false;
  function call(action, follow) {
    return fetch('/api/alerts/manage', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Accept: 'application/json' },
      body: JSON.stringify({ t: token, action: action, follow: follow })
    }).then(function (r) { return r.json().catch(function () { return { ok: false }; }); });
  }
  function callArea(area) {
    return fetch('/api/alerts/manage', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Accept: 'application/json' },
      body: JSON.stringify({ t: token, action: 'stop_area', area: area })
    }).then(function (r) { return r.json().catch(function () { return { ok: false }; }); });
  }
  function draw(d, note, hint) {
    if (!d || !d.ok) {
      if (d && /no longer valid/.test(d.error || '')) forget();
      app.innerHTML = '<p class="status err">' + esc((d && d.error) || 'That did not work. Please try again in a minute.') + '</p>';
      return;
    }
    if (d.stopped) {
      forget();
      app.innerHTML = '<p class="sent"><strong>All alerts stopped.</strong> Your email has been deleted from DineScores.</p>';
      return;
    }
    if (d.confirmed) set(TK, token);
    var pending = d.follows.filter(function (f) { return f.status !== 'active'; }).length
      + (d.areas || []).filter(function (a) { return a.status !== 'active'; }).length;
    var html = note ? '<p class="sent">' + note + '</p>' : hint ? '<p><strong>' + hint + '</strong></p>' : '';
    html += '<p>Alerts for <strong>' + esc(d.email) + '</strong>' + (d.confirmed ? '' : ' (not confirmed yet)') + '.</p>';
    if (pending) {
      html += '<p><button type="button" class="cta" id="confirm-btn">Confirm ' + (pending === 1 ? 'this alert' : 'these ' + pending + ' alerts') + '</button></p>';
    }
    var areas = d.areas || [];
    if (areas.length) {
      html += '<h2>Weekly area emails</h2><table><tbody>' + areas.map(function (a) {
        return '<tr><td>' + esc(a.label) + (a.status === 'active' ? '' : '<br><span class="mut">Waiting for you to confirm</span>') + '</td>'
          + '<td><button type="button" class="share-btn" data-stop-area="' + esc(a.id) + '">Stop</button></td></tr>';
      }).join('') + '</tbody></table><h2>Restaurants</h2>';
    }
    if (d.follows.length) {
      html += '<table><thead><tr><th>Restaurant</th><th>Grade now</th><th></th></tr></thead><tbody>' + d.follows.map(function (f) {
        return '<tr><td><a href="' + esc(f.path) + '">' + esc(f.name) + '</a><br><span class="mut">' + esc(f.place) + '</span>'
          + (f.status === 'active' ? '' : '<br><span class="mut">Waiting for you to confirm</span>') + '</td><td>' + (f.grade ? '<span class="g g-' + esc(f.grade) + '">' + esc(f.grade) + '</span>' : '') + '</td>'
          + '<td><button type="button" class="share-btn" data-stop="' + esc(f.id) + '">Stop</button></td></tr>';
      }).join('') + '</tbody></table>';
    } else {
      html += '<p>You are not following any restaurant right now.</p>';
    }
    if (!areas.length) {
      html += '<p class="mut">For a weekly email about every restaurant near an address that is closed or graded C or F, use "Weekly alerts near an address" on a <a href="/closures/">closures page</a>.</p>';
    }
    html += '<p><button type="button" class="share-btn" id="stop-all">Stop all alerts and delete my email</button> <button type="button" class="share-btn" id="forget">Forget this browser</button></p>';
    app.innerHTML = html;
    var c = document.getElementById('confirm-btn');
    if (c) c.onclick = function () { c.disabled = true; call('confirm').then(function (r) { draw(r, '<strong>Confirmed.</strong> We will email you when these grades change.'); }); };
    Array.prototype.forEach.call(app.querySelectorAll('[data-stop-area]'), function (b) {
      b.onclick = function () { b.disabled = true; callArea(b.getAttribute('data-stop-area')).then(function (r) { draw(r, 'Stopped. No more weekly emails for that area.'); }); };
    });
    Array.prototype.forEach.call(app.querySelectorAll('[data-stop]'), function (b) {
      b.onclick = function () { b.disabled = true; call('stop', b.getAttribute('data-stop')).then(function (r) { draw(r, 'Stopped. No more alerts for that restaurant.'); }); };
    });
    var all = document.getElementById('stop-all');
    all.onclick = function () {
      if (!armed) { armed = true; all.textContent = 'Press again to stop every alert'; return; }
      all.disabled = true; call('stop_all').then(draw);
    };
    document.getElementById('forget').onclick = function () { forget(); app.innerHTML = '<p>This browser no longer remembers your email or your alerts link. Your alerts keep coming; use the link in any alert email to manage them.</p>'; };
  }
  call('list').then(function (d) {
    draw(d, '', mode === 'confirm' && d && d.ok && d.follows.some(function (f) { return f.status !== 'active'; })
      ? 'Press Confirm to start your alerts.' : '');
  }).catch(function () { draw(null); });
})();
</script>`;
