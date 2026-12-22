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
  return `<details class="follow-d" id="follow-box"><summary class="share-btn">${BELL_SVG}<span class="lt">Alert me if this grade changes</span></summary>
<form class="follow" id="follow-form" data-restaurant="${esc(restaurantId)}" data-evp="${esc(JSON.stringify(ev))}" novalidate>
<label for="follow-email"><strong>Email me if this grade changes</strong></label>
<div class="follow-row"><input type="email" id="follow-email" name="email" autocomplete="email" inputmode="email" placeholder="you@example.com" required maxlength="254"><button type="submit">Follow</button></div>
<div class="hp" aria-hidden="true"><label>Leave this empty <input name="website" tabindex="-1" autocomplete="off"></label></div>
<p class="follow-status mut" role="status" aria-live="polite">One email to confirm, then one when the grade changes. <a href="/privacy/#alerts">Privacy</a></p>
${ALERTS_MORE_HTML}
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

const PIN_SVG = '<svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><circle cx="12" cy="12" r="7"/><circle cx="12" cy="12" r="2.5"/><path d="M12 2v3M12 19v3M2 12h3M19 12h3"/></svg>';

/**
 * Links to the alerts page at the end of every alert form (owner,
 * 2026-12-22: "how does a user get to the alerts page?"). /alerts/#near
 * holds the area form and says how to follow several restaurants.
 */
export const ALERTS_MORE_HTML = '<p class="follow-more mut"><a href="/alerts/#near">Alerts for multiple locations</a> &middot; <a href="/alerts/">My alerts</a></p>';

/**
 * The weekly area alert's form (functions/_lib/alert_areas.js): an address,
 * a distance and an e-mail. Folded behind a small button like the follow
 * form on the closures pages, open on /alerts/; `via` names the page for the
 * GA event. The address suggests US addresses as people type
 * (/api/geo/suggest, functions/_lib/geo_suggest.js; owner, 2026-12-22: "like
 * most modern websites") and the target button inside the field uses the
 * device's location, rounded in the browser to three decimals (about a
 * block) before it is sent. The location and the text typed are never sent
 * to Google Analytics; the event says only how the place was given.
 */
export function areaFormHtml(via = 'closures_page', { folded = true, more = true } = {}) {
  const form = `<form class="follow" id="area-form" novalidate>
<p class="follow-status mut" style="margin:0">Once a week, the restaurants near you that were closed or graded C or F. Only when there is something to report.</p>
<label for="area-address"><strong>Address</strong></label>
<div class="addr-wrap"><input class="area-in addr-in" type="text" id="area-address" name="address" role="combobox" aria-autocomplete="list" aria-expanded="false" aria-controls="area-sugg" autocomplete="off" autocapitalize="words" spellcheck="false" enterkeyhint="next" placeholder="Start typing an address" required maxlength="200"><button type="button" class="loc-btn" id="area-loc" aria-label="Use my location" title="Use my location">${PIN_SVG}</button><ul class="sugg" id="area-sugg" role="listbox" aria-label="Suggested addresses" hidden></ul></div>
<label for="area-radius"><strong>Within</strong></label>
<select class="area-in" id="area-radius" name="radius"><option value="0.5">half a mile</option><option value="1" selected>1 mile</option><option value="3">3 miles</option></select>
<label for="area-email"><strong>Email</strong></label>
<div class="follow-row"><input type="email" id="area-email" name="email" autocomplete="email" inputmode="email" placeholder="you@example.com" required maxlength="254"><button type="submit">Sign up</button></div>
<div class="hp" aria-hidden="true"><label>Leave this empty <input name="website" tabindex="-1" autocomplete="off"></label></div>
<p class="follow-status mut" id="area-status" role="status" aria-live="polite">We keep a point rounded to about a block, never your address. <a href="/privacy/#alerts">Privacy</a></p>
${more ? ALERTS_MORE_HTML : ''}
</form>`;
  const box = folded
    ? `<details class="follow-d" id="area-box"><summary class="share-btn">${BELL_SVG}<span class="lt">Weekly alerts near an address</span></summary>\n${form}\n</details>`
    : form;
  return `${box}
<script>
(function () {
  var f = document.getElementById('area-form');
  if (!f) return;
  var status = document.getElementById('area-status');
  var NOTE = status.innerHTML;
  var button = f.querySelector('button[type=submit]');
  var input = f.address, list = document.getElementById('area-sugg'), loc = document.getElementById('area-loc');
  var PIN = ${JSON.stringify(PIN_SVG)};
  var geo = !!(navigator.geolocation);
  if (!geo) loc.hidden = true;
  function get(k) { try { return localStorage.getItem(k) || ''; } catch (e) { return ''; } }
  function set(k, v) { try { localStorage.setItem(k, v); } catch (e) {} }
  if (!f.email.value) f.email.value = get('${ALERT_EMAIL_KEY}');
  function say(text, bad) { status.textContent = text; status.className = 'follow-status' + (bad ? ' err' : ''); }
  function note() { status.innerHTML = NOTE; status.className = 'follow-status mut'; }
  function round(x, d) { var m = Math.pow(10, d); return Math.round(x * m) / m; }
  var box = document.getElementById('area-box');
  if (box) box.addEventListener('toggle', function () {
    if (box.open && window.gtag) gtag('event', 'area_alert_open', { via: ${JSON.stringify(via)} });
  });
  // chosen: { how: 'gps' | 'suggestion' | 'restaurant', lat, lng } once a place is picked; typing clears it
  var chosen = null, items = [], active = -1, seq = 0, timer = null, memo = {};
  // A restaurant page's link (areaAlertLink) fills in the restaurant's
  // address and its point, rounded to about a block: only the email is left.
  (function () {
    var h = location.hash, m = /[#&]addr=([^&]*)/.exec(h), addr = '';
    if (!m) return;
    try { addr = decodeURIComponent(m[1]).replace(/\\s+/g, ' ').trim().slice(0, 200); } catch (e) { return; }
    if (addr.length < 5) return;
    input.value = addr;
    var p = /[#&]at=(-?\\d{1,2}(?:\\.\\d{1,3})?),(-?\\d{1,3}(?:\\.\\d{1,3})?)(?:&|$)/.exec(h);
    chosen = p ? { how: 'restaurant', lat: Number(p[1]), lng: Number(p[2]) } : { how: 'restaurant' };
    var near = document.getElementById('near');
    if (near && near.scrollIntoView) near.scrollIntoView();
  })();
  function close() {
    list.hidden = true; items = []; active = -1;
    input.setAttribute('aria-expanded', 'false'); input.removeAttribute('aria-activedescendant');
  }
  function draw(rows, source) {
    items = rows; active = -1; list.innerHTML = '';
    rows.forEach(function (row, i) {
      var li = document.createElement('li');
      li.id = 'area-opt-' + i; li.setAttribute('role', 'option'); li.setAttribute('aria-selected', 'false');
      if (row.gps) { li.className = 'gps'; li.innerHTML = PIN; li.appendChild(document.createTextNode(' Use my current location')); }
      else li.textContent = row.label;
      li.addEventListener('mousedown', function (e) { e.preventDefault(); });
      li.addEventListener('click', function () { pick(i); });
      list.appendChild(li);
    });
    if (rows.length && !rows[0].gps) {
      var src = document.createElement('li');
      src.className = 'src'; src.setAttribute('role', 'presentation');
      src.textContent = (source === 'geoapify' ? 'Powered by Geoapify \u00b7 ' : 'Address suggestions ') + '\u00a9 OpenStreetMap contributors';
      list.appendChild(src);
    }
    list.hidden = !rows.length;
    input.setAttribute('aria-expanded', rows.length ? 'true' : 'false');
  }
  function highlight(i) {
    active = i;
    Array.prototype.forEach.call(list.querySelectorAll('[role=option]'), function (li, j) { li.setAttribute('aria-selected', j === i ? 'true' : 'false'); });
    var li = document.getElementById('area-opt-' + i);
    if (li) { input.setAttribute('aria-activedescendant', li.id); if (li.scrollIntoView) li.scrollIntoView({ block: 'nearest' }); }
  }
  function pick(i) {
    var row = items[i];
    close();
    if (!row) return;
    if (row.gps) { locate(); return; }
    input.value = row.label;
    chosen = row.lat != null ? { how: 'suggestion', lat: row.lat, lng: row.lng } : { how: 'suggestion' };
    note();
    f.radius.focus();
  }
  function lookup() {
    var q = input.value.replace(/\\s+/g, ' ').trim().toLowerCase();
    if (document.activeElement !== input) return;
    if (q.length < 3) { draw(!q && geo ? [{ gps: true }] : []); return; }
    if (memo[q]) { draw(memo[q].rows, memo[q].source); return; }
    var mine = ++seq;
    fetch('/api/geo/suggest?q=' + encodeURIComponent(q), { headers: { Accept: 'application/json' } })
      .then(function (r) { return r.json(); })
      .then(function (d) {
        var rows = (d && d.suggestions) || [];
        if (d && d.ok && rows.length) memo[q] = { rows: rows, source: d.source };
        if (mine === seq && document.activeElement === input) draw(rows, d && d.source);
      }).catch(function () {});
  }
  input.addEventListener('input', function () {
    chosen = null;
    if (items.length && items[0].gps && input.value) close();
    clearTimeout(timer); timer = setTimeout(lookup, 200);
  });
  input.addEventListener('focus', function () {
    if (chosen && chosen.how === 'gps') { input.select(); return; }
    if (!input.value.trim() && geo) draw([{ gps: true }]);
  });
  input.addEventListener('blur', function () { setTimeout(close, 150); });
  input.addEventListener('keydown', function (e) {
    var open = !list.hidden && items.length;
    // Enter here goes to the next field (a phone's Next), or picks the highlighted row
    if (e.key === 'Enter') { e.preventDefault(); if (open && active >= 0) pick(active); else { close(); f.radius.focus(); } return; }
    if (!open) return;
    if (e.key === 'ArrowDown') { e.preventDefault(); highlight((active + 1) % items.length); }
    else if (e.key === 'ArrowUp') { e.preventDefault(); highlight(active <= 0 ? items.length - 1 : active - 1); }
    else if (e.key === 'Escape') { close(); }
  });
  function locate() {
    if (!geo) return;
    close();
    loc.disabled = true;
    say('Finding your location...');
    navigator.geolocation.getCurrentPosition(function (pos) {
      loc.disabled = false;
      // about a block: the precise fix never leaves this page
      var lat = round(pos.coords.latitude, 3), lng = round(pos.coords.longitude, 3);
      chosen = { how: 'gps', lat: lat, lng: lng };
      input.value = 'My current location';
      note();
      fetch('/api/geo/where?lat=' + round(lat, 2) + '&lng=' + round(lng, 2), { headers: { Accept: 'application/json' } })
        .then(function (r) { return r.json(); })
        .then(function (d) {
          if (!chosen || chosen.how !== 'gps') return;
          if (d && d.place) input.value = 'My current location (' + d.place + ')';
          else if (d && d.error === 'outside_us') { chosen = null; input.value = ''; say('Area alerts cover the United States. Please type a US address.', true); }
        }).catch(function () {});
    }, function (err) {
      loc.disabled = false;
      say(err && err.code === 1
        ? 'Location is off for this site. Type an address, or allow location in your browser settings.'
        : 'We could not get your location. Please type an address instead.', true);
      input.focus();
    }, { enableHighAccuracy: false, timeout: 12000, maximumAge: 120000 });
  }
  loc.addEventListener('click', locate);
  f.addEventListener('submit', function (e) {
    e.preventDefault();
    close();
    var email = f.email.value.trim();
    var point = chosen && chosen.lat != null ? chosen : null;
    var address = chosen && chosen.how === 'gps' ? '' : input.value.trim();
    if (!point && address.length < 5) { say('Please enter a street address, city and state.', true); input.focus(); return; }
    if (!/^[^\\s@]+@[^\\s@]+\\.[^\\s@]+$/.test(email)) { say('Please enter a valid email address.', true); f.email.focus(); return; }
    var how = chosen ? chosen.how : 'typed';
    button.disabled = true;
    say(how === 'gps' ? 'Signing up...' : 'Finding that address...');
    var body = { email: email, address: address, radius: f.radius.value, website: f.website.value, t: get('${ALERT_TOKEN_KEY}') };
    if (point) { body.lat = point.lat; body.lng = point.lng; }
    fetch('/api/alerts/area', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Accept: 'application/json' },
      body: JSON.stringify(body)
    }).then(function (r) { return r.json().catch(function () { return { ok: false }; }); }).then(function (d) {
      button.disabled = false;
      if (!d || !d.ok) { say((d && d.error) || 'That did not work. Please try again in a minute.', true); return; }
      set('${ALERT_EMAIL_KEY}', email);
      input.value = '';
      chosen = null;
      say(d.status === 'active'
        ? 'Done. Every week we will email ' + email + ' about everything ' + (d.label || 'near that address') + '.'
        : 'Almost done: open the email we sent to ' + email + ' and confirm. Nothing is sent until you do.');
      if (window.gtag) gtag('event', 'area_alert', { via: ${JSON.stringify(via)}, status: d.status, radius: Number(f.radius.value), how: how });
      try { document.dispatchEvent(new CustomEvent('ds-alerts-changed')); } catch (x) {}
    }).catch(function () { button.disabled = false; say('That did not work. Please try again in a minute.', true); });
  });
})();
</script>`;
}

/**
 * The /alerts/ link for "a weekly email when a restaurant near this one is
 * closed or graded C or F" on a restaurant page: the area form with the
 * restaurant's public address filled in, and its point rounded to three
 * decimals (about a block), in the URL fragment, which never reaches a
 * server or Google Analytics (/alerts/ carries no analytics tag). null for
 * a place with no street address.
 */
export function areaAlertLink(row) {
  const street = String(row?.address || '').replace(/\s+/g, ' ').trim();
  const city = String(row?.city || '').trim();
  const state = String(row?.state || '').trim().toUpperCase();
  if (!/\d/.test(street) || !city || !/^[A-Z]{2}$/.test(state)) return null;
  const zip = /^\d{5}/.test(String(row?.zip || '')) ? ` ${String(row.zip).slice(0, 5)}` : '';
  const addr = `${street}, ${city}, ${state}${zip}`.slice(0, 200);
  const lat = Number(row?.lat), lng = Number(row?.lng);
  const at = Number.isFinite(lat) && Number.isFinite(lng) && !(lat === 0 && lng === 0) && Math.abs(lat) <= 85
    ? `&at=${Math.round(lat * 1000) / 1000},${Math.round(lng * 1000) / 1000}` : '';
  return `/alerts/#near&addr=${encodeURIComponent(addr)}${at}`;
}

/**
 * The /alerts/ page's body: your alerts, drawn by its script from the URL
 * fragment or the token this browser kept, then the area form (open) and how
 * to follow several restaurants. Every alert form links here ("Alerts for
 * multiple locations", "My alerts"), and so do the site footers.
 */
export const ALERTS_PAGE_BODY = `
<h1>Alerts</h1>
<p>An email when a restaurant's grade changes, or once a week about every restaurant near an address that was closed or graded C or F.</p>
<div id="alerts-app" aria-live="polite">
<noscript><p>This page needs JavaScript to read your alerts link.</p></noscript>
<p class="mut" id="alerts-msg">Loading&hellip;</p>
</div>
<h2 id="near">Weekly alerts near an address</h2>
${areaFormHtml('alerts_page', { folded: false, more: false })}
<h2 id="several">Alerts for several restaurants</h2>
<p>Open each restaurant on the <a href="/">map</a> or on its page and tap <strong>Alert</strong>. You can follow up to 50, and when several change on the same day they come in one email.</p>
<h2>How alerts work</h2>
<p>We send one email to confirm, and after that one email when a restaurant you follow changes grade (for example from a B to a C, or back to an A), with what the inspector found, or one email a week for an area when something there was closed or graded C or F. Nothing else: no newsletter, no marketing, and your email is never shared. Every alert has a link to stop it. <a href="/privacy/#alerts">Privacy</a> &middot; <a href="/about/">How grades work</a></p>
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
  // the alerts link's token leaves the address bar at once; #near stays
  if (params.confirm || params.t) history.replaceState(null, '', location.pathname);
  if (!/^[a-f0-9]{64}$/.test(token || '')) {
    app.innerHTML = '<p class="mut">Your alerts show here once you confirm one in this browser. The link in any alert email opens them too.</p>';
    return;
  }
  document.addEventListener('ds-alerts-changed', function () { call('list').then(function (d) { draw(d); }); });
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
