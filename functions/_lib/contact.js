/**
 * The contact form: one form for every "get in touch" on the site, and the
 * same form with its topic fixed to "a question or comment about a grade" at
 * the end of the How grades work page (owner's ask, 2026-12-10).
 *
 * The grade form invites questions and comments (owner, 2026-12-11: it said
 * "Think this grade is wrong?" and required the official report link). A
 * grade is still checked against the health department's own report, never
 * against what someone remembers of a visit, so the form asks for that link,
 * but it is optional. DineScores' own page is not that report: pasted in the
 * report box it is kept as the restaurant instead.
 *
 * functions/api/contact.js stores what passes validateContact in D1
 * (contact_messages): the fields typed and the time, never the sender's IP
 * address. Pure module, shared by the API function, the static pages
 * (scripts/seo/build_seo.mjs) and tests/test_contact.mjs.
 */

export const CONTACT_TOPICS = [
  ['grade', 'A question or comment about a grade'],
  ['data', 'A missing restaurant or city, or a data error'],
  ['api', 'The API or AI assistants'],
  ['other', 'Something else'],
];
const TOPIC_IDS = new Set(CONTACT_TOPICS.map(([id]) => id));

export const CONTACT_LIMITS = {
  message: 4000, restaurant: 300, report_url: 1000, email: 254, page: 300,
};
// Messages are kept a year at most; the insert removes older ones.
export const CONTACT_KEEP_DAYS = 365;
// Past this many messages in a UTC day the form answers "try tomorrow", so a
// flood cannot fill the database. It was 500 until 2026-12-22, and one
// sender rotating addresses could use it up and shut the form for everyone
// (security scan): each sender now has a quota of its own, well inside it.
export const CONTACT_DAILY_MAX = 1000;
// Messages one sender (an IPv4 address or an IPv6 /64) may send in a UTC day,
// and how many of them are e-mailed: the owner's 100 e-mails a day are not
// one sender's to spend. Counted in memory only (rate_limit.js countToday).
export const CONTACT_SENDER_DAILY_MAX = 10;
export const CONTACT_SENDER_EMAIL_MAX = 3;

export const CONTACT_TABLE_SQL = [
  `CREATE TABLE IF NOT EXISTS contact_messages (
  id TEXT PRIMARY KEY,
  created_at TEXT NOT NULL,
  topic TEXT NOT NULL,
  message TEXT NOT NULL,
  email TEXT,
  report_url TEXT,
  restaurant TEXT,
  page TEXT,
  status TEXT NOT NULL DEFAULT 'new'
)`,
  'CREATE INDEX IF NOT EXISTS idx_contact_messages_created ON contact_messages(created_at)',
];

const OWN_HOSTS = /(^|\.)dinescores\.com$/i;
const EMAIL_RE = /^[^\s@<>()",;:]+@[^\s@<>()",;:]+\.[^\s@<>()",;:]+$/;

function clean(value, max, { multiline = false } = {}) {
  let s = value == null ? '' : String(value);
  s = s.replace(/\r\n?/g, '\n');
  s = multiline
    ? s.replace(/[\u0000-\u0008\u000b-\u001f\u007f]/g, '')
    : s.replace(/[\u0000-\u001f\u007f]+/g, ' ');
  s = s.trim();
  return s.length > max ? null : s;
}

function httpUrl(s) {
  try {
    const u = new URL(s);
    return u.protocol === 'http:' || u.protocol === 'https:' ? u : null;
  } catch {
    return null;
  }
}

function fail(field, error) {
  return { ok: false, field, error };
}

/**
 * Check a submission. Returns { ok: true, record } (record is what gets
 * stored), { ok: true, spam: true } for a filled honeypot (answered as sent,
 * stored nowhere), or { ok: false, field, error } with a sentence to show.
 */
export function validateContact(input = {}) {
  const get = k => (input && typeof input === 'object' ? input[k] : undefined);
  if (String(get('website') || '').trim()) return { ok: true, spam: true };

  const topic = TOPIC_IDS.has(String(get('topic') || '')) ? String(get('topic')) : 'other';
  const message = clean(get('message'), CONTACT_LIMITS.message, { multiline: true });
  if (message == null) return fail('message', `Please keep the message under ${CONTACT_LIMITS.message} characters.`);
  // Any message counts, however short: a five-character minimum refused
  // "test" with "Please write a message." and read as a broken form
  // (owner, 2026-12-10).
  if (!message) return fail('message', 'Please write a message.');

  const restaurant = clean(get('restaurant'), CONTACT_LIMITS.restaurant);
  if (restaurant == null) return fail('restaurant', 'That restaurant name is too long.');
  const reportUrl = clean(get('report_url'), CONTACT_LIMITS.report_url);
  if (reportUrl == null) return fail('report_url', 'That link is too long.');
  const email = clean(get('email'), CONTACT_LIMITS.email);
  if (email == null || (email && !EMAIL_RE.test(email))) {
    return fail('email', 'That email address does not look right. Leave it empty if you do not need a reply.');
  }

  let report = '';
  let place = restaurant;
  if (reportUrl) {
    const u = httpUrl(reportUrl);
    if (!u) return fail('report_url', 'The report link must be a web address starting with http:// or https://.');
    if (OWN_HOSTS.test(u.hostname)) {
      // DineScores' own page names the restaurant; it is not the
      // department's report. Keep it as the restaurant, never refuse it.
      if (!place) place = u.toString().slice(0, CONTACT_LIMITS.restaurant);
    } else {
      report = u.toString();
    }
  }

  const pageRaw = clean(get('page'), CONTACT_LIMITS.page) || '';
  const page = /^\/[^\s]*$/.test(pageRaw) ? pageRaw : '';
  return {
    ok: true,
    record: { topic, message, email: email || null, report_url: report || null, restaurant: place || null, page: page || null },
  };
}

function escHtml(s) {
  return String(s ?? '').replace(/[&<>"']/g, c => ({
    '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;',
  }[c]));
}

/** What the sender sees once a message is stored (also the no-script reply). */
export function sentNote(topic) {
  return topic === 'grade'
    ? "Thanks, it reached us. We read every message, and we check grades against the health department's own report."
    : 'Thanks, it reached us. We read every message.';
}

/**
 * The form. `topic` fixes it to one topic (a hidden field); without it the
 * visitor picks one, and ?topic= / ?restaurant= in the page's URL preselect
 * and fill it (CONTACT_SCRIPT). `page` is the path the form sits on. Only
 * the message is required, for every topic.
 */
export function contactFormHtml({ topic = '', page = '/contact/' } = {}) {
  const fixed = TOPIC_IDS.has(topic) ? topic : '';
  const gradeOnly = fixed === 'grade';
  const topicField = fixed
    ? `<input type="hidden" name="topic" value="${escHtml(fixed)}">`
    : `<label>What is it about?
<select name="topic">${CONTACT_TOPICS.map(([id, label]) => `<option value="${id}"${id === 'other' ? ' selected' : ''}>${escHtml(label)}</option>`).join('')}</select>
</label>`;
  const gradeFields = fixed && !gradeOnly ? '' : `<div class="grade-only" data-grade-only>
<label>Restaurant <span class="mut">(optional: its name and city, or its DineScores link)</span>
<input name="restaurant" maxlength="${CONTACT_LIMITS.restaurant}" autocomplete="off">
</label>
<label>Link to the health department's report <span class="mut">(optional)</span>
<input type="url" name="report_url" maxlength="${CONTACT_LIMITS.report_url}" placeholder="https://" inputmode="url" autocomplete="off">
</label>
<p class="mut">Asking about one inspection? The "Official inspection report" link on the restaurant's DineScores page goes to the department's own report. Paste it here and we can check the grade against it.</p>
</div>`;
  return `<form class="contact" method="post" action="/api/contact" data-contact>
<input type="hidden" name="page" value="${escHtml(page)}">
${topicField}
${gradeFields}
<label>${gradeOnly ? 'Your question or comment' : 'Message'}
<textarea name="message" rows="5" maxlength="${CONTACT_LIMITS.message}" required></textarea>
</label>
<label>Your email <span class="mut">(optional, only if you want a reply)</span>
<input type="email" name="email" maxlength="${CONTACT_LIMITS.email}" autocomplete="email">
</label>
<div class="hp" aria-hidden="true"><label>Leave this empty <input name="website" tabindex="-1" autocomplete="off"></label></div>
<button type="submit" class="cta">Send</button>
<p class="status" role="status" aria-live="polite" hidden></p>
</form>`;
}

/**
 * Progressive enhancement for every form[data-contact] on a page: preselect
 * ?topic=, fill ?restaurant=, show the grade fields only for a grade, and
 * send with fetch so the page stays put. Without script the form
 * posts and the function answers with a page of its own.
 */
export const CONTACT_SCRIPT = `<script>
(function () {
  var q = new URLSearchParams(location.search);
  document.querySelectorAll('form[data-contact]').forEach(function (f) {
    var sel = f.querySelector('select[name=topic]');
    var box = f.querySelector('[data-grade-only]');
    var rest = f.querySelector('[name=restaurant]');
    var status = f.querySelector('.status');
    function show(text, kind) {
      status.textContent = text;
      status.className = 'status' + (kind ? ' ' + kind : '');
      status.hidden = !text;
    }
    function clearInvalid() {
      f.querySelectorAll('[aria-invalid]').forEach(function (i) { i.removeAttribute('aria-invalid'); });
    }
    f.addEventListener('input', function (e) {
      if (e.target.getAttribute('aria-invalid')) { e.target.removeAttribute('aria-invalid'); show(''); }
    });
    var want = q.get('topic');
    if (sel && want && sel.querySelector('option[value="' + want.replace(/[^a-z]/g, '') + '"]')) sel.value = want;
    if (rest && !rest.value && q.get('restaurant')) rest.value = q.get('restaurant').slice(0, 300);
    function topic() { return sel ? sel.value : (f.querySelector('input[name=topic]') || {}).value; }
    function sync() {
      if (box) box.hidden = topic() !== 'grade';
    }
    if (sel) sel.addEventListener('change', sync);
    sync();
    f.addEventListener('submit', function (e) {
      if (!window.fetch || !window.FormData) return;
      e.preventDefault();
      var btn = f.querySelector('button[type=submit]');
      var t = topic();
      btn.disabled = true;
      clearInvalid();
      show('Sending...');
      fetch(f.action, { method: 'POST', body: new FormData(f), headers: { Accept: 'application/json' } })
        .then(function (r) { return r.json().catch(function () { return {}; }); })
        .then(function (d) {
          if (d && d.ok) {
            var p = document.createElement('p');
            var s = document.createElement('strong');
            p.className = 'sent';
            p.setAttribute('role', 'status');
            p.tabIndex = -1;
            s.textContent = d.note || 'Thanks, it reached us.';
            p.appendChild(s);
            f.replaceWith(p);
            if (p.scrollIntoView) p.scrollIntoView({ block: 'center', behavior: 'smooth' });
            p.focus({ preventScroll: true });
            if (typeof window.gtag === 'function') window.gtag('event', 'contact_submit', { topic: t });
            return;
          }
          show((d && d.error) || 'Something went wrong. Please try again in a minute.', 'err');
          btn.disabled = false;
          var field = d && d.field && f.querySelector('[name=' + d.field + ']');
          if (field) { field.setAttribute('aria-invalid', 'true'); field.focus(); }
          else if (status.scrollIntoView) status.scrollIntoView({ block: 'center', behavior: 'smooth' });
        })
        .catch(function () {
          show('It did not send. Check your connection and try again.', 'err');
          btn.disabled = false;
        });
    });
  });
})();
</script>`;
