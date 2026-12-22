// Grade alerts from the map's card (src/components/FollowAlerts.jsx): the
// same API and the same browser storage as the restaurant pages' follow form
// (functions/_lib/alerts_ui.js). The browser keeps the email typed and, once
// the address is confirmed on /alerts/, its alerts link's token, so the next
// follow is on at once; /alerts/ "Forget this browser" clears both.

export const ALERT_EMAIL_KEY = 'ds-alerts-email';
export const ALERT_TOKEN_KEY = 'ds-alerts-token';

function store() {
  try {
    return typeof localStorage === 'undefined' ? null : localStorage;
  } catch {
    return null;
  }
}

export function savedEmail(storage = store()) {
  try { return (storage && storage.getItem(ALERT_EMAIL_KEY)) || ''; } catch { return ''; }
}

export function savedToken(storage = store()) {
  try { return (storage && storage.getItem(ALERT_TOKEN_KEY)) || ''; } catch { return ''; }
}

export const looksLikeEmail = value => /^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(String(value || '').trim());

/**
 * Follow a restaurant. Resolves { ok, status: 'active' | 'check_email' } or
 * { ok: false, error, field? }; never rejects.
 */
export async function followRestaurant({ email, restaurant, website = '' }, { fetchImpl = fetch, storage = store() } = {}) {
  const value = String(email || '').trim();
  if (!looksLikeEmail(value)) return { ok: false, field: 'email', error: 'Please enter a valid email address.' };
  try {
    const res = await fetchImpl('/api/alerts/follow', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Accept: 'application/json' },
      body: JSON.stringify({ email: value, restaurant, website, t: savedToken(storage) }),
    });
    let data = null;
    try { data = await res.json(); } catch { data = null; }
    if (!data || !data.ok) return { ok: false, error: (data && data.error) || 'That did not work. Please try again in a minute.', field: data && data.field };
    try { if (storage) storage.setItem(ALERT_EMAIL_KEY, value); } catch { /* private mode */ }
    return { ok: true, status: data.status === 'active' ? 'active' : 'check_email' };
  } catch {
    return { ok: false, error: 'That did not work. Please check your connection and try again.' };
  }
}
