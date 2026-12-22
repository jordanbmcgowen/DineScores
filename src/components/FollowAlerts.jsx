import React, { useState } from 'react';
import { followRestaurant, savedEmail } from '../alertsClient.js';
import { track, restaurantParams } from '../analytics.js';

// "Get an email if this grade changes" on the restaurant card: a bell row
// that opens an email field (src/alertsClient.js, functions/_lib/alerts.js).
export default function FollowAlerts({ r }) {
  const [open, setOpen] = useState(false);
  const [email, setEmail] = useState(() => savedEmail());
  const [busy, setBusy] = useState(false);
  const [result, setResult] = useState(null); // { ok, status } | { ok: false, error }
  const [website, setWebsite] = useState('');
  if (!r || !r.i) return null;

  const submit = async e => {
    e.preventDefault();
    setBusy(true);
    const res = await followRestaurant({ email, restaurant: r.i, website });
    setBusy(false);
    setResult(res);
    if (res.ok) track('follow_restaurant', { ...restaurantParams(r), via: 'card', status: res.status });
  };

  if (result && result.ok) {
    return (
      <section className="rounded-3xl bg-teal-50 dark:bg-teal-500/10 ring-1 ring-teal-200 dark:ring-teal-500/25 p-4 text-[14px] text-teal-900 dark:text-teal-100">
        {result.status === 'active'
          ? <>Done. We'll email <strong>{email.trim()}</strong> if this grade changes.</>
          : <>Almost done: open the email we sent to <strong>{email.trim()}</strong> and confirm. Nothing is sent until you do.</>}
      </section>
    );
  }

  return (
    <section className="rounded-3xl bg-white dark:bg-slate-900 ring-1 ring-slate-900/5 dark:ring-white/5 shadow-sm p-4">
      {!open ? (
        <button
          type="button"
          onClick={() => { setOpen(true); track('follow_open', { ...restaurantParams(r), via: 'card' }); }}
          className="w-full flex items-center gap-3 text-left"
        >
          <span className="w-9 h-9 shrink-0 rounded-full bg-teal-600 text-white flex items-center justify-center" aria-hidden="true">
            <svg className="w-[18px] h-[18px]" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round">
              <path d="M6 8a6 6 0 0 1 12 0c0 7 3 9 3 9H3s3-2 3-9"/><path d="M10.3 21a1.94 1.94 0 0 0 3.4 0"/>
            </svg>
          </span>
          <span className="min-w-0">
            <span className="block font-bold text-[15px]">Get an email if this grade changes</span>
            <span className="block text-[12.5px] text-slate-500 dark:text-slate-400">One email when the grade moves. Nothing else.</span>
          </span>
        </button>
      ) : (
        <form onSubmit={submit} noValidate>
          <label htmlFor={`follow-${r.i}`} className="block font-bold text-[15px]">Get an email if this grade changes</label>
          <div className="mt-2 flex gap-2">
            <input
              id={`follow-${r.i}`}
              type="email"
              inputMode="email"
              autoComplete="email"
              required
              maxLength={254}
              autoFocus
              value={email}
              onChange={e => setEmail(e.target.value)}
              placeholder="you@example.com"
              aria-invalid={result && result.field === 'email' ? 'true' : undefined}
              className="min-w-0 flex-1 h-11 rounded-xl px-3 text-[15px] bg-slate-50 dark:bg-slate-800 ring-1 ring-slate-200 dark:ring-slate-700 focus:outline-none focus:ring-2 focus:ring-teal-500"
            />
            <button
              type="submit"
              disabled={busy}
              className="h-11 px-4 rounded-xl bg-teal-600 hover:bg-teal-700 text-white font-bold text-[14px] disabled:opacity-60"
            >
              {busy ? 'Sending…' : 'Follow'}
            </button>
          </div>
          {/* left empty by people; a bot that fills it is answered and ignored */}
          <div className="absolute -left-[9999px] w-px h-px overflow-hidden" aria-hidden="true">
            <label>Leave this empty <input tabIndex={-1} autoComplete="off" value={website} onChange={e => setWebsite(e.target.value)} /></label>
          </div>
          <p className={`mt-2 text-[12.5px] ${result && !result.ok ? 'text-red-700 dark:text-red-300 font-semibold' : 'text-slate-500 dark:text-slate-400'}`} role="status">
            {result && !result.ok
              ? result.error
              : <>We send one email to confirm, then one when the grade changes. <a className="underline" href="/privacy/#alerts">Privacy</a></>}
          </p>
        </form>
      )}
    </section>
  );
}
