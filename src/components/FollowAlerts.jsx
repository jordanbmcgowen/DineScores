import React, { useEffect, useRef, useState } from 'react';
import { followRestaurant, savedEmail } from '../alertsClient.js';
import { track, restaurantParams } from '../analytics.js';

function Bell({ filled = false }) {
  return (
    <svg className="w-4 h-4" viewBox="0 0 24 24" fill={filled ? 'currentColor' : 'none'} stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
      <path d="M6 8a6 6 0 0 1 12 0c0 7 3 9 3 9H3s3-2 3-9"/><path d="M10.3 21a1.94 1.94 0 0 0 3.4 0"/>
    </svg>
  );
}

// The card's "Alert" button, beside Share (owner, 2026-12-22: the signup
// should be subtle, a small button up next to Share): a bell that opens a
// small box for the email (src/alertsClient.js, functions/_lib/alerts.js).
// Rendered inside the card's floating button row; the box is positioned
// against that row, under the buttons.
export default function FollowAlerts({ r, buttonClass = '' }) {
  const [open, setOpen] = useState(false);
  const [email, setEmail] = useState(() => savedEmail());
  const [busy, setBusy] = useState(false);
  const [result, setResult] = useState(null); // { ok, status } | { ok: false, error, field }
  const [website, setWebsite] = useState('');
  const boxRef = useRef(null);
  const buttonRef = useRef(null);

  // a tap anywhere else closes the box
  useEffect(() => {
    if (!open) return undefined;
    const onDown = e => {
      if (boxRef.current?.contains(e.target) || buttonRef.current?.contains(e.target)) return;
      setOpen(false);
    };
    document.addEventListener('pointerdown', onDown);
    return () => document.removeEventListener('pointerdown', onDown);
  }, [open]);

  if (!r || !r.i) return null;
  const done = !!(result && result.ok);

  const toggle = () => {
    if (!open) track('follow_open', { ...restaurantParams(r), via: 'card' });
    setOpen(o => !o);
  };

  const submit = async e => {
    e.preventDefault();
    setBusy(true);
    const res = await followRestaurant({ email, restaurant: r.i, website });
    setBusy(false);
    setResult(res);
    if (res.ok) track('follow_restaurant', { ...restaurantParams(r), via: 'card', status: res.status });
  };

  return (
    <>
      <button
        ref={buttonRef}
        type="button"
        onClick={toggle}
        aria-expanded={open}
        aria-label={done ? `Grade alerts for ${r.n}` : `Get an email if the grade of ${r.n} changes`}
        className={`h-11 md:h-9 min-w-11 md:min-w-9 px-3 flex items-center justify-center gap-1.5 rounded-full transition-colors text-[14px] font-bold ${buttonClass}`}
      >
        <Bell filled={done} />
        <span className="label-trim hidden xs:inline">{done ? (result.status === 'active' ? 'On' : 'Check email') : 'Alert'}</span>
      </button>
      {open && (
        <div
          ref={boxRef}
          role="dialog"
          aria-label="Grade alert"
          className="absolute right-0 top-[52px] md:top-11 w-[min(20rem,calc(100vw-2rem))] rounded-2xl bg-surface-raised text-ink shadow-2 ring-1 ring-line p-3.5 text-left"
        >
          {done ? (
            <p className="text-[14px] leading-snug">
              {result.status === 'active'
                ? <>Done. We'll email <strong>{email.trim()}</strong> if this grade changes.</>
                : <>Almost done: open the email we sent to <strong>{email.trim()}</strong> and confirm. Nothing is sent until you do.</>}
            </p>
          ) : (
            <form onSubmit={submit} noValidate>
              <label htmlFor={`follow-${r.i}`} className="block font-bold text-[14px]">Email me if this grade changes</label>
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
                  className="min-w-0 flex-1 h-11 rounded-xl px-3 text-[16px] bg-ink/[0.06] ring-1 ring-line focus:outline-none focus:ring-2 focus:ring-ink"
                />
                <button
                  type="submit"
                  disabled={busy}
                  className="h-11 px-4 rounded-full bg-ink hover:bg-ink/90 text-surface font-bold text-[14px] disabled:opacity-60"
                >
                  {busy ? 'Sending…' : 'Follow'}
                </button>
              </div>
              {/* left empty by people; a bot that fills it is answered and ignored */}
              <div className="absolute -left-[9999px] w-px h-px overflow-hidden" aria-hidden="true">
                <label>Leave this empty <input tabIndex={-1} autoComplete="off" value={website} onChange={e => setWebsite(e.target.value)} /></label>
              </div>
              <p className={`mt-2 text-[12px] leading-snug ${result && !result.ok ? 'text-ink font-bold' : 'text-ink-muted'}`} role="status">
                {result && !result.ok
                  ? result.error
                  : <>One email to confirm, then one when the grade changes. <a className="underline" href="/privacy/#alerts">Privacy</a></>}
              </p>
            </form>
          )}
          {/* the alerts page: an area, several places, the alerts on file (owner, 2026-12-22) */}
          <p className="mt-3 pt-2.5 border-t border-line text-[12px] font-semibold flex flex-wrap gap-x-3 gap-y-1">
            <a href="/alerts/#near" className="text-ink underline underline-offset-2">Alerts for multiple locations</a>
            <a href="/alerts/" className="text-ink underline underline-offset-2">My alerts</a>
          </p>
        </div>
      )}
    </>
  );
}
