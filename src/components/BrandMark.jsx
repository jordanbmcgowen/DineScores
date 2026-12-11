// The DineScores mark: a shield with a check whose long stroke ends in a fork.
// One drawing at every size (owner, 2026-12-11). The shield takes the text
// colour (className="text-..."), the check is `check` (white by default).
// static/favicon.svg and the icons are the same drawing; regenerate them
// together if this changes.
export default function BrandMark({ className = 'w-6 h-6', check = '#ffffff', title }) {
  return (
    <svg
      className={className}
      viewBox="5 6.2 90 90"
      role={title ? 'img' : undefined}
      aria-label={title || undefined}
      aria-hidden={title ? undefined : 'true'}
    >
      <path
        d="M50 12.6 L80.4 22.8 L80.4 47 C80.4 68.6 67.6 82.4 50 89.8 C32.4 82.4 19.6 68.6 19.6 47 L19.6 22.8 Z"
        fill="currentColor" stroke="currentColor" strokeWidth="12" strokeLinejoin="round"
      />
      <g transform="translate(2.2 -1.5)">
        <path
          d="M27.5 53 L42 67.5 L55.38 52.64"
          fill="none" stroke={check} strokeWidth="12.5" strokeLinecap="round" strokeLinejoin="round"
        />
        <path
          transform="translate(60.07 47.44) rotate(42)"
          d="M-6.25 9 C-6.25 3.15 -7.2 3 -7.2 0 L-7.2 -2.4 L-6.85 -11.3 Q-6.85 -12.5 -5.65 -12.5 L-5.35 -12.5 Q-4.15 -12.5 -4.15 -11.3 L-3.8 -2.4 A1.05 1.05 0 0 0 -1.7 -2.4 L-1.35 -11.3 Q-1.35 -12.5 -0.15 -12.5 L0.15 -12.5 Q1.35 -12.5 1.35 -11.3 L1.7 -2.4 A1.05 1.05 0 0 0 3.8 -2.4 L4.15 -11.3 Q4.15 -12.5 5.35 -12.5 L5.65 -12.5 Q6.85 -12.5 6.85 -11.3 L7.2 -2.4 L7.2 0 C7.2 3 6.25 3.15 6.25 9 Z"
          fill={check}
        />
      </g>
    </svg>
  );
}
