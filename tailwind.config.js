/** @type {import('tailwindcss').Config} */
export default {
  // Class strategy so the in-app toggle can override the OS preference.
  // The pre-hydration script in index.html stamps <html class="dark"> from
  // localStorage('ds-theme'), falling back to prefers-color-scheme.
  darkMode: 'class',
  content: ['./index.html', './src/**/*.{js,jsx}'],
  theme: {
    extend: {
      fontFamily: {
        // '@fontsource-variable/inter' registers 'Inter Variable'. Until
        // 2026-12-15 the stack named only 'InterVariable', which nothing
        // registers, so phones and PCs drew body text in their system font
        // (SF Pro, Segoe UI) and only machines with Inter installed saw Inter.
        sans: ['"Inter Variable"', 'InterVariable', 'Inter', 'system-ui', '-apple-system', 'sans-serif'],
        // Headings, names and grade letters (design refresh, 2026-11-27)
        display: ['"Bricolage Grotesque Variable"', '"Inter Variable"', 'system-ui', 'sans-serif'],
      },
      // The brand book's colors (docs/design-system/, 2026-12-22), read
      // from the CSS variables in src/tokens.css so one class serves day and
      // night: `text-ink`, not `text-slate-900 dark:text-slate-100`. These
      // fifteen are the only colors a component uses; Tailwind's own palette
      // (slate, red, emerald ...) is not for new code.
      colors: {
        grade: {
          a: 'rgb(var(--grade-a-rgb) / <alpha-value>)',
          b: 'rgb(var(--grade-b-rgb) / <alpha-value>)',
          c: 'rgb(var(--grade-c-rgb) / <alpha-value>)',
          f: 'rgb(var(--grade-f-rgb) / <alpha-value>)',
          unrated: 'rgb(var(--grade-unrated-rgb) / <alpha-value>)',
        },
        'on-dark': 'rgb(var(--on-dark-rgb) / <alpha-value>)',
        'on-light': 'rgb(var(--on-light-rgb) / <alpha-value>)',
        page: 'rgb(var(--page-rgb) / <alpha-value>)',
        surface: {
          DEFAULT: 'rgb(var(--surface-rgb) / <alpha-value>)',
          raised: 'rgb(var(--surface-raised-rgb) / <alpha-value>)',
        },
        line: 'rgb(var(--line-rgb) / <alpha-value>)',
        ink: {
          DEFAULT: 'rgb(var(--ink-rgb) / <alpha-value>)',
          muted: 'rgb(var(--ink-muted-rgb) / <alpha-value>)',
        },
        brand: 'rgb(var(--brand-rgb) / <alpha-value>)',
        location: 'rgb(var(--location-rgb) / <alpha-value>)',
      },
      // The book's radii are 8, 12, 16, 24 and 32: Tailwind's lg, xl, 2xl
      // and 3xl, plus 4xl for the card and the sheet.
      borderRadius: { '4xl': '32px' },
      // Under 480 px the card's Alert and Share buttons are icons alone
      screens: { xs: '480px' },
      boxShadow: {
        1: 'var(--shadow-1)',
        2: 'var(--shadow-2)',
        3: 'var(--shadow-3)',
      },
      animation: {
        'fade-in': 'fadeIn 0.25s ease-out',
        'slide-up': 'slideUp 0.3s cubic-bezier(0.16, 1, 0.3, 1)',
        'scale-in': 'scaleIn 0.2s ease-out',
      },
      keyframes: {
        fadeIn: { from: { opacity: 0 }, to: { opacity: 1 } },
        slideUp: {
          from: { opacity: 0, transform: 'translateY(24px)' },
          to: { opacity: 1, transform: 'translateY(0)' },
        },
        scaleIn: {
          from: { opacity: 0, transform: 'scale(0.97)' },
          to: { opacity: 1, transform: 'scale(1)' },
        },
      },
    },
  },
  plugins: [],
};
