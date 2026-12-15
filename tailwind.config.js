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
      colors: {
        brand: {
          50: '#f0fdfa',
          100: '#ccfbf1',
          500: '#14b8a6',
          600: '#0d9488',
          700: '#0f766e',
          900: '#134e4a',
        },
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
