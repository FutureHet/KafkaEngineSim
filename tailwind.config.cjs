/** @type {import('tailwindcss').Config} */
module.exports = {
  content: [
    "./index.html",
    "./src/**/*.{js,ts,jsx,tsx}",
  ],
  theme: {
    extend: {
      colors: {
        'accent-blue': '#00d2ff',
        'accent-green': '#00ffaa',
        'accent-red': '#ff4d4d',
        'accent-purple': '#bc62ff',
        'accent-yellow': '#f1e05a',
        'dim': '#8b949e',
      },
      fontFamily: {
        sans: ['Outfit', 'sans-serif'],
        mono: ['JetBrains Mono', 'monospace'],
      },
    },
  },
  plugins: [],
}
