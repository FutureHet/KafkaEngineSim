/** @type {import('tailwindcss').Config} */
module.exports = {
  content: [
    "./index.html",
    "./src/**/*.{js,ts,jsx,tsx}",
  ],
  theme: {
    extend: {
      colors: {
        kafka: {
          blue: '#00d2ff',
          green: '#00ffaa',
          red: '#ff4d4d',
        }
      }
    },
  },
  plugins: [],
}
