import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react-swc'
import pkg from './package.json' with { type: 'json' }

declare const process: {
  env: Record<string, string | undefined>
}

const buildRef =
  process.env.VITE_BUILD_REF ||
  process.env.GITHUB_REF_NAME ||
  process.env.GITHUB_SHA?.slice(0, 7) ||
  'local'

const buildCommit = process.env.GITHUB_SHA?.slice(0, 7) || buildRef
const buildTime = new Date().toISOString()

// https://vite.dev/config/
export default defineConfig({
  plugins: [
    react(),
    {
      name: 'emit-build-info',
      generateBundle() {
        this.emitFile({
          type: 'asset',
          fileName: 'build-info.json',
          source: JSON.stringify(
            {
              version: pkg.version,
              ref: buildRef,
              commit: buildCommit,
              builtAt: buildTime,
            },
            null,
            2
          ),
        })
      },
    },
  ],
  base: process.env.VITE_BASE_PATH || '/KafkaEngineSim/',
  define: {
    __APP_VERSION__: JSON.stringify(pkg.version),
    __BUILD_REF__: JSON.stringify(buildRef),
    __BUILD_TIME__: JSON.stringify(buildTime),
  },
})
