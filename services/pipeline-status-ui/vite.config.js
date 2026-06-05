import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

const __dirname = path.dirname(fileURLToPath(import.meta.url))

// pipeline-status-ui dev server
//   - port 5273
//   - /api/** proxied to the control-plane-api on the docker host port 28086
//     (CONTROL_PLANE_PORT host mapping; container listens on 8086). Override with
//     VITE_API_PROXY_TARGET when running inside the compose network.
//
// SPA history fallback is automatic in Vite dev/preview, so a refresh on any
// deep link (e.g. /tables/silver/practitioner) re-renders that route.
//
// Build output goes to dist/ and is served by nginx in the Dockerfile.

export default defineConfig({
  plugins: [react()],
  resolve: {
    alias: {
      src: path.resolve(__dirname, 'src'),
    },
  },
  server: {
    port: 5273,
    host: true,
    strictPort: true,
    proxy: {
      '/api': {
        target: process.env.VITE_API_PROXY_TARGET || 'http://localhost:28086',
        changeOrigin: true,
        secure: false,
      },
    },
  },
  preview: {
    port: 4173,
    host: true,
  },
  build: {
    outDir: 'dist',
    sourcemap: false,
    chunkSizeWarningLimit: 2000,
  },
})
