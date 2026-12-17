import react from '@vitejs/plugin-react'
import { defineConfig } from 'vite'

// In dev, the Spring Boot backend runs on :8095 and Vite proxies /api to it (live tails are SSE: no buffering).
// Point it elsewhere with API_TARGET, e.g. API_TARGET=http://localhost:9000.
export default defineConfig({
  plugins: [react()],
  server: {
    port: 5174,
    proxy: {
      '/api': { target: process.env.API_TARGET ?? 'http://localhost:8095', changeOrigin: true },
      // Sign in with Heimdall: the start and the callback are server routes, not React ones.
      '/oauth2': { target: process.env.API_TARGET ?? 'http://localhost:8095' },
      '/login/oauth2': { target: process.env.API_TARGET ?? 'http://localhost:8095' },
    },
  },
})
