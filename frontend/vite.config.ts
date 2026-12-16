import react from '@vitejs/plugin-react'
import tailwindcss from '@tailwindcss/vite'
import { defineConfig, loadEnv } from 'vite'

// https://vite.dev/config/
export default defineConfig(({ command, mode }) => {
  const env = loadEnv(mode, process.cwd(), 'VITE_')
  const target = env.VITE_API_BASE_URL || 'http://localhost:8000'
  return {
    server: { port: 5173, strictPort: true },
    plugins: [react(), tailwindcss(), {
      name: 'local-api-preview',
      config(config) {
        // Keep Compose (0.0.0.0), remote API targets and production builds unchanged.
        const host = config.server?.host ?? 'localhost'
        if (command !== 'serve' || mode !== 'development'
          || (host !== 'localhost' && host !== '127.0.0.1')
          || !/^http:\/\/(localhost|127\.0\.0\.1):8000\/?$/.test(target)) return
        return {
          define: { 'import.meta.env.VITE_API_BASE_URL': JSON.stringify('') },
          server: { proxy: { '/api/': { target: 'http://127.0.0.1:8000', changeOrigin: true } } },
        }
      },
    }],
  }
})
