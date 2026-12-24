import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'
export default defineConfig({
  plugins: [react()],
  server: { port: 5173 },
  build: {
    rollupOptions: {
      output: {
        manualChunks(id) {
          const modulePath = id.split(String.fromCharCode(92)).join('/')
          if (modulePath.includes('/node_modules/recharts/') || modulePath.includes('/node_modules/d3-')) return 'charts'
          if (modulePath.includes('/node_modules/react/') || modulePath.includes('/node_modules/react-dom/') || modulePath.includes('/node_modules/scheduler/') || modulePath.includes('/node_modules/lucide-react/')) return 'ui-vendor'
        },
      },
    },
  },
})
