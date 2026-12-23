import { defineConfig } from 'vite'
import vue from '@vitejs/plugin-vue'
import { fileURLToPath, URL } from 'node:url'

// base '/admin/' so the bundle's asset URLs work when served from that path, and outDir points straight at the
// boot module's static resources: the jar serves the console from the classpath, no separate web server.
export default defineConfig({
  base: '/admin/',
  plugins: [vue()],
  resolve: {
    alias: { '@': fileURLToPath(new URL('./src', import.meta.url)) }
  },
  build: {
    outDir: '../modelgate-boot/src/main/resources/static/admin',
    emptyOutDir: true
  },
  server: {
    port: 5174,
    proxy: { '/admin/api': 'http://127.0.0.1:8080' }
  }
})
