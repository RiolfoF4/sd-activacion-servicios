import tailwindcss from '@tailwindcss/vite';
import react from '@vitejs/plugin-react';
import { defineConfig } from 'vite';

// El puerto 5173 está fijo porque es el origen que la API permite por CORS
// (apps/activation-api/src/config/cors.ts), tanto para HTTP como para el
// handshake de Socket.IO. strictPort evita que Vite se mueva a 5174 en
// silencio y rompa la conexión con la API.
export default defineConfig({
  plugins: [react(), tailwindcss()],
  server: {
    port: 5173,
    strictPort: true,
  },
  preview: {
    port: 5173,
    strictPort: true,
  },
});
