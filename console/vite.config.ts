import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';

export default defineConfig({
  plugins: [react()],
  server: {
    port: 5173,
    proxy: {
      '/api': {
        target: 'http://127.0.0.1:8080',
        changeOrigin: true,
        rewrite: (path) => path.replace(/^\/api/, ''),
        configure: (proxy) => {
          proxy.on('proxyReq', (proxyReq) => {
            // Ask upstream for identity encoding so SSE frames are not gzipped/buffered.
            proxyReq.setHeader('accept-encoding', 'identity');
          });
          proxy.on('proxyRes', (_proxyRes, req, res) => {
            const accept = String(req.headers.accept ?? '');
            if (accept.includes('text/event-stream')) {
              res.setHeader('Cache-Control', 'no-cache, no-transform');
              res.setHeader('X-Accel-Buffering', 'no');
              res.removeHeader('Content-Encoding');
              res.removeHeader('Content-Length');
              res.flushHeaders?.();
            }
          });
        },
      },
    },
  },
});
