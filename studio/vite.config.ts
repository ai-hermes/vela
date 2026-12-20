import { fileURLToPath, URL } from 'node:url';
import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';

const velaTarget = process.env.VELA_CONTROL_URL ?? 'http://127.0.0.1:8080';
const bffTarget = process.env.STUDIO_BFF_URL ?? 'http://127.0.0.1:8787';

export default defineConfig({
  plugins: [react()],
  resolve: {
    alias: {
      '@': fileURLToPath(new URL('./src', import.meta.url)),
    },
  },
  server: {
    port: 5174,
    proxy: {
      // 顺序敏感：先匹配 Vela Studio 后端（含改名前的 /api/console 兼容别名），再回落到 Vela 控制面
      '^/api/studio': {
        target: bffTarget,
        changeOrigin: true,
      },
      '^/api/console': {
        target: bffTarget,
        changeOrigin: true,
      },
      // 控制面不发 CORS 头，浏览器必须同源调用：/api → Vela control-plane
      '/api': {
        target: process.env.STUDIO_AUTH_MODE === 'oidc' ? bffTarget : velaTarget,
        changeOrigin: true,
        rewrite: (path) => process.env.STUDIO_AUTH_MODE === 'oidc' ? path : path.replace(/^\/api/, ''),
        configure: (proxy) => {
          proxy.on('proxyReq', (proxyReq) => {
            // SSE 不要被压缩/缓冲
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
