import { createReadStream, existsSync } from 'node:fs';
import { stat } from 'node:fs/promises';
import type { IncomingMessage, ServerResponse } from 'node:http';
import { extname, resolve, sep } from 'node:path';
import { pipeline } from 'node:stream/promises';

/**
 * 单镜像静态 SPA 托管：BFF 同时把 Vite 产物（`dist/`）发出去。
 *
 * 约定：
 * - 只有 `STUDIO_STATIC_DIR` 显式配置时才启用；未配置 = 完全不介入（保持旧行为）。
 * - 只处理 GET/HEAD，且只处理调用方判定为「非 API」的路径（见 `app.ts`）。
 * - `/assets/*` 或带内容 hash 的文件长缓存，其余（含 index.html）`no-cache`。
 * - 命中真实文件直接返回；扩展名不符/无扩展名的路径回落 `index.html`（SPA fallback）；
 *   明显是静态资源（带扩展名）但不存在则 404，避免给 `.js` 请求返回 HTML。
 * - 解码后拒绝 `..`、反斜杠与 NUL，并校验解析结果仍位于静态目录内，防目录穿越。
 */

const CONTENT_TYPES: Record<string, string> = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.mjs': 'text/javascript; charset=utf-8',
  '.cjs': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.map': 'application/json; charset=utf-8',
  '.txt': 'text/plain; charset=utf-8',
  '.xml': 'application/xml; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
  '.jpg': 'image/jpeg',
  '.jpeg': 'image/jpeg',
  '.gif': 'image/gif',
  '.webp': 'image/webp',
  '.avif': 'image/avif',
  '.ico': 'image/x-icon',
  '.woff': 'font/woff',
  '.woff2': 'font/woff2',
  '.ttf': 'font/ttf',
  '.otf': 'font/otf',
  '.eot': 'application/vnd.ms-fontobject',
  '.wasm': 'application/wasm',
  '.webmanifest': 'application/manifest+json',
  '.mp4': 'video/mp4',
  '.webm': 'video/webm',
  '.pdf': 'application/pdf',
};

const ASSET_CACHE = 'public, max-age=31536000, immutable';
const NO_CACHE = 'no-cache';

export type StaticHandler = (
  req: IncomingMessage,
  res: ServerResponse,
  pathname: string,
) => Promise<boolean>;

function contentType(file: string): string {
  return CONTENT_TYPES[extname(file).toLowerCase()] ?? 'application/octet-stream';
}

/** Vite 产物形如 `/assets/index-a1b2c3d4.js`，可长缓存。 */
function isHashedAsset(pathname: string): boolean {
  if (pathname.startsWith('/assets/')) return true;
  return /[.-][0-9a-f]{8,}\./.test(pathname);
}

function hasFileExtension(pathname: string): boolean {
  const base = pathname.slice(pathname.lastIndexOf('/') + 1);
  return base.includes('.') && !base.startsWith('.');
}

/** 解码 URL 路径；路径穿越/非法编码返回 null。 */
function decodePath(pathname: string): string | null {
  let decoded: string;
  try {
    decoded = decodeURIComponent(pathname);
  } catch {
    return null;
  }
  if (decoded.includes('\0') || decoded.includes('\\')) return null;
  if (decoded.split('/').some((segment) => segment === '..')) return null;
  return decoded;
}

function sendText(
  res: ServerResponse,
  status: number,
  body: string,
  headers: Record<string, string> = {},
): void {
  res.writeHead(status, {
    'Content-Type': 'text/plain; charset=utf-8',
    'Content-Length': Buffer.byteLength(body),
    'X-Content-Type-Options': 'nosniff',
    ...headers,
  });
  res.end(body);
}

async function statOrNull(file: string): Promise<{ size: number; isFile: boolean } | null> {
  try {
    const info = await stat(file);
    return { size: info.size, isFile: info.isFile() };
  } catch {
    return null;
  }
}

async function sendFile(
  req: IncomingMessage,
  res: ServerResponse,
  file: string,
  size: number,
  pathname: string,
): Promise<void> {
  res.writeHead(200, {
    'Content-Type': contentType(file),
    'Content-Length': String(size),
    'Cache-Control': isHashedAsset(pathname) ? ASSET_CACHE : NO_CACHE,
    'X-Content-Type-Options': 'nosniff',
  });
  if ((req.method ?? 'GET').toUpperCase() === 'HEAD') {
    res.end();
    return;
  }
  try {
    await pipeline(createReadStream(file), res);
  } catch {
    res.destroy();
  }
}

/**
 * 创建静态处理器。`dir` 必须包含 `index.html`，否则直接抛错（启动即失败，
 * 避免集群里配错 `STUDIO_STATIC_DIR` 后 SPA 静默 404）。
 */
export function createStaticHandler(dir: string): StaticHandler {
  const root = resolve(dir);
  const indexFile = resolve(root, 'index.html');
  if (!existsSync(indexFile)) {
    throw new Error(`STUDIO_STATIC_DIR must contain index.html: ${dir}`);
  }

  return async function serveStatic(req, res, pathname): Promise<boolean> {
    const method = (req.method ?? 'GET').toUpperCase();
    if (method !== 'GET' && method !== 'HEAD') {
      sendText(res, 405, 'method not allowed', { Allow: 'GET, HEAD' });
      return true;
    }

    const decoded = decodePath(pathname);
    if (decoded === null) {
      sendText(res, 404, 'not found');
      return true;
    }

    const relative = decoded.replace(/^\/+/, '');
    const target = resolve(root, relative);
    if (target !== root && !target.startsWith(`${root}${sep}`)) {
      sendText(res, 404, 'not found');
      return true;
    }

    const info = await statOrNull(target);
    if (info?.isFile) {
      await sendFile(req, res, target, info.size, pathname);
      return true;
    }

    // SPA fallback：目录/`/`/无扩展名的前端路由都回 index.html；带扩展名的缺失静态资源 404。
    if (pathname === '/' || pathname === '/index.html' || !hasFileExtension(pathname)) {
      const index = await statOrNull(indexFile);
      if (index?.isFile) {
        await sendFile(req, res, indexFile, index.size, '/index.html');
        return true;
      }
    }
    sendText(res, 404, 'not found');
    return true;
  };
}
