import { Readable } from 'node:stream';
import type { IncomingMessage, ServerResponse } from 'node:http';
import { HttpError } from './http.ts';

export interface VelaContext {
  /** 控制面 base，例如 http://127.0.0.1:8080 */
  base: string;
  /** 服务端 tenant API key（可选）：定时任务在无浏览器会话时用它提交请求 */
  key?: string;
  fetchImpl: typeof fetch;
  /** proxyToVela 允许的最大请求体字节数（默认 1 MiB，可用 VELA_PROXY_MAX_BYTES 覆盖） */
  maxProxyBytes?: number;
}

/** 透传代理的请求体上限：默认 1 MiB */
export const DEFAULT_PROXY_MAX_BYTES = 1024 * 1024;

export interface Tenant {
  tenantId: string;
  /** 会话对应的 CSRF token：BFF 代浏览器调用控制面写接口时需要 */
  csrfToken?: string;
}

const HOP_BY_HOP = new Set([
  'connection',
  'keep-alive',
  'proxy-authenticate',
  'proxy-authorization',
  'te',
  'trailer',
  'transfer-encoding',
  'upgrade',
  'host',
  'content-length',
]);

/** 把上游响应按流写回客户端（SSE / JSON 都按流转发，不缓冲）。 */
export async function relayUpstream(res: ServerResponse, upstream: Response): Promise<void> {
  const outHeaders: Record<string, string | string[]> = {};
  upstream.headers.forEach((value, key) => {
    if (HOP_BY_HOP.has(key.toLowerCase())) return;
    if (key.toLowerCase() === 'set-cookie') return;
    outHeaders[key] = value;
  });
  const setCookie = upstream.headers.getSetCookie?.() ?? [];
  if (setCookie.length > 0) outHeaders['set-cookie'] = setCookie;

  res.writeHead(upstream.status, outHeaders);

  if (!upstream.body) {
    res.end();
    return;
  }
  await new Promise<void>((resolve) => {
    const stream = Readable.fromWeb(upstream.body as never);
    stream.on('error', () => {
      res.end();
      resolve();
    });
    res.on('close', () => {
      stream.destroy();
      resolve();
    });
    stream.on('end', resolve);
    stream.pipe(res);
  });
}

/** 把请求原样转发到控制面（JSON 与 SSE 都按流转发，不缓冲） */
export async function proxyToVela(
  ctx: VelaContext,
  req: IncomingMessage,
  res: ServerResponse,
  url: URL,
): Promise<void> {
  const path = url.pathname.startsWith('/api') ? url.pathname.slice(4) || '/' : url.pathname;
  const target = `${ctx.base}${path}${url.search}`;

  const headers = new Headers();
  for (const [key, value] of Object.entries(req.headers)) {
    if (HOP_BY_HOP.has(key.toLowerCase()) || value === undefined) continue;
    if (Array.isArray(value)) for (const item of value) headers.append(key, item);
    else headers.set(key, value);
  }
  // SSE 不要被上游压缩
  headers.set('accept-encoding', 'identity');

  const hasBody = req.method !== 'GET' && req.method !== 'HEAD' && req.method !== 'OPTIONS';
  let body: Buffer | undefined;
  if (hasBody) {
    const limit = proxyBodyLimit(ctx);
    const declared = Number(req.headers['content-length'] ?? '');
    if (Number.isFinite(declared) && declared > limit) {
      throw new HttpError(413, 'request body too large');
    }
    const chunks: Buffer[] = [];
    let size = 0;
    for await (const chunk of req) {
      const buf = chunk as Buffer;
      size += buf.length;
      if (size > limit) throw new HttpError(413, 'request body too large');
      chunks.push(buf);
    }
    body = Buffer.concat(chunks);
  }

  const controller = new AbortController();
  res.on('close', () => controller.abort());

  const upstream = await ctx.fetchImpl(target, {
    method: req.method,
    headers,
    body: body ? new Uint8Array(body) : undefined,
    redirect: 'manual',
    signal: controller.signal,
  });

  await relayUpstream(res, upstream);
}

/**
 * 用服务端 tenant key 把 SSE 转发给控制面（OIDC 模式的 request events）。
 * 与 proxyToVela 不同：不转发浏览器的 cookie/authorization，只用服务端 key。
 */
export async function velaStream(
  ctx: VelaContext,
  res: ServerResponse,
  path: string,
  options: { lastEventId?: string; query?: Record<string, string | number | undefined> } = {},
): Promise<void> {
  const params = new URLSearchParams();
  for (const [key, value] of Object.entries(options.query ?? {})) {
    if (value !== undefined && value !== '') params.set(key, String(value));
  }
  const qs = params.toString();
  const target = `${ctx.base}${path}${qs ? `?${qs}` : ''}`;

  const headers = new Headers();
  headers.set('accept', 'text/event-stream');
  headers.set('accept-encoding', 'identity');
  headers.set('cache-control', 'no-cache');
  if (ctx.key) headers.set('authorization', `Bearer ${ctx.key}`);
  if (options.lastEventId) headers.set('last-event-id', options.lastEventId);

  const controller = new AbortController();
  res.on('close', () => controller.abort());

  const upstream = await ctx.fetchImpl(target, {
    method: 'GET',
    headers,
    redirect: 'manual',
    signal: controller.signal,
  });

  await relayUpstream(res, upstream);
}

/** 强制使用服务端 key（忽略 cookie），供 OIDC 请求级操作的 JSON 调用。 */
export function velaKeyJson<T>(
  ctx: VelaContext,
  options: Omit<VelaCallOptions, 'authMode' | 'cookie' | 'csrfToken'>,
): Promise<VelaCallResult<T>> {
  return velaJson<T>(ctx, { ...options, authMode: 'key' });
}

/**
 * Stream a control-plane-origin-relative artifact download to the browser.
 * The presigned URL stays server-side; the browser only sees the Studio route.
 */
export async function relayVelaDownload(ctx: VelaContext, res: ServerResponse, path: string): Promise<void> {
  const controller = new AbortController();
  res.on('close', () => controller.abort());
  const upstream = await ctx.fetchImpl(`${ctx.base}${path}`, {
    method: 'GET', redirect: 'manual',
    headers: { accept: 'application/octet-stream, */*', 'accept-encoding': 'identity' },
    signal: AbortSignal.any([controller.signal, AbortSignal.timeout(60_000)]),
  });
  if (upstream.status >= 300 && upstream.status < 400) {
    await upstream.body?.cancel();
    throw new HttpError(502, 'artifact download redirect rejected');
  }
  await relayUpstream(res, upstream);
}

function proxyBodyLimit(ctx: VelaContext): number {
  if (ctx.maxProxyBytes !== undefined && Number.isFinite(ctx.maxProxyBytes) && ctx.maxProxyBytes > 0) {
    return ctx.maxProxyBytes;
  }
  const configured = Number(process.env.VELA_PROXY_MAX_BYTES ?? '');
  return Number.isFinite(configured) && configured > 0 ? configured : DEFAULT_PROXY_MAX_BYTES;
}

export interface VelaCallOptions {
  method?: string;
  path: string;
  query?: Record<string, string | number | undefined>;
  body?: unknown;
  cookie?: string;
  csrfToken?: string;
  /**
   * 认证方式：`key`（默认，优先服务端 key）或 `cookie`（强制用浏览器 cookie）。
   * `/auth/session` 只认 Cookie，必须用 `cookie` 模式，否则配了 VELA_TENANT_KEY 时永远解析不到 tenant。
   */
  authMode?: 'cookie' | 'key';
}

export interface VelaCallResult<T> {
  status: number;
  ok: boolean;
  data?: T;
  error?: string;
}

/** BFF → 控制面的 JSON 调用（优先服务端 key，其次透传浏览器 cookie + CSRF） */
export async function velaJson<T>(ctx: VelaContext, options: VelaCallOptions): Promise<VelaCallResult<T>> {
  const params = new URLSearchParams();
  for (const [key, value] of Object.entries(options.query ?? {})) {
    if (value !== undefined && value !== '') params.set(key, String(value));
  }
  const qs = params.toString();
  const target = `${ctx.base}${options.path}${qs ? `?${qs}` : ''}`;

  const headers: Record<string, string> = { Accept: 'application/json' };
  const useCookie =
    options.authMode === 'cookie' ? options.cookie !== undefined : !ctx.key && options.cookie !== undefined;
  if (useCookie && options.cookie !== undefined) {
    headers.Cookie = options.cookie;
    if (options.csrfToken) headers['X-CSRF-Token'] = options.csrfToken;
  } else if (options.authMode !== 'cookie' && ctx.key) {
    headers.Authorization = `Bearer ${ctx.key}`;
  }
  if (options.body !== undefined) headers['Content-Type'] = 'application/json';

  const response = await ctx.fetchImpl(target, {
    method: options.method ?? 'GET',
    headers,
    body: options.body === undefined ? undefined : JSON.stringify(options.body),
    signal: withTimeout(),
  });

  const text = await response.text();
  let data: unknown;
  if (text) {
    try {
      data = JSON.parse(text);
    } catch {
      data = undefined;
    }
  }

  if (!response.ok) {
    const error =
      data && typeof data === 'object' && 'error' in data && typeof (data as { error: unknown }).error === 'string'
        ? (data as { error: string }).error
        : text || `HTTP ${response.status}`;
    return { status: response.status, ok: false, error };
  }

  return { status: response.status, ok: true, data: data as T };
}

const tenantCache = new Map<string, { tenant: Tenant; expires: number }>();
const TENANT_TTL_MS = 5_000;

/** 控制面请求统一超时：默认 8s，避免隧道/上游卡住时把 BFF 也拖死 */
const VELA_TIMEOUT_MS = Number(process.env.STUDIO_VELA_TIMEOUT_MS ?? 8000);

function withTimeout(signal?: AbortSignal): AbortSignal {
  return AbortSignal.any([signal ?? new AbortController().signal, AbortSignal.timeout(VELA_TIMEOUT_MS)]);
}

function cacheTenant(cookie: string, tenant: Tenant): void {
  if (tenantCache.size > 500) tenantCache.clear();
  tenantCache.set(cookie, { tenant, expires: Date.now() + TENANT_TTL_MS });
}

/**
 * 用浏览器 cookie 问控制面「当前是谁」。
 *
 * 只缓存**成功解析到 tenant** 的结果（5s）：
 * - 429（控制面限流）/ 5xx / 网络异常 / 返回无 tenant 时**不写缓存**，直接返回 null；
 * - 下次请求会立即重试，避免把一次限流或抖动放大成整段 401（BFF 侧负缓存放大的问题）。
 */
export async function resolveTenant(ctx: VelaContext, cookie: string | undefined): Promise<Tenant | null> {
  if (!cookie) return null;
  const hit = tenantCache.get(cookie);
  if (hit && hit.expires > Date.now()) return hit.tenant;

  try {
    const result = await velaJson<{
      tenant?: { tenantId?: string; csrfToken?: string } | null;
    }>(ctx, { path: '/auth/session', cookie, authMode: 'cookie' });
    // 仅当 result.ok 且确实拿到 tenantId 时才写正缓存；其它情况（429/5xx/无 tenant）
    // 都落到下面的 return null，且不落负缓存。
    if (result.ok && result.data?.tenant?.tenantId) {
      const tenant: Tenant = {
        tenantId: result.data.tenant.tenantId,
        csrfToken: result.data.tenant.csrfToken,
      };
      cacheTenant(cookie, tenant);
      return tenant;
    }
  } catch {
    // 网络异常同样不缓存，下次请求立即重试。
  }
  return null;
}

export async function velaReachable(ctx: VelaContext): Promise<boolean> {
  try {
    const response = await ctx.fetchImpl(`${ctx.base}/healthz`, { signal: AbortSignal.timeout(1500) });
    return response.ok;
  } catch {
    return false;
  }
}
