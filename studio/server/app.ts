import type { IncomingMessage, ServerResponse } from 'node:http';
import { timingSafeEqual } from 'node:crypto';
import { HttpError, sendError, sendJson } from './http.ts';
import { proxyToVela, resolveTenant, velaReachable, type Tenant, type VelaContext } from './vela.ts';
import type { Db } from './db.ts';
import type { StudioIdentity, StudioOidc } from './oidc.ts';
import type { RouteContext } from './route-context.ts';
import { scheduledRoutes } from './routes/scheduled.ts';
import { artifactRoutes } from './routes/artifacts.ts';
import { skillRoutes } from './routes/skills.ts';
import { templateRoutes } from './routes/templates.ts';
import { velaV1Routes } from './routes/vela-v1.ts';
import { createStaticHandler, type StaticHandler } from './static.ts';

export interface AppOptions {
  db: Db;
  oidc?: StudioOidc;
  /** Vela 控制面地址 */
  velaBase: string;
  /** 服务端 tenant key（定时任务自动触发时使用） */
  velaKey?: string;
  /** 读接口也要求 tenant 会话 */
  requireAuth?: boolean;
  /** 允许未登录写（仅本地调试） */
  allowAnonWrites?: boolean;
  /** 非 OIDC 单租户：会话 tenantId 必须等于此值，否则 403 */
  tenantId?: string;
  /** 静态 SPA 目录（`dist/`）；未设置时不启用静态托管，行为不变 */
  staticDir?: string;
  fetchImpl?: typeof fetch;
  now?: () => Date;
}

const WRITE_METHODS = new Set(['POST', 'PUT', 'PATCH', 'DELETE']);

const STUDIO_PREFIXES = ['/api/studio', '/studio', '/api/console', '/console'];

/**
 * 静态 SPA 只接管「非 API」路径：`/api/*`、`/healthz` 以及 Studio BFF 自己的
 * `/studio`、`/console`（含 `/api` 别名）都保持原有路由/鉴权语义。
 */
function isStaticCandidate(path: string): boolean {
  if (path === '/healthz') return false;
  if (path === '/api' || path.startsWith('/api/')) return false;
  return !STUDIO_PREFIXES.some((prefix) => path === prefix || path.startsWith(`${prefix}/`));
}

/** 非 OIDC 写请求的 CSRF 校验：缺失、长度不符或值不同都 403。 */
function assertTenantCsrf(req: IncomingMessage, tenant: Tenant): void {
  const supplied = req.headers['x-csrf-token'];
  const expected = tenant.csrfToken;
  if (typeof supplied !== 'string' || !expected) throw new HttpError(403, 'invalid csrf token');
  const a = Buffer.from(supplied);
  const b = Buffer.from(expected);
  if (a.length !== b.length || !timingSafeEqual(a, b)) throw new HttpError(403, 'invalid csrf token');
}

/**
 * BFF：/studio/*（以及 /api/studio/*）是本服务自己的资源；
 * 其余 /api/* 原样透传给 Vela 控制面（cookie / SSE 都按流转发）。
 * `/console`、`/api/console` 作为改名前的旧路径继续可用（兼容别名）。
 */
export function createApp(options: AppOptions) {
  const configuredMax = Number(process.env.VELA_PROXY_MAX_BYTES ?? '');
  const vela: VelaContext = {
    base: options.velaBase.replace(/\/+$/, ''),
    key: options.velaKey,
    fetchImpl: options.fetchImpl ?? fetch,
    maxProxyBytes: Number.isFinite(configuredMax) && configuredMax > 0 ? configuredMax : undefined,
  };
  const now = options.now ?? (() => new Date());
  const staticHandler: StaticHandler | null = options.staticDir
    ? createStaticHandler(options.staticDir)
    : null;

  return async function handle(req: IncomingMessage, res: ServerResponse): Promise<void> {
    try {
      const url = new URL(req.url ?? '/', 'http://studio.local');
      let path = url.pathname;

      if (path === '/healthz' || path === '/api/studio/healthz' || path === '/api/console/healthz') {
        sendJson(res, 200, {
          status: 'ok',
          schema: options.db.schema,
          vela: { base: vela.base, reachable: await velaReachable(vela) },
        });
        return;
      }

      // 静态 SPA 在 OIDC 鉴权之前：SPA 外壳与 assets 必须能匿名加载。
      if (staticHandler && isStaticCandidate(path) && (await staticHandler(req, res, path))) return;

      let oidcUser: StudioIdentity | null = null;
      if (options.oidc) {
        if (await options.oidc.routes(req, res, path, url.searchParams)) return;
        oidcUser = await options.oidc.identity(req);
        if (!oidcUser) throw new HttpError(401, 'login required');
        options.oidc.assertWrite(req, oidcUser);
        // OIDC 模式不再把 /api/v1/* 原样透传：走 BFF 拥有的路由，按用户归属隔离。
        if (path.startsWith('/api/v1/')) {
          if (!options.velaKey) throw new HttpError(503, 'Vela tenant credential is not configured');
          const v1path = path.slice('/api/v1'.length) || '/';
          const handled = await velaV1Routes(
            { db: options.db, vela, now, ownerSubject: oidcUser.subject },
            req,
            res,
            url,
            v1path.split('/').filter(Boolean),
          );
          if (handled) return;
          throw new HttpError(404, 'not found');
        }
        if (!STUDIO_PREFIXES.some((prefix) => path.startsWith(`${prefix}/`))) throw new HttpError(404, 'not found');
      }

      const prefix = STUDIO_PREFIXES.find((item) => path === item || path.startsWith(`${item}/`));
      if (!prefix) {
        await proxyToVela(vela, req, res, url);
        return;
      }
      path = path.slice(prefix.length) || '/';

      const segments = path.split('/').filter(Boolean);
      const [resource, ...rest] = segments;
      if (!resource) throw new HttpError(404, 'not found');

      const cookie = typeof req.headers.cookie === 'string' ? req.headers.cookie : undefined;
      const csrfToken =
        typeof req.headers['x-csrf-token'] === 'string' ? req.headers['x-csrf-token'] : undefined;
      const isWrite = WRITE_METHODS.has((req.method ?? 'GET').toUpperCase());

      const needsTenant =
        options.requireAuth === true || (isWrite && options.allowAnonWrites !== true);
      const tenant = oidcUser ?? (needsTenant ? await resolveTenant(vela, cookie) : null);
      if (needsTenant && !tenant) throw new HttpError(401, 'unauthorized');

      // 非 OIDC = 单租户：配置了 VELA_TENANT_ID 时，会话 tenantId 必须匹配。
      if (!options.oidc && tenant && options.tenantId && tenant.tenantId !== options.tenantId) {
        throw new HttpError(403, 'tenant not allowed');
      }
      // 非 OIDC 写请求：必须携带与本会话匹配的 CSRF token（常量时间比较）。
      if (!options.oidc && isWrite && tenant) assertTenantCsrf(req, tenant);

      const ctx: RouteContext = {
        db: options.db,
        vela,
        tenant,
        cookie,
        csrfToken: csrfToken ?? tenant?.csrfToken,
        ownerSubject: oidcUser?.subject,
        now,
      };

      switch (resource) {
        case 'scheduled':
          await scheduledRoutes(ctx, req, res, url, rest);
          return;
        case 'artifacts':
          await artifactRoutes(ctx, req, res, url, rest);
          return;
        case 'skills':
          await skillRoutes(ctx, req, res, url, rest);
          return;
        case 'templates':
          await templateRoutes(ctx, req, res, url, rest);
          return;
        default:
          throw new HttpError(404, 'not found');
      }
    } catch (error) {
      sendError(res, error);
    }
  };
}
