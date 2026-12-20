import type { IncomingMessage, ServerResponse } from 'node:http';
import { HttpError, sendError, sendJson } from './http.ts';
import { proxyToVela, resolveTenant, velaReachable, type VelaContext } from './vela.ts';
import type { Db } from './db.ts';
import type { StudioOidc } from './oidc.ts';
import type { RouteContext } from './route-context.ts';
import { scheduledRoutes } from './routes/scheduled.ts';
import { artifactRoutes } from './routes/artifacts.ts';
import { skillRoutes } from './routes/skills.ts';
import { templateRoutes } from './routes/templates.ts';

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
  fetchImpl?: typeof fetch;
  now?: () => Date;
}

const WRITE_METHODS = new Set(['POST', 'PUT', 'PATCH', 'DELETE']);

const STUDIO_PREFIXES = ['/api/studio', '/studio', '/api/console', '/console'];

/**
 * BFF：/studio/*（以及 /api/studio/*）是本服务自己的资源；
 * 其余 /api/* 原样透传给 Vela 控制面（cookie / SSE 都按流转发）。
 * `/console`、`/api/console` 作为改名前的旧路径继续可用（兼容别名）。
 */
export function createApp(options: AppOptions) {
  const vela: VelaContext = {
    base: options.velaBase.replace(/\/+$/, ''),
    key: options.velaKey,
    fetchImpl: options.fetchImpl ?? fetch,
  };
  const now = options.now ?? (() => new Date());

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

      if (options.oidc) {
        if (await options.oidc.routes(req, res, path, url.searchParams)) return;
        const user = await options.oidc.identity(req);
        if (!user) throw new HttpError(401, 'login required');
        options.oidc.assertWrite(req, user);
        // Single-tenant bridge: no client-supplied Authorization/cookies reach Vela.
        if (path.startsWith('/api/v1/')) {
          if (!options.velaKey) throw new HttpError(503, 'Vela tenant credential is not configured');
          req.headers.authorization = `Bearer ${options.velaKey}`;
          delete req.headers.cookie;
          await proxyToVela(vela, req, res, url);
          return;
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
      const oidcUser = options.oidc ? await options.oidc.identity(req) : null;
      const tenant = oidcUser ?? (needsTenant ? await resolveTenant(vela, cookie) : null);
      if (needsTenant && !tenant) throw new HttpError(401, 'unauthorized');

      const ctx: RouteContext = {
        db: options.db,
        vela,
        tenant,
        cookie,
        csrfToken: csrfToken ?? tenant?.csrfToken,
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
