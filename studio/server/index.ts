import { createServer } from 'node:http';
import { openDb } from './db.ts';
import { createApp } from './app.ts';
import { createOidc } from './oidc.ts';
import { startScheduler } from './scheduler.ts';
import { applyConfigBundle } from './config.ts';

/**
 * Vela Studio 后端（BFF）入口。
 *
 *   node server/index.ts
 *
 * 环境变量：
 *   PORT                     默认 8787
 *   HOST                     默认 127.0.0.1
 *   DATABASE_URL             默认 postgresql://vela:local-vela-only@127.0.0.1:55440/vela
 *   STUDIO_DB_SCHEMA        默认 studio
 *   STUDIO_STATIC_DIR        静态 SPA 目录（如镜像内的 /app/dist）；不设置则不托管 SPA
 *   VELA_CONTROL_URL         默认 http://127.0.0.1:8080
 *   VELA_TENANT_KEY          服务端 tenant key（定时任务自动触发 / 无浏览器会话时使用）
 *   VELA_TENANT_ID           非 OIDC 单租户：会话 tenantId 必须匹配此值（不配则不做租户锁定）
 *   VELA_PROXY_MAX_BYTES     透传给控制面的请求体上限，默认 1 MiB
 *   STUDIO_REQUIRE_AUTH     true 时读接口也要求 tenant 会话
 *   STUDIO_ALLOW_ANON_WRITES true 时允许未登录写（仅本地调试）
 *   STUDIO_SCHEDULER        off 关闭进程内调度器
 *   STUDIO_CONFIG_FILE      配置 bundle：单个 JSON 文件绝对路径（补缺省 env，不覆盖显式 env）
 *   STUDIO_CONFIG_FILES     配置 bundle：逗号分隔的多个 JSON 文件绝对路径，按顺序合并
 */

// 最早应用配置 bundle（挂了 ConfigMap/Secret 时把缺省 env 补齐）；未配置时无副作用。
const configBundle = applyConfigBundle();

const config = {
  port: Number(process.env.PORT ?? 8787),
  host: process.env.HOST ?? '127.0.0.1',
  databaseUrl:
    process.env.DATABASE_URL ?? 'postgresql://vela:local-vela-only@127.0.0.1:55440/vela',
  schema: process.env.STUDIO_DB_SCHEMA ?? 'studio',
  velaBase: process.env.VELA_CONTROL_URL ?? 'http://127.0.0.1:8080',
  velaKey: process.env.VELA_TENANT_KEY,
  tenantId: process.env.VELA_TENANT_ID,
  requireAuth: process.env.STUDIO_REQUIRE_AUTH === 'true',
  allowAnonWrites: process.env.STUDIO_ALLOW_ANON_WRITES === 'true',
  scheduler: process.env.STUDIO_SCHEDULER !== 'off',
  staticDir: process.env.STUDIO_STATIC_DIR,
};

const db = await openDb({ connectionString: config.databaseUrl, schema: config.schema });

const oidcIssuer = process.env.STUDIO_OIDC_ISSUER;
const oidc = oidcIssuer ? createOidc(db, {
  issuer: oidcIssuer,
  clientId: process.env.STUDIO_OIDC_CLIENT_ID ?? '',
  clientSecret: process.env.STUDIO_OIDC_CLIENT_SECRET ?? '',
  publicUrl: process.env.STUDIO_PUBLIC_URL ?? '',
  tenantId: process.env.STUDIO_VELA_TENANT_ID ?? '',
  allowedEmails: (process.env.STUDIO_OIDC_ALLOWED_EMAILS ?? '').split(',').map((value) => value.trim()).filter(Boolean),
  allowedGroups: (process.env.STUDIO_OIDC_ALLOWED_GROUPS ?? '').split(',').map((value) => value.trim()).filter(Boolean),
  allowHttpLoopback: process.env.STUDIO_OIDC_ALLOW_HTTP_LOOPBACK === 'true',
}) : undefined;
if (oidc && !config.velaKey) throw new Error('OIDC requires server-side VELA_TENANT_KEY');
const app = createApp({
  oidc,
  db,
  velaBase: config.velaBase,
  velaKey: config.velaKey,
  tenantId: config.tenantId,
  requireAuth: config.requireAuth,
  allowAnonWrites: config.allowAnonWrites,
  staticDir: config.staticDir,
});

const server = createServer((req, res) => {
  void app(req, res);
});

server.listen(config.port, config.host, () => {
  console.log(
    `Vela Studio BFF on http://${config.host}:${config.port}  (schema=${config.schema}, vela=${config.velaBase}, scheduler=${config.scheduler ? 'on' : 'off'}, static=${config.staticDir ?? 'off'})`,
  );
  if (configBundle.files.length > 0) {
    // 只报文件与数量，不打印任何 value。
    console.log(
      `Vela Studio config bundle: ${configBundle.files.length} file(s), applied ${configBundle.applied.length}, kept explicit ${configBundle.skipped.length}`,
    );
  }
});

const scheduler = config.scheduler
  ? startScheduler(db, { base: config.velaBase.replace(/\/+$/, ''), key: config.velaKey, fetchImpl: fetch })
  : null;

const shutdown = async () => {
  scheduler?.stop();
  server.close();
  await db.close();
  process.exit(0);
};

process.on('SIGINT', () => void shutdown());
process.on('SIGTERM', () => void shutdown());
