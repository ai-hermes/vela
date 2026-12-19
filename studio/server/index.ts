import { createServer } from 'node:http';
import { openDb } from './db.ts';
import { seedIfEmpty } from './seed.ts';
import { createApp } from './app.ts';
import { startScheduler } from './scheduler.ts';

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
 *   VELA_CONTROL_URL         默认 http://127.0.0.1:8080
 *   VELA_TENANT_KEY          服务端 tenant key（定时任务自动触发 / 无浏览器会话时使用）
 *   STUDIO_REQUIRE_AUTH     true 时读接口也要求 tenant 会话
 *   STUDIO_ALLOW_ANON_WRITES true 时允许未登录写（仅本地调试）
 *   STUDIO_SCHEDULER        off 关闭进程内调度器
 */
const config = {
  port: Number(process.env.PORT ?? 8787),
  host: process.env.HOST ?? '127.0.0.1',
  databaseUrl:
    process.env.DATABASE_URL ?? 'postgresql://vela:local-vela-only@127.0.0.1:55440/vela',
  schema: process.env.STUDIO_DB_SCHEMA ?? 'studio',
  velaBase: process.env.VELA_CONTROL_URL ?? 'http://127.0.0.1:8080',
  velaKey: process.env.VELA_TENANT_KEY,
  requireAuth: process.env.STUDIO_REQUIRE_AUTH === 'true',
  allowAnonWrites: process.env.STUDIO_ALLOW_ANON_WRITES === 'true',
  scheduler: process.env.STUDIO_SCHEDULER !== 'off',
};

const db = await openDb({ connectionString: config.databaseUrl, schema: config.schema });
await seedIfEmpty(db);

const app = createApp({
  db,
  velaBase: config.velaBase,
  velaKey: config.velaKey,
  requireAuth: config.requireAuth,
  allowAnonWrites: config.allowAnonWrites,
});

const server = createServer((req, res) => {
  void app(req, res);
});

server.listen(config.port, config.host, () => {
  console.log(
    `Vela Studio BFF on http://${config.host}:${config.port}  (schema=${config.schema}, vela=${config.velaBase}, scheduler=${config.scheduler ? 'on' : 'off'})`,
  );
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
