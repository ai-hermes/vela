import assert from 'node:assert/strict';
import { after, before, describe, test } from 'node:test';
import { createServer, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { openDb, type Db } from '../../server/db.ts';
import { seedIfEmpty } from '../fixtures/seed.ts';
import { createApp } from '../../server/app.ts';
import { startScheduler } from '../../server/scheduler.ts';

const DATABASE_URL = process.env.STUDIO_TEST_DATABASE_URL ?? process.env.DATABASE_URL;

/** Vela 控制面打桩：只实现 BFF 会用到的几个接口 */
interface StubCall {
  method: string;
  path: string;
  body?: string;
  authorization?: string;
  cookie?: string;
  csrf?: string;
}

function makeVelaStub(calls: StubCall[]): typeof fetch {
  const artifacts = new Map<
    string,
    { artifact: Record<string, unknown>; bytes?: Buffer; deleted?: boolean }
  >();
  let artifactSeq = 0;

  return (async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = new URL(typeof input === 'string' ? input : input instanceof URL ? input.href : input.url);
    const method = (init?.method ?? 'GET').toUpperCase();
    const headers = new Headers(init?.headers);
    calls.push({
      method,
      path: url.pathname + url.search,
      body: typeof init?.body === 'string' ? init.body : undefined,
      authorization: headers.get('authorization') ?? '',
      cookie: headers.get('cookie') ?? '',
      csrf: headers.get('x-csrf-token') ?? '',
    });

    const json = (status: number, body: unknown) =>
      new Response(JSON.stringify(body), {
        status,
        headers: { 'content-type': 'application/json' },
      });

    if (url.pathname === '/healthz') return json(200, { status: 'ok' });

    if (url.pathname === '/auth/session') {
      const cookie = headers.get('cookie');
      return json(200, { tenant: cookie ? { tenantId: 'integration', csrfToken: 'x' } : null, admin: null });
    }

    if (url.pathname === '/v1/agents' && method === 'GET') {
      return json(200, { agents: [{ id: 'a-1', tenantId: 'integration', name: 'legacy', enabled: true, isDefault: true }] });
    }

    if (/^\/v1\/agents\/[^/]+\/requests$/.test(url.pathname) && method === 'POST') {
      return json(202, { request: { id: 'vela-req-1', status: 'queued' }, created: true });
    }

    if (url.pathname === '/v1/requests/vela-req-1' && method === 'GET') {
      return json(200, { request: { id: 'vela-req-1', status: 'queued' } });
    }

    if (url.pathname === '/v1/requests' && method === 'GET') {
      return json(200, {
        items: [
          {
            id: 'vela-req-done',
            agentId: 'a-1',
            promptPreview: '上月渠道转化如何？',
            status: 'completed',
            answer: { text: '结论：稳定' },
          },
        ],
        nextCursor: null,
      });
    }

    if (url.pathname === '/v1/requests/stream/events') {
      return new Response('event: request\ndata: {"status":"queued"}\n\n', {
        status: 200,
        headers: { 'content-type': 'text/event-stream' },
      });
    }

    /* ---- 控制面 5.3 artifacts 打桩 ---- */
    if (url.pathname === '/v1/artifacts' && method === 'POST') {
      const body = JSON.parse(typeof init?.body === 'string' ? init.body : '{}') as Record<string, unknown>;
      artifactSeq += 1;
      const id = `art-${artifactSeq}`;
      const createdAt = new Date(Date.UTC(2026, 0, 1, 0, 0, artifactSeq)).toISOString();
      const artifact: Record<string, unknown> = {
        id,
        tenantId: 'integration',
        name: typeof body.name === 'string' ? body.name : undefined,
        mediaType: typeof body.mediaType === 'string' ? body.mediaType : undefined,
        digest: typeof body.digest === 'string' ? body.digest : undefined,
        uri: `vela-artifact://artifacts/integration/${id}`,
        state: 'pending',
        createdAt,
        updatedAt: createdAt,
        uploadExpiresAt: createdAt,
      };
      artifacts.set(id, { artifact });
      return json(201, {
        artifact,
        ref: { uri: artifact.uri, mediaType: artifact.mediaType, name: artifact.name },
        upload: { url: `/v1/artifacts/upload/${id}`, method: 'PUT', expiresAt: createdAt },
      });
    }

    if (url.pathname === '/v1/artifacts' && method === 'GET') {
      const limit = Number(url.searchParams.get('limit') ?? 20);
      const all = [...artifacts.values()]
        .filter((entry) => !entry.deleted)
        .reverse()
        .map((entry) => ({ artifact: entry.artifact, ref: { uri: entry.artifact.uri } }));
      return json(200, { items: all.slice(0, limit), nextCursor: null });
    }

    const upload = /^\/v1\/artifacts\/upload\/([^/]+)$/.exec(url.pathname);
    if (upload && method === 'PUT') {
      const entry = artifacts.get(decodeURIComponent(upload[1]));
      if (!entry) return json(404, { error: 'artifact not found' });
      const raw = init?.body;
      const bytes =
        raw instanceof Uint8Array
          ? Buffer.from(raw)
          : raw instanceof ArrayBuffer
            ? Buffer.from(raw)
            : Buffer.from(typeof raw === 'string' ? raw : '');
      entry.bytes = bytes;
      entry.artifact = {
        ...entry.artifact,
        state: 'uploaded',
        size: bytes.length,
        digest: `sha256:${'0'.repeat(64)}`,
      };
      return json(200, { artifact: entry.artifact, ref: { uri: entry.artifact.uri } });
    }

    const downloadUrl = /^\/v1\/artifacts\/([^/]+)\/download-url$/.exec(url.pathname);
    if (downloadUrl && method === 'GET') {
      const entry = artifacts.get(decodeURIComponent(downloadUrl[1]));
      if (!entry || entry.deleted) return json(404, { error: 'artifact not found' });
      if (entry.artifact.state === 'pending') return json(409, { error: 'artifact is not uploaded' });
      if (entry.artifact.state === 'expired') return json(410, { error: 'artifact has expired' });
      return json(200, {
        artifact: entry.artifact,
        ref: { uri: entry.artifact.uri },
        download: {
          url: `/v1/artifacts/download/${entry.artifact.id}`,
          method: 'GET',
          expiresAt: entry.artifact.uploadExpiresAt,
        },
      });
    }

    const download = /^\/v1\/artifacts\/download\/([^/]+)$/.exec(url.pathname);
    if (download && (method === 'GET' || method === 'HEAD')) {
      const entry = artifacts.get(decodeURIComponent(download[1]));
      if (!entry || entry.deleted) return json(404, { error: 'artifact not found' });
      const body = entry.bytes ?? Buffer.alloc(0);
      return new Response(method === 'HEAD' ? null : new Uint8Array(body), {
        status: 200,
        headers: {
          'content-type': String(entry.artifact.mediaType ?? 'application/octet-stream'),
          'content-disposition': `attachment; filename="${String(entry.artifact.name ?? entry.artifact.id)}"`,
        },
      });
    }

    const artifactDetail = /^\/v1\/artifacts\/([^/]+)$/.exec(url.pathname);
    if (artifactDetail && method === 'GET') {
      const entry = artifacts.get(decodeURIComponent(artifactDetail[1]));
      if (!entry || entry.deleted) return json(404, { error: 'artifact not found' });
      return json(200, { artifact: entry.artifact, ref: { uri: entry.artifact.uri } });
    }
    if (artifactDetail && method === 'DELETE') {
      const entry = artifacts.get(decodeURIComponent(artifactDetail[1]));
      if (!entry) return json(404, { error: 'artifact not found' });
      entry.deleted = true;
      return new Response(null, { status: 204 });
    }

    return json(404, { error: 'not found' });
  }) as typeof fetch;
}

describe('Vela Studio BFF', { skip: DATABASE_URL ? false : '需要 STUDIO_TEST_DATABASE_URL' }, () => {
  const schema = `studio_test_${Date.now().toString(36)}`;
  let db: Db;
  let server: Server;
  let base: string;
  const calls: StubCall[] = [];

  const request = async (
    path: string,
    init: RequestInit & { auth?: boolean; csrf?: string | null } = {},
  ): Promise<{ status: number; body: any; text: string }> => {
    const headers = new Headers(init.headers);
    if (init.auth !== false) headers.set('cookie', 'vela_tenant_session=test');
    if (init.body) headers.set('content-type', 'application/json');
    // 非 OIDC 写请求需要 CSRF；默认带上与 tenant 会话匹配的 token，可用 csrf: null 省略。
    if (init.auth !== false && init.csrf !== null) headers.set('x-csrf-token', init.csrf ?? 'x');
    const response = await fetch(`${base}${path}`, { ...init, headers });
    const text = await response.text();
    let body: any = undefined;
    if (text) {
      try {
        body = JSON.parse(text);
      } catch {
        body = undefined;
      }
    }
    return { status: response.status, body, text };
  };

  before(async () => {
    db = await openDb({ connectionString: DATABASE_URL!, schema });
    for (const table of ['scheduled_tasks', 'scheduled_runs', 'artifacts', 'skills', 'prompt_templates']) {
      const row = await db.one<{ n: number }>(`SELECT count(*)::int AS n FROM ${table}`);
      assert.equal(row?.n, 0, `${table} must be empty after migration`);
    }
    await seedIfEmpty(db);
    const app = createApp({
      db,
      velaBase: 'http://vela.test',
      fetchImpl: makeVelaStub(calls),
    });
    server = createServer((req, res) => {
      void app(req, res);
    });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    const { port } = server.address() as AddressInfo;
    base = `http://127.0.0.1:${port}`;
  });

  after(async () => {
    await new Promise<void>((resolve) => server.close(() => resolve()));
    await db.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
    await db.close();
  });

  test('healthz reports vela reachability', async () => {
    const { status, body } = await request('/healthz', { auth: false });
    assert.equal(status, 200);
    assert.equal(body.status, 'ok');
    assert.equal(body.vela.reachable, true);
  });

  test('seeded data is served', async () => {
    const templates = await request('/studio/scheduled/templates');
    assert.equal(templates.status, 200);
    assert.equal(templates.body.items.length, 0);

    const tasks = await request('/studio/scheduled/tasks');
    assert.equal(tasks.status, 200);
    assert.equal(tasks.body.items.length, 4);

    const skills = await request('/studio/skills');
    assert.equal(skills.body.total, 10);

    const promptTemplates = await request('/studio/templates');
    assert.equal(promptTemplates.body.items.length, 6);

    const artifacts = await request('/studio/artifacts');
    assert.equal(artifacts.status, 200);
    assert.equal(artifacts.body.items.length, 0);
  });

  test('writes require a tenant session', async () => {
    const anonymous = await request('/studio/scheduled/tasks', {
      method: 'POST',
      auth: false,
      body: JSON.stringify({ name: 'x', agentId: 'a-1', cron: '0 9 * * *', prompt: 'hi' }),
    });
    assert.equal(anonymous.status, 401);

    const authed = await request('/studio/scheduled/tasks', {
      method: 'POST',
      body: JSON.stringify({ name: 'x', agentId: 'a-1', cron: '0 9 * * *', prompt: 'hi' }),
    });
    assert.equal(authed.status, 201);
    await request(`/studio/scheduled/tasks/${authed.body.task.id}`, { method: 'DELETE' });
  });

  test('non-OIDC writes require a matching CSRF token', async () => {
    const body = JSON.stringify({ name: 'x', agentId: 'a-1', cron: '0 9 * * *', prompt: 'hi' });

    const missing = await request('/studio/scheduled/tasks', { method: 'POST', body, csrf: null });
    assert.equal(missing.status, 403);
    assert.match(missing.body.error, /csrf/i);

    const wrong = await request('/studio/scheduled/tasks', { method: 'POST', body, csrf: 'not-the-token' });
    assert.equal(wrong.status, 403);

    const ok = await request('/studio/scheduled/tasks', { method: 'POST', body, csrf: 'x' });
    assert.equal(ok.status, 201);
    await request(`/studio/scheduled/tasks/${ok.body.task.id}`, { method: 'DELETE' });

    // 读请求不需要 CSRF
    const read = await request('/studio/scheduled/tasks', { csrf: null });
    assert.equal(read.status, 200);
  });

  test('non-OIDC single-tenant lock rejects a different session tenant', async () => {
    const locked = createApp({
      db,
      velaBase: 'http://vela.test',
      tenantId: 'locked-tenant',
      fetchImpl: makeVelaStub(calls),
    });
    const lockedServer = createServer((req, res) => {
      void locked(req, res);
    });
    await new Promise<void>((resolve) => lockedServer.listen(0, '127.0.0.1', resolve));
    const PORT = (lockedServer.address() as AddressInfo).port;
    const response = await fetch(`http://127.0.0.1:${PORT}/studio/scheduled/tasks`, {
      method: 'POST',
      headers: {
        cookie: 'vela_tenant_session=test',
        'content-type': 'application/json',
        'x-csrf-token': 'x',
      },
      body: JSON.stringify({ name: 'x', agentId: 'a-1', cron: '0 9 * * *', prompt: 'hi' }),
    });
    assert.equal(response.status, 403);
    assert.match(((await response.json()) as { error?: string }).error ?? '', /tenant/i);
    lockedServer.closeAllConnections();
    await new Promise<void>((resolve) => lockedServer.close(() => resolve()));
  });

  test('rejects unknown fields and invalid cron', async () => {
    const unknown = await request('/studio/scheduled/tasks', {
      method: 'POST',
      body: JSON.stringify({ name: 'x', agentId: 'a-1', cron: '0 9 * * *', prompt: 'hi', nope: 1 }),
    });
    assert.equal(unknown.status, 400);
    assert.match(unknown.body.error, /unknown field/);

    const badCron = await request('/studio/scheduled/tasks', {
      method: 'POST',
      body: JSON.stringify({ name: 'x', agentId: 'a-1', cron: 'nope', prompt: 'hi' }),
    });
    assert.equal(badCron.status, 400);
    assert.equal(badCron.body.error, 'invalid cron');
  });

  test('scheduled task lifecycle: create, patch, run, runs, delete', async () => {
    const created = await request('/studio/scheduled/tasks', {
      method: 'POST',
      body: JSON.stringify({
        name: '日报',
        agentId: 'a-1',
        agentName: 'legacy',
        cron: '0 9 * * *',
        prompt: '生成日报',
      }),
    });
    assert.equal(created.status, 201);
    const task = created.body.task;
    assert.equal(task.cronLabel, '每天 09:00');
    assert.equal(task.status, 'success');
    assert.ok(task.nextRunAt);
    assert.match(task.aggregateId, /^scheduled-task-/);

    const paused = await request(`/studio/scheduled/tasks/${task.id}`, {
      method: 'PATCH',
      body: JSON.stringify({ status: 'paused' }),
    });
    assert.equal(paused.body.task.status, 'paused');
    assert.equal(paused.body.task.nextRunAt, null);

    const resumed = await request(`/studio/scheduled/tasks/${task.id}`, {
      method: 'PATCH',
      body: JSON.stringify({ status: 'active', cron: '30 8 * * 1' }),
    });
    assert.equal(resumed.body.task.cronLabel, '每周一 08:30');

    const run = await request(`/studio/scheduled/tasks/${task.id}/run`, { method: 'POST' });
    assert.equal(run.status, 202);
    assert.equal(run.body.run.status, 'queued');
    assert.equal(run.body.run.requestId, 'vela-req-1');
    assert.equal(run.body.request.id, 'vela-req-1');
    // 提交到 Vela 时带上了 aggregateId 与幂等 requestId
    const submit = calls.find((call) => call.method === 'POST' && call.path.includes('/requests'));
    assert.ok(submit?.body?.includes(task.aggregateId));

    const runs = await request(`/studio/scheduled/runs?taskId=${task.id}`);
    assert.equal(runs.body.items.length, 1);

    const detail = await request(`/studio/scheduled/tasks/${task.id}`);
    assert.equal(detail.body.task.id, task.id);
    assert.equal(detail.body.runs.length, 1);

    const deleted = await request(`/studio/scheduled/tasks/${task.id}`, { method: 'DELETE' });
    assert.equal(deleted.status, 204);
    const gone = await request(`/studio/scheduled/tasks/${task.id}`);
    assert.equal(gone.status, 404);
  });

  test('artifacts: upload intent + presigned PUT/list/detail/download/delete', async () => {
    const uploaded = await request(
      `/studio/artifacts?name=${encodeURIComponent('report.txt')}&mediaType=${encodeURIComponent('text/plain')}`,
      { method: 'POST', body: 'hello artifact' },
    );
    assert.equal(uploaded.status, 201);
    assert.equal(uploaded.body.artifact.state, 'uploaded');
    assert.equal(uploaded.body.artifact.name, 'report.txt');
    assert.equal(uploaded.body.artifact.mediaType, 'text/plain');
    assert.equal(uploaded.body.artifact.size, 14);
    const id = uploaded.body.artifact.id as string;

    // 控制面 create intent 用浏览器 cookie + CSRF；presigned PUT 不带任何凭据/CSRF。
    const intentCall = calls.find((call) => call.method === 'POST' && call.path === '/v1/artifacts');
    assert.ok(intentCall?.cookie?.includes('vela_tenant_session=test'));
    assert.equal(intentCall?.csrf, 'x');
    const putCall = calls.find((call) => call.method === 'PUT' && call.path.startsWith('/v1/artifacts/upload/'));
    assert.ok(putCall);
    assert.equal(putCall?.authorization, '');
    assert.equal(putCall?.cookie, '');
    assert.equal(putCall?.csrf, '');

    const list = await request('/studio/artifacts');
    assert.equal(list.status, 200);
    assert.ok(list.body.items.some((item: any) => item.id === id && item.state === 'uploaded'));

    const detail = await request(`/studio/artifacts/${id}`);
    assert.equal(detail.status, 200);
    assert.equal(detail.body.artifact.id, id);

    const download = await fetch(`${base}/studio/artifacts/${id}/download`, {
      headers: { cookie: 'vela_tenant_session=test' },
    });
    assert.equal(download.status, 200);
    assert.equal(await download.text(), 'hello artifact');
    assert.match(download.headers.get('content-disposition') ?? '', /report\.txt/);
    const downloadCall = calls.find(
      (call) => call.method === 'GET' && call.path.startsWith('/v1/artifacts/download/'),
    );
    assert.ok(downloadCall);
    assert.equal(downloadCall?.authorization, '');
    assert.equal(downloadCall?.cookie, '');
    assert.equal(downloadCall?.csrf, '');

    const removed = await request(`/studio/artifacts/${id}`, { method: 'DELETE' });
    assert.equal(removed.status, 204);
    const gone = await request(`/studio/artifacts/${id}`);
    assert.equal(gone.status, 404);

    // 旧的假同步端点已移除
    const sync = await request('/studio/artifacts/sync', { method: 'POST', body: '{}' });
    assert.equal(sync.status, 404);

    const empty = await request('/studio/artifacts', {
      method: 'POST',
      body: '',
    });
    assert.equal(empty.status, 400);
  });

  test('skills: local catalog pagination, filters, create, delete (no fake install/recommended)', async () => {
    const page1 = await request('/studio/skills?limit=4');
    assert.equal(page1.body.items.length, 4);
    assert.equal(page1.body.total, 10);
    assert.ok(page1.body.nextCursor);
    assert.equal('installs' in page1.body.items[0], false);
    assert.equal('featured' in page1.body.items[0], false);
    assert.equal('verified' in page1.body.items[0], false);

    const page2 = await request(`/studio/skills?limit=4&cursor=${page1.body.nextCursor}`);
    assert.equal(page2.body.items.length, 4);
    assert.notDeepEqual(
      page1.body.items.map((item: any) => item.id),
      page2.body.items.map((item: any) => item.id),
    );

    const mine = await request('/studio/skills?tab=mine');
    assert.ok(mine.body.items.every((item: any) => item.mine));

    const category = await request('/studio/skills?category=' + encodeURIComponent('数据分析'));
    assert.ok(category.body.items.every((item: any) => item.tags.includes('数据分析')));

    const search = await request('/studio/skills?q=sql');
    assert.ok(search.body.items.length >= 1);

    const created = await request('/studio/skills', {
      method: 'POST',
      body: JSON.stringify({ name: 'my-skill', description: 'desc', tags: ['数据分析'] }),
    });
    assert.equal(created.status, 201);
    assert.equal(created.body.skill.mine, true);

    const installed = await request(`/studio/skills/${created.body.skill.id}/install`, { method: 'POST' });
    assert.equal(installed.status, 404);
    const recommended = await request('/studio/skills/recommended');
    assert.equal(recommended.status, 404);

    const removed = await request(`/studio/skills/${created.body.skill.id}`, { method: 'DELETE' });
    assert.equal(removed.status, 204);

    const categories = await request('/studio/skills/categories');
    assert.ok(categories.body.items.includes('数据分析'));
    assert.ok(!categories.body.items.includes('所有场景'), 'UI filter labels are not persisted categories');
  });

  test('prompt templates: create, use, patch, delete', async () => {
    const created = await request('/studio/templates', {
      method: 'POST',
      body: JSON.stringify({ title: '新模板', summary: '摘要', category: '数据分析' }),
    });
    assert.equal(created.status, 201);
    assert.equal(created.body.template.mine, true);

    const used = await request(`/studio/templates/${created.body.template.id}/use`, { method: 'POST' });
    assert.equal(used.body.template.uses, 1);

    const favorited = await request(`/studio/templates/${created.body.template.id}`, {
      method: 'PATCH',
      body: JSON.stringify({ favorited: true }),
    });
    assert.equal(favorited.body.template.favorited, true);

    const mine = await request('/studio/templates?tab=favorited');
    assert.ok(mine.body.items.some((item: any) => item.id === created.body.template.id));

    const removed = await request(`/studio/templates/${created.body.template.id}`, { method: 'DELETE' });
    assert.equal(removed.status, 204);
  });

  test('unknown routes and methods', async () => {
    const notFound = await request('/studio/nope');
    assert.equal(notFound.status, 404);
    const notAllowed = await request('/studio/scheduled/templates', { method: 'POST' });
    assert.equal(notAllowed.status, 405);
  });

  test('vela proxy forwards JSON and SSE', async () => {
    const json = await request('/api/v1/agents');
    assert.equal(json.status, 200);
    assert.equal(json.body.agents[0].id, 'a-1');

    const sse = await request('/api/v1/requests/stream/events');
    assert.equal(sse.status, 200);
    assert.match(sse.text, /event: request/);
  });

  test('proxy enforces an upper bound on request bodies', async () => {
    const oversized = 'x'.repeat(1024 * 1024 + 1);
    const response = await request('/api/v1/agents', { method: 'POST', body: oversized });
    assert.equal(response.status, 413);
    assert.match(response.body.error, /too large/);
  });

  test('scheduler triggers due tasks once per minute', async () => {
    const created = await request('/studio/scheduled/tasks', {
      method: 'POST',
      body: JSON.stringify({ name: '每分钟', agentId: 'a-1', cron: '* * * * *', prompt: '跑一下' }),
    });
    const taskId = created.body.task.id;

    const fixedNow = new Date(2026, 0, 6, 9, 30, 10);
    // 没有服务端 key 时不假装成功：记为 skipped
    const noKey = startScheduler(
      db,
      { base: 'http://vela.test', fetchImpl: makeVelaStub(calls) },
      { now: () => fixedNow, intervalMs: 60_000 },
    );
    await noKey.tick();
    const skipped = await request(`/studio/scheduled/runs?taskId=${taskId}`);
    assert.equal(skipped.body.items[0].status, 'skipped');
    noKey.stop();

    // 配了服务端 key：提交到 Vela，并按分钟去重
    const scheduler = startScheduler(
      db,
      { base: 'http://vela.test', key: 'server-key', fetchImpl: makeVelaStub(calls) },
      { now: () => new Date(2026, 0, 6, 9, 31, 10), intervalMs: 60_000 },
    );

    await scheduler.tick();
    const runs1 = await request(`/studio/scheduled/runs?taskId=${taskId}`);
    assert.equal(runs1.body.items.length, 2);
    assert.equal(runs1.body.items[0].status, 'queued');
    assert.equal(runs1.body.items[0].requestId, 'vela-req-1');

    // 同一分钟再 tick 不应重复触发
    await scheduler.tick();
    const runs2 = await request(`/studio/scheduled/runs?taskId=${taskId}`);
    assert.equal(runs2.body.items.length, 2);

    scheduler.stop();
    await request(`/studio/scheduled/tasks/${taskId}`, { method: 'DELETE' });
  });

  test('scheduler dedupes concurrent ticks across replicas (unique minute)', async () => {
    const created = await request('/studio/scheduled/tasks', {
      method: 'POST',
      body: JSON.stringify({ name: '并发分钟', agentId: 'a-1', cron: '* * * * *', prompt: '跑一下' }),
    });
    const taskId = created.body.task.id;

    const fixed = new Date(Date.UTC(2026, 0, 6, 10, 15, 5));
    const options = { base: 'http://vela.test', key: 'server-key', fetchImpl: makeVelaStub(calls) };
    const first = startScheduler(db, options, { now: () => fixed, intervalMs: 60_000 });
    const second = startScheduler(db, options, { now: () => new Date(fixed.getTime()), intervalMs: 60_000 });
    await Promise.all([first.tick(), second.tick()]);
    first.stop();
    second.stop();

    const runs = await request(`/studio/scheduled/runs?taskId=${taskId}`);
    assert.equal(runs.body.items.length, 1, 'only one replica may claim the same scheduled minute');
    assert.equal(runs.body.items[0].status, 'queued');

    await request(`/studio/scheduled/tasks/${taskId}`, { method: 'DELETE' });
  });
});
