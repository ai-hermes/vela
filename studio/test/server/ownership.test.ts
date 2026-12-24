import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { createServer, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { after, before, describe, test } from 'node:test';
import { openDb, type Db } from '../../server/db.ts';
import { createApp } from '../../server/app.ts';
import { createOidc, type OidcOptions } from '../../server/oidc.ts';
import { claimAggregate, newAggregateId, ownsAggregate } from '../../server/ownership.ts';

const DATABASE_URL = process.env.STUDIO_TEST_DATABASE_URL ?? process.env.DATABASE_URL;

const options: OidcOptions = {
  issuer: 'https://identity.example.test/dex',
  clientId: 'studio',
  clientSecret: 'test-secret',
  publicUrl: 'https://studio.example.test',
  tenantId: 'test-tenant',
  allowedEmails: ['member@example.test'],
  allowedGroups: ['studio-users'],
};

const hash = (value: string) => createHash('sha256').update(value).digest('hex');

interface FakeRequest {
  id: string;
  agentId: string;
  aggregateId: string;
  status: string;
  promptPreview: string;
  prompt?: string;
  answer?: { text: string };
}

/** 内存 Vela 控制面打桩：记录归属并按 aggregateId 响应。 */
function makeVelaStub(requests: FakeRequest[]) {
  let seq = 0;
  const records: { method: string; path: string; authorization: string; cookie: string; body?: string }[] = [];
  const calls = records;
  const fetchImpl = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = new URL(typeof input === 'string' ? input : input instanceof URL ? input.href : input.url);
    const method = (init?.method ?? 'GET').toUpperCase();
    const headers = new Headers(init?.headers);
    calls.push({
      method,
      path: url.pathname + url.search,
      authorization: headers.get('authorization') ?? '',
      cookie: headers.get('cookie') ?? '',
      body: init?.body ? String(init.body) : undefined,
    });
    const json = (status: number, body: unknown) =>
      new Response(JSON.stringify(body), { status, headers: { 'content-type': 'application/json' } });

    if (url.pathname === '/v1/agents' && method === 'GET') {
      return json(200, { agents: [{ id: 'agent-a', tenantId: 'test-tenant', name: 'Agent A', enabled: true, isDefault: true }] });
    }

    if (/^\/v1\/agents\/[^/]+\/requests$/.test(url.pathname) && method === 'POST') {
      const body = JSON.parse((init?.body ? String(init.body) : '{}')) as { prompt: string; aggregateId?: string; requestId?: string };
      const id = `vela-req-${(seq += 1)}`;
      const aggregateId = body.aggregateId ?? 'default';
      const record: FakeRequest = {
        id,
        agentId: 'agent-a',
        aggregateId,
        status: 'queued',
        promptPreview: body.prompt.slice(0, 20),
        prompt: body.prompt,
      };
      requests.push(record);
      return json(202, { request: record, created: true });
    }

    if (url.pathname === '/v1/requests' && method === 'GET') {
      const aggregateId = url.searchParams.get('aggregateId');
      const items = aggregateId ? requests.filter((r) => r.aggregateId === aggregateId) : [...requests];
      return json(200, { items, nextCursor: null });
    }

    const detail = /^\/v1\/requests\/([^/]+)$/.exec(url.pathname);
    if (detail && method === 'GET') {
      const found = requests.find((r) => r.id === decodeURIComponent(detail[1]));
      if (!found) return json(404, { error: 'request not found' });
      return json(200, { request: found });
    }

    const events = /^\/v1\/requests\/([^/]+)\/events$/.exec(url.pathname);
    if (events && method === 'GET') {
      return new Response('event: request\ndata: {"status":"queued"}\n\n', {
        status: 200,
        headers: { 'content-type': 'text/event-stream' },
      });
    }

    const sub = /^\/v1\/requests\/([^/]+)\/(cancel|input|tools|capabilities)$/.exec(url.pathname);
    if (sub && (method === 'POST' || method === 'GET')) {
      const found = requests.find((r) => r.id === decodeURIComponent(sub[1]));
      if (!found) return json(404, { error: 'request not found' });
      if (sub[2] === 'capabilities') {
        return json(200, { capabilities: { protocolVersion: '2', features: { approvals: 'live+decisions', toolCallHistory: true } } });
      }
      if (sub[2] === 'tools') {
        return json(200, {
          tools: [{ callId: 'call-1', name: 'bash', status: 'done', isError: false }],
          nextCursor: null,
        });
      }
      return json(200, { ok: true });
    }

    return json(404, { error: 'not found' });
  }) as typeof fetch;

  return { fetchImpl, calls, requests };
}

describe('OIDC multi-user isolation', { skip: DATABASE_URL ? false : '需要 STUDIO_TEST_DATABASE_URL' }, () => {
  const schema = `studio_ownership_test_${Date.now().toString(36)}`;
  let db: Db;
  let server: Server;
  let base: string;
  const fakeRequests: FakeRequest[] = [];
  let calls: ReturnType<typeof makeVelaStub>['calls'];

  const insertSession = (token: string, subject: string, csrf: string) =>
    db.query(
      `INSERT INTO oidc_sessions(token_hash,subject,issuer,display_name,email,tenant_id,csrf_token,expires_at)
       VALUES($1,$2,$3,$4,$5,$6,$7,now()+interval '1 hour')`,
      [hash(token), subject, options.issuer, subject, `${subject}@example.test`, 'test-tenant', csrf],
    );

  const request = async (
    path: string,
    init: RequestInit & { token?: string; csrf?: string | null } = {},
  ): Promise<{ status: number; body: any; headers: Headers }> => {
    const headers = new Headers(init.headers);
    if (init.token) headers.set('cookie', `studio_session=${init.token}`);
    if (init.csrf !== null && init.csrf !== undefined) headers.set('x-csrf-token', init.csrf);
    if (init.body !== undefined && init.body !== null) headers.set('content-type', 'application/json');
    const response = await fetch(`${base}${path}`, { ...init, headers, redirect: 'manual' });
    const text = await response.text();
    let body: any = undefined;
    if (text) {
      try {
        body = JSON.parse(text);
      } catch {
        body = undefined;
      }
    }
    return { status: response.status, body, headers: response.headers };
  };

  before(async () => {
    db = await openDb({ connectionString: DATABASE_URL!, schema });
    const oidc = createOidc(db, options);
    const stub = makeVelaStub(fakeRequests);
    calls = stub.calls;
    const app = createApp({
      db,
      oidc,
      velaBase: 'http://vela.test',
      velaKey: 'server-only-tenant-key',
      fetchImpl: stub.fetchImpl,
    });
    server = createServer((req, res) => void app(req, res));
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

    await insertSession('token-user-1', 'user-1', 'csrf-1');
    await insertSession('token-user-2', 'user-2', 'csrf-2');
  });

  after(async () => {
    await new Promise<void>((resolve) => server.close(() => resolve()));
    await db.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
    await db.close();
  });

  test('OIDC mode never proxies arbitrary /api/v1/* as an open passthrough', async () => {
    const unknown = await request('/api/v1/admin/v1/tenants', { token: 'token-user-1' });
    assert.equal(unknown.status, 404);
    assert.equal(fakeRequests.length, 0);
  });

  test('BFF calls Vela with the server tenant key and never forwards the user cookie', async () => {
    const created = await request('/api/v1/agents/agent-a/requests', {
      method: 'POST',
      token: 'token-user-1',
      csrf: 'csrf-1',
      body: JSON.stringify({ prompt: 'key check' }),
    });
    assert.equal(created.status, 202);
    const submit = calls.find((call) => call.method === 'POST' && call.path.includes('/requests'));
    assert.ok(submit);
    assert.equal(submit.authorization, 'Bearer server-only-tenant-key');
    assert.equal(submit.cookie, '');
  });

  test('user-1 starts a conversation: BFF generates and records an owned aggregateId', async () => {
    const created = await request('/api/v1/agents/agent-a/requests', {
      method: 'POST',
      token: 'token-user-1',
      csrf: 'csrf-1',
      body: JSON.stringify({ prompt: 'hello from user-1' }),
    });
    assert.equal(created.status, 202);
    assert.ok(created.body.request.aggregateId);
    assert.notEqual(created.body.request.aggregateId, 'default');
    assert.equal(created.body.created, true);
    assert.ok(await ownsAggregate(db, 'user-1', created.body.request.aggregateId));
    assert.equal(await ownsAggregate(db, 'user-2', created.body.request.aggregateId), false);
  });

  test('user-1 can continue their own conversation', async () => {
    const aggregateId = fakeRequests[0].aggregateId;
    const created = await request('/api/v1/agents/agent-a/requests', {
      method: 'POST',
      token: 'token-user-1',
      csrf: 'csrf-1',
      body: JSON.stringify({ prompt: 'second turn', aggregateId }),
    });
    assert.equal(created.status, 202);
    assert.equal(created.body.request.aggregateId, aggregateId);
  });

  test('user-2 cannot submit into user-1 aggregate (unowned or cross-user)', async () => {
    const aggregateId = fakeRequests[0].aggregateId;
    const rejected = await request('/api/v1/agents/agent-a/requests', {
      method: 'POST',
      token: 'token-user-2',
      csrf: 'csrf-2',
      body: JSON.stringify({ prompt: 'inject', aggregateId }),
    });
    assert.equal(rejected.status, 404);
  });

  test('unowned aggregateId cannot be claimed by an OIDC user', async () => {
    const rejected = await request('/api/v1/agents/agent-a/requests', {
      method: 'POST',
      token: 'token-user-2',
      csrf: 'csrf-2',
      body: JSON.stringify({ prompt: 'claim legacy', aggregateId: 'legacy-chat-1' }),
    });
    assert.equal(rejected.status, 404);
  });

  test('users only list their own conversations', async () => {
    // user-1 拥有 fakeRequests[0/1] 的 aggregateId；给 user-2 造一条自己的会话。
    const user2 = await request('/api/v1/agents/agent-a/requests', {
      method: 'POST',
      token: 'token-user-2',
      csrf: 'csrf-2',
      body: JSON.stringify({ prompt: 'hello from user-2' }),
    });
    assert.equal(user2.status, 202);

    const list1 = await request('/api/v1/requests', { token: 'token-user-1' });
    assert.equal(list1.status, 200);
    const agg1 = list1.body.items.map((item: FakeRequest) => item.aggregateId);
    assert.ok(agg1.includes(fakeRequests[0].aggregateId));
    assert.ok(!agg1.includes(user2.body.request.aggregateId));

    const list2 = await request('/api/v1/requests', { token: 'token-user-2' });
    assert.equal(list2.status, 200);
    const agg2 = list2.body.items.map((item: FakeRequest) => item.aggregateId);
    assert.ok(agg2.includes(user2.body.request.aggregateId));
    assert.ok(!agg2.includes(fakeRequests[0].aggregateId));
  });

  test('cross-user request detail, events, cancel, input and tools are all 404', async () => {
    const requestId = fakeRequests[0].id; // user-1 的请求

    const detail = await request(`/api/v1/requests/${requestId}`, { token: 'token-user-2' });
    assert.equal(detail.status, 404);

    const events = await request(`/api/v1/requests/${requestId}/events`, { token: 'token-user-2' });
    assert.equal(events.status, 404);

    const cancel = await request(`/api/v1/requests/${requestId}/cancel`, {
      method: 'POST',
      token: 'token-user-2',
      csrf: 'csrf-2',
      body: '{}',
    });
    assert.equal(cancel.status, 404);

    const input = await request(`/api/v1/requests/${requestId}/input`, {
      method: 'POST',
      token: 'token-user-2',
      csrf: 'csrf-2',
      body: JSON.stringify({ idempotencyKey: 'k', kind: 'message', payload: { text: 'x' } }),
    });
    assert.equal(input.status, 404);

    const tools = await request(`/api/v1/requests/${requestId}/tools`, { token: 'token-user-2' });
    assert.equal(tools.status, 404);

    const capabilities = await request(`/api/v1/requests/${requestId}/capabilities`, {
      token: 'token-user-2',
    });
    assert.equal(capabilities.status, 404);
  });

  test('owners can read and cancel their own requests', async () => {
    const requestId = fakeRequests[0].id;
    const detail = await request(`/api/v1/requests/${requestId}`, { token: 'token-user-1' });
    assert.equal(detail.status, 200);
    assert.equal(detail.body.request.id, requestId);

    const cancel = await request(`/api/v1/requests/${requestId}/cancel`, {
      method: 'POST',
      token: 'token-user-1',
      csrf: 'csrf-1',
      body: JSON.stringify({ reason: '用户停止' }),
    });
    assert.equal(cancel.status, 200);
    const cancelCall = calls.find(
      (call) => call.method === 'POST' && call.path.endsWith('/cancel'),
    );
    assert.equal(cancelCall?.authorization, 'Bearer server-only-tenant-key');
    assert.equal(cancelCall?.cookie, '');
    assert.deepEqual(JSON.parse(cancelCall?.body ?? '{}'), { reason: '用户停止' });

    const capabilities = await request(`/api/v1/requests/${requestId}/capabilities`, {
      token: 'token-user-1',
    });
    assert.equal(capabilities.status, 200);
    assert.equal(capabilities.body.capabilities.features.approvals, 'live+decisions');
    const capabilitiesCall = calls.find(
      (call) => call.method === 'GET' && call.path.endsWith('/capabilities'),
    );
    assert.equal(capabilitiesCall?.authorization, 'Bearer server-only-tenant-key');

    const tools = await request(`/api/v1/requests/${requestId}/tools`, { token: 'token-user-1' });
    assert.equal(tools.status, 200);
    assert.equal(tools.body.tools[0].name, 'bash');
    const toolsCall = calls.find(
      (call) => call.method === 'GET' && call.path.includes(`/v1/requests/${requestId}/tools`),
    );
    assert.equal(toolsCall?.authorization, 'Bearer server-only-tenant-key');
    assert.equal(toolsCall?.cookie, '');
  });

  test('OIDC scheduled runs list is scoped to the task owner', async () => {
    const createTask = async (token: string, csrf: string, name: string) => {
      const created = await request('/api/studio/scheduled/tasks', {
        method: 'POST',
        token,
        csrf,
        body: JSON.stringify({ name, agentId: 'agent-a', cron: '0 9 * * *', prompt: 'run it' }),
      });
      assert.equal(created.status, 201);
      const taskId = created.body.task.id as string;
      const run = await request(`/api/studio/scheduled/tasks/${taskId}/run`, {
        method: 'POST',
        token,
        csrf,
      });
      assert.equal(run.status, 202);
      return taskId;
    };

    const user1Task = await createTask('token-user-1', 'csrf-1', 'user1 scheduled');
    const user2Task = await createTask('token-user-2', 'csrf-2', 'user2 scheduled');

    const list1 = await request('/api/studio/scheduled/runs', { token: 'token-user-1' });
    assert.equal(list1.status, 200);
    assert.ok(list1.body.items.some((item: any) => item.taskId === user1Task));
    assert.ok(!list1.body.items.some((item: any) => item.taskId === user2Task));

    const list2 = await request('/api/studio/scheduled/runs', { token: 'token-user-2' });
    assert.equal(list2.status, 200);
    assert.ok(list2.body.items.some((item: any) => item.taskId === user2Task));
    assert.ok(!list2.body.items.some((item: any) => item.taskId === user1Task));

    const filtered = await request(`/api/studio/scheduled/runs?taskId=${user1Task}`, {
      token: 'token-user-2',
    });
    assert.equal(filtered.status, 200);
    assert.deepEqual(filtered.body.items, []);
  });

  test('local skills/templates are scoped per user and shared catalog is read-only', async () => {
    await db.query(
      `INSERT INTO skills (id, name, description, tags, icon, owner_subject)
       VALUES ('sk-shared', 'shared-skill', 'shared description', '["数据分析"]'::jsonb, 'sparkles', NULL)`,
    );
    await db.query(
      `INSERT INTO prompt_templates (id, title, summary, category, owner_subject)
       VALUES ('tpl-shared', 'shared template', 'prompt text', '数据分析', NULL)`,
    );

    const createdSkill = await request('/api/studio/skills', {
      method: 'POST',
      token: 'token-user-1',
      csrf: 'csrf-1',
      body: JSON.stringify({ name: 'user1-skill', description: 'mine', tags: ['数据分析'] }),
    });
    assert.equal(createdSkill.status, 201);
    const skillId = createdSkill.body.skill.id as string;

    const list2 = await request('/api/studio/skills', { token: 'token-user-2' });
    assert.equal(list2.status, 200);
    assert.ok(list2.body.items.some((item: any) => item.id === 'sk-shared'));
    assert.ok(!list2.body.items.some((item: any) => item.id === skillId));
    assert.equal((await request(`/api/studio/skills/${skillId}`, { token: 'token-user-2' })).status, 404);
    assert.equal(
      (await request(`/api/studio/skills/${skillId}`, {
        method: 'DELETE',
        token: 'token-user-2',
        csrf: 'csrf-2',
      })).status,
      404,
    );
    assert.equal(
      (await request('/api/studio/skills/sk-shared', {
        method: 'PATCH',
        token: 'token-user-1',
        csrf: 'csrf-1',
        body: JSON.stringify({ name: 'hijack' }),
      })).status,
      403,
    );
    assert.equal(
      (await request(`/api/studio/skills/${skillId}`, {
        method: 'DELETE',
        token: 'token-user-1',
        csrf: 'csrf-1',
      })).status,
      204,
    );

    const createdTemplate = await request('/api/studio/templates', {
      method: 'POST',
      token: 'token-user-1',
      csrf: 'csrf-1',
      body: JSON.stringify({ title: 'user1-template', summary: 'mine', category: '数据分析' }),
    });
    assert.equal(createdTemplate.status, 201);
    const templateId = createdTemplate.body.template.id as string;
    const listTemplates2 = await request('/api/studio/templates', { token: 'token-user-2' });
    assert.ok(listTemplates2.body.items.some((item: any) => item.id === 'tpl-shared'));
    assert.ok(!listTemplates2.body.items.some((item: any) => item.id === templateId));
    assert.equal(
      (await request(`/api/studio/templates/${templateId}`, { token: 'token-user-2' })).status,
      404,
    );
    assert.equal(
      (await request('/api/studio/templates/tpl-shared', {
        method: 'PATCH',
        token: 'token-user-1',
        csrf: 'csrf-1',
        body: JSON.stringify({ favorited: true }),
      })).status,
      403,
    );
    assert.equal(
      (await request(`/api/studio/templates/${templateId}`, {
        method: 'DELETE',
        token: 'token-user-1',
        csrf: 'csrf-1',
      })).status,
      204,
    );
  });

  test('ownership claim is idempotent and never overwrites another owner', async () => {
    const id = `claim-${newAggregateId()}`;
    assert.equal(await claimAggregate(db, 'user-1', { aggregateId: id }), true);
    assert.equal(await claimAggregate(db, 'user-1', { aggregateId: id }), true);
    assert.equal(await claimAggregate(db, 'user-2', { aggregateId: id }), false);
    const row = await db.one<{ owner_subject: string }>(
      'SELECT owner_subject FROM aggregate_ownership WHERE aggregate_id = $1',
      [id],
    );
    assert.equal(row?.owner_subject, 'user-1');
  });

  test('scheduled task runs list is isolated and visible to the task owner', async () => {
    const before1 = await request('/studio/scheduled/runs', { token: 'token-user-1' });
    const before2 = await request('/studio/scheduled/runs', { token: 'token-user-2' });
    assert.equal(before1.status, 200);
    assert.equal(before2.status, 200);
    const baseline1 = before1.body.items.length as number;
    const baseline2 = before2.body.items.length as number;
    const created = await request('/studio/scheduled/tasks', {
      method: 'POST',
      token: 'token-user-1',
      csrf: 'csrf-1',
      body: JSON.stringify({ name: 'owner-task', agentId: 'agent-a', cron: '0 9 * * *', prompt: 'daily' }),
    });
    assert.equal(created.status, 201);
    const task = created.body.task;
    assert.match(task.aggregateId, /^scheduled-task-/);
    // 默认生成的 aggregate 已原子登记归属，task owner 才能看到自己的运行结果。
    assert.equal(await ownsAggregate(db, 'user-1', task.aggregateId), true);
    assert.equal(await ownsAggregate(db, 'user-2', task.aggregateId), false);

    const run = await request(`/studio/scheduled/tasks/${task.id}/run`, {
      method: 'POST',
      token: 'token-user-1',
      csrf: 'csrf-1',
    });
    assert.equal(run.status, 202);

    // 走 OIDC 分页 SQL（JOIN scheduled_tasks）的回归：曾因 $owner 命名占位符而 500。
    const byTask = await request(`/studio/scheduled/runs?taskId=${task.id}`, { token: 'token-user-1' });
    assert.equal(byTask.status, 200);
    assert.equal(byTask.body.items.length, 1);
    assert.equal(byTask.body.items[0].taskId, task.id);

    const all1 = await request('/studio/scheduled/runs', { token: 'token-user-1' });
    assert.equal(all1.status, 200);
    assert.equal(all1.body.items.length, baseline1 + 1);
    assert.ok(all1.body.items.some((item: any) => item.taskId === task.id));

    const all2 = await request('/studio/scheduled/runs', { token: 'token-user-2' });
    assert.equal(all2.status, 200);
    assert.equal(all2.body.items.length, baseline2);
    assert.ok(!all2.body.items.some((item: any) => item.taskId === task.id));

    // 跨用户看不到任务本身，运行记录自然不可见。
    const crossTask = await request(`/studio/scheduled/tasks/${task.id}`, { token: 'token-user-2' });
    assert.equal(crossTask.status, 404);
  });

  test('scheduled task create/patch rejects cross-user and unowned aggregateId', async () => {
    const user1Aggregate = newAggregateId();
    const user2Aggregate = newAggregateId();
    assert.equal(await claimAggregate(db, 'user-1', { aggregateId: user1Aggregate }), true);
    assert.equal(await claimAggregate(db, 'user-2', { aggregateId: user2Aggregate }), true);

    // user-2 不能把任务指向 user-1 的会话（404，不泄漏存在性）。
    const cross = await request('/studio/scheduled/tasks', {
      method: 'POST',
      token: 'token-user-2',
      csrf: 'csrf-2',
      body: JSON.stringify({ name: 'steal', agentId: 'agent-a', cron: '0 9 * * *', prompt: 'x', aggregateId: user1Aggregate }),
    });
    assert.equal(cross.status, 404);

    // 未归属的 aggregateId 同样不能被认领。
    const unowned = await request('/studio/scheduled/tasks', {
      method: 'POST',
      token: 'token-user-2',
      csrf: 'csrf-2',
      body: JSON.stringify({ name: 'steal2', agentId: 'agent-a', cron: '0 9 * * *', prompt: 'x', aggregateId: 'unowned-agg' }),
    });
    assert.equal(unowned.status, 404);

    // user-1 创建指向自己会话的任务。
    const created = await request('/studio/scheduled/tasks', {
      method: 'POST',
      token: 'token-user-1',
      csrf: 'csrf-1',
      body: JSON.stringify({ name: 'mine', agentId: 'agent-a', cron: '0 9 * * *', prompt: 'x', aggregateId: user1Aggregate }),
    });
    assert.equal(created.status, 201);

    // owner 也不得把任务改指向 user-2 的会话。
    const patched = await request(`/studio/scheduled/tasks/${created.body.task.id}`, {
      method: 'PATCH',
      token: 'token-user-1',
      csrf: 'csrf-1',
      body: JSON.stringify({ aggregateId: user2Aggregate }),
    });
    assert.equal(patched.status, 404);

    // user-2 无法 PATCH user-1 的任务。
    const crossPatch = await request(`/studio/scheduled/tasks/${created.body.task.id}`, {
      method: 'PATCH',
      token: 'token-user-2',
      csrf: 'csrf-2',
      body: JSON.stringify({ status: 'paused' }),
    });
    assert.equal(crossPatch.status, 404);
  });
});