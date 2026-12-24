import assert from 'node:assert/strict';
import { createServer, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { after, before, describe, test } from 'node:test';
import { createApp } from '../../server/app.ts';
import { openDb, type Db } from '../../server/db.ts';
import { mapVelaRequestToRun, reconcileRunStatuses } from '../../server/runs.ts';
import { startScheduler } from '../../server/scheduler.ts';

const DATABASE_URL = process.env.STUDIO_TEST_DATABASE_URL ?? process.env.DATABASE_URL;

test('mapVelaRequestToRun maps terminal statuses and summaries', () => {
  assert.deepEqual(mapVelaRequestToRun({ status: 'queued' }), null);
  assert.deepEqual(mapVelaRequestToRun({ status: 'admitted', waiting: true } as never), null);

  const completed = mapVelaRequestToRun({
    status: 'completed',
    answer: { text: '  最终答案\n第二行  ' },
  });
  assert.equal(completed?.status, 'success');
  assert.match(completed?.summary ?? '', /最终答案 第二行/);

  const noAnswer = mapVelaRequestToRun({ status: 'completed' });
  assert.equal(noAnswer?.status, 'success');
  assert.match(noAnswer?.summary ?? '', /无文本回答/);

  const failed = mapVelaRequestToRun({
    status: 'failed',
    failure: { kind: 'unanswered', reason: 'aborted' },
    lastError: 'cancelled by user',
  });
  assert.equal(failed?.status, 'failed');
  assert.match(failed?.summary ?? '', /unanswered/);
  assert.match(failed?.summary ?? '', /aborted/);
  assert.match(failed?.summary ?? '', /cancelled by user/);
});

describe('scheduled run status reconciliation', { skip: DATABASE_URL ? false : '需要 STUDIO_TEST_DATABASE_URL' }, () => {
  const schema = `studio_runs_sync_${Date.now().toString(36)}`;
  let db: Db;

  before(async () => {
    db = await openDb({ connectionString: DATABASE_URL!, schema });
  });

  after(async () => {
    await db.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
    await db.close();
  });

  const insertTask = async (id: string, over: { status?: string; cron?: string } = {}) => {
    await db.query(
      `INSERT INTO scheduled_tasks (id, name, agent_id, cron, prompt, aggregate_id, status)
       VALUES ($1, $2, 'a-1', $3, 'run it', $4, $5)`,
      [id, `task-${id}`, over.cron ?? '0 9 * * *', `scheduled-${id}`, over.status ?? 'paused'],
    );
  };

  const insertRun = async (
    id: string,
    taskId: string,
    over: { status?: string; requestId?: string | null; summary?: string; startedAt?: string } = {},
  ) => {
    await db.query(
      `INSERT INTO scheduled_runs (id, task_id, task_name, started_at, status, summary, request_id)
       VALUES ($1, $2, $3, $4, $5, $6, $7)`,
      [
        id,
        taskId,
        `task-${taskId}`,
        over.startedAt ?? new Date().toISOString(),
        over.status ?? 'queued',
        over.summary ?? 'submitted',
        over.requestId ?? null,
      ],
    );
  };

  const json = (status: number, body: unknown) =>
    new Response(JSON.stringify(body), { status, headers: { 'content-type': 'application/json' } });

  test('reconcileRunStatuses writes terminal states and ignores errors/404 without overwriting terminals', async () => {
    await insertTask('t-success');
    await insertTask('t-fail');
    await insertTask('t-missing');
    await insertTask('t-pending');
    await insertTask('t-terminal');

    await insertRun('run-success', 't-success', { requestId: 'req-success' });
    await insertRun('run-fail', 't-fail', { requestId: 'req-fail' });
    await insertRun('run-missing', 't-missing', { requestId: 'req-missing' });
    await insertRun('run-pending', 't-pending', { requestId: 'req-pending' });
    await insertRun('run-terminal', 't-terminal', {
      status: 'success',
      requestId: 'req-terminal',
      summary: 'already done',
    });

    const called: string[] = [];
    const fetchImpl = (async (input: RequestInfo | URL) => {
      const url = new URL(typeof input === 'string' ? input : input instanceof URL ? input.href : input.url);
      called.push(url.pathname);
      if (url.pathname === '/v1/requests/req-success') {
        return json(200, { request: { id: 'req-success', status: 'completed', answer: { text: '最终答案：42' } } });
      }
      if (url.pathname === '/v1/requests/req-fail') {
        return json(200, {
          request: {
            id: 'req-fail',
            status: 'failed',
            failure: { kind: 'unanswered', reason: 'aborted' },
            lastError: 'cancelled',
          },
        });
      }
      if (url.pathname === '/v1/requests/req-pending') {
        return json(200, { request: { id: 'req-pending', status: 'admitted', waiting: true } });
      }
      return json(404, { error: 'request not found' });
    }) as typeof fetch;

    const vela = { base: 'http://vela.test', key: 'server-key', fetchImpl };
    const first = await reconcileRunStatuses(vela, db, { limit: 20 });
    assert.equal(first.checked, 4);
    assert.equal(first.updated, 3);
    assert.equal(called.includes('/v1/requests/req-terminal'), false, 'terminal runs must not be polled');

    const rows = await db.query<{ id: string; status: string; summary: string; finished_at: Date | string | null }>(
      `SELECT id, status, summary, finished_at FROM scheduled_runs ORDER BY id`,
    );
    const byId = new Map(rows.map((row) => [row.id, row]));
    assert.equal(byId.get('run-success')?.status, 'success');
    assert.match(byId.get('run-success')?.summary ?? '', /最终答案：42/);
    assert.ok(byId.get('run-success')?.finished_at);
    assert.equal(byId.get('run-fail')?.status, 'failed');
    assert.match(byId.get('run-fail')?.summary ?? '', /unanswered/);
    assert.match(byId.get('run-fail')?.summary ?? '', /aborted/);
    assert.equal(byId.get('run-missing')?.status, 'failed');
    assert.match(byId.get('run-missing')?.summary ?? '', /404/);
    assert.ok(byId.get('run-missing')?.finished_at);
    assert.equal(byId.get('run-pending')?.status, 'queued');
    assert.equal(byId.get('run-terminal')?.status, 'success');
    assert.equal(byId.get('run-terminal')?.summary, 'already done');

    const tasks = await db.query<{ id: string; last_run_status: string | null }>(
      `SELECT id, last_run_status FROM scheduled_tasks WHERE id IN ('t-success','t-fail','t-missing','t-pending')`,
    );
    const taskStatus = new Map(tasks.map((row) => [row.id, row.last_run_status]));
    assert.equal(taskStatus.get('t-success'), 'success');
    assert.equal(taskStatus.get('t-fail'), 'failed');
    assert.equal(taskStatus.get('t-missing'), 'failed');
    assert.equal(taskStatus.get('t-pending'), null);

    const successCallsBefore = called.filter((path) => path === '/v1/requests/req-success').length;
    const second = await reconcileRunStatuses(vela, db, { limit: 20 });
    assert.equal(second.checked, 1);
    assert.equal(second.updated, 0);
    assert.equal(
      called.filter((path) => path === '/v1/requests/req-success').length,
      successCallsBefore,
      'terminal runs are not fetched again',
    );
  });

  test('reconcile rotates past old waiting runs and processes new queued runs', async () => {
    await insertTask('t-starvation');
    await insertRun('run-old-wait', 't-starvation', {
      requestId: 'req-old-wait',
      startedAt: '2026-01-01T00:00:00.000Z',
    });
    await insertRun('run-new', 't-starvation', {
      requestId: 'req-new',
      startedAt: '2026-01-02T00:00:00.000Z',
    });

    const called: string[] = [];
    const fetchImpl = (async (input: RequestInfo | URL) => {
      const url = new URL(typeof input === 'string' ? input : input instanceof URL ? input.href : input.url);
      called.push(url.pathname);
      if (url.pathname === '/v1/requests/req-old-wait') {
        return json(200, { request: { id: 'req-old-wait', status: 'admitted', waiting: true } });
      }
      if (url.pathname === '/v1/requests/req-new') {
        return json(200, { request: { id: 'req-new', status: 'completed', answer: { text: 'fresh' } } });
      }
      return json(404, { error: 'request not found' });
    }) as typeof fetch;

    const vela = { base: 'http://vela.test', key: 'server-key', fetchImpl };
    const first = await reconcileRunStatuses(vela, db, { limit: 1, taskId: 't-starvation' });
    assert.equal(first.checked, 1);
    assert.equal(first.updated, 0);
    assert.deepEqual(called, ['/v1/requests/req-old-wait']);

    const second = await reconcileRunStatuses(vela, db, { limit: 1, taskId: 't-starvation' });
    assert.equal(second.checked, 1);
    assert.equal(second.updated, 1);
    assert.deepEqual(called.slice(1), ['/v1/requests/req-new']);

    const old = await db.one<{ status: string; reconciled_at: Date | string | null }>(
      `SELECT status, reconciled_at FROM scheduled_runs WHERE id = 'run-old-wait'`,
    );
    assert.equal(old?.status, 'queued');
    assert.ok(old?.reconciled_at, 'non-terminal attempt must advance reconciled_at');
    const fresh = await db.one<{ status: string }>(
      `SELECT status FROM scheduled_runs WHERE id = 'run-new'`,
    );
    assert.equal(fresh?.status, 'success');
  });

  test('reconcile marks an old upstream 404 failed and then rotates to new runs', async () => {
    await insertTask('t-404-starvation');
    await insertRun('run-old-404', 't-404-starvation', {
      requestId: 'req-old-404',
      startedAt: '2026-01-03T00:00:00.000Z',
    });
    await insertRun('run-after-404', 't-404-starvation', {
      requestId: 'req-after-404',
      startedAt: '2026-01-04T00:00:00.000Z',
    });

    const called: string[] = [];
    const fetchImpl = (async (input: RequestInfo | URL) => {
      const url = new URL(typeof input === 'string' ? input : input instanceof URL ? input.href : input.url);
      called.push(url.pathname);
      if (url.pathname === '/v1/requests/req-old-404') {
        return json(404, { error: 'request not found' });
      }
      if (url.pathname === '/v1/requests/req-after-404') {
        return json(200, { request: { id: 'req-after-404', status: 'completed', answer: { text: 'ok' } } });
      }
      return json(404, { error: 'request not found' });
    }) as typeof fetch;

    const vela = { base: 'http://vela.test', key: 'server-key', fetchImpl };
    const first = await reconcileRunStatuses(vela, db, { limit: 1, taskId: 't-404-starvation' });
    assert.equal(first.checked, 1);
    assert.equal(first.updated, 1);
    assert.deepEqual(called, ['/v1/requests/req-old-404']);
    const old = await db.one<{ status: string; summary: string; finished_at: Date | string | null }>(
      `SELECT status, summary, finished_at FROM scheduled_runs WHERE id = 'run-old-404'`,
    );
    assert.equal(old?.status, 'failed');
    assert.match(old?.summary ?? '', /404/);
    assert.ok(old?.finished_at);

    const second = await reconcileRunStatuses(vela, db, { limit: 1, taskId: 't-404-starvation' });
    assert.equal(second.checked, 1);
    assert.equal(second.updated, 1);
    assert.deepEqual(called.slice(1), ['/v1/requests/req-after-404']);
    const fresh = await db.one<{ status: string }>(
      `SELECT status FROM scheduled_runs WHERE id = 'run-after-404'`,
    );
    assert.equal(fresh?.status, 'success');
  });

  test('reconcile rotates fairly among old waiting runs with a bounded batch', async () => {
    await insertTask('t-rotate');
    await insertRun('run-rot-1', 't-rotate', { requestId: 'req-rot-1', startedAt: '2026-01-05T00:00:00.000Z' });
    await insertRun('run-rot-2', 't-rotate', { requestId: 'req-rot-2', startedAt: '2026-01-05T00:01:00.000Z' });
    await insertRun('run-rot-3', 't-rotate', { requestId: 'req-rot-3', startedAt: '2026-01-05T00:02:00.000Z' });

    const called: string[] = [];
    const fetchImpl = (async (input: RequestInfo | URL) => {
      const url = new URL(typeof input === 'string' ? input : input instanceof URL ? input.href : input.url);
      called.push(url.pathname);
      return json(200, { request: { id: url.pathname.split('/').pop(), status: 'admitted', waiting: true } });
    }) as typeof fetch;

    const vela = { base: 'http://vela.test', key: 'server-key', fetchImpl };
    for (let i = 0; i < 4; i += 1) {
      const result = await reconcileRunStatuses(vela, db, { limit: 1, taskId: 't-rotate' });
      assert.equal(result.checked, 1);
      assert.equal(result.updated, 0);
    }
    assert.deepEqual(called, [
      '/v1/requests/req-rot-1',
      '/v1/requests/req-rot-2',
      '/v1/requests/req-rot-3',
      '/v1/requests/req-rot-1',
    ]);
  });

  test('manual run status is refreshed through the BFF runs route', async () => {
    let detailStatus: Record<string, unknown> = { status: 'admitted' };
    const fetchImpl = (async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = new URL(typeof input === 'string' ? input : input instanceof URL ? input.href : input.url);
      const method = (init?.method ?? 'GET').toUpperCase();
      if (url.pathname === '/auth/session') {
        const cookie = new Headers(init?.headers).get('cookie');
        return json(200, { tenant: cookie ? { tenantId: 'integration', csrfToken: 'x' } : null, admin: null });
      }
      if (url.pathname === '/v1/agents/a-1/requests' && method === 'POST') {
        return json(202, { request: { id: 'vela-manual-1', status: 'queued' }, created: true });
      }
      if (url.pathname === '/v1/requests/vela-manual-1' && method === 'GET') {
        return json(200, { request: { id: 'vela-manual-1', ...detailStatus } });
      }
      return json(404, { error: 'not found' });
    }) as typeof fetch;

    const app = createApp({ db, velaBase: 'http://vela.test', fetchImpl });
    const server: Server = createServer((req, res) => void app(req, res));
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    const base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
    const call = async (path: string, init: RequestInit = {}) => {
      const headers = new Headers(init.headers);
      headers.set('cookie', 'vela_tenant_session=test');
      if (init.body) headers.set('content-type', 'application/json');
      if ((init.method ?? 'GET') !== 'GET') headers.set('x-csrf-token', 'x');
      const response = await fetch(`${base}${path}`, { ...init, headers });
      const text = await response.text();
      return { status: response.status, body: text ? JSON.parse(text) : undefined };
    };

    try {
      const created = await call('/studio/scheduled/tasks', {
        method: 'POST',
        body: JSON.stringify({
          name: '手动任务',
          agentId: 'a-1',
          cron: '0 9 * * *',
          prompt: 'run manual',
        }),
      });
      assert.equal(created.status, 201);
      const taskId = created.body.task.id as string;

      const run = await call(`/studio/scheduled/tasks/${taskId}/run`, { method: 'POST' });
      assert.equal(run.status, 202);
      assert.equal(run.body.run.status, 'queued');
      assert.equal(run.body.run.requestId, 'vela-manual-1');

      detailStatus = { status: 'completed', answer: { text: '手动完成' } };
      const runs = await call(`/studio/scheduled/runs?taskId=${taskId}`);
      assert.equal(runs.status, 200);
      assert.equal(runs.body.items[0].status, 'success');
      assert.match(runs.body.items[0].summary, /手动完成/);

      const detail = await call(`/studio/scheduled/tasks/${taskId}`);
      assert.equal(detail.body.runs[0].status, 'success');
    } finally {
      server.closeAllConnections();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  test('scheduler tick reconciles queued runs even when no task is due', async () => {
    await insertTask('t-scheduler', { status: 'active', cron: '0 0 * * *' });
    await insertRun('run-scheduler', 't-scheduler', { requestId: 'vela-sched-1' });

    const fetchImpl = (async (input: RequestInfo | URL) => {
      const url = new URL(typeof input === 'string' ? input : input instanceof URL ? input.href : input.url);
      if (url.pathname === '/v1/requests/vela-sched-1') {
        return json(200, { request: { id: 'vela-sched-1', status: 'completed', answer: { text: '定时完成' } } });
      }
      return json(404, { error: 'not found' });
    }) as typeof fetch;

    const scheduler = startScheduler(
      db,
      { base: 'http://vela.test', key: 'server-key', fetchImpl },
      { now: () => new Date(Date.UTC(2026, 0, 6, 9, 30, 10)), intervalMs: 60_000 },
    );
    try {
      await scheduler.tick();
      const row = await db.one<{ status: string; summary: string }>(
        `SELECT status, summary FROM scheduled_runs WHERE id = 'run-scheduler'`,
      );
      assert.equal(row?.status, 'success');
      assert.match(row?.summary ?? '', /定时完成/);
    } finally {
      scheduler.stop();
    }
  });
});
