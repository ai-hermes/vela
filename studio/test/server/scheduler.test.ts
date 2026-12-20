import assert from 'node:assert/strict';
import { test } from 'node:test';
import type { Db } from '../../server/db.ts';
import type { TaskRow } from '../../server/runs.ts';
import { startScheduler } from '../../server/scheduler.ts';

function task(over: Partial<TaskRow> = {}): TaskRow {
  return {
    id: 'task-1',
    name: '每分钟',
    agent_id: 'a-1',
    agent_name: 'agent',
    cron: '* * * * *',
    prompt: '跑一下',
    aggregate_id: 'scheduled-task-1',
    status: 'active',
    last_run_at: null,
    last_run_status: null,
    created_at: new Date(0),
    updated_at: new Date(0),
    ...over,
  };
}

interface FakeState {
  /** 前 N 次 scheduled_tasks 查询抛错，模拟 PG 瞬断 */
  failQueries: number;
  /** 这些 task 的下一次 INSERT 抛错，模拟触发失败 */
  failInserts: Set<string>;
  claims: Set<string>;
  queries: number;
  fetches: number;
}

function makeDb(state: FakeState, tasks: TaskRow[]): Db {
  const db = {
    pool: {} as never,
    schema: 'test',
    query: async (text: string) => {
      if (text.includes('scheduled_tasks')) {
        state.queries += 1;
        if (state.queries <= state.failQueries) throw new Error('db unavailable');
        return tasks;
      }
      return [];
    },
    one: async (text: string, params: unknown[] = []) => {
      if (text.includes('INSERT INTO scheduled_runs')) {
        const taskId = String(params[1]);
        if (state.failInserts.has(taskId)) {
          state.failInserts.delete(taskId);
          throw new Error('insert failed');
        }
        const scheduledMinute = String(params[5]);
        const key = `${taskId}|${scheduledMinute}`;
        if (state.claims.has(key)) return null;
        state.claims.add(key);
        return { id: params[0] };
      }
      if (text.includes('FROM scheduled_runs')) {
        return {
          id: params[0],
          task_id: 'task-1',
          task_name: '每分钟',
          started_at: new Date(0),
          finished_at: null,
          status: 'queued',
          summary: '',
          request_id: 'vela-req-1',
          aggregate_id: null,
        };
      }
      return null;
    },
    transaction: async (fn: (client: { query: (...args: unknown[]) => Promise<{ rows: unknown[] }> }) => Promise<unknown>) =>
      fn({ query: async () => ({ rows: [] }) }),
    close: async () => {},
  };
  return db as unknown as Db;
}

function makeFetch(state: FakeState): typeof fetch {
  return (async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = new URL(typeof input === 'string' ? input : input instanceof URL ? input.href : input.url);
    const method = (init?.method ?? 'GET').toUpperCase();
    state.fetches += 1;
    if (/^\/v1\/agents\/[^/]+\/requests$/.test(url.pathname) && method === 'POST') {
      return new Response(JSON.stringify({ request: { id: 'vela-req-1', status: 'queued' }, created: true }), {
        status: 202,
        headers: { 'content-type': 'application/json' },
      });
    }
    return new Response(JSON.stringify({ error: 'not found' }), {
      status: 404,
      headers: { 'content-type': 'application/json' },
    });
  }) as typeof fetch;
}

const MINUTE = new Date(Date.UTC(2026, 0, 6, 9, 30, 10));

function schedulerFor(db: Db, state: FakeState, now: Date = MINUTE) {
  return startScheduler(
    db,
    { base: 'http://vela.test', key: 'server-key', fetchImpl: makeFetch(state) },
    { now: () => new Date(now.getTime()), intervalMs: 60_000 },
  );
}

test('scheduler retries the same minute after a query failure and triggers once', async () => {
  const state: FakeState = { failQueries: 1, failInserts: new Set(), claims: new Set(), queries: 0, fetches: 0 };
  const db = makeDb(state, [task()]);
  const scheduler = schedulerFor(db, state);

  await scheduler.tick();
  assert.equal(state.fetches, 0, 'a failed query must not trigger anything');

  await scheduler.tick();
  assert.equal(state.fetches, 1, 'the same minute must be retried after the query recovers');

  await scheduler.tick();
  assert.equal(state.fetches, 1, 'once a minute is processed, further ticks are no-ops');

  scheduler.stop();
});

test('scheduler does not repeat a task within the same minute', async () => {
  const state: FakeState = { failQueries: 0, failInserts: new Set(), claims: new Set(), queries: 0, fetches: 0 };
  const db = makeDb(state, [task()]);
  const scheduler = schedulerFor(db, state);

  await scheduler.tick();
  await scheduler.tick();
  await scheduler.tick();

  assert.equal(state.fetches, 1);
  assert.equal(state.claims.size, 1);
  scheduler.stop();
});

test('scheduler retries a failed trigger the same minute without duplicating a claimed task', async () => {
  const state: FakeState = {
    failQueries: 0,
    failInserts: new Set(['task-2']),
    claims: new Set(),
    queries: 0,
    fetches: 0,
  };
  const db = makeDb(state, [
    task({ id: 'task-1', aggregate_id: 'scheduled-task-1' }),
    task({ id: 'task-2', name: '第二个', aggregate_id: 'scheduled-task-2' }),
  ]);
  const scheduler = schedulerFor(db, state);

  // 第一轮：task-1 抢到并提交，task-2 的 INSERT 抛错 → lastMinute 不更新。
  await scheduler.tick();
  assert.equal(state.fetches, 1, 'task-1 submitted before task-2 failed');
  assert.equal(state.claims.size, 1);

  // 同一分钟补跑：task-1 被唯一约束挡下（不重复提交），task-2 补提交。
  await scheduler.tick();
  assert.equal(state.fetches, 2, 'task-2 must be retried, task-1 must not be resubmitted');
  assert.equal(state.claims.size, 2);

  // 本分钟已完整处理，继续 tick 不再触发。
  await scheduler.tick();
  assert.equal(state.fetches, 2);

  scheduler.stop();
});
