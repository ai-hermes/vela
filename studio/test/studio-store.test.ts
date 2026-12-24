import assert from 'node:assert/strict';
import { afterEach, test } from 'node:test';
import { useStudio } from '../src/stores/studio.ts';

const originalFetch = globalThis.fetch;

const taskDto = {
  id: 'task-1',
  name: '每日任务',
  agentId: 'a-1',
  agent: 'Analyst',
  cron: '0 9 * * *',
  cronLabel: '每天 09:00',
  prompt: 'run it',
  aggregateId: 'scheduled-task-1',
  enabled: true,
  status: 'running',
  lastRunAt: '2026-01-06T01:00:00.000Z',
  nextRunAt: '2026-01-07T01:00:00.000Z',
  createdAt: '2026-01-01T00:00:00.000Z',
  updatedAt: '2026-01-06T01:00:00.000Z',
};

const runDto = {
  id: 'run-1',
  taskId: 'task-1',
  taskName: '每日任务',
  startedAt: '2026-01-06T01:00:00.000Z',
  finishedAt: null,
  status: 'queued',
  summary: '已提交到 Vela',
  requestId: 'vela-req-1',
  aggregateId: 'scheduled-task-1',
};

function json(status: number, body: unknown): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'content-type': 'application/json' },
  });
}

afterEach(() => {
  globalThis.fetch = originalFetch;
  useStudio.setState({
    available: false,
    probed: false,
    busy: false,
    error: null,
    scheduledTemplates: [],
    tasks: [],
    runs: [],
  });
});

test('runTask refreshes task list and runs after runNow succeeds', async () => {
  const calls: Array<{ method: string; path: string }> = [];
  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = new URL(typeof input === 'string' ? input : input instanceof URL ? input.href : input.url, 'http://studio.local');
    const method = (init?.method ?? 'GET').toUpperCase();
    calls.push({ method, path: url.pathname });
    if (url.pathname === '/api/studio/scheduled/tasks/task-1/run' && method === 'POST') {
      return json(202, { run: runDto, request: { id: 'vela-req-1', status: 'queued' }, error: null });
    }
    if (url.pathname === '/api/studio/scheduled/templates') return json(200, { items: [] });
    if (url.pathname === '/api/studio/scheduled/tasks') return json(200, { items: [taskDto] });
    if (url.pathname === '/api/studio/scheduled/runs') return json(200, { items: [runDto] });
    return json(404, { error: 'not found' });
  }) as typeof fetch;

  useStudio.setState({ available: true, tasks: [], runs: [], error: null });
  const ok = await useStudio.getState().runTask('task-1');

  assert.equal(ok, true);
  assert.equal(useStudio.getState().error, null);
  assert.equal(useStudio.getState().tasks.length, 1);
  assert.equal(useStudio.getState().runs.length, 1);
  assert.equal(useStudio.getState().tasks[0]?.status, 'running');
  assert.equal(useStudio.getState().runs[0]?.id, 'run-1');

  const postIndex = calls.findIndex((call) => call.method === 'POST' && call.path.endsWith('/run'));
  const tasksIndex = calls.findIndex((call) => call.method === 'GET' && call.path === '/api/studio/scheduled/tasks');
  const runsIndex = calls.findIndex((call) => call.method === 'GET' && call.path === '/api/studio/scheduled/runs');
  assert.ok(postIndex >= 0);
  assert.ok(tasksIndex > postIndex, 'task list must refresh after runNow');
  assert.ok(runsIndex > postIndex, 'runs must refresh after runNow');
});

test('runTask still refreshes lists when runNow fails and surfaces the error', async () => {
  const calls: Array<{ method: string; path: string }> = [];
  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = new URL(typeof input === 'string' ? input : input instanceof URL ? input.href : input.url, 'http://studio.local');
    const method = (init?.method ?? 'GET').toUpperCase();
    calls.push({ method, path: url.pathname });
    if (url.pathname === '/api/studio/scheduled/tasks/task-1/run' && method === 'POST') {
      return json(503, { error: 'run trigger unavailable' });
    }
    if (url.pathname === '/api/studio/scheduled/templates') return json(200, { items: [] });
    if (url.pathname === '/api/studio/scheduled/tasks') return json(200, { items: [taskDto] });
    if (url.pathname === '/api/studio/scheduled/runs') return json(200, { items: [runDto] });
    return json(404, { error: 'not found' });
  }) as typeof fetch;

  useStudio.setState({ available: true, tasks: [], runs: [], error: null });
  const ok = await useStudio.getState().runTask('task-1');

  assert.equal(ok, false);
  assert.match(useStudio.getState().error ?? '', /run trigger unavailable/);
  assert.equal(useStudio.getState().tasks.length, 1);
  assert.equal(useStudio.getState().runs.length, 1);
  assert.ok(
    calls.some((call) => call.method === 'GET' && call.path === '/api/studio/scheduled/tasks'),
    'task list must refresh even when runNow fails',
  );
  assert.ok(
    calls.some((call) => call.method === 'GET' && call.path === '/api/studio/scheduled/runs'),
    'runs must refresh even when runNow fails',
  );
});
