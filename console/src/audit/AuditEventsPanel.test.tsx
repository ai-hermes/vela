import assert from 'node:assert/strict';
import { after, before, test, type TestContext } from 'node:test';
import { chromium, expect, type Browser, type Route } from '@playwright/test';
import { createServer, type ViteDevServer } from 'vite';

let server: ViteDevServer | undefined;
let browser: Browser | undefined;
let origin: string;
const entryPath = '/audit-test-entry.js';

before(async () => {
  server = await createServer({
    configFile: false,
    appType: 'custom',
    logLevel: 'error',
    esbuild: { jsx: 'automatic' },
    server: { host: '127.0.0.1', port: 0 },
    plugins: [{
      name: 'audit-panel-test-entry',
      resolveId(id) {
        if (id === entryPath) return '\0audit-panel-test-entry';
      },
      load(id) {
        if (id !== '\0audit-panel-test-entry') return;
        return `
          import { createElement } from 'react';
          import { createRoot } from 'react-dom/client';
          import { AuditEventsPanel } from '/src/audit/AuditEventsPanel.tsx';
          createRoot(document.getElementById('root')).render(createElement(AuditEventsPanel));
        `;
      },
    }],
  });
  await server.listen();
  const address = server.httpServer?.address();
  assert.ok(address && typeof address === 'object');
  origin = `http://127.0.0.1:${address.port}`;
  browser = await chromium.launch();
});

after(async () => {
  try {
    await browser?.close();
  } finally {
    await server?.close();
  }
});

async function openPanel(t: TestContext, respond: (route: Route) => Promise<void>) {
  assert.ok(browser);
  const page = await browser.newPage();
  t.after(() => page.close());
  await page.route(`${origin}/`, (route) => route.fulfill({
    contentType: 'text/html',
    body: `<div id="root"></div><script type="module" src="${entryPath}"></script>`,
  }));
  await page.route((url) => url.pathname === '/api/v1/audit-events', respond);
  await page.goto(origin);
  return page;
}

const event = {
  id: 'event-1',
  occurredAt: '2026-12-30T11:59:59Z',
  event: 'config_revision.activate',
  result: 'success',
  actor: 'admin',
  attrs: { agentId: 'agent-1', revisionId: 'revision-1' },
};

test('requests the next keyset page with the exact cursor and can return to the first page', async (t) => {
  const requests: Record<string, string>[] = [];
  const cursor = 'opaque+/=&?';
  const page = await openPanel(t, async (route) => {
    assert.equal(route.request().method(), 'GET');
    const query = Object.fromEntries(new URL(route.request().url()).searchParams);
    requests.push(query);
    await route.fulfill({
      json: query.cursor
        ? { items: [{ ...event, id: 'event-2' }], nextCursor: null }
        : { items: [event], nextCursor: cursor },
    });
  });

  await expect(page.getByText('event-1', { exact: true })).toBeVisible();
  await page.getByRole('button', { name: '下一页' }).click();
  await expect(page.getByText('event-2', { exact: true })).toBeVisible();
  await expect(page.getByText('event-1', { exact: true })).toHaveCount(0);
  await expect(page.getByRole('button', { name: '下一页' })).toBeDisabled();
  await page.getByRole('button', { name: '返回第一页' }).click();
  await expect(page.getByText('event-1', { exact: true })).toBeVisible();
  assert.deepEqual(requests, [{ limit: '50' }, { limit: '50', cursor }, { limit: '50' }]);
});

test('renders only event-specific allowlisted fields and escapes text', async (t) => {
  const revisionId = '<img src=x onerror=alert(1)>';
  const page = await openPanel(t, (route) => route.fulfill({
    json: {
      items: [
        {
          ...event,
          actorId: 'PRIVATE_ACTOR',
          tenantId: 'PRIVATE_TENANT',
          attrs: {
            ...event.attrs,
            revisionId,
            policyDecisionId: 'PRIVATE_WRONG_EVENT_KEY',
            reason: 'PRIVATE_REASON',
          },
        },
        {
          ...event,
          id: 'event-2',
          event: 'request.policy',
          result: 'denied',
          attrs: { requestId: 'request-1', decision: 'deny', policyDecisionId: { secret: 'PRIVATE_NESTED' } },
        },
        { ...event, id: 'event-3', event: 'PRIVATE_UNKNOWN_EVENT' },
      ],
      nextCursor: null,
    },
  }));

  const table = page.getByRole('table');
  await expect(table.getByRole('row')).toHaveCount(3);
  for (const value of [event.id, event.event, event.actor, event.result, event.attrs.agentId, 'request-1']) {
    await expect(table.getByText(value, { exact: true }).first()).toBeVisible();
  }
  await expect(table.locator('time').first()).toHaveAttribute('datetime', event.occurredAt);
  await expect(table.getByText(JSON.stringify({ revisionId }), { exact: true })).toBeVisible();
  await expect(table.getByText('{"decision":"deny"}', { exact: true })).toBeVisible();
  await expect(table.locator('img')).toHaveCount(0);
  await expect(table).not.toContainText('PRIVATE_');
});

test('announces loading and empty results', async (t) => {
  let release!: () => void;
  const pending = new Promise<void>((resolve) => { release = resolve; });
  const page = await openPanel(t, async (route) => {
    await pending;
    await route.fulfill({ json: { items: [], nextCursor: null } });
  });
  try {
    await expect(page.getByRole('status')).toHaveText('正在加载审计事件…');
    await expect(page.getByRole('button', { name: '下一页' })).toBeDisabled();
  } finally {
    release();
  }
  await expect(page.getByRole('status')).toHaveText('暂无审计事件。');
});

for (const [status, error, message] of [
  [503, 'audit events are disabled', '持久审计未启用。'],
  [503, 'audit events are unavailable', '审计事件暂不可用，请稍后重试。'],
  [401, 'internal diagnostic', '租户会话已失效，请重新登录。'],
  [403, 'internal diagnostic', '当前租户会话没有查看审计事件的权限。'],
] as const) {
  test(`shows a safe message for ${status} (${error})`, async (t) => {
    const page = await openPanel(t, (route) => route.fulfill({ status, json: { error } }));
    await expect(page.getByRole('alert')).toHaveText(message);
    await expect(page.getByRole('table')).toHaveCount(0);
  });
}
