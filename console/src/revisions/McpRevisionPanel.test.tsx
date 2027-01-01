import { expect, test, type Page } from '@playwright/test';
import { createServer, type ViteDevServer } from 'vite';
import type { McpRevision } from './mcpRevisionApi.js';

const sourceId = 'rev_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa';
const copyId = 'rev_bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb';
const source: McpRevision = {
  tenantId: 'tenant-1',
  agentId: 'agent-1',
  revisionId: sourceId,
  status: 'archived',
  activatedAt: '2026-12-22T12:00:00Z',
  config: {},
};
const revisionsPath = '/admin/v1/tenants/tenant-1/agents/agent-1/config-revisions';
const restorePath = `/api${revisionsPath}/${sourceId}/restore`;
const csrf = 'test-admin-csrf';
const fixturePath = '/mcp-revision-test.html';
const fixture = `<!doctype html>
<div id="root"></div>
<script type="module">
  import React from 'react';
  import { createRoot } from 'react-dom/client';
  import { setCSRFTokens } from '/src/api/client.ts';
  import { useAuthStore } from '/src/stores/auth.ts';
  import { McpRevisionPanel } from '/src/revisions/McpRevisionPanel.tsx';
  const adminSession = { csrfToken: ${JSON.stringify(csrf)}, expiresAt: '2027-01-01T00:00:00Z' };
  setCSRFTokens({ admin: adminSession.csrfToken });
  useAuthStore.setState({ adminSession });
  const root = createRoot(document.getElementById('root'));
  window.renderRevision = (revision) => root.render(React.createElement(McpRevisionPanel, { revision }));
</script>`;

declare global {
  interface Window {
    renderRevision: (revision: McpRevision) => void;
  }
}

let server: ViteDevServer;
let fixtureUrl: string;

test.beforeAll(async () => {
  server = await createServer({ configFile: false, server: { host: '127.0.0.1', port: 0 } });
  await server.listen();
  const address = server.httpServer?.address();
  if (!address || typeof address === 'string') throw new Error('Missing Vite test server address');
  fixtureUrl = `http://127.0.0.1:${address.port}${fixturePath}`;
});

test.afterAll(async () => { await server?.close(); });

test.beforeEach(async ({ page }) => {
  await page.route(fixtureUrl, async (route) => {
    await route.fulfill({ contentType: 'text/html', body: await server.transformIndexHtml(fixturePath, fixture) });
  });
  await page.goto(fixtureUrl);
});

async function render(page: Page, revision: McpRevision = source) {
  await page.waitForFunction(() => typeof window.renderRevision === 'function');
  await page.evaluate((value) => window.renderRevision(value), revision);
}

test('renders all three MCP states and only displays the declared public fields', async ({ page }) => {
  await render(page);
  await expect(page.getByText('未声明 MCP 服务，沿用运行环境默认配置。')).toBeVisible();

  await render(page, { ...source, config: { mcpServers: {} } });
  await expect(page.getByText('已显式清空全部 MCP 服务。')).toBeVisible();

  const catalog = {
    transport: 'http' as const,
    url: 'https://catalog.example.com/mcp',
    auth: { credentialRef: 'catalog-read' },
    headers: { Authorization: 'fixture-secret' },
  };
  await render(page, {
    ...source,
    config: { mcpServers: {
      catalog,
      memory: { transport: 'http', url: 'https://memory.example.com/mcp', auth: { audience: 'provider:memory' } },
    } },
  });
  for (const text of ['catalog', 'memory', catalog.url, 'https://memory.example.com/mcp', 'catalog-read', 'provider:memory']) {
    await expect(page.getByText(text, { exact: true })).toBeVisible();
  }
  await expect(page.getByText(/Authorization|fixture-secret/)).toHaveCount(0);
});

test('enables Restore only for a previously active archived revision', async ({ page }) => {
  const button = page.getByRole('button', { name: 'Restore', exact: true });
  await render(page, { ...source, status: 'active' });
  await expect(button).toBeDisabled();
  await expect(button).toHaveAccessibleDescription(/当前生效/);

  await render(page, { ...source, activatedAt: null });
  await expect(button).toBeDisabled();
  await expect(button).toHaveAccessibleDescription(/从未激活/);

  await render(page, { ...source, status: 'draft', activatedAt: undefined });
  await expect(button).toBeDisabled();
  await expect(button).toHaveAccessibleDescription(/只有已归档/);

  await render(page);
  await expect(button).toBeEnabled();
});

test('reuses the same idempotency key after a timeout, a 503 and a page reload', async ({ page }) => {
  const keys: Array<string | undefined> = [];
  await page.route(`**${restorePath}`, async (route) => {
    const request = route.request();
    expect(request.method()).toBe('POST');
    expect(request.postData()).toBeNull();
    expect(request.headers()['x-csrf-token']).toBe(csrf);
    keys.push(request.headers()['idempotency-key']);
    if (keys.length === 1) return route.abort('timedout');
    if (keys.length === 2) {
      return route.fulfill({
        status: 503,
        json: { error: 'operation unavailable' },
      });
    }
    await route.fulfill({
      status: 200,
      json: { revision: { revisionId: copyId, status: 'pending_approval' } },
    });
  });

  await render(page);
  await page.getByRole('button', { name: 'Restore', exact: true }).click();
  await expect(page.getByRole('alert')).toContainText('请求超时');
  await page.getByRole('button', { name: '重试 Restore' }).click();
  await expect(page.getByRole('status')).toContainText('副本状态未确认');
  await expect(page.getByRole('status')).toContainText('使用原幂等键重试');
  await expect(page.getByRole('button', { name: '重试 Restore' })).toBeEnabled();

  await page.reload();
  await render(page);
  await page.getByRole('button', { name: 'Restore', exact: true }).click();
  await expect(page.getByRole('status')).toContainText(`${copyId} 待审批（pending_approval）`);
  expect(keys[0]).toMatch(/^[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$/);
  expect(keys).toEqual([keys[0], keys[0], keys[0]]);
});

for (const terminalStatus of ['rejected', 'archived'] as const) {
  test(`generates a new idempotency key after ${terminalStatus === 'rejected' ? 'a rejected' : 'an archived'} replay`, async ({ page }) => {
    const keys: Array<string | undefined> = [];
    await page.route(`**${restorePath}`, async (route) => {
      keys.push(route.request().headers()['idempotency-key']);
      const first = keys.length === 1;
      const status = first ? 'pending_approval' : keys.length === 2 ? terminalStatus : 'pending_approval';
      await route.fulfill({
        status: first ? 201 : 200,
        json: { revision: { revisionId: copyId, status } },
      });
    });
    await render(page);
    await page.getByRole('button', { name: 'Restore', exact: true }).click();
    await expect(page.getByRole('status')).toContainText('待审批（pending_approval）');
    await page.getByRole('button', { name: '刷新审批状态' }).click();
    await expect(page.getByRole('status')).toContainText(
      terminalStatus === 'rejected' ? '已被拒绝' : '已归档',
    );
    await page.getByRole('button', { name: 'Restore', exact: true }).click();
    await expect(page.getByRole('status')).toContainText('待审批（pending_approval）');
    expect(keys).toHaveLength(3);
    expect(keys[1]).toBe(keys[0]);
    expect(keys[2]).toBeTruthy();
    expect(keys[2]).not.toBe(keys[0]);
  });
}

test('reports the second-admin action and refreshes approval with the original key', async ({ page }) => {
  const keys: Array<string | undefined> = [];
  await page.route(`**${restorePath}`, async (route) => {
    keys.push(route.request().headers()['idempotency-key']);
    const first = keys.length === 1;
    await route.fulfill({
      status: first ? 201 : 200,
      json: { revision: { revisionId: copyId, status: first ? 'pending_approval' : 'active' } },
    });
  });
  await render(page);
  await page.getByRole('button', { name: 'Restore', exact: true }).click();
  await expect(page.getByRole('status')).toContainText(`${copyId} 待审批（pending_approval）`);
  await expect(page.getByRole('status')).toContainText('请由另一位管理员批准');
  await page.getByRole('button', { name: '刷新审批状态' }).click();
  await expect(page.getByRole('status')).toContainText('已激活');
  expect(keys[0]).toBeTruthy();
  expect(keys).toEqual([keys[0], keys[0]]);
});

test('keeps an ambiguous 503 retry scoped to its source revision', async ({ page }) => {
  const otherId = 'rev_cccccccccccccccccccccccccccccccc';
  const keys: Array<string | undefined> = [];
  await page.route(`**/api${revisionsPath}/*/restore`, async (route) => {
    keys.push(route.request().headers()['idempotency-key']);
    await route.fulfill({ status: 503 });
  });
  const restore = page.getByRole('button', { name: 'Restore', exact: true });
  for (const revisionId of [sourceId, otherId, sourceId]) {
    await render(page, { ...source, revisionId });
    await restore.click();
    await expect(page.getByRole('status')).toContainText('副本状态未确认');
  }
  expect(keys[0]).toBeTruthy();
  expect(keys[1]).toBeTruthy();
  expect(keys[1]).not.toBe(keys[0]);
  expect(keys[2]).toBe(keys[0]);
});
