import { expect, test, type Page } from '@playwright/test';
import type { Request, RequestListResponse, RequestStatus } from '../src/api/types';

function request(id: string, status: RequestStatus = 'completed'): Request {
  return {
    id, tenantId: 'tenant-a', agentId: `agent-${id}`, harnessId: 'harness-a',
    requestId: id, aggregateId: 'tree', promptHash: 'hash', promptPreview: 'Run a task',
    promptTruncated: false, status,
    createdAt: '2026-12-28T00:00:00Z', updatedAt: '2026-12-28T00:00:03Z',
  };
}

async function mockTree(page: Page, list: (parent: string | null, cursor: string | null) => RequestListResponse | null) {
  await page.route('**/api/auth/session', (route) => route.fulfill({ json: {
    tenant: { tenantId: 'tenant-a', csrfToken: 'test', expiresAt: '2099-01-01T00:00:00Z' },
    admin: null,
  } }));
  await page.route('**/api/v1/agents', (route) => route.fulfill({ json: {
    agents: [{ id: 'agent-child', name: '分析 Agent' }],
  } }));
  await page.route('**/api/v1/requests/root', (route) => route.fulfill({ json: { request: request('root') } }));
  await page.route('**/api/v1/requests/root/tools**', (route) => route.fulfill({ json: { items: [] } }));
  await page.route('**/api/v1/callback-deliveries?**', (route) => route.fulfill({ json: { items: [] } }));
  await page.route('**/api/v1/requests?*', (route) => {
    const query = new URL(route.request().url()).searchParams;
    expect(query.get('limit')).toBe('10');
    const result = list(query.get('parentRequestId'), query.get('cursor'));
    return result ? route.fulfill({ json: result }) : route.fulfill({ status: 503 });
  });
}

test('shows the empty child request state', async ({ page }) => {
  await mockTree(page, (parent) => {
    expect(parent).toBe('root');
    return { items: [], nextCursor: null };
  });
  await page.goto('/requests/root');
  await expect(page.getByText('暂无子请求')).toBeVisible();
});

test('running child elapsed time keeps ticking through a failed poll', async ({ page }) => {
  const start = Date.parse(request('child').createdAt);
  await page.clock.install({ time: start - 5000 });
  await page.clock.pauseAt(start);
  let loads = 0;
  let fail = false;
  await mockTree(page, () => {
    loads += 1;
    return fail ? null : { items: [request('child', 'admitted')], nextCursor: null };
  });
  await page.goto('/requests/root');
  const row = page.getByRole('link', { name: '分析 Agent' }).locator('..');
  await expect(row).toContainText('耗时 0.0 秒');
  const initialLoads = loads;
  await page.clock.runFor(1000);
  await expect(row).toContainText('耗时 1.0 秒');
  expect(loads).toBe(initialLoads);

  fail = true;
  const failedPoll = page.waitForResponse((response) =>
    response.url().includes('parentRequestId=root') && response.status() === 503,
  );
  await page.clock.runFor(2000);
  await failedPoll;
  await expect(row).toContainText('耗时 3.0 秒');
});

test('pages siblings, loads descendants on expansion, and polls a running child to failure', async ({ page }) => {
  const parents: string[] = [];
  let failed = false;
  await mockTree(page, (parent, cursor) => {
    parents.push(parent ?? '');
    if (parent === 'root') {
      if (cursor === 'page-2') return { items: [request('older')], nextCursor: null };
      const child = failed
        ? { ...request('child', 'failed'), failure: { kind: 'unanswered' as const, reason: 'nothing_to_answer' }, tokensUsed: 18 }
        : request('child', 'admitted');
      return { items: [child, request('sibling')], nextCursor: 'page-2' };
    }
    return { items: [request('grandchild')], nextCursor: null };
  });
  await page.goto('/requests/root');
  const childLink = page.getByRole('link', { name: '分析 Agent' });
  await expect(childLink).toHaveAttribute('href', '/requests/child');
  await expect(page.getByRole('link', { name: 'agent-sibling' })).toBeVisible();
  await expect(childLink.locator('..')).toContainText('运行中');
  expect(parents).not.toContain('child');

  const expand = page.getByRole('button', { name: '展开 分析 Agent 的子请求' });
  await expand.focus();
  await expand.press('Enter');
  await expect(page.getByRole('link', { name: 'agent-grandchild' })).toBeVisible();
  expect(parents).toContain('child');
  failed = true;
  await expect(childLink.locator('..')).toContainText('失败');
  await expect(childLink.locator('..')).toContainText('耗时 3.0 秒');
  await expect(childLink.locator('..')).toContainText('Token 18');
  await expect(page.getByText('nothing_to_answer')).toBeVisible();

  await page.getByRole('button', { name: '收起 分析 Agent 的子请求' }).click();
  await expect(page.getByRole('link', { name: 'agent-grandchild' })).toHaveCount(0);
  await page.getByRole('button', { name: '下一页' }).click();
  await expect(page.getByRole('link', { name: 'agent-older' })).toBeVisible();
  await page.getByRole('button', { name: '上一页' }).click();
  await expect(childLink).toBeVisible();
});
