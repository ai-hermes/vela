import { expect, test, type Page } from '@playwright/test';
import type { Request, RequestListResponse, RequestStatus, ToolCallRecord } from '../src/api/types';

function request(id: string, status: RequestStatus = 'completed'): Request {
  return {
    id, tenantId: 'tenant-a', agentId: `agent-${id}`, harnessId: 'harness-a',
    requestId: id, aggregateId: 'tree', promptHash: 'hash', promptPreview: 'Run a task',
    promptTruncated: false, status,
    createdAt: '2026-12-28T00:00:00Z', updatedAt: '2026-12-28T00:00:03Z',
  };
}

function callAgentRejection(
  callId: string,
  agent: string,
  code: string,
  message: string,
  wire: 'diagnostics' | 'json' | 'prefix',
): ToolCallRecord {
  const output = wire === 'json'
    ? JSON.stringify({ error: { code, message } })
    : `${code}: ${message}`;
  return {
    callId,
    name: 'call_agent',
    kind: 'model',
    status: 'error',
    isError: true,
    arguments: { agent, prompt: 'work' },
    error: wire === 'prefix' ? `${code}: ${message}` : message,
    output: [{ type: 'text', text: output }],
    ...(wire === 'diagnostics'
      ? { diagnostics: [{ severity: 'error', code, message }] }
      : {}),
  };
}

async function mockTree(
  page: Page,
  list: (parent: string | null, cursor: string | null) => RequestListResponse | null,
  options: { tools?: ToolCallRecord[]; onTools?: () => void } = {},
) {
  await page.route('**/api/auth/session', (route) => route.fulfill({ json: {
    tenant: { tenantId: 'tenant-a', csrfToken: 'test', expiresAt: '2099-01-01T00:00:00Z' },
    admin: null,
  } }));
  await page.route('**/api/v1/agents', (route) => route.fulfill({ json: {
    agents: [{ id: 'agent-child', name: '分析 Agent' }],
  } }));
  await page.route('**/api/v1/requests/root', (route) => route.fulfill({ json: { request: request('root') } }));
  await page.route('**/api/v1/requests/root/tools**', (route) => {
    options.onTools?.();
    return route.fulfill({ json: { tools: options.tools ?? [], nextCursor: null } });
  });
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
  let toolsRequests = 0;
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
  }, { onTools: () => { toolsRequests += 1; } });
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
  expect(toolsRequests).toBe(1);
});

test('shows five pre-dispatch rejections as uncreated leaves without refetching root tools', async ({ page }) => {
  let toolsRequests = 0;
  const tools: ToolCallRecord[] = [
    callAgentRejection('reject-forbidden', 'forbidden-agent', 'forbidden', 'subagent alias is not allowed', 'diagnostics'),
    callAgentRejection('reject-cycle', 'cycle-agent', 'cycle', 'subagent call cycle detected', 'json'),
    callAgentRejection('reject-depth', 'depth-agent', 'depth_exceeded', 'subagent call depth exceeded', 'prefix'),
    {
      ...callAgentRejection('reject-budget', 'budget-agent', 'budget_exceeded', 'subagent token budget exhausted', 'prefix'),
      error: null,
    },
    callAgentRejection('reject-quota', 'quota-agent', 'quota_exceeded', 'daily_tokens quota exceeded', 'json'),
    {
      callId: 'successful-call-agent',
      name: 'call_agent',
      kind: 'model',
      status: 'done',
      isError: false,
      arguments: { agent: 'successful-agent', prompt: 'work' },
      output: [{ type: 'text', text: 'child completed' }],
    },
    {
      callId: 'bash-failure', name: 'bash', kind: 'model', status: 'error', isError: true,
      error: 'forbidden: bash denied', output: [{ type: 'text', text: 'forbidden: bash denied' }],
      diagnostics: [{ severity: 'error', code: 'forbidden', message: 'bash denied' }],
    },
    {
      callId: 'failed-child-call',
      name: 'call_agent',
      kind: 'model',
      status: 'error',
      isError: true,
      arguments: { agent: 'agent-failed-child', prompt: 'work' },
      error: 'failed: actor submission failed',
      output: [{
        type: 'text',
        text: JSON.stringify({ error: { code: 'failed', message: 'actor submission failed' } }),
      }],
    },
  ];

  await mockTree(page, (parent) => {
    if (parent === 'root') {
      return { items: [request('child'), request('failed-child', 'failed')], nextCursor: null };
    }
    if (parent === 'child') return { items: [request('grandchild')], nextCursor: null };
    return { items: [], nextCursor: null };
  }, { tools, onTools: () => { toolsRequests += 1; } });

  await page.goto('/requests/root');
  const tree = page.getByRole('heading', { name: '子请求', exact: true }).locator('..').locator('..');
  await expect(tree.getByText('未创建')).toHaveCount(5);

  for (const [agent, code, message] of [
    ['forbidden-agent', 'forbidden', 'subagent alias is not allowed'],
    ['cycle-agent', 'cycle', 'subagent call cycle detected'],
    ['depth-agent', 'depth_exceeded', 'subagent call depth exceeded'],
    ['budget-agent', 'budget_exceeded', 'subagent token budget exhausted'],
    ['quota-agent', 'quota_exceeded', 'daily_tokens quota exceeded'],
  ] as const) {
    const row = tree.getByRole('listitem').filter({ hasText: message });
    await expect(row).toContainText(agent);
    await expect(row).toContainText('未创建');
    await expect(row).toContainText(code);
    await expect(row).toContainText(message);
    await expect(row.locator('a')).toHaveCount(0);
    await expect(row.getByRole('button')).toHaveCount(0);
  }

  await expect(tree.getByText('successful-agent')).toHaveCount(0);
  await expect(tree.getByText('bash denied')).toHaveCount(0);
  await expect(tree.getByText('actor submission failed')).toHaveCount(0);
  const failedChild = tree.getByRole('link', { name: 'agent-failed-child' });
  await expect(failedChild).toBeVisible();
  await expect(failedChild.locator('..')).toContainText('失败');
  await expect(tree.getByRole('button', { name: '展开 agent-failed-child 的子请求' })).toBeVisible();
  expect(toolsRequests).toBe(1);

  await tree.getByRole('button', { name: '展开 分析 Agent 的子请求' }).click();
  await expect(tree.getByRole('link', { name: 'agent-grandchild' })).toBeVisible();
  expect(toolsRequests).toBe(1);
});
