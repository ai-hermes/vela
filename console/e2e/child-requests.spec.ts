import { expect, test, type Page } from '@playwright/test';
import type { Request, RequestListResponse, RequestStatus, ToolCallRecord } from '../src/api/types';

function request(
  id: string,
  status: RequestStatus = 'completed',
  overrides: Partial<Request> = {},
): Request {
  return {
    id, tenantId: 'tenant-a', agentId: `agent-${id}`, harnessId: 'harness-a',
    requestId: id, aggregateId: 'tree', promptHash: 'hash', promptPreview: 'Run a task',
    promptTruncated: false, status,
    createdAt: '2026-12-28T00:00:00Z', updatedAt: '2026-12-28T00:00:03Z',
    ...overrides,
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

interface MockToolsResult {
  tools: ToolCallRecord[];
  nextCursor: string | null;
  status?: number;
  error?: string;
  delayMs?: number;
}

interface MockToolsContext {
  cursor: string | null;
  requestNumber: number;
}

interface MockTreeOptions {
  root?: () => Request | Promise<Request>;
  tools?: ToolCallRecord[] | ((
    context: MockToolsContext,
  ) => MockToolsResult | Promise<MockToolsResult>);
  onTools?: (cursor: string | null) => void;
}

async function mockTree(
  page: Page,
  list: (parent: string | null, cursor: string | null) => RequestListResponse | null,
  options: MockTreeOptions = {},
) {
  let toolRequestCount = 0;
  await page.route('**/api/auth/session', (route) => route.fulfill({ json: {
    tenant: { tenantId: 'tenant-a', csrfToken: 'test', expiresAt: '2099-01-01T00:00:00Z' },
    admin: null,
  } }));
  await page.route('**/api/v1/agents', (route) => route.fulfill({ json: {
    agents: [{ id: 'agent-child', name: '分析 Agent' }],
  } }));
  await page.route('**/api/v1/requests/root', async (route) => {
    const root = options.root ? await options.root() : request('root');
    await route.fulfill({ json: { request: root } });
  });
  await page.route('**/api/v1/requests/root/capabilities', (route) =>
    route.fulfill({ json: { capabilities: {} } }),
  );
  await page.route('**/api/v1/requests/root/tools**', async (route) => {
    const cursor = new URL(route.request().url()).searchParams.get('cursor');
    toolRequestCount += 1;
    options.onTools?.(cursor);
    const result: MockToolsResult = typeof options.tools === 'function'
      ? await options.tools({ cursor, requestNumber: toolRequestCount })
      : { tools: options.tools ?? [], nextCursor: null };
    if (result.delayMs) {
      await new Promise((resolve) => setTimeout(resolve, result.delayMs));
    }
    if (result.status && result.status >= 400) {
      await route.fulfill({
        status: result.status,
        json: { error: result.error ?? 'tool history is unavailable' },
      });
      return;
    }
    await route.fulfill({ json: { tools: result.tools, nextCursor: result.nextCursor } });
  });
  await page.route('**/api/v1/callback-deliveries?**', (route) => route.fulfill({ json: { items: [] } }));
  await page.route('**/api/v1/requests?*', (route) => {
    const query = new URL(route.request().url()).searchParams;
    expect(query.get('limit')).toBe('10');
    const result = list(query.get('parentRequestId'), query.get('cursor'));
    return result ? route.fulfill({ json: result }) : route.fulfill({ status: 503 });
  });
}

function childRequestsCard(page: Page) {
  return page
    .getByRole('heading', { name: '子请求', exact: true })
    .locator('..')
    .locator('..');
}

function toolCallsCard(page: Page) {
  return page
    .getByRole('heading', { name: '工具调用', exact: true })
    .locator('..')
    .locator('..')
    .locator('..');
}

function toolCallsRefreshButton(page: Page) {
  return page
    .getByRole('heading', { name: '工具调用', exact: true })
    .locator('..')
    .locator('..')
    .getByRole('button', { name: '刷新', exact: true });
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

test('shows five pre-dispatch rejections once across child and subtree pagination', async ({ page }) => {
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

  await mockTree(page, (parent, cursor) => {
    if (parent === 'root') {
      if (cursor === 'root-page-2') return { items: [request('older')], nextCursor: null };
      return { items: [request('child'), request('failed-child', 'failed')], nextCursor: 'root-page-2' };
    }
    if (parent === 'child') {
      if (cursor === 'child-page-2') return { items: [request('grandchild-older')], nextCursor: null };
      return { items: [request('grandchild')], nextCursor: 'child-page-2' };
    }
    return { items: [], nextCursor: null };
  }, { tools, onTools: () => { toolsRequests += 1; } });

  await page.goto('/requests/root');
  const tree = childRequestsCard(page);
  await expect(tree.getByRole('heading', { name: '未创建的调用', exact: true })).toBeVisible();
  await expect(tree.getByText('未创建', { exact: true })).toHaveCount(5);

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

  await tree.getByRole('button', { name: '下一页' }).click();
  await expect(tree.getByRole('link', { name: 'agent-older' })).toBeVisible();
  await expect(tree.getByText('未创建', { exact: true })).toHaveCount(5);
  await tree.getByRole('button', { name: '上一页' }).click();
  await expect(tree.getByRole('link', { name: '分析 Agent' })).toBeVisible();
  await expect(tree.getByText('未创建', { exact: true })).toHaveCount(5);

  await tree.getByRole('button', { name: '展开 分析 Agent 的子请求' }).click();
  await expect(tree.getByRole('link', { name: 'agent-grandchild' })).toBeVisible();
  const childRow = tree.locator('li').filter({ hasText: '分析 Agent' }).first();
  await childRow.getByRole('button', { name: '下一页' }).click();
  await expect(tree.getByRole('link', { name: 'agent-grandchild-older' })).toBeVisible();
  await expect(tree.getByText('未创建', { exact: true })).toHaveCount(5);
  expect(toolsRequests).toBe(1);
});

test('refreshes tools while the parent runs and once more when it becomes terminal', async ({ page }) => {
  const start = Date.parse(request('root').createdAt);
  await page.clock.install({ time: start - 5000 });
  await page.clock.pauseAt(start);
  let rootStatus: RequestStatus = 'admitted';
  let rootUpdatedAt = '2026-12-28T00:00:03Z';
  let rootReads = 0;
  let toolsRequests = 0;
  const secondMessage = 'rejection appeared on the second tools read';
  const terminalMessage = 'rejection appeared after the parent terminalized';
  const second = callAgentRejection(
    'reject-second',
    'second-agent',
    'cycle',
    secondMessage,
    'json',
  );
  const terminal = callAgentRejection(
    'reject-terminal',
    'terminal-agent',
    'quota_exceeded',
    terminalMessage,
    'prefix',
  );

  await mockTree(page, () => ({ items: [], nextCursor: null }), {
    root: () => request('root', rootStatus, {
      updatedAt: rootUpdatedAt,
      requestId: `root-read-${++rootReads}`,
    }),
    tools: ({ requestNumber }) => {
      if (requestNumber === 1) return { tools: [], nextCursor: null };
      if (requestNumber === 2) return { tools: [second], nextCursor: null };
      return { tools: [second, terminal], nextCursor: null };
    },
    onTools: () => { toolsRequests += 1; },
  });

  await page.goto('/requests/root');
  const tree = childRequestsCard(page);
  const toolsCard = toolCallsCard(page);
  await expect(toolsCard.getByText('暂无工具调用记录')).toBeVisible();
  expect(toolsRequests).toBe(1);
  await expect(tree.getByRole('heading', { name: '未创建的调用', exact: true })).toHaveCount(0);

  for (let read = 2; read <= 4; read += 1) {
    await page.clock.runFor(2000);
    await expect(page.getByText(`root-read-${read}`, { exact: true })).toBeVisible();
    if (read < 4) expect(toolsRequests).toBe(1);
  }
  await expect.poll(() => toolsRequests).toBe(2);
  await expect(tree.getByText(secondMessage)).toBeVisible();

  rootStatus = 'completed';
  rootUpdatedAt = '2026-12-28T00:00:05Z';
  await page.clock.runFor(2000);
  await expect.poll(() => toolsRequests).toBe(3);
  await expect(tree.getByText(terminalMessage)).toBeVisible();

  await page.clock.runFor(4000);
  expect(toolsRequests).toBe(3);
});

test('coalesces overlapping parent and tool-panel refreshes into one tools request', async ({ page }) => {
  const start = Date.parse(request('root').createdAt);
  await page.clock.install({ time: start - 5000 });
  await page.clock.pauseAt(start);
  let rootDelayMs = 0;
  let toolsRequests = 0;
  const firstMessage = 'initial rejection';
  const refreshedMessage = 'shared refresh rejection';
  const first = callAgentRejection(
    'reject-first',
    'first-agent',
    'forbidden',
    firstMessage,
    'prefix',
  );
  const refreshed = callAgentRejection(
    'reject-refreshed',
    'refreshed-agent',
    'budget_exceeded',
    refreshedMessage,
    'json',
  );

  await mockTree(page, () => ({ items: [], nextCursor: null }), {
    root: async () => {
      if (rootDelayMs) {
        await new Promise((resolve) => setTimeout(resolve, rootDelayMs));
      }
      return request('root', 'admitted');
    },
    tools: ({ requestNumber }) => {
      if (requestNumber === 1) return { tools: [first], nextCursor: null };
      return { tools: [refreshed], nextCursor: null, delayMs: 200 };
    },
    onTools: () => { toolsRequests += 1; },
  });

  await page.goto('/requests/root');
  const tree = childRequestsCard(page);
  const toolsCard = toolCallsCard(page);
  await expect(tree.getByText(firstMessage)).toBeVisible();
  expect(toolsRequests).toBe(1);

  rootDelayMs = 100;
  await page.evaluate(() => {
    const refreshFor = (title: string) => {
      const heading = [...document.querySelectorAll('h3')]
        .find((element) => element.textContent?.includes(title));
      const header = heading?.parentElement?.parentElement;
      const button = [...(header?.querySelectorAll('button') ?? [])]
        .find((element) => element.textContent?.trim() === '刷新');
      button?.click();
    };
    refreshFor('请求详情');
    refreshFor('工具调用');
  });
  await expect(tree.getByText(refreshedMessage)).toBeVisible();
  await expect(toolsCard).toContainText(refreshedMessage);
  expect(toolsRequests).toBe(2);
  await new Promise((resolve) => setTimeout(resolve, 250));
  expect(toolsRequests).toBe(2);
});

test('shows partial tool history and loads the next page with the shared loader', async ({ page }) => {
  const start = Date.parse(request('root').createdAt);
  await page.clock.install({ time: start - 5000 });
  await page.clock.pauseAt(start);
  let rootDelayMs = 0;
  let toolsRequests = 0;
  let secondPageReads = 0;
  const cursors: Array<string | null> = [];
  const firstMessage = 'first tools page rejection';
  const secondMessage = 'second tools page rejection';
  const refreshedMessage = 'refreshed second-page rejection';
  const first = callAgentRejection(
    'reject-page-1',
    'page-one-agent',
    'depth_exceeded',
    firstMessage,
    'prefix',
  );
  const second = callAgentRejection(
    'reject-page-2',
    'page-two-agent',
    'forbidden',
    secondMessage,
    'diagnostics',
  );
  const refreshed = callAgentRejection(
    'reject-page-3',
    'page-three-agent',
    'cycle',
    refreshedMessage,
    'json',
  );

  await mockTree(page, () => ({ items: [], nextCursor: null }), {
    root: async () => {
      if (rootDelayMs) {
        await new Promise((resolve) => setTimeout(resolve, rootDelayMs));
      }
      return request('root', 'admitted');
    },
    tools: ({ cursor }) => {
      if (cursor === 'tools-page-2') {
        secondPageReads += 1;
        return {
          tools: secondPageReads === 1 ? [second] : [second, refreshed],
          nextCursor: null,
          delayMs: secondPageReads === 1 ? 150 : 20,
        };
      }
      return { tools: [first], nextCursor: 'tools-page-2' };
    },
    onTools: (cursor) => {
      toolsRequests += 1;
      cursors.push(cursor);
    },
  });

  await page.goto('/requests/root');
  const tree = childRequestsCard(page);
  const toolsCard = toolCallsCard(page);
  await expect(tree.getByText(firstMessage)).toBeVisible();
  await expect(tree.getByText('仅加载了部分工具历史，未创建的调用可能未显示完整。')).toBeVisible();

  rootDelayMs = 20;
  await page.evaluate(() => {
    const loadMore = [...document.querySelectorAll('button')]
      .find((element) => element.textContent?.trim() === '加载更多工具历史');
    loadMore?.click();
    const heading = [...document.querySelectorAll('h3')]
      .find((element) => element.textContent?.includes('请求详情'));
    const header = heading?.parentElement?.parentElement;
    const refresh = [...(header?.querySelectorAll('button') ?? [])]
      .find((element) => element.textContent?.trim() === '刷新');
    refresh?.click();
  });

  await expect(tree.getByText(secondMessage)).toBeVisible();
  await expect(toolsCard).toContainText(secondMessage);
  await expect(tree.getByText('仅加载了部分工具历史，未创建的调用可能未显示完整。')).toHaveCount(0);
  expect(toolsRequests).toBe(2);
  expect(cursors).toEqual([null, 'tools-page-2']);
  await new Promise((resolve) => setTimeout(resolve, 200));
  expect(toolsRequests).toBe(2);

  await toolCallsRefreshButton(page).click();
  await expect(tree.getByText(refreshedMessage)).toBeVisible();
  await expect(tree.getByText(firstMessage)).toBeVisible();
  await expect(tree.getByText(secondMessage)).toBeVisible();
  await expect(toolsCard).toContainText(firstMessage);
  await expect(toolsCard).toContainText(secondMessage);
  await expect(toolsCard).toContainText(refreshedMessage);
  await expect(tree.getByText('仅加载了部分工具历史，未创建的调用可能未显示完整。')).toHaveCount(0);
  expect(toolsRequests).toBe(4);
  expect(cursors).toEqual([null, 'tools-page-2', null, 'tools-page-2']);
});

test('keeps loaded rejections and marks the tree incomplete when tool history fails', async ({ page }) => {
  let toolsRequests = 0;
  const firstMessage = 'rejection must survive a later 503';
  const first = callAgentRejection(
    'reject-preserved',
    'preserved-agent',
    'quota_exceeded',
    firstMessage,
    'json',
  );

  await mockTree(page, () => ({ items: [], nextCursor: null }), {
    tools: ({ requestNumber }) => {
      if (requestNumber === 1) return { tools: [first], nextCursor: null };
      return {
        tools: [],
        nextCursor: null,
        status: 503,
        error: 'tool history is unavailable',
      };
    },
    onTools: () => { toolsRequests += 1; },
  });

  await page.goto('/requests/root');
  const tree = childRequestsCard(page);
  const toolsCard = toolCallsCard(page);
  await expect(tree.getByText(firstMessage)).toBeVisible();

  await toolCallsRefreshButton(page).click();
  await expect.poll(() => toolsRequests).toBe(2);
  await expect(tree.getByText(firstMessage)).toBeVisible();
  await expect(toolsCard).toContainText(firstMessage);
  const incomplete = tree.getByText(/工具历史不完整，未创建的调用可能缺失/);
  await expect(incomplete).toBeVisible();
  await expect(incomplete).toContainText('503');
  await expect(toolsCard.getByText(/工具调用记录暂不可用（503）/)).toBeVisible();
  expect(toolsRequests).toBe(2);
});

test('keeps tool controls usable during a multi-page background refresh', async ({ page }) => {
  const start = Date.parse(request('root').createdAt);
  await page.clock.install({ time: start - 5000 });
  await page.clock.pauseAt(start);
  const background = Promise.withResolvers<void>();
  const cursors: Array<string | null> = [];
  let rootReads = 0;

  await mockTree(page, () => ({ items: [], nextCursor: null }), {
    root: () => request('root', 'admitted', { requestId: `root-read-${++rootReads}` }),
    onTools: (cursor) => cursors.push(cursor),
    tools: async ({ cursor, requestNumber }) => {
      if (requestNumber === 3) await background.promise;
      if (!cursor) return { tools: [], nextCursor: 'page-2' };
      if (cursor === 'page-2') return { tools: [], nextCursor: 'page-3' };
      return {
        tools: [callAgentRejection('page-3-call', 'worker', 'forbidden', 'third-page rejection', 'prefix')],
        nextCursor: null,
      };
    },
  });

  try {
    await page.goto('/requests/root');
    const tree = childRequestsCard(page);
    const treeMore = tree.getByRole('button', { name: '加载更多工具历史' });
    const toolsMore = toolCallsCard(page).getByRole('button', { name: '加载更多', exact: true });
    const refresh = toolCallsRefreshButton(page);
    await expect(tree.getByText(/仅加载了部分工具历史/)).toBeVisible();
    await expect(tree.getByRole('heading', { name: '未创建的调用', exact: true })).toHaveCount(0);
    await treeMore.click();
    await expect.poll(() => cursors.length).toBe(2);
    await expect(treeMore).toBeEnabled();

    for (let read = 2; read <= 4; read += 1) {
      await page.clock.runFor(2000);
      await expect(page.getByText(`root-read-${read}`, { exact: true })).toBeVisible();
    }
    await expect.poll(() => cursors).toEqual([null, 'page-2', null]);
    await expect(refresh).toBeEnabled();
    await expect(refresh.locator('svg')).not.toHaveClass(/animate-spin/);
    await expect(treeMore).toBeEnabled();
    await expect(toolsMore).toBeEnabled();
    await toolsMore.click();
    await expect(tree.getByText('third-page rejection')).toBeVisible();
    expect(cursors).toEqual([null, 'page-2', null, 'page-3']);
  } finally {
    background.resolve();
  }
});

test('shows the unavailable history hint without an empty rejection heading', async ({ page }) => {
  await mockTree(page, () => ({ items: [], nextCursor: null }), {
    tools: () => ({ tools: [], nextCursor: null, status: 503 }),
  });
  await page.goto('/requests/root');
  const tree = childRequestsCard(page);
  await expect(tree.getByText(/工具历史不完整.*503/)).toBeVisible();
  await expect(tree.getByRole('heading', { name: '未创建的调用', exact: true })).toHaveCount(0);
});

test('restarts from page one after invalid cursor and uses the fresh cursor', async ({ page }) => {
  const cursors: Array<string | null> = [];
  await mockTree(page, () => ({ items: [], nextCursor: null }), {
    onTools: (cursor) => cursors.push(cursor),
    tools: ({ cursor, requestNumber }) => {
      if (cursor === 'old-cursor') {
        return { tools: [], nextCursor: null, status: 400, error: 'invalid cursor' };
      }
      if (!cursor) return { tools: [], nextCursor: requestNumber === 1 ? 'old-cursor' : 'new-cursor' };
      return {
        tools: [callAgentRejection('fresh-call', 'worker', 'cycle', 'fresh rejection', 'prefix')],
        nextCursor: null,
      };
    },
  });
  await page.goto('/requests/root');
  const tree = childRequestsCard(page);
  const more = tree.getByRole('button', { name: '加载更多工具历史' });
  await more.click();
  await expect.poll(() => cursors).toEqual([null, 'old-cursor', null]);
  await more.click();
  await expect(tree.getByText('fresh rejection')).toBeVisible();
  expect(cursors).toEqual([null, 'old-cursor', null, 'new-cursor']);
});

test('restarts a multi-page refresh when its cursor becomes invalid', async ({ page }) => {
  const cursors: Array<string | null> = [];
  const old = callAgentRejection('old-call', 'worker', 'cycle', 'old history', 'prefix');
  const fresh = callAgentRejection('fresh-call', 'worker', 'forbidden', 'fresh history', 'prefix');
  await mockTree(page, () => ({ items: [], nextCursor: null }), {
    onTools: (cursor) => cursors.push(cursor),
    tools: ({ cursor, requestNumber }) => {
      if (requestNumber === 2) return { tools: [old], nextCursor: null };
      if (cursor) return { tools: [], nextCursor: null, status: 400, error: 'invalid cursor' };
      if (requestNumber < 5) return { tools: [], nextCursor: 'old-cursor' };
      return { tools: [fresh], nextCursor: null };
    },
  });
  await page.goto('/requests/root');
  const tree = childRequestsCard(page);
  await tree.getByRole('button', { name: '加载更多工具历史' }).click();
  await expect(tree.getByText('old history')).toBeVisible();
  await toolCallsRefreshButton(page).click();
  await expect(tree.getByText('fresh history')).toBeVisible();
  await expect(tree.getByText('old history')).toHaveCount(0);
  expect(cursors).toEqual([null, 'old-cursor', null, 'old-cursor', null]);
});
