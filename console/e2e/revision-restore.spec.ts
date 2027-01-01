import { expect, test, type Page } from '@playwright/test';

const expiresAt = '2099-01-01T00:00:00Z';
const tenantSession = { tenantId: 'tenant-a', csrfToken: 'csrf-tenant-a', expiresAt };
const adminSession = { csrfToken: 'csrf-admin', expiresAt };
const agent = {
  id: 'agent-1',
  tenantId: 'tenant-a',
  name: 'catalog',
  enabled: true,
  isDefault: false,
  isolationPolicy: 'shared',
  createdAt: '2026-12-01T00:00:00Z',
};
const sourceId = 'rev_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa';
const copyId = 'rev_bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb';
const revisionsPath = '/admin/v1/tenants/tenant-a/agents/agent-1/config-revisions';
const listEndpoint = (url: URL) => url.pathname === `/api${revisionsPath}`;

function revision(overrides: Record<string, unknown> = {}) {
  return {
    tenantId: 'tenant-a',
    agentId: 'agent-1',
    revisionId: sourceId,
    digest: `sha256:${'a'.repeat(64)}`,
    status: 'archived',
    config: {
      mcpServers: {
        catalog: {
          transport: 'http',
          url: 'https://catalog.example.com/mcp',
          auth: { credentialRef: 'catalog-read' },
        },
      },
    },
    createdBy: 'admin-token:abcd',
    createdAt: '2026-12-22T12:00:00Z',
    updatedAt: '2026-12-22T12:00:00Z',
    activatedAt: '2026-12-22T13:00:00Z',
    ...overrides,
  };
}

async function restoreSession(page: Page, { withAdmin = true } = {}) {
  await page.route('**/api/auth/session', (route) => route.fulfill({
    json: { tenant: tenantSession, admin: withAdmin ? adminSession : null },
  }));
}

test('renders revisions with MCP servers and enables Restore only for an archived active revision', async ({ page }) => {
  await restoreSession(page);
  await page.route('**/api/v1/agents', (route) => route.fulfill({ json: { agents: [agent] } }));
  await page.route(listEndpoint, (route) => {
    expect(route.request().method()).toBe('GET');
    return route.fulfill({
      json: {
        revisions: [
          revision(),
          revision({
            revisionId: 'rev_active',
            status: 'active',
            activatedAt: '2026-12-23T00:00:00Z',
            config: {},
          }),
        ],
        nextCursor: null,
      },
    });
  });

  await page.goto('/agents');
  await page.getByRole('button', { name: '查看 revisions' }).click();
  await expect(page.locator(`#revision-${sourceId}`)).toContainText(sourceId);
  await expect(page.locator(`#revision-${sourceId}`)).toContainText('https://catalog.example.com/mcp');
  await expect(page.locator(`#revision-${sourceId}`)).toContainText('catalog-read');
  await expect(page.getByText('恢复自', { exact: true })).toHaveCount(0);
  const sourceRestore = page.locator(`#revision-${sourceId}`).getByRole('button', { name: 'Restore', exact: true });
  await expect(sourceRestore).toBeEnabled();
  const activeRestore = page.locator('#revision-rev_active').getByRole('button', { name: 'Restore', exact: true });
  await expect(activeRestore).toBeDisabled();
  await expect(activeRestore).toHaveAccessibleDescription(/当前生效/);
});

test('restores an archived revision, shows the pending copy and links to it', async ({ page }) => {
  await restoreSession(page);
  await page.route('**/api/v1/agents', (route) => route.fulfill({ json: { agents: [agent] } }));
  let listCalls = 0;
  await page.route(listEndpoint, async (route) => {
    listCalls++;
    const revisions = listCalls === 1
      ? [revision()]
      : [
          revision({ revisionId: copyId, status: 'pending_approval', activatedAt: null, restoredFrom: sourceId }),
          revision(),
        ];
    await route.fulfill({ json: { revisions, nextCursor: null } });
  });
  const keys: Array<string | undefined> = [];
  await page.route(`**/api${revisionsPath}/${sourceId}/restore`, async (route) => {
    expect(route.request().method()).toBe('POST');
    expect(route.request().headers()['x-csrf-token']).toBe('csrf-admin');
    expect(route.request().postData()).toBeNull();
    keys.push(route.request().headers()['idempotency-key']);
    await route.fulfill({
      status: 201,
      headers: { Location: `${revisionsPath}/${copyId}` },
      json: { revision: { revisionId: copyId, status: 'pending_approval' } },
    });
  });

  await page.goto('/agents');
  await page.getByRole('button', { name: '查看 revisions' }).click();
  await page.locator(`#revision-${sourceId}`).getByRole('button', { name: 'Restore', exact: true }).click();
  const status = page.locator(`#revision-${sourceId}`).getByRole('status');
  await expect(status).toContainText('待审批（pending_approval）');
  await expect(status).toContainText('请由另一位管理员批准');
  const link = page.getByRole('link', { name: copyId });
  await expect(link).toHaveAttribute('href', `#revision-${copyId}`);
  await expect(page.locator(`#revision-${copyId}`)).toBeVisible();
  await expect(page.locator(`#revision-${copyId}`)).toContainText('恢复成功');
  await expect(page.locator(`#revision-${copyId}`)).toContainText(`恢复自 ${sourceId}`);
  await expect(page.locator(`#revision-${copyId}`)).toContainText('pending_approval');
  expect(keys[0]).toMatch(/^[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$/);
  // StrictMode double-mounts the panel in dev, so the restore refresh is the
  // second-or-later list call.
  expect(listCalls).toBeGreaterThanOrEqual(2);
});

test('reuses the idempotency key on replay after a restore 503', async ({ page }) => {
  await restoreSession(page);
  await page.route('**/api/v1/agents', (route) => route.fulfill({ json: { agents: [agent] } }));
  let listCalls = 0;
  await page.route(listEndpoint, async (route) => {
    listCalls++;
    const revisions = listCalls === 1
      ? [revision()]
      : [
          revision({ revisionId: copyId, status: 'pending_approval', activatedAt: null, restoredFrom: sourceId }),
          revision(),
        ];
    await route.fulfill({ json: { revisions, nextCursor: null } });
  });
  const keys: Array<string | undefined> = [];
  await page.route(`**/api${revisionsPath}/${sourceId}/restore`, async (route) => {
    keys.push(route.request().headers()['idempotency-key']);
    if (keys.length === 1) {
      return route.fulfill({
        status: 503,
        json: { error: 'operation unavailable' },
      });
    }
    await route.fulfill({ status: 200, json: { revision: { revisionId: copyId, status: 'pending_approval' } } });
  });

  await page.goto('/agents');
  await page.getByRole('button', { name: '查看 revisions' }).click();
  const source = page.locator(`#revision-${sourceId}`);
  await source.getByRole('button', { name: 'Restore', exact: true }).click();
  await expect(source.getByRole('status')).toContainText('副本状态未确认');
  await expect(source.getByRole('status')).toContainText('使用原幂等键重试');
  await source.getByRole('button', { name: '重试 Restore' }).click();
  await expect(source.getByRole('status')).toContainText('待审批（pending_approval）');
  await expect(page.locator(`#revision-${copyId}`)).toBeVisible();
  await expect(page.locator(`#revision-${copyId}`)).toContainText('pending_approval');
  expect(keys[0]).toMatch(/^[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$/);
  expect(keys).toEqual([keys[0], keys[0]]);
});

for (const terminalStatus of ['rejected', 'archived'] as const) {
  test(`starts a new restore operation after the copy is ${terminalStatus}`, async ({ page }) => {
    await restoreSession(page);
    await page.route('**/api/v1/agents', (route) => route.fulfill({ json: { agents: [agent] } }));
    const secondCopyId = 'rev_cccccccccccccccccccccccccccccccc';
    await page.route(listEndpoint, async (route) => {
      await route.fulfill({ json: { revisions: [revision()], nextCursor: null } });
    });
    const keys: Array<string | undefined> = [];
    await page.route(`**/api${revisionsPath}/${sourceId}/restore`, async (route) => {
      keys.push(route.request().headers()['idempotency-key']);
      if (keys.length === 1) {
        return route.fulfill({
          status: 201,
          headers: { Location: `${revisionsPath}/${copyId}` },
          json: { revision: { revisionId: copyId, status: 'pending_approval' } },
        });
      }
      if (keys.length === 2) {
        return route.fulfill({
          status: 200,
          headers: { Location: `${revisionsPath}/${copyId}` },
          json: { revision: { revisionId: copyId, status: terminalStatus } },
        });
      }
      return route.fulfill({
        status: 201,
        headers: { Location: `${revisionsPath}/${secondCopyId}` },
        json: { revision: { revisionId: secondCopyId, status: 'pending_approval' } },
      });
    });

    await page.goto('/agents');
    await page.getByRole('button', { name: '查看 revisions' }).click();
    const source = page.locator(`#revision-${sourceId}`);
    const storedKeys = () => page.evaluate(
      () => Object.keys(sessionStorage).filter((key) => key.startsWith('vela:restore:')),
    );
    await source.getByRole('button', { name: 'Restore', exact: true }).click();
    await expect(source.getByRole('status')).toContainText('待审批（pending_approval）');
    expect(await storedKeys()).toHaveLength(1);

    await source.getByRole('button', { name: '刷新审批状态' }).click();
    await expect(source.getByRole('status')).toContainText(
      terminalStatus === 'rejected' ? '已被拒绝' : '已归档',
    );
    await expect(source.getByRole('button', { name: 'Restore', exact: true })).toBeEnabled();
    expect(await storedKeys()).toHaveLength(0);

    await source.getByRole('button', { name: 'Restore', exact: true }).click();
    await expect(source.getByRole('status')).toContainText(`${secondCopyId} 待审批（pending_approval）`);
    expect(keys).toHaveLength(3);
    expect(keys[1]).toBe(keys[0]);
    expect(keys[2]).toBeTruthy();
    expect(keys[2]).not.toBe(keys[0]);
  });
}

for (const error of ['config revision is not restorable', 'idempotency key conflict']) {
  test(`reports a 409 restore failure (${error}) without changing the list`, async ({ page }) => {
    await restoreSession(page);
    await page.route('**/api/v1/agents', (route) => route.fulfill({ json: { agents: [agent] } }));
    let listCalls = 0;
    await page.route(listEndpoint, async (route) => {
      listCalls++;
      await route.fulfill({ json: { revisions: [revision()], nextCursor: null } });
    });
    await page.route(`**/api${revisionsPath}/${sourceId}/restore`, (route) => route.fulfill({
      status: 409,
      json: { error },
    }));

    await page.goto('/agents');
    await page.getByRole('button', { name: '查看 revisions' }).click();
    const source = page.locator(`#revision-${sourceId}`);
    await expect(source).toBeVisible();
    const listCallsBefore = listCalls;
    await source.getByRole('button', { name: 'Restore', exact: true }).click();
    await expect(source.getByRole('alert')).toContainText('HTTP 409');
    await expect(source).toBeVisible();
    expect(listCalls).toBe(listCallsBefore);
  });
}

test('clears the admin session and blocks the list when the revisions API returns 401', async ({ page }) => {
  await restoreSession(page);
  await page.route('**/api/v1/agents', (route) => route.fulfill({ json: { agents: [agent] } }));
  await page.route(listEndpoint, (route) => route.fulfill({ status: 401, json: { error: 'unauthorized' } }));

  await page.goto('/agents');
  await page.getByRole('button', { name: '查看 revisions' }).click();
  await expect(page.getByText(/未登录 admin：查看 config revisions/)).toBeVisible();
  await expect(page.getByText(sourceId)).toHaveCount(0);
});

test('reports a 403 restore failure without changing the list', async ({ page }) => {
  await restoreSession(page);
  await page.route('**/api/v1/agents', (route) => route.fulfill({ json: { agents: [agent] } }));
  await page.route(listEndpoint, (route) => route.fulfill({ json: { revisions: [revision()], nextCursor: null } }));
  await page.route(`**/api${revisionsPath}/${sourceId}/restore`, (route) => route.fulfill({
    status: 403,
    json: { error: 'admin principal is unavailable' },
  }));

  await page.goto('/agents');
  await page.getByRole('button', { name: '查看 revisions' }).click();
  await page.locator(`#revision-${sourceId}`).getByRole('button', { name: 'Restore', exact: true }).click();
  await expect(page.getByRole('alert')).toContainText('HTTP 403');
  await expect(page.getByText(sourceId)).toBeVisible();
});

test('a non-admin session is blocked from viewing revisions without querying the API', async ({ page }) => {
  await restoreSession(page, { withAdmin: false });
  await page.route('**/api/v1/agents', (route) => route.fulfill({ json: { agents: [agent] } }));
  let revisionsRequests = 0;
  page.on('request', (request) => {
    if (listEndpoint(new URL(request.url()))) revisionsRequests++;
  });

  await page.goto('/agents');
  await page.getByRole('button', { name: '查看 revisions' }).click();
  await expect(page.getByText(/未登录 admin：查看 config revisions/)).toBeVisible();
  await expect(page.getByText(sourceId)).toHaveCount(0);
  expect(revisionsRequests).toBe(0);
});
