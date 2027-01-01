import { expect, test, type Page } from '@playwright/test';
import { loginTenantViaHeader } from './helpers';

const auditEndpoint = (url: URL) => url.pathname === '/api/v1/audit-events';
const expiresAt = '2099-01-01T00:00:00Z';
const tenantSession = (tenantId: string) => ({
  tenantId,
  csrfToken: `csrf-${tenantId}`,
  expiresAt,
});

function auditPage(id: string, nextCursor: string | null = null) {
  return {
    items: [{
      id,
      event: 'config_revision.activate',
      result: 'success',
      actor: 'admin',
      attrs: { agentId: 'agent-1', revisionId: 'revision-1' },
      occurredAt: '2026-12-30T11:59:59Z',
      createdAt: '2026-12-30T12:00:00Z',
    }],
    nextCursor,
  };
}

async function restoreTenant(page: Page) {
  await page.route('**/api/auth/session', (route) => route.fulfill({
    json: { tenant: tenantSession('tenant-a'), admin: null },
  }));
}

test('opens the tenant audit page from the sidebar and pages with the opaque cursor', async ({ page }) => {
  const cursor = 'opaque+/=&?';
  const queries: Record<string, string>[] = [];
  await restoreTenant(page);
  await page.route('**/api/v1/agents', (route) => route.fulfill({ json: { agents: [] } }));
  await page.route(auditEndpoint, (route) => {
    expect(route.request().method()).toBe('GET');
    const query = Object.fromEntries(new URL(route.request().url()).searchParams);
    queries.push(query);
    return route.fulfill({ json: query.cursor ? auditPage('event-2') : auditPage('event-1', cursor) });
  });

  await page.goto('/');
  const link = page.getByRole('link', { name: '审计事件' });
  await link.click();
  await expect(page).toHaveURL(/\/audit-events$/);
  await expect(link).toHaveAttribute('aria-current', 'page');
  await expect(page.getByRole('heading', { name: '租户审计事件' })).toBeVisible();
  await expect(page.getByText('event-1', { exact: true })).toBeVisible();

  const next = page.getByRole('button', { name: '下一页' });
  await next.click();
  await expect(page.getByText('event-2', { exact: true })).toBeVisible();
  await expect(page.getByText('event-1', { exact: true })).toHaveCount(0);
  await expect(next).toBeDisabled();
  await page.getByRole('button', { name: '返回第一页' }).click();
  await expect(page.getByText('event-1', { exact: true })).toBeVisible();
  expect(queries).toEqual([{ limit: '50' }, { limit: '50', cursor }, { limit: '50' }]);
});

test('an admin-only session is prompted to sign in as a tenant without querying audit events', async ({ page }) => {
  let requests = 0;
  page.on('request', (request) => {
    if (auditEndpoint(new URL(request.url()))) requests++;
  });
  await page.route('**/api/auth/session', (route) => route.fulfill({
    json: { tenant: null, admin: { csrfToken: 'csrf-admin', expiresAt } },
  }));

  await page.goto('/audit-events');
  await expect(page.getByRole('heading', { name: '需要登录 Tenant' })).toBeVisible();
  await expect(page.getByRole('table')).toHaveCount(0);
  expect(requests).toBe(0);
});

for (const status of [401, 403]) {
  test(`handles an audit API ${status} without displaying results`, async ({ page }) => {
    await restoreTenant(page);
    await page.route(auditEndpoint, (route) => route.fulfill({
      status,
      json: { error: 'internal diagnostic' },
    }));

    const rejected = page.waitForResponse((response) =>
      auditEndpoint(new URL(response.url())) && response.status() === status,
    );
    await page.goto('/audit-events');
    await rejected;

    if (status === 401) {
      await expect(page.getByRole('heading', { name: '需要登录 Tenant' })).toBeVisible();
      await expect(page.locator('#tenant-header-login')).toBeVisible();
    } else {
      await expect(page.getByRole('alert')).toHaveText('当前租户会话没有查看审计事件的权限。');
      await expect(page.getByRole('button', { name: '退出 Tenant' })).toBeVisible();
    }
    await expect(page.getByRole('table')).toHaveCount(0);
    await expect(page.getByText('internal diagnostic')).toHaveCount(0);
  });
}

test('switching tenants on the audit route clears the old rows and starts without a cursor', async ({ page }) => {
  await restoreTenant(page);
  let tenantId = 'tenant-a';
  await page.route('**/api/auth/logout', (route) => route.fulfill({ status: 204 }));
  await page.route('**/api/auth/tenant/login', (route) => {
    expect(route.request().postDataJSON()).toEqual({ apiKey: 'test-key-b' });
    tenantId = 'tenant-b';
    return route.fulfill({ json: { kind: 'tenant', ...tenantSession(tenantId) } });
  });

  const tenantBResponse = Promise.withResolvers<void>();
  await page.route(auditEndpoint, async (route) => {
    const query = new URL(route.request().url()).searchParams;
    if (tenantId === 'tenant-a') {
      const json = query.has('cursor') ? auditPage('event-a2') : auditPage('event-a1', 'cursor-a');
      await route.fulfill({ json });
      return;
    }
    expect(Object.fromEntries(query)).toEqual({ limit: '50' });
    await tenantBResponse.promise;
    await route.fulfill({ json: auditPage('event-b1') });
  });

  const table = page.getByRole('table', { name: '租户审计事件' });
  try {
    await page.goto('/audit-events');
    await expect(table.getByText('event-a1', { exact: true })).toBeVisible();
    await page.getByRole('button', { name: '下一页' }).click();
    await expect(table.getByText('event-a2', { exact: true })).toBeVisible();

    await page.getByRole('button', { name: '退出 Tenant' }).click();
    await expect(page.getByRole('heading', { name: '需要登录 Tenant' })).toBeVisible();
    await expect(table).toHaveCount(0);

    await loginTenantViaHeader(page, 'test-key-b');
    await expect(page.locator('header').getByText('tenant-b', { exact: true })).toBeVisible();
    await expect(page.getByRole('status')).toHaveText('正在加载审计事件…');
    await expect(table).toHaveCount(0);
  } finally {
    tenantBResponse.resolve();
  }

  await expect(table.getByText('event-b1', { exact: true })).toBeVisible();
  await expect(table.getByText(/^event-a[12]$/)).toHaveCount(0);
});
