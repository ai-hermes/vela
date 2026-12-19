import { test, expect } from '@playwright/test';
import { MISSING_TENANT_KEY, tenantKey, loginTenantViaHeader } from './helpers';

test.describe('console auth and session restore', () => {
  test.beforeEach(() => {
    test.skip(!tenantKey, MISSING_TENANT_KEY);
  });

  test('tenant login survives reload, navigates pages, and logout returns to login', async ({ page }) => {
    await page.goto('/');
    await loginTenantViaHeader(page);

    await page.getByRole('link', { name: 'Agents' }).click();
    await expect(page.getByRole('heading', { name: 'Agents', exact: true })).toBeVisible();
    await page.getByRole('link', { name: 'Playground' }).click();
    await expect(page.getByRole('heading', { name: 'Playground', exact: true })).toBeVisible();

    // Refresh restores the session from the HttpOnly cookie via GET /auth/session.
    const sessionResponse = page.waitForResponse(
      (response) => response.url().includes('/api/auth/session') && response.status() === 200,
    );
    await page.reload();
    await sessionResponse;
    await expect(page.locator('header')).toContainText('已登录');
    await expect(page.locator('#tenant-header-login')).toHaveCount(0);

    await page.getByRole('button', { name: '退出 Tenant' }).click();
    await expect(page.locator('#tenant-header-login')).toBeVisible();
  });

  test('invalid tenant key shows the 401 error message', async ({ page }) => {
    await page.goto('/agents');
    const loginForm = page.locator('form').filter({ has: page.locator('#tenant-api-key') });
    await loginForm.locator('#tenant-api-key').fill('invalid-e2e-tenant-key');
    await loginForm.getByRole('button', { name: '登录', exact: true }).click();
    await expect(page.getByText('tenant API key 无效或已撤销（401）').first()).toBeVisible();
  });
});
