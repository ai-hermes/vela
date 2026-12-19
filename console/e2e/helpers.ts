import { expect, type Page } from '@playwright/test';

export const tenantKey = process.env.E2E_TENANT_KEY ?? '';
export const adminToken = process.env.E2E_ADMIN_TOKEN ?? '';
export const agentId = process.env.E2E_AGENT_ID ?? '';
export const aggregateId = process.env.E2E_AGGREGATE_ID ?? '';
export const allowMutations = process.env.E2E_ALLOW_MUTATIONS === '1';
export const runLLM = process.env.E2E_RUN_LLM === '1';

export const MISSING_TENANT_KEY = 'E2E_TENANT_KEY is not set; skipping tenant flow';
export const MISSING_ADMIN_TOKEN = 'E2E_ADMIN_TOKEN is not set; skipping admin flow';

export async function loginTenantViaHeader(page: Page, key = tenantKey): Promise<void> {
  await page.locator('#tenant-header-login').fill(key);
  await page.locator('#tenant-header-login-submit').click();
  await expect(page.locator('header')).toContainText('已登录');
}

export async function loginAdminViaPage(page: Page, token = adminToken): Promise<void> {
  await page.goto('/admin');
  await page.locator('#admin-token').fill(token);
  const tenantsLoaded = page.waitForResponse(
    (response) =>
      response.url().includes('/api/admin/v1/tenants') &&
      response.request().method() === 'GET' &&
      response.status() === 200,
  );
  await page.locator('#admin-login-submit').click();
  await tenantsLoaded;
  await expect(page.getByRole('heading', { name: 'Admin', exact: true })).toBeVisible();
}
