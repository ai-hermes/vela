import { test, expect } from '@playwright/test';
import {
  MISSING_TENANT_KEY,
  loginTenantViaHeader,
  runLLM,
  tenantKey,
} from './helpers';

test.describe('playground', () => {
  test.beforeEach(() => {
    test.skip(!tenantKey, MISSING_TENANT_KEY);
  });

  test('form validates aggregateId without calling the LLM', async ({ page }) => {
    await page.goto('/');
    await loginTenantViaHeader(page);
    const select = page.locator('#agent');
    await expect(select).toBeVisible();
    test.skip(await select.isDisabled(), 'no Agent available in this environment');

    await page.locator('#prompt').fill('e2e validation prompt');
    await page.locator('#aggregateId').fill('INVALID_ID');
    await page.getByRole('button', { name: '提交请求' }).click();
    await expect(
      page.getByText('aggregateId 必须是 DNS-1123 label', { exact: false }),
    ).toBeVisible();
  });

  test('submit a prompt and wait for the SSE terminal status', async ({ page }) => {
    test.skip(!runLLM, 'E2E_RUN_LLM=1 is required to call the LLM');
    test.setTimeout(240_000);
    await page.goto('/');
    await loginTenantViaHeader(page);
    const select = page.locator('#agent');
    await expect(select).toBeVisible();
    test.skip(await select.isDisabled(), 'no Agent available in this environment');

    await page.locator('#prompt').fill('e2e playground smoke test');
    await page.getByRole('button', { name: '提交请求' }).click();

    const statusCard = page.locator('.rounded-xl').filter({ hasText: '请求状态' });
    await expect(
      statusCard.getByText('已完成').or(statusCard.getByText('失败')),
    ).toBeVisible({ timeout: 180_000 });
  });
});
