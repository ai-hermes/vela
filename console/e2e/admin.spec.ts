import { test, expect } from '@playwright/test';
import {
  MISSING_ADMIN_TOKEN,
  adminToken,
  allowMutations,
  loginAdminViaPage,
} from './helpers';

test.describe('admin console', () => {
  test.beforeEach(() => {
    test.skip(!adminToken, MISSING_ADMIN_TOKEN);
  });

  test('admin login lists tenants and API keys, and validates register-agent form', async ({ page }) => {
    await loginAdminViaPage(page);
    await expect(page.getByRole('heading', { name: '租户', exact: true })).toBeVisible();
    await expect(page.getByRole('heading', { name: '注册 Agent', exact: true })).toBeVisible();

    // Register form validation is client-side and performs no mutation.
    await page.locator('#register-agent-tenant').fill('vela');
    await page.locator('#register-agent-name').fill('');
    await page.locator('#register-agent-submit').click();
    await expect(page.getByText('请输入 Agent name')).toBeVisible();

    const rows = page.locator('tbody tr').filter({ has: page.getByRole('button', { name: '查看 API keys' }) });
    const count = await rows.count();
    if (count > 0) {
      const keysLoaded = page.waitForResponse(
        (response) =>
          response.url().includes('/api-keys') &&
          response.request().method() === 'GET' &&
          response.status() === 200,
      );
      await rows.first().getByRole('button', { name: '查看 API keys' }).click();
      await keysLoaded;
      await expect(page.getByRole('heading', { name: /API keys/ })).toBeVisible();
    } else {
      await expect(page.getByText('暂无租户')).toBeVisible();
    }
  });

  test('issue and revoke an API key when mutations are allowed', async ({ page }) => {
    test.skip(!allowMutations, 'E2E_ALLOW_MUTATIONS=1 is required for mutation tests');
    await loginAdminViaPage(page);

    const rows = page.locator('tbody tr').filter({ has: page.getByRole('button', { name: '查看 API keys' }) });
    test.skip((await rows.count()) === 0, 'no tenant available for API key mutation test');
    const keysLoaded = page.waitForResponse(
      (response) =>
        response.url().includes('/api-keys') &&
        response.request().method() === 'GET' &&
        response.status() === 200,
    );
    await rows.first().getByRole('button', { name: '查看 API keys' }).click();
    await keysLoaded;

    const issued = page.waitForResponse(
      (response) =>
        response.url().includes('/api-keys') &&
        response.request().method() === 'POST' &&
        response.status() === 201,
    );
    await page.getByRole('button', { name: '签发 API key' }).click();
    await issued;
    await expect(page.getByText('明文 API key 只显示一次，请立即保存')).toBeVisible();
    const keyId = (await page.locator('span', { hasText: 'key id:' }).locator('code').textContent())?.trim();
    expect(keyId).toBeTruthy();

    const revoked = page.waitForResponse(
      (response) =>
        response.url().includes('/api-keys/') &&
        response.request().method() === 'DELETE' &&
        response.status() === 204,
    );
    page.once('dialog', (dialog) => void dialog.accept());
    const keyRow = page
      .locator('tbody tr')
      .filter({ has: page.locator('code', { hasText: keyId ?? '__missing__' }) });
    await keyRow.getByRole('button', { name: '撤销' }).click();
    await revoked;
    await expect(page.getByText(`API key ${keyId} 已撤销`)).toBeVisible();
  });
});
