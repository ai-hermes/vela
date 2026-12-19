import { test, expect } from '@playwright/test';
import {
  MISSING_ADMIN_TOKEN,
  MISSING_TENANT_KEY,
  adminToken,
  agentId,
  aggregateId,
  allowMutations,
  loginAdminViaPage,
  loginTenantViaHeader,
  tenantKey,
} from './helpers';

test.describe('agents and dedicated aggregate bindings', () => {
  test.beforeEach(() => {
    test.skip(!tenantKey, MISSING_TENANT_KEY);
    test.skip(!adminToken, MISSING_ADMIN_TOKEN);
  });

  test('expand a dedicated Agent bindings panel and optionally reset an aggregate', async ({ page }) => {
    await loginAdminViaPage(page);
    await page.goto('/agents');
    await loginTenantViaHeader(page);
    await expect(page.getByRole('heading', { name: 'Agents', exact: true })).toBeVisible();

    let row = agentId
      ? page.locator('tbody tr').filter({ hasText: agentId })
      : page.locator('tbody tr').filter({ hasText: 'dedicated' });
    if (!agentId) {
      test.skip((await row.count()) === 0, 'no dedicated Agent visible; set E2E_AGENT_ID to target one');
    }
    await expect(row.first()).toBeVisible();
    row = row.first();
    const viewButton = row.getByRole('button', { name: '查看 aggregates' });
    test.skip((await viewButton.count()) === 0, 'target Agent is not dedicated or bindings button is unavailable');
    await viewButton.click();

    await expect(page.getByRole('heading', { name: /Aggregate bindings/ })).toBeVisible();
    await expect(page.getByRole('columnheader', { name: 'generation' })).toBeVisible();
    await expect(page.getByRole('columnheader', { name: 'actorName' })).toBeVisible();
    await expect(page.getByRole('columnheader', { name: 'actorUid' })).toBeVisible();
    await expect(page.getByText('正在加载 aggregate bindings…')).toHaveCount(0);

    const empty = page.getByText('暂无 aggregate binding（首个请求时懒创建）');
    if ((await empty.count()) > 0) {
      await expect(empty).toBeVisible();
      return;
    }

    if (!allowMutations) return;
    test.skip(!aggregateId, 'E2E_AGGREGATE_ID is required for the aggregate mutation test');
    const bindingRow = page.locator('tbody tr').filter({ hasText: aggregateId });
    test.skip((await bindingRow.count()) === 0, `aggregate ${aggregateId} is not visible`);
    const resetButton = bindingRow.first().getByRole('button', { name: 'Reset' });
    const retireButton = bindingRow.first().getByRole('button', { name: 'Retire' });
    const actionButton = (await resetButton.count()) > 0 ? resetButton : retireButton;
    test.skip((await actionButton.count()) === 0, 'no lifecycle action is available for the target aggregate');
    const actionLabel = (await resetButton.count()) > 0 ? 'Reset' : 'Retire';
    page.once('dialog', (dialog) => void dialog.accept());
    await actionButton.click();
    await expect(page.getByText(new RegExp(`${actionLabel} 成功`))).toBeVisible({ timeout: 20_000 });
  });
});
