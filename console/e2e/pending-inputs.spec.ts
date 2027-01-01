import { expect, test } from '@playwright/test';
import type { Request, SubmitRequestInputBody } from '../src/api/types';

test('tool recovery is read-only until enabled and submits only recovery decisions', async ({ page }) => {
  const pendingInputs: Request['pendingInputs'] = ['approve', 'reject'].map((decision) => ({
    id: `tr_${decision}`,
    kind: 'tool_recovery',
    name: `write-${decision}`,
    arguments: { path: 'saved.txt' },
    deadlineAt: '2099-01-01T00:00:00Z',
  }));
  const request: Request = {
    id: 'recovery', tenantId: 'tenant-a', agentId: 'agent-a', harnessId: 'harness-a',
    requestId: 'recovery', aggregateId: 'default', promptHash: 'hash', promptPreview: 'Run a task',
    promptTruncated: false, status: 'admitted', waiting: true, pendingInputs,
    createdAt: '2026-12-28T00:00:00Z', updatedAt: '2026-12-28T00:00:00Z',
  };
  const submitted: SubmitRequestInputBody[] = [];
  let approvals = 'live';
  await page.route('**/api/auth/session', (route) => route.fulfill({ json: {
    tenant: { tenantId: 'tenant-a', csrfToken: 'test', expiresAt: '2099-01-01T00:00:00Z' },
    admin: null,
  } }));
  await page.route('**/api/v1/requests/recovery', (route) => route.fulfill({ json: { request } }));
  await page.route('**/api/v1/agents', (route) => route.fulfill({ json: { agents: [] } }));
  await page.route('**/api/v1/callback-deliveries?**', (route) =>
    route.fulfill({ json: { items: [], nextCursor: null } }),
  );
  await page.route('**/api/v1/requests/recovery/capabilities', (route) => route.fulfill({ json: {
    capabilities: { features: { approvals } },
  } }));
  await page.route('**/api/v1/requests/recovery/tools**', (route) =>
    route.fulfill({ json: { tools: [], nextCursor: null } }),
  );
  await page.route('**/api/v1/requests?*', (route) => route.fulfill({ json: { items: [] } }));
  await page.route('**/api/v1/requests/recovery/input', (route) => {
    const body: SubmitRequestInputBody = route.request().postDataJSON();
    submitted.push(body);
    request.pendingInputs = request.pendingInputs?.filter((input) => input.id !== body.target);
    return route.fulfill({ status: 202, json: { requestId: request.id, inputId: body.target, accepted: true } });
  });

  await page.goto('/requests/recovery');
  const readonly = page.getByRole('region', { name: '待处理输入（只读）：tr_approve' });
  await expect(readonly.getByText('工具恢复')).toBeVisible();
  await expect(readonly.getByRole('button')).toHaveCount(0);

  approvals = 'live+decisions';
  await page.reload();
  const approve = page.getByRole('region', { name: '待恢复：write-approve' });
  const reject = page.getByRole('region', { name: '待恢复：write-reject' });
  await expect(approve.getByText(/可能重复产生副作用/)).toBeVisible();
  await expect(approve.getByText(/saved.txt/)).toBeVisible();
  await expect(approve.getByLabel('拒绝原因（可选）')).toBeVisible();
  await expect(approve.getByRole('textbox')).toHaveCount(1);
  await approve.getByRole('button', { name: '批准重试' }).click();
  await expect(approve).toHaveCount(0);
  await expect(reject).toBeVisible();
  await reject.getByLabel('拒绝原因（可选）').fill('结果未知');
  await reject.getByRole('button', { name: '拒绝重试' }).click();
  await expect(reject).toHaveCount(0);
  expect(submitted).toEqual([
    { idempotencyKey: expect.any(String), target: 'tr_approve', kind: 'approve', payload: {} },
    { idempotencyKey: expect.any(String), target: 'tr_reject', kind: 'reject', payload: { reason: '结果未知' } },
  ]);
});
