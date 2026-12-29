import { expect, test } from '@playwright/test';
import type { ProducedArtifact, Request, SessionStatusResponse } from '../src/api/types';

test('a 410 from the presigned download shows an alert and does not save a file', async ({ page }) => {
  const timestamp = '2026-12-26T00:00:00Z';
  const uri = 'vela-artifact://artifacts/tenant-a/art-1';
  const item: ProducedArtifact = {
    artifact: {
      id: 'art-1',
      tenantId: 'tenant-a',
      uri,
      name: 'report.pdf',
      state: 'uploaded',
      source: 'agent',
      createdAt: timestamp,
      updatedAt: timestamp,
      uploadExpiresAt: timestamp,
    },
    ref: { uri },
  };
  const request: Request = {
    id: 'req-1',
    tenantId: 'tenant-a',
    agentId: 'agent-a',
    harnessId: 'harness-a',
    requestId: 'client-req-1',
    aggregateId: 'aggregate-a',
    promptHash: 'hash',
    promptPreview: 'Generate a report',
    promptTruncated: false,
    status: 'completed',
    producedArtifacts: [item],
    createdAt: timestamp,
    updatedAt: timestamp,
  };
  const session: SessionStatusResponse = {
    tenant: { tenantId: 'tenant-a', csrfToken: 'test', expiresAt: '2099-01-01T00:00:00Z' },
    admin: null,
  };
  const tokenPath = '/v1/artifacts/download/token-123';
  await page.route('**/api/auth/session', (route) => route.fulfill({ json: session }));
  await page.route('**/api/v1/agents', (route) => route.fulfill({ json: { agents: [] } }));
  await page.route('**/api/v1/requests?parentRequestId=**', (route) =>
    route.fulfill({ json: { items: [], nextCursor: null } }),
  );
  await page.route('**/api/v1/requests/req-1', (route) => route.fulfill({ json: { request } }));
  await page.route('**/api/v1/requests/req-1/tools**', (route) => route.fulfill({ json: { items: [] } }));
  await page.route('**/api/v1/callback-deliveries?**', (route) => route.fulfill({ json: { items: [] } }));
  await page.route('**/api/v1/artifacts/art-1/download-url', (route) =>
    route.fulfill({ json: { ...item, download: { url: tokenPath, method: 'GET', expiresAt: timestamp } } }),
  );
  await page.route(`**/api${tokenPath}`, (route) =>
    route.fulfill({ status: 410, json: { error: 'artifact has expired' } }),
  );
  await page.addInitScript(() => {
    const click = HTMLAnchorElement.prototype.click;
    HTMLAnchorElement.prototype.click = function () {
      if (this.hasAttribute('download')) document.body.dataset.downloadTriggered = 'true';
      click.call(this);
    };
  });

  await page.goto('/requests/req-1');
  const download = page.getByRole('button', { name: '下载', exact: true });
  await download.click();
  await expect(page.getByRole('alert')).toHaveText('下载失败：HTTP 410（artifact has expired）');
  await expect(page.locator('body[data-download-triggered]')).toHaveCount(0);
  await expect(download).toBeEnabled();
});
