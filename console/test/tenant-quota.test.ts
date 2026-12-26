import assert from 'node:assert/strict';
import test from 'node:test';
import { getTenantQuota, setCSRFTokens, updateTenantQuota } from '../src/api/client.ts';
import type { TenantQuotaResponse } from '../src/api/types.ts';
import {
  MAX_DAILY_TOKENS,
  MAX_INT_QUOTA,
  parseQuotaOverride,
  quotaUsagePercent,
} from '../src/lib/tenantQuota.ts';

async function withFetchStub<T>(stub: typeof fetch, fn: () => Promise<T>): Promise<T> {
  const original = globalThis.fetch;
  globalThis.fetch = stub;
  try {
    return await fn();
  } finally {
    globalThis.fetch = original;
  }
}

const quota: TenantQuotaResponse = {
  effective: { maxConcurrent: 16, rpm: 60, dailyTokens: 10_000_000 },
  overrides: { maxConcurrent: null, rpm: 120, dailyTokens: null },
  usage: { concurrent: 3, rpm: 7, dailyTokens: 15_200, day: '2026-12-26' },
};

test('getTenantQuota encodes the tenant id and uses admin cookie auth', async () => {
  let capturedUrl = '';
  let capturedInit: RequestInit | undefined;
  const fakeFetch: typeof fetch = async (input, init) => {
    capturedUrl = String(input);
    capturedInit = init;
    return new Response(JSON.stringify(quota), {
      status: 200,
      headers: { 'Content-Type': 'application/json' },
    });
  };
  const result = await withFetchStub(fakeFetch, async () => getTenantQuota('tenant/one'));
  assert.deepEqual(result, quota);
  assert.equal(capturedUrl, '/api/admin/v1/tenants/tenant%2Fone/quota');
  assert.equal(capturedInit?.method, 'GET');
  assert.equal(capturedInit?.credentials, 'include');
  const headers = (capturedInit?.headers ?? {}) as Record<string, string>;
  assert.equal(headers['X-CSRF-Token'], undefined);
});

test('updateTenantQuota sends a strict PUT body with the admin CSRF token', async () => {
  setCSRFTokens({ admin: 'csrf-admin' });
  try {
    let capturedUrl = '';
    let capturedInit: RequestInit | undefined;
    const fakeFetch: typeof fetch = async (input, init) => {
      capturedUrl = String(input);
      capturedInit = init;
      return new Response(JSON.stringify(quota), {
        status: 200,
        headers: { 'Content-Type': 'application/json' },
      });
    };
    const result = await withFetchStub(fakeFetch, () =>
      updateTenantQuota('tenant-1', {
        maxConcurrent: 0,
        rpm: null,
        dailyTokens: 5_000_000,
      }),
    );
    assert.deepEqual(result, quota);
    assert.equal(capturedUrl, '/api/admin/v1/tenants/tenant-1/quota');
    assert.equal(capturedInit?.method, 'PUT');
    const headers = (capturedInit?.headers ?? {}) as Record<string, string>;
    assert.equal(headers['X-CSRF-Token'], 'csrf-admin');
    assert.equal(headers['Content-Type'], 'application/json');
    assert.deepEqual(JSON.parse(String(capturedInit?.body)), {
      maxConcurrent: 0,
      rpm: null,
      dailyTokens: 5_000_000,
    });
  } finally {
    setCSRFTokens({ admin: null });
  }
});

test('parseQuotaOverride accepts empty, zero, and bounded integers', () => {
  assert.deepEqual(parseQuotaOverride('', MAX_INT_QUOTA), { ok: true, value: null });
  assert.deepEqual(parseQuotaOverride('  ', MAX_INT_QUOTA), { ok: true, value: null });
  assert.deepEqual(parseQuotaOverride('0', MAX_INT_QUOTA), { ok: true, value: 0 });
  assert.deepEqual(parseQuotaOverride(String(MAX_INT_QUOTA), MAX_INT_QUOTA), {
    ok: true,
    value: MAX_INT_QUOTA,
  });
  assert.deepEqual(parseQuotaOverride(String(MAX_DAILY_TOKENS), MAX_DAILY_TOKENS), {
    ok: true,
    value: MAX_DAILY_TOKENS,
  });
});

test('parseQuotaOverride rejects negative, fractional, and out-of-range values', () => {
  for (const value of ['-1', '1.5', 'abc', '1e3', '0x10']) {
    const parsed = parseQuotaOverride(value, MAX_INT_QUOTA);
    assert.equal(parsed.ok, false, `${value} must be rejected`);
  }
  assert.equal(parseQuotaOverride(String(MAX_INT_QUOTA + 1), MAX_INT_QUOTA).ok, false);
  assert.equal(parseQuotaOverride('9007199254740992', MAX_DAILY_TOKENS).ok, false);
});

test('quotaUsagePercent clamps usage and reports unlimited dimensions as null', () => {
  assert.equal(quotaUsagePercent(0, 100), 0);
  assert.equal(quotaUsagePercent(50, 100), 50);
  assert.equal(quotaUsagePercent(150, 100), 100);
  assert.equal(quotaUsagePercent(10, 0), null);
  assert.equal(quotaUsagePercent(10, Number.NaN), null);
});
