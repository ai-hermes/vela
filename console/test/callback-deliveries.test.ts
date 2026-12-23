import assert from 'node:assert/strict';
import test from 'node:test';
import {
  ApiError,
  listAdminCallbackDeliveries,
  listCallbackDeliveries,
  redriveAdminCallbackDelivery,
  redriveCallbackDelivery,
  setCSRFTokens,
} from '../src/api/client.ts';
import type {
  CallbackDeliveryListResponse,
  CallbackDeliveryResponse,
} from '../src/api/types.ts';
import {
  callbackDeliveryStatusMeta,
  callbackRedriveConfirm,
  describeCallbackDeliveriesError,
  describeCallbackRedriveError,
  isCallbackDeliveryUUID,
  validateCallbackDeliveryFilters,
} from '../src/lib/callbackDeliveries.ts';

async function withFetchStub<T>(stub: typeof fetch, fn: () => Promise<T>): Promise<T> {
  const original = globalThis.fetch;
  globalThis.fetch = stub;
  try {
    return await fn();
  } finally {
    globalThis.fetch = original;
  }
}

const delivery = {
  id: '11111111-1111-4111-8111-111111111111',
  endpointId: '22222222-2222-4222-8222-222222222222',
  requestId: '33333333-3333-4333-8333-333333333333',
  event: 'request.failed' as const,
  status: 'dead' as const,
  attempts: 7,
  lastError: 'http_status',
  lastStatusCode: 500,
  createdAt: '2026-12-23T08:00:00Z',
  deliveredAt: null,
  deadAt: '2026-12-23T09:00:00Z',
};

test('listCallbackDeliveries uses tenant auth, builds filters/pagination, and parses safe records', async () => {
  const payload: CallbackDeliveryListResponse = { items: [delivery], nextCursor: 'cursor-2' };
  const calls: Array<{ url: string; init: RequestInit | undefined }> = [];
  const fakeFetch: typeof fetch = async (input, init) => {
    calls.push({ url: String(input), init });
    return new Response(JSON.stringify(payload), {
      status: 200,
      headers: { 'Content-Type': 'application/json' },
    });
  };
  const result = await withFetchStub(fakeFetch, async () => {
    const first = await listCallbackDeliveries({
      status: 'dead',
      event: 'request.failed',
      requestId: 'req-1',
      endpointId: 'ep-1',
      limit: 10,
      cursor: 'page 2',
    });
    const second = await listCallbackDeliveries({
      status: '',
      event: '',
      requestId: '   ',
      endpointId: '',
    });
    return { first, second };
  });
  assert.deepEqual(result.first, payload);
  assert.equal(
    calls[0].url,
    '/api/v1/callback-deliveries?status=dead&event=request.failed&requestId=req-1&endpointId=ep-1&limit=10&cursor=page+2',
  );
  assert.equal(calls[1].url, '/api/v1/callback-deliveries');
  for (const call of calls) {
    assert.equal(call.init?.method, 'GET');
    assert.equal(call.init?.credentials, 'include');
    const headers = (call.init?.headers ?? {}) as Record<string, string>;
    assert.equal(headers.Authorization, undefined);
    assert.equal(headers['X-CSRF-Token'], undefined);
    assert.equal(headers.Accept, 'application/json');
  }
});

test('listAdminCallbackDeliveries encodes tenantId and uses admin cookie auth', async () => {
  const payload: CallbackDeliveryListResponse = { items: [], nextCursor: null };
  let capturedUrl = '';
  let capturedInit: RequestInit | undefined;
  const fakeFetch: typeof fetch = async (input, init) => {
    capturedUrl = String(input);
    capturedInit = init;
    return new Response(JSON.stringify(payload), {
      status: 200,
      headers: { 'Content-Type': 'application/json' },
    });
  };
  const result = await withFetchStub(fakeFetch, () =>
    listAdminCallbackDeliveries('tenant a/b', { status: 'dead', requestId: 'req-1' }),
  );
  assert.deepEqual(result, payload);
  assert.equal(
    capturedUrl,
    '/api/admin/v1/tenants/tenant%20a%2Fb/callback-deliveries?status=dead&requestId=req-1',
  );
  assert.equal(capturedInit?.method, 'GET');
  assert.equal(capturedInit?.credentials, 'include');
  const headers = (capturedInit?.headers ?? {}) as Record<string, string>;
  assert.equal(headers.Authorization, undefined);
  assert.equal(headers['X-CSRF-Token'], undefined);
});

test('redrive clients POST with cookie credentials, encoded ids and per-scope CSRF token', async () => {
  const response: CallbackDeliveryResponse = {
    delivery: { ...delivery, status: 'pending', attempts: 0, lastError: null, lastStatusCode: null, deadAt: null },
  };
  const calls: Array<{ url: string; init: RequestInit | undefined }> = [];
  const fakeFetch: typeof fetch = async (input, init) => {
    calls.push({ url: String(input), init });
    return new Response(JSON.stringify(response), {
      status: 200,
      headers: { 'Content-Type': 'application/json' },
    });
  };
  setCSRFTokens({ tenant: 'tenant-csrf', admin: 'admin-csrf' });
  try {
    const results = await withFetchStub(fakeFetch, async () => {
      const tenant = await redriveCallbackDelivery('id/1 x');
      const admin = await redriveAdminCallbackDelivery('tenant a/b', 'id/1 x');
      return { tenant, admin };
    });
    assert.deepEqual(results.tenant, response);
    assert.deepEqual(results.admin, response);
  } finally {
    setCSRFTokens({ tenant: null, admin: null });
  }
  assert.equal(calls[0].url, '/api/v1/callback-deliveries/id%2F1%20x/redrive');
  assert.equal(calls[1].url, '/api/admin/v1/tenants/tenant%20a%2Fb/callback-deliveries/id%2F1%20x/redrive');
  assert.equal(calls[0].init?.method, 'POST');
  assert.equal(calls[1].init?.method, 'POST');
  assert.equal(calls[0].init?.credentials, 'include');
  const tenantHeaders = (calls[0].init?.headers ?? {}) as Record<string, string>;
  const adminHeaders = (calls[1].init?.headers ?? {}) as Record<string, string>;
  assert.equal(tenantHeaders['X-CSRF-Token'], 'tenant-csrf');
  assert.equal(adminHeaders['X-CSRF-Token'], 'admin-csrf');
  assert.equal(tenantHeaders.Authorization, undefined);
  assert.equal(adminHeaders.Authorization, undefined);
});

test('redrive and list clients surface server errors as ApiError', async () => {
  for (const [status, message] of [
    [409, 'callback endpoint is disabled'],
    [409, 'callback delivery is not dead'],
    [404, 'callback delivery not found'],
  ] as const) {
    const fakeFetch: typeof fetch = async () =>
      new Response(JSON.stringify({ error: message }), {
        status,
        headers: { 'Content-Type': 'application/json' },
      });
    await assert.rejects(
      withFetchStub(fakeFetch, () => redriveCallbackDelivery('id-1')),
      (error: unknown) => {
        assert.ok(error instanceof ApiError);
        assert.equal(error.status, status);
        assert.equal(error.message, message);
        return true;
      },
    );
  }
});

test('callback delivery helpers validate filters, label states and describe errors', () => {
  assert.equal(isCallbackDeliveryUUID('11111111-1111-4111-8111-111111111111'), true);
  assert.equal(isCallbackDeliveryUUID('req-1'), false);
  assert.equal(validateCallbackDeliveryFilters({ requestId: '11111111-1111-4111-8111-111111111111' }), null);
  assert.match(validateCallbackDeliveryFilters({ requestId: 'bad' }) ?? '', /requestId 必须是 UUID/);
  assert.match(validateCallbackDeliveryFilters({ endpointId: 'bad' }) ?? '', /endpointId 必须是 UUID/);
  assert.deepEqual(callbackDeliveryStatusMeta('pending'), { label: 'pending', variant: 'warning' });
  assert.deepEqual(callbackDeliveryStatusMeta('dead'), { label: 'dead', variant: 'destructive' });
  assert.deepEqual(callbackDeliveryStatusMeta('future'), { label: 'future', variant: 'outline' });
  assert.match(callbackRedriveConfirm(delivery), /11111111-1111-4111-8111-111111111111/);
  assert.match(describeCallbackDeliveriesError(new ApiError(401, 'unauthorized')), /重新登录/);
  assert.match(describeCallbackDeliveriesError(new ApiError(503, 'unavailable')), /503/);
  assert.match(
    describeCallbackRedriveError(new ApiError(409, 'callback endpoint is disabled')),
    /已禁用/,
  );
  assert.match(
    describeCallbackRedriveError(new ApiError(409, 'callback endpoint is deleted')),
    /已删除/,
  );
  assert.match(
    describeCallbackRedriveError(new ApiError(409, 'callback delivery is not dead')),
    /不是 dead 状态/,
  );
  assert.match(describeCallbackRedriveError(new ApiError(404, 'not found')), /404/);
  assert.match(describeCallbackRedriveError(new ApiError(403, 'invalid csrf token')), /CSRF/);
});
