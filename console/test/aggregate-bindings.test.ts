import assert from 'node:assert/strict';
import test from 'node:test';
import { ApiError, listAggregateBindings } from '../src/api/client.ts';
import type { AggregateBindingListResponse } from '../src/api/types.ts';
import {
  aggregateBindingStateMeta,
  describeAggregateBindingsError,
  normalizeIsolationPolicy,
} from '../src/lib/aggregateBindings.ts';

async function withFetchStub<T>(stub: typeof fetch, fn: () => Promise<T>): Promise<T> {
  const original = globalThis.fetch;
  globalThis.fetch = stub;
  try {
    return await fn();
  } finally {
    globalThis.fetch = original;
  }
}

test('aggregateBindingStateMeta maps every known state to a distinct badge variant', () => {
  assert.deepEqual(aggregateBindingStateMeta('active'), { label: 'active', variant: 'success' });
  assert.deepEqual(aggregateBindingStateMeta('provisioning'), {
    label: 'provisioning',
    variant: 'warning',
  });
  assert.deepEqual(aggregateBindingStateMeta('suspended'), {
    label: 'suspended',
    variant: 'outline',
  });
  assert.deepEqual(aggregateBindingStateMeta('failed'), {
    label: 'failed',
    variant: 'destructive',
  });
  assert.deepEqual(aggregateBindingStateMeta('deleting'), {
    label: 'deleting',
    variant: 'outline',
  });
  assert.deepEqual(aggregateBindingStateMeta('retired'), {
    label: 'retired',
    variant: 'outline',
  });
  assert.deepEqual(aggregateBindingStateMeta('future-state'), {
    label: 'future-state',
    variant: 'outline',
  });
});

test('normalizeIsolationPolicy treats missing/unknown values as shared', () => {
  assert.equal(normalizeIsolationPolicy('dedicated'), 'dedicated');
  assert.equal(normalizeIsolationPolicy('shared'), 'shared');
  assert.equal(normalizeIsolationPolicy(undefined), 'shared');
  assert.equal(normalizeIsolationPolicy(null), 'shared');
  assert.equal(normalizeIsolationPolicy('something-else'), 'shared');
});

test('describeAggregateBindingsError distinguishes 401, 404 and generic errors', () => {
  assert.equal(
    describeAggregateBindingsError(new ApiError(401, 'unauthorized')),
    '加载 aggregate bindings 失败：管理员 token 无效或未授权（401）',
  );
  assert.equal(
    describeAggregateBindingsError(new ApiError(404, 'not found')),
    '加载 aggregate bindings 失败：Agent 不存在或不属于该租户（404）',
  );
  assert.equal(
    describeAggregateBindingsError(new ApiError(500, 'boom')),
    '加载 aggregate bindings 失败：boom',
  );
  assert.equal(
    describeAggregateBindingsError(new Error('network down')),
    '加载 aggregate bindings 失败：network down',
  );
});

test('listAggregateBindings encodes path segments, uses cookie credentials, and parses response', async () => {
  const payload: AggregateBindingListResponse = {
    aggregateBindings: [
      {
        tenantId: 'vela',
        agentId: 'agent-1',
        aggregateId: 'default',
        state: 'active',
        actorName: 'agg-default',
        actorUid: 'uid-1',
        bindingId: 'binding-1',
        harnessId: 'substrate-lab:vela-runtime/agg-default',
        lastActivityAt: '2026-12-19T00:00:00Z',
        createdAt: '2026-12-18T00:00:00Z',
        updatedAt: '2026-12-19T00:00:00Z',
      },
      {
        tenantId: 'vela',
        agentId: 'agent-1',
        aggregateId: 'agg-b',
        state: 'provisioning',
        actorName: 'agg-b',
        createdAt: '2026-12-19T00:00:00Z',
        updatedAt: '2026-12-19T00:00:00Z',
      },
    ],
  };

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
    listAggregateBindings('tenant a/b', 'agent/1 x'),
  );

  assert.equal(
    capturedUrl,
    '/api/admin/v1/tenants/tenant%20a%2Fb/agents/agent%2F1%20x/aggregate-bindings',
  );
  assert.equal(capturedInit?.method, 'GET');
  assert.equal(capturedInit?.credentials, 'include');
  assert.equal((capturedInit?.headers as Record<string, string>).Authorization, undefined);
  assert.equal((capturedInit?.headers as Record<string, string>)['X-CSRF-Token'], undefined);
  assert.equal((capturedInit?.headers as Record<string, string>).Accept, 'application/json');
  assert.deepEqual(result, payload);
});

test('listAggregateBindings surfaces 401 and 404 as ApiError with server message', async () => {
  for (const [status, message] of [
    [401, 'unauthorized'],
    [404, 'agent not found'],
  ] as const) {
    const fakeFetch: typeof fetch = async () =>
      new Response(JSON.stringify({ error: message }), {
        status,
        headers: { 'Content-Type': 'application/json' },
      });

    await assert.rejects(
      withFetchStub(fakeFetch, () => listAggregateBindings('vela', 'agent-1')),
      (error: unknown) => {
        assert.ok(error instanceof ApiError);
        assert.equal(error.status, status);
        assert.equal(error.message, message);
        return true;
      },
    );
  }
});
