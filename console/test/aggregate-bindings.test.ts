import assert from 'node:assert/strict';
import test from 'node:test';
import {
  ApiError,
  listAggregateBindings,
  registerAgent,
  resetAggregateBinding,
  retireAggregateBinding,
  resumeAggregateBinding,
  setCSRFTokens,
  suspendAggregateBinding,
} from '../src/api/client.ts';
import type {
  AggregateBindingActionResponse,
  AggregateBindingListResponse,
  RegisterAgentResponse,
} from '../src/api/types.ts';
import {
  aggregateBindingStateMeta,
  availableBindingActions,
  bindingActionConfirm,
  bindingActionDisabledReason,
  bindingActionLabel,
  describeAggregateBindingsError,
  describeBindingActionError,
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


test('availableBindingActions maps each state to allowed lifecycle actions', () => {
  assert.deepEqual(availableBindingActions('active'), ['suspend', 'retire', 'reset']);
  assert.deepEqual(availableBindingActions('suspended'), ['resume', 'retire', 'reset']);
  assert.deepEqual(availableBindingActions('failed'), ['retire', 'reset']);
  assert.deepEqual(availableBindingActions('retired'), ['reset']);
  assert.deepEqual(availableBindingActions('provisioning'), []);
  assert.deepEqual(availableBindingActions('deleting'), []);
  assert.match(bindingActionDisabledReason('provisioning'), /provisioning/);
  assert.match(bindingActionDisabledReason('deleting'), /deleting/);
  assert.match(bindingActionConfirm('suspend', { aggregateId: 'a', state: 'active' }), /在途/);
  assert.match(bindingActionConfirm('retire', { aggregateId: 'a', state: 'active' }), /保留/);
  assert.match(bindingActionConfirm('reset', { aggregateId: 'a', state: 'failed' }), /generation/);
  assert.equal(bindingActionLabel('resume'), 'Resume');
});

test('describeBindingActionError gives friendly messages for 409/404/503/401', () => {
  assert.match(
    describeBindingActionError('suspend', new ApiError(409, 'aggregate has in-flight requests')),
    /存在在途请求/,
  );
  assert.match(
    describeBindingActionError('suspend', new ApiError(409, 'aggregate is not active')),
    /不是 active/,
  );
  assert.match(
    describeBindingActionError('resume', new ApiError(409, 'aggregate is not suspended')),
    /不是 suspended/,
  );
  assert.match(
    describeBindingActionError('suspend', new ApiError(409, 'actor is busy')),
    /actor is busy/,
  );
  assert.match(
    describeBindingActionError('reset', new ApiError(404, 'resource not found')),
    /不存在（404）/,
  );
  assert.match(
    describeBindingActionError('retire', new ApiError(503, 'operation unavailable')),
    /暂不可用（503）/,
  );
  assert.match(
    describeBindingActionError('suspend', new ApiError(401, 'unauthorized')),
    /管理员会话无效/,
  );
});

test('binding action clients POST admin paths with CSRF and cookie credentials', async () => {
  setCSRFTokens({ admin: 'admin-csrf' });
  const calls: Array<{ url: string; init: RequestInit | undefined }> = [];
  const actionResponse: AggregateBindingActionResponse = {
    aggregateBinding: {
      tenantId: 'vela',
      agentId: 'agent-1',
      aggregateId: 'agg/1 x',
      state: 'suspended',
      actorName: 'agg-1',
      generation: 2,
      createdAt: '2026-12-19T00:00:00Z',
      updatedAt: '2026-12-19T00:00:00Z',
    },
  };
  const fakeFetch: typeof fetch = async (input, init) => {
    calls.push({ url: String(input), init });
    return new Response(JSON.stringify(actionResponse), {
      status: 200,
      headers: { 'Content-Type': 'application/json' },
    });
  };
  try {
    await withFetchStub(fakeFetch, async () => {
      await suspendAggregateBinding('tenant a/b', 'agent/1', 'agg/1 x');
      await resumeAggregateBinding('vela', 'agent-1', 'agg-1');
      await retireAggregateBinding('vela', 'agent-1', 'agg-1');
      await resetAggregateBinding('vela', 'agent-1', 'agg-1');
    });
  } finally {
    setCSRFTokens({ admin: null });
  }
  assert.equal(calls.length, 4);
  const basePath =
    '/api/admin/v1/tenants/tenant%20a%2Fb/agents/agent%2F1/aggregate-bindings/agg%2F1%20x';
  assert.equal(calls[0].url, `${basePath}/suspend`);
  assert.equal(calls[1].url, '/api/admin/v1/tenants/vela/agents/agent-1/aggregate-bindings/agg-1/resume');
  assert.equal(calls[2].url, '/api/admin/v1/tenants/vela/agents/agent-1/aggregate-bindings/agg-1/retire');
  assert.equal(calls[3].url, '/api/admin/v1/tenants/vela/agents/agent-1/aggregate-bindings/agg-1/reset');
  for (const call of calls) {
    assert.equal(call.init?.method, 'POST');
    assert.equal(call.init?.credentials, 'include');
    const headers = (call.init?.headers ?? {}) as Record<string, string>;
    assert.equal(headers['X-CSRF-Token'], 'admin-csrf');
    assert.equal(headers.Authorization, undefined);
  }
});

test('registerAgent posts the admin registration payload and returns agent+binding', async () => {
  setCSRFTokens({ admin: 'admin-csrf' });
  const response: RegisterAgentResponse = {
    agent: {
      id: 'agent-new',
      tenantId: 'vela',
      name: 'assistant-a',
      enabled: true,
      isDefault: false,
      isolationPolicy: 'dedicated',
      createdAt: '2026-12-19T00:00:00Z',
    },
    binding: {
      id: 'binding-new',
      tenantId: 'vela',
      agentId: 'agent-new',
      clusterId: 'substrate',
      atespace: 'vela-runtime',
      actorName: 'assistant-a',
      actorUid: 'uid-1',
      harnessId: 'substrate-lab:vela-runtime/assistant-a',
      credentialRef: 'vela',
    },
  };
  let capturedUrl = '';
  let capturedInit: RequestInit | undefined;
  const fakeFetch: typeof fetch = async (input, init) => {
    capturedUrl = String(input);
    capturedInit = init;
    return new Response(JSON.stringify(response), {
      status: 201,
      headers: { 'Content-Type': 'application/json' },
    });
  };
  try {
    const result = await withFetchStub(fakeFetch, () =>
      registerAgent('tenant a/b', {
        name: 'assistant-a',
        clusterId: 'substrate',
        atespace: 'vela-runtime',
        actorName: '',
        credentialRef: 'vela',
        isDefault: false,
        isolationPolicy: 'dedicated',
      }),
    );
    assert.deepEqual(result, response);
  } finally {
    setCSRFTokens({ admin: null });
  }
  assert.equal(capturedUrl, '/api/admin/v1/tenants/tenant%20a%2Fb/agents');
  assert.equal(capturedInit?.method, 'POST');
  assert.equal(capturedInit?.credentials, 'include');
  const headers = (capturedInit?.headers ?? {}) as Record<string, string>;
  assert.equal(headers['X-CSRF-Token'], 'admin-csrf');
  const body = JSON.parse(String(capturedInit?.body)) as Record<string, unknown>;
  assert.deepEqual(body, {
    name: 'assistant-a',
    clusterId: 'substrate',
    atespace: 'vela-runtime',
    credentialRef: 'vela',
    isDefault: false,
    isolationPolicy: 'dedicated',
  });
});
