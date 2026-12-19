import assert from 'node:assert/strict';
import test from 'node:test';
import {
  ApiError,
  apiFetch,
  getCSRFToken,
  listAgents,
  listTenants,
  setCSRFTokens,
} from '../src/api/client.ts';
import { useAuthStore } from '../src/stores/auth.ts';

async function withFetchStub<T>(stub: typeof fetch, fn: () => Promise<T>): Promise<T> {
  const original = globalThis.fetch;
  globalThis.fetch = stub;
  try {
    return await fn();
  } finally {
    globalThis.fetch = original;
  }
}

function resetAuthStore(): void {
  useAuthStore.setState({ tenantSession: null, adminSession: null, loading: false });
  setCSRFTokens({ tenant: null, admin: null });
}

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  });
}

test('apiFetch sends credentials include and attaches session CSRF only on writes', async () => {
  resetAuthStore();
  setCSRFTokens({ tenant: 'tenant-csrf', admin: 'admin-csrf' });

  const calls: Array<{ url: string; init: RequestInit | undefined }> = [];
  const fakeFetch: typeof fetch = async (input, init) => {
    calls.push({ url: String(input), init });
    return jsonResponse({ ok: true });
  };

  await withFetchStub(fakeFetch, async () => {
    await apiFetch('/v1/agents', { auth: 'tenant' });
    await apiFetch('/v1/agents', { method: 'POST', auth: 'tenant', body: { prompt: 'hi' } });
    await apiFetch('/admin/v1/tenants', { auth: 'admin' });
    await apiFetch('/admin/v1/tenants', { method: 'PATCH', auth: 'admin', body: { enabled: true } });
    await apiFetch('/auth/logout', {
      method: 'POST',
      auth: 'none',
      csrfToken: 'explicit-csrf',
      body: { scope: 'all' },
    });
  });

  assert.equal(calls.length, 5);
  for (const call of calls) {
    assert.equal(call.init?.credentials, 'include');
    const headers = (call.init?.headers ?? {}) as Record<string, string>;
    assert.equal(headers.Authorization, undefined);
    assert.equal(headers.Accept, 'application/json');
  }
  const header = (index: number, name: string) => {
    const headers = (calls[index].init?.headers ?? {}) as Record<string, string>;
    return headers[name];
  };
  assert.equal(header(0, 'X-CSRF-Token'), undefined);
  assert.equal(header(1, 'X-CSRF-Token'), 'tenant-csrf');
  assert.equal(header(2, 'X-CSRF-Token'), undefined);
  assert.equal(header(3, 'X-CSRF-Token'), 'admin-csrf');
  assert.equal(header(4, 'X-CSRF-Token'), 'explicit-csrf');
});

test('401 on a tenant request clears only the tenant session without looping', async () => {
  resetAuthStore();
  useAuthStore.setState({
    tenantSession: {
      tenantId: 'team-a',
      csrfToken: 'tenant-csrf',
      expiresAt: '2026-12-20T00:00:00Z',
    },
    adminSession: { csrfToken: 'admin-csrf', expiresAt: '2026-12-20T00:00:00Z' },
    loading: false,
  });
  setCSRFTokens({ tenant: 'tenant-csrf', admin: 'admin-csrf' });

  let calls = 0;
  const fakeFetch: typeof fetch = async () => {
    calls += 1;
    return jsonResponse({ error: 'unauthorized' }, 401);
  };

  await assert.rejects(withFetchStub(fakeFetch, () => listAgents()), (error: unknown) => {
    assert.ok(error instanceof ApiError);
    assert.equal(error.status, 401);
    assert.equal(error.message, 'unauthorized');
    return true;
  });

  assert.equal(calls, 1);
  const state = useAuthStore.getState();
  assert.equal(state.tenantSession, null);
  assert.ok(state.adminSession);
  assert.equal(getCSRFToken('tenant'), null);
  assert.equal(getCSRFToken('admin'), 'admin-csrf');
});

test('401 on an admin request clears only the admin session', async () => {
  resetAuthStore();
  useAuthStore.setState({
    tenantSession: {
      tenantId: 'team-a',
      csrfToken: 'tenant-csrf',
      expiresAt: '2026-12-20T00:00:00Z',
    },
    adminSession: { csrfToken: 'admin-csrf', expiresAt: '2026-12-20T00:00:00Z' },
    loading: false,
  });
  setCSRFTokens({ tenant: 'tenant-csrf', admin: 'admin-csrf' });

  const fakeFetch: typeof fetch = async () => jsonResponse({ error: 'unauthorized' }, 401);
  await assert.rejects(withFetchStub(fakeFetch, () => listTenants()), (error: unknown) => {
    assert.ok(error instanceof ApiError);
    assert.equal(error.status, 401);
    return true;
  });

  const state = useAuthStore.getState();
  assert.ok(state.tenantSession);
  assert.equal(state.adminSession, null);
  assert.equal(getCSRFToken('tenant'), 'tenant-csrf');
  assert.equal(getCSRFToken('admin'), null);
});

test('refreshSession restores both tenant and admin sessions from cookies', async () => {
  resetAuthStore();
  useAuthStore.setState({ loading: true });

  const captured: Array<{ url: string; init: RequestInit | undefined }> = [];
  const fakeFetch: typeof fetch = async (input, init) => {
    captured.push({ url: String(input), init });
    return jsonResponse({
      tenant: {
        tenantId: 'vela',
        csrfToken: 'tenant-csrf',
        expiresAt: '2026-12-20T00:00:00Z',
      },
      admin: { csrfToken: 'admin-csrf', expiresAt: '2026-12-20T00:00:00Z' },
    });
  };

  await withFetchStub(fakeFetch, () => useAuthStore.getState().refreshSession());

  assert.equal(captured.length, 1);
  assert.equal(captured[0].url, '/api/auth/session');
  assert.equal(captured[0].init?.credentials, 'include');
  const state = useAuthStore.getState();
  assert.equal(state.loading, false);
  assert.equal(state.tenantSession?.tenantId, 'vela');
  assert.equal(state.tenantSession?.csrfToken, 'tenant-csrf');
  assert.equal(state.adminSession?.csrfToken, 'admin-csrf');
  assert.equal(getCSRFToken('tenant'), 'tenant-csrf');
  assert.equal(getCSRFToken('admin'), 'admin-csrf');
});

test('refreshSession deduplicates concurrent calls', async () => {
  resetAuthStore();
  let calls = 0;
  const fakeFetch: typeof fetch = async () => {
    calls += 1;
    return jsonResponse({ tenant: null, admin: null });
  };
  await withFetchStub(fakeFetch, async () => {
    await Promise.all([
      useAuthStore.getState().refreshSession(),
      useAuthStore.getState().refreshSession(),
    ]);
  });
  assert.equal(calls, 1);
  assert.equal(useAuthStore.getState().loading, false);
});

test('loginTenant/loginAdmin create sessions and logout scopes clear state', async () => {
  resetAuthStore();
  const requests: Array<{ url: string; method: string; body: unknown; headers: Record<string, string> }> = [];
  const fakeFetch: typeof fetch = async (input, init) => {
    const url = String(input);
    const method = init?.method ?? 'GET';
    const headers = (init?.headers ?? {}) as Record<string, string>;
    const body = typeof init?.body === 'string' ? JSON.parse(init.body) : undefined;
    requests.push({ url, method, body, headers });
    if (url === '/api/auth/tenant/login') {
      return jsonResponse({
        kind: 'tenant',
        tenantId: 'team-a',
        csrfToken: 'tenant-csrf',
        expiresAt: '2026-12-20T00:00:00Z',
      });
    }
    if (url === '/api/auth/admin/login') {
      return jsonResponse({
        kind: 'admin',
        csrfToken: 'admin-csrf',
        expiresAt: '2026-12-20T00:00:00Z',
      });
    }
    if (url === '/api/auth/logout') {
      return new Response(null, { status: 204 });
    }
    return jsonResponse({ error: 'unexpected' }, 500);
  };

  await withFetchStub(fakeFetch, async () => {
    await useAuthStore.getState().loginTenant('  tenant-key  ');
    assert.equal(requests[0].url, '/api/auth/tenant/login');
    assert.equal(requests[0].method, 'POST');
    assert.deepEqual(requests[0].body, { apiKey: 'tenant-key' });
    assert.equal(requests[0].headers['X-CSRF-Token'], undefined);

    await useAuthStore.getState().loginAdmin('admin-key');
    assert.equal(requests[1].url, '/api/auth/admin/login');
    assert.deepEqual(requests[1].body, { adminToken: 'admin-key' });

    let state = useAuthStore.getState();
    assert.equal(state.tenantSession?.tenantId, 'team-a');
    assert.equal(state.adminSession?.csrfToken, 'admin-csrf');
    assert.equal(getCSRFToken('tenant'), 'tenant-csrf');
    assert.equal(getCSRFToken('admin'), 'admin-csrf');

    await useAuthStore.getState().logout('tenant');
    assert.equal(requests[2].url, '/api/auth/logout');
    assert.deepEqual(requests[2].body, { scope: 'tenant' });
    assert.equal(requests[2].headers['X-CSRF-Token'], 'tenant-csrf');
    state = useAuthStore.getState();
    assert.equal(state.tenantSession, null);
    assert.ok(state.adminSession);
    assert.equal(getCSRFToken('tenant'), null);
    assert.equal(getCSRFToken('admin'), 'admin-csrf');

    await useAuthStore.getState().logout('all');
    assert.equal(requests[3].url, '/api/auth/logout');
    assert.deepEqual(requests[3].body, { scope: 'all' });
    assert.equal(requests[3].headers['X-CSRF-Token'], 'admin-csrf');
    state = useAuthStore.getState();
    assert.equal(state.tenantSession, null);
    assert.equal(state.adminSession, null);
    assert.equal(getCSRFToken('admin'), null);
  });
});

test('login failures keep existing sessions and reject with ApiError', async () => {
  resetAuthStore();
  useAuthStore.setState({
    tenantSession: {
      tenantId: 'existing',
      csrfToken: 'existing-csrf',
      expiresAt: '2026-12-20T00:00:00Z',
    },
    adminSession: null,
    loading: false,
  });
  setCSRFTokens({ tenant: 'existing-csrf', admin: null });

  const fakeFetch: typeof fetch = async () => jsonResponse({ error: 'unauthorized' }, 401);
  await assert.rejects(
    withFetchStub(fakeFetch, () => useAuthStore.getState().loginTenant('bad-key')),
    (error: unknown) => {
      assert.ok(error instanceof ApiError);
      assert.equal(error.status, 401);
      return true;
    },
  );
  const state = useAuthStore.getState();
  assert.equal(state.tenantSession?.tenantId, 'existing');
  assert.equal(getCSRFToken('tenant'), 'existing-csrf');
});

test('empty login input rejects without calling fetch', async () => {
  resetAuthStore();
  let calls = 0;
  const fakeFetch: typeof fetch = async () => {
    calls += 1;
    return jsonResponse({});
  };
  await assert.rejects(
    withFetchStub(fakeFetch, () => useAuthStore.getState().loginTenant('   ')),
    (error: unknown) => error instanceof ApiError && error.status === 401,
  );
  assert.equal(calls, 0);
});
