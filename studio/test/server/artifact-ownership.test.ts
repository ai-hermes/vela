import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { createServer, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { after, before, describe, test } from 'node:test';
import { openDb, type Db } from '../../server/db.ts';
import { createApp } from '../../server/app.ts';
import { createOidc, type OidcOptions } from '../../server/oidc.ts';
import { ownsArtifact } from '../../server/ownership.ts';

const DATABASE_URL = process.env.STUDIO_TEST_DATABASE_URL ?? process.env.DATABASE_URL;

const options: OidcOptions = {
  issuer: 'https://identity.example.test/dex',
  clientId: 'studio',
  clientSecret: 'test-secret',
  publicUrl: 'https://studio.example.test',
  tenantId: 'test-tenant',
  allowedEmails: ['member@example.test'],
  allowedGroups: ['studio-users'],
};

const hash = (value: string) => createHash('sha256').update(value).digest('hex');

interface StoredArtifact {
  artifact: Record<string, unknown>;
  bytes: Buffer;
  deleted?: boolean;
}

/** Tenant-wide control-plane 5.3 artifact stub (artifacts are not user-scoped in the control plane). */
function makeArtifactStub() {
  const artifacts = new Map<string, StoredArtifact>();
  let seq = 0;
  const calls: { method: string; path: string; authorization: string; cookie: string; csrf: string }[] = [];

  const add = (id: string, name: string, bytes: Buffer) => {
    artifacts.set(id, {
      artifact: {
        id,
        tenantId: 'test-tenant',
        name,
        mediaType: 'text/plain',
        size: bytes.length,
        digest: `sha256:${'a'.repeat(64)}`,
        uri: `vela-artifact://artifacts/test-tenant/${id}`,
        state: 'uploaded',
        createdAt: new Date(Date.UTC(2026, 0, 1)).toISOString(),
        updatedAt: new Date(Date.UTC(2026, 0, 1)).toISOString(),
      },
      bytes,
    });
  };
  add('legacy-art', 'legacy.txt', Buffer.from('legacy bytes'));

  const json = (status: number, body: unknown) =>
    new Response(JSON.stringify(body), { status, headers: { 'content-type': 'application/json' } });

  const fetchImpl = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = new URL(typeof input === 'string' ? input : input instanceof URL ? input.href : input.url);
    const method = (init?.method ?? 'GET').toUpperCase();
    const headers = new Headers(init?.headers);
    calls.push({
      method,
      path: url.pathname + url.search,
      authorization: headers.get('authorization') ?? '',
      cookie: headers.get('cookie') ?? '',
      csrf: headers.get('x-csrf-token') ?? '',
    });

    if (url.pathname === '/auth/session') {
      return json(200, { tenant: { tenantId: 'test-tenant', csrfToken: 'cookie-csrf' }, admin: null });
    }

    if (url.pathname === '/v1/artifacts' && method === 'POST') {
      const body = JSON.parse(typeof init?.body === 'string' ? init.body : '{}') as Record<string, unknown>;
      seq += 1;
      const id = `created-${seq}`;
      const artifact: Record<string, unknown> = {
        id,
        tenantId: 'test-tenant',
        name: typeof body.name === 'string' ? body.name : undefined,
        mediaType: typeof body.mediaType === 'string' ? body.mediaType : undefined,
        uri: `vela-artifact://artifacts/test-tenant/${id}`,
        state: 'pending',
        createdAt: new Date(Date.UTC(2026, 0, 2, 0, 0, seq)).toISOString(),
        updatedAt: new Date(Date.UTC(2026, 0, 2, 0, 0, seq)).toISOString(),
      };
      artifacts.set(id, { artifact, bytes: Buffer.alloc(0) });
      return json(201, {
        artifact,
        ref: { uri: artifact.uri },
        upload: { url: `/v1/artifacts/upload/${id}`, method: 'PUT', expiresAt: artifact.updatedAt },
      });
    }

    if (url.pathname === '/v1/artifacts' && method === 'GET') {
      const items = [...artifacts.values()]
        .filter((entry) => !entry.deleted)
        .reverse()
        .map((entry) => ({ artifact: entry.artifact, ref: { uri: entry.artifact.uri } }));
      return json(200, { items, nextCursor: null });
    }

    const upload = /^\/v1\/artifacts\/upload\/([^/]+)$/.exec(url.pathname);
    if (upload && method === 'PUT') {
      const entry = artifacts.get(decodeURIComponent(upload[1]));
      if (!entry) return json(404, { error: 'artifact not found' });
      const raw = init?.body;
      entry.bytes = raw instanceof Uint8Array ? Buffer.from(raw) : Buffer.alloc(0);
      entry.artifact = {
        ...entry.artifact,
        state: 'uploaded',
        size: entry.bytes.length,
        digest: `sha256:${'b'.repeat(64)}`,
      };
      return json(200, { artifact: entry.artifact, ref: { uri: entry.artifact.uri } });
    }

    const downloadUrl = /^\/v1\/artifacts\/([^/]+)\/download-url$/.exec(url.pathname);
    if (downloadUrl && method === 'GET') {
      const entry = artifacts.get(decodeURIComponent(downloadUrl[1]));
      if (!entry || entry.deleted) return json(404, { error: 'artifact not found' });
      return json(200, {
        artifact: entry.artifact,
        ref: { uri: entry.artifact.uri },
        download: {
          url: `/v1/artifacts/download/${entry.artifact.id}`,
          method: 'GET',
          expiresAt: entry.artifact.updatedAt,
        },
      });
    }

    const download = /^\/v1\/artifacts\/download\/([^/]+)$/.exec(url.pathname);
    if (download && method === 'GET') {
      const entry = artifacts.get(decodeURIComponent(download[1]));
      if (!entry || entry.deleted) return json(404, { error: 'artifact not found' });
      return new Response(new Uint8Array(entry.bytes), {
        status: 200,
        headers: { 'content-type': 'text/plain' },
      });
    }

    const detail = /^\/v1\/artifacts\/([^/]+)$/.exec(url.pathname);
    if (detail && method === 'GET') {
      const entry = artifacts.get(decodeURIComponent(detail[1]));
      if (!entry || entry.deleted) return json(404, { error: 'artifact not found' });
      return json(200, { artifact: entry.artifact, ref: { uri: entry.artifact.uri } });
    }
    if (detail && method === 'DELETE') {
      const entry = artifacts.get(decodeURIComponent(detail[1]));
      if (!entry) return json(404, { error: 'artifact not found' });
      entry.deleted = true;
      return new Response(null, { status: 204 });
    }

    return json(404, { error: 'not found' });
  }) as typeof fetch;

  return { fetchImpl, calls };
}

describe('OIDC artifact ownership (control-plane artifacts are tenant-scoped)', { skip: DATABASE_URL ? false : '需要 STUDIO_TEST_DATABASE_URL' }, () => {
  const schema = `studio_artifact_ownership_${Date.now().toString(36)}`;
  let db: Db;
  let server: Server;
  let base: string;
  let fetchImpl: typeof fetch;
  let calls: ReturnType<typeof makeArtifactStub>['calls'];

  const insertSession = (token: string, subject: string, csrf: string) =>
    db.query(
      `INSERT INTO oidc_sessions(token_hash,subject,issuer,display_name,email,tenant_id,csrf_token,expires_at)
       VALUES($1,$2,$3,$4,$5,$6,$7,now()+interval '1 hour')`,
      [hash(token), subject, options.issuer, subject, `${subject}@example.test`, 'test-tenant', csrf],
    );

  const request = async (
    path: string,
    init: RequestInit & { token?: string; csrf?: string | null } = {},
  ): Promise<{ status: number; body: any; text: string; headers: Headers }> => {
    const headers = new Headers(init.headers);
    if (init.token) headers.set('cookie', `studio_session=${init.token}`);
    if (init.csrf !== null && init.csrf !== undefined) headers.set('x-csrf-token', init.csrf);
    if (typeof init.body === 'string' && init.body) headers.set('content-type', 'application/json');
    const response = await fetch(`${base}${path}`, { ...init, headers, redirect: 'manual' });
    const text = await response.text();
    let body: any = undefined;
    if (text) {
      try {
        body = JSON.parse(text);
      } catch {
        body = undefined;
      }
    }
    return { status: response.status, body, text, headers: response.headers };
  };

  before(async () => {
    db = await openDb({ connectionString: DATABASE_URL!, schema });
    const oidc = createOidc(db, options);
    const stub = makeArtifactStub();
    fetchImpl = stub.fetchImpl;
    calls = stub.calls;
    const app = createApp({
      db,
      oidc,
      velaBase: 'http://vela.test',
      velaKey: 'server-only-tenant-key',
      fetchImpl,
    });
    server = createServer((req, res) => void app(req, res));
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

    await insertSession('token-user-1', 'user-1', 'csrf-1');
    await insertSession('token-user-2', 'user-2', 'csrf-2');
  });

  after(async () => {
    await new Promise<void>((resolve) => server.close(() => resolve()));
    await db.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
    await db.close();
  });

  test('unmapped legacy tenant artifacts are fail-closed for OIDC users', async () => {
    const list = await request('/api/studio/artifacts', { token: 'token-user-1' });
    assert.equal(list.status, 200);
    assert.deepEqual(list.body.items, []);

    const detail = await request('/api/studio/artifacts/legacy-art', { token: 'token-user-1' });
    assert.equal(detail.status, 404);
    const download = await request('/api/studio/artifacts/legacy-art/download', { token: 'token-user-1' });
    assert.equal(download.status, 404);
    const remove = await request('/api/studio/artifacts/legacy-art', {
      method: 'DELETE',
      token: 'token-user-1',
      csrf: 'csrf-1',
    });
    assert.equal(remove.status, 404);
  });

  test('owner uploads, sees and downloads their own artifact; other users get 404', async () => {
    const uploaded = await request('/api/studio/artifacts?name=user1.txt', {
      method: 'POST',
      token: 'token-user-1',
      csrf: 'csrf-1',
      body: 'user-1 bytes',
    });
    assert.equal(uploaded.status, 201);
    const artifactId = uploaded.body.artifact.id as string;
    assert.equal(uploaded.body.artifact.state, 'uploaded');
    assert.equal(await ownsArtifact(db, 'user-1', artifactId), true);
    assert.equal(await ownsArtifact(db, 'user-2', artifactId), false);

    // Presigned PUT/GET must not carry tenant credentials or CSRF.
    const putCall = calls.find((call) => call.method === 'PUT' && call.path.startsWith('/v1/artifacts/upload/'));
    assert.ok(putCall);
    assert.equal(putCall.authorization, '');
    assert.equal(putCall.cookie, '');
    assert.equal(putCall.csrf, '');

    const list1 = await request('/api/studio/artifacts', { token: 'token-user-1' });
    assert.ok(list1.body.items.some((item: any) => item.id === artifactId));
    assert.ok(!list1.body.items.some((item: any) => item.id === 'legacy-art'));

    const detail1 = await request(`/api/studio/artifacts/${artifactId}`, { token: 'token-user-1' });
    assert.equal(detail1.status, 200);
    const download1 = await request(`/api/studio/artifacts/${artifactId}/download`, { token: 'token-user-1' });
    assert.equal(download1.status, 200);
    assert.equal(download1.text, 'user-1 bytes');
    const downloadCall = calls.find(
      (call) => call.method === 'GET' && call.path.startsWith('/v1/artifacts/download/'),
    );
    assert.ok(downloadCall);
    assert.equal(downloadCall.authorization, '');
    assert.equal(downloadCall.cookie, '');
    assert.equal(downloadCall.csrf, '');

    // user-2 不能看到/读取/下载/删除 user-1 的产物
    const list2 = await request('/api/studio/artifacts', { token: 'token-user-2' });
    assert.equal(list2.status, 200);
    assert.ok(!list2.body.items.some((item: any) => item.id === artifactId));
    assert.equal((await request(`/api/studio/artifacts/${artifactId}`, { token: 'token-user-2' })).status, 404);
    assert.equal((await request(`/api/studio/artifacts/${artifactId}/download`, { token: 'token-user-2' })).status, 404);
    const delete2 = await request(`/api/studio/artifacts/${artifactId}`, {
      method: 'DELETE',
      token: 'token-user-2',
      csrf: 'csrf-2',
    });
    assert.equal(delete2.status, 404);
    assert.ok(!calls.some((call) => call.method === 'DELETE' && call.path.includes(artifactId)));
  });

  test('non-OIDC single-tenant mode keeps tenant-wide artifact visibility', async () => {
    const app = createApp({
      db,
      velaBase: 'http://vela.test',
      fetchImpl,
    });
    const legacyServer = createServer((req, res) => void app(req, res));
    await new Promise<void>((resolve) => legacyServer.listen(0, '127.0.0.1', resolve));
    const legacyBase = `http://127.0.0.1:${(legacyServer.address() as AddressInfo).port}`;
    try {
      const list = await (await fetch(`${legacyBase}/studio/artifacts`, {
        headers: { cookie: 'vela_tenant_session=test' },
      })).json() as { items: { id: string }[] };
      assert.ok(list.items.some((item) => item.id === 'legacy-art'));
      assert.ok(list.items.some((item) => item.id.startsWith('created-')));

      const detail = await fetch(`${legacyBase}/studio/artifacts/legacy-art`, {
        headers: { cookie: 'vela_tenant_session=test' },
      });
      assert.equal(detail.status, 200);
    } finally {
      legacyServer.closeAllConnections();
      await new Promise<void>((resolve) => legacyServer.close(() => resolve()));
    }
  });

  test('owner can delete their artifact and ownership mapping is released', async () => {
    const uploaded = await request('/api/studio/artifacts?name=to-delete.txt', {
      method: 'POST',
      token: 'token-user-1',
      csrf: 'csrf-1',
      body: 'delete me',
    });
    const artifactId = uploaded.body.artifact.id as string;
    const removed = await request(`/api/studio/artifacts/${artifactId}`, {
      method: 'DELETE',
      token: 'token-user-1',
      csrf: 'csrf-1',
    });
    assert.equal(removed.status, 204);
    assert.equal(await ownsArtifact(db, 'user-1', artifactId), false);
    assert.equal((await request(`/api/studio/artifacts/${artifactId}`, { token: 'token-user-1' })).status, 404);
  });
});
