import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { createServer, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { after, before, describe, test } from 'node:test';
import { openDb, type Db } from '../../server/db.ts';
import { createApp } from '../../server/app.ts';
import { createOidc, type OidcOptions } from '../../server/oidc.ts';
import { claimAggregate } from '../../server/ownership.ts';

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

interface FakeRequest {
  id: string;
  agentId: string;
  aggregateId: string;
  status: string;
  promptPreview: string;
}

/** 有序的记录列表，配合 keyset 语义：cursor 是列表中“下一页的起始下标”（字符串）。 */
function makeCursorVelaStub(requests: FakeRequest[]): typeof fetch {
  return (async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = new URL(typeof input === 'string' ? input : input instanceof URL ? input.href : input.url);
    const method = (init?.method ?? 'GET').toUpperCase();
    const json = (status: number, body: unknown) =>
      new Response(JSON.stringify(body), { status, headers: { 'content-type': 'application/json' } });

    if (url.pathname === '/v1/requests' && method === 'GET') {
      const limit = Math.max(1, Number(url.searchParams.get('limit') ?? 20) || 20);
      const start = Number(url.searchParams.get('cursor') ?? '0');
      const slice = requests.slice(start, start + limit);
      const next = start + limit < requests.length ? String(start + limit) : null;
      return json(200, { items: slice, nextCursor: next });
    }

    return json(404, { error: 'not found' });
  }) as typeof fetch;
}

describe('OIDC request list pagination with owner filtering', { skip: DATABASE_URL ? false : '需要 STUDIO_TEST_DATABASE_URL' }, () => {
  const schema = `studio_v1pagination_test_${Date.now().toString(36)}`;
  const TOTAL = 250;
  const USER1_AGGS = ['agg-u1-a', 'agg-u1-b', 'agg-u1-c'];
  const USER2_AGG = 'agg-u2';

  let db: Db;
  let server: Server;
  let base: string;

  const requests: FakeRequest[] = Array.from({ length: TOTAL }, (_, i) => ({
    id: `req-${i}`,
    agentId: 'agent-a',
    // 每 7 个留 1 个给 user-2，制造稀疏、跨页的混合归属。
    aggregateId: i % 7 === 0 ? USER2_AGG : USER1_AGGS[i % USER1_AGGS.length],
    status: 'completed',
    promptPreview: `prompt ${i}`,
  }));

  const insertSession = (token: string, subject: string, csrf: string) =>
    db.query(
      `INSERT INTO oidc_sessions(token_hash,subject,issuer,display_name,email,tenant_id,csrf_token,expires_at)
       VALUES($1,$2,$3,$4,$5,$6,$7,now()+interval '1 hour')`,
      [hash(token), subject, options.issuer, subject, `${subject}@example.test`, 'test-tenant', csrf],
    );

  const request = async (
    path: string,
    init: RequestInit & { token?: string; csrf?: string | null } = {},
  ): Promise<{ status: number; body: any }> => {
    const headers = new Headers(init.headers);
    if (init.token) headers.set('cookie', `studio_session=${init.token}`);
    if (init.csrf !== null && init.csrf !== undefined) headers.set('x-csrf-token', init.csrf);
    if (init.body !== undefined && init.body !== null) headers.set('content-type', 'application/json');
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
    return { status: response.status, body };
  };

  const walk = async (token: string, ownerAggs: Set<string>, limit: number): Promise<string[]> => {
    const seen: string[] = [];
    let cursor: string | null = null;
    let pages = 0;
    do {
      const query = new URLSearchParams();
      query.set('limit', String(limit));
      if (cursor) query.set('cursor', cursor);
      const res = await request(`/api/v1/requests?${query.toString()}`, { token });
      assert.equal(res.status, 200, 'list request must succeed');
      for (const item of res.body.items as FakeRequest[]) {
        assert.ok(ownerAggs.has(item.aggregateId), `returned a non-owned item: ${item.id}`);
        assert.ok(!seen.includes(item.id), `duplicate item: ${item.id}`);
        seen.push(item.id);
      }
      cursor = res.body.nextCursor;
      pages += 1;
      assert.ok(pages < 1000, 'pagination must terminate');
    } while (cursor);
    return seen;
  };

  before(async () => {
    db = await openDb({ connectionString: DATABASE_URL!, schema });
    const oidc = createOidc(db, options);
    for (const agg of USER1_AGGS) assert.ok(await claimAggregate(db, 'user-1', { aggregateId: agg }));
    assert.ok(await claimAggregate(db, 'user-2', { aggregateId: USER2_AGG }));

    const app = createApp({
      db,
      oidc,
      velaBase: 'http://vela.test',
      velaKey: 'server-only-tenant-key',
      fetchImpl: makeCursorVelaStub(requests),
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

  test('paginating a mixed/sparse list returns every owned entry exactly once', async () => {
    const user1Owned = new Set(USER1_AGGS);
    const expected = requests.filter((r) => user1Owned.has(r.aggregateId)).map((r) => r.id);
    const seen = await walk('token-user-1', user1Owned, 5);

    assert.equal(seen.length, expected.length, 'no owned entry may be skipped');
    for (const id of expected) assert.ok(seen.includes(id), `missing owned entry ${id}`);
  });

  test('second user only sees their own entries on the same endpoint', async () => {
    const user2Owned = new Set([USER2_AGG]);
    const expected = requests.filter((r) => r.aggregateId === USER2_AGG).map((r) => r.id);
    const seen = await walk('token-user-2', user2Owned, 5);

    assert.equal(seen.length, expected.length);
    for (const id of expected) assert.ok(seen.includes(id), `missing owned entry ${id}`);
    assert.ok(expected.length > 0);
  });

  test('a malformed cursor is rejected with 400', async () => {
    const bad = await request('/api/v1/requests?limit=5&cursor=not-base64!!!', { token: 'token-user-1' });
    assert.equal(bad.status, 400);
  });
});