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

const USER1_AGGS = ['agg-u1-a', 'agg-u1-b', 'agg-u1-c'];
const USER2_AGG = 'agg-u2';

interface FakeRequest {
  id: string;
  agentId: string;
  aggregateId: string;
  status: string;
  promptPreview: string;
  createdAt: string;
}

/** Vela `/v1/requests` keyset 打桩：`createdAt DESC, id DESC`，cursor 为 `(createdAt, id)` keyset。 */
function encodeVelaCursor(createdAt: string, id: string): string {
  return Buffer.from(JSON.stringify({ createdAt, id }), 'utf8').toString('base64url');
}

function makeKeysetVelaStub(requests: FakeRequest[]): typeof fetch {
  return (async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = new URL(typeof input === 'string' ? input : input instanceof URL ? input.href : input.url);
    const method = (init?.method ?? 'GET').toUpperCase();
    const json = (status: number, body: unknown) =>
      new Response(JSON.stringify(body), { status, headers: { 'content-type': 'application/json' } });

    if (url.pathname === '/v1/requests' && method === 'GET') {
      const limit = Math.min(Math.max(Number(url.searchParams.get('limit') ?? 20) || 20, 1), 100);
      const agentId = url.searchParams.get('agentId');
      const status = url.searchParams.get('status');
      const rawCursor = url.searchParams.get('cursor');

      let list = [...requests];
      if (agentId) list = list.filter((r) => r.agentId === agentId);
      if (status) list = list.filter((r) => r.status === status);
      list.sort((a, b) => {
        const byTime = b.createdAt.localeCompare(a.createdAt);
        return byTime !== 0 ? byTime : b.id.localeCompare(a.id);
      });
      if (rawCursor) {
        const cur = JSON.parse(Buffer.from(rawCursor, 'base64url').toString('utf8')) as { createdAt: string; id: string };
        list = list.filter((r) => {
          const byTime = r.createdAt.localeCompare(cur.createdAt);
          return byTime !== 0 ? byTime < 0 : r.id < cur.id;
        });
      }
      const page = list.slice(0, limit);
      const next = list.length > limit ? encodeVelaCursor(page[page.length - 1].createdAt, page[page.length - 1].id) : null;
      return json(200, { items: page, nextCursor: next });
    }

    return json(404, { error: 'not found' });
  }) as typeof fetch;
}

const insertSession = (db: Db, token: string, subject: string, csrf: string) =>
  db.query(
    `INSERT INTO oidc_sessions(token_hash,subject,issuer,display_name,email,tenant_id,csrf_token,expires_at)
     VALUES($1,$2,$3,$4,$5,$6,$7,now()+interval '1 hour')`,
    [hash(token), subject, options.issuer, subject, `${subject}@example.test`, 'test-tenant', csrf],
  );

interface Fixture {
  db: Db;
  server: Server;
  base: string;
  request: (path: string, init?: RequestInit & { token?: string; csrf?: string | null }) => Promise<{ status: number; body: any }>;
  walk: (token: string, ownerAggs: Set<string>, limit: number) => Promise<string[]>;
  stop: () => Promise<void>;
}

async function bootFixture(requests: FakeRequest[], claims: Array<[string, string]>): Promise<Fixture> {
  const schema = `studio_v1pagination_test_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 8)}`;
  const db = await openDb({ connectionString: DATABASE_URL!, schema });
  const oidc = createOidc(db, options);
  for (const [subject, agg] of claims) await claimAggregate(db, subject, { aggregateId: agg });

  const app = createApp({
    db,
    oidc,
    velaBase: 'http://vela.test',
    velaKey: 'server-only-tenant-key',
    fetchImpl: makeKeysetVelaStub(requests),
  });
  const server = createServer((req, res) => void app(req, res));
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  await insertSession(db, 'token-user-1', 'user-1', 'csrf-1');
  await insertSession(db, 'token-user-2', 'user-2', 'csrf-2');

  const request: Fixture['request'] = async (path, init = {}) => {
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

  const walk: Fixture['walk'] = async (token, ownerAggs, limit) => {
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

  const stop = async () => {
    await new Promise<void>((resolve) => server.close(() => resolve()));
    await db.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
    await db.close();
  };

  return { db, server, base, request, walk, stop };
}

/** 生成一份「每 7 个留 1 个给 user-2」的稀疏混合归属列表，与旧的覆盖保持一致。 */
function mixedRequests(total: number, baseMs = Date.parse('2030-01-01T00:00:00Z')): FakeRequest[] {
  return Array.from({ length: total }, (_, i) => ({
    id: `req-${i}`,
    agentId: 'agent-a',
    aggregateId: i % 7 === 0 ? USER2_AGG : USER1_AGGS[i % USER1_AGGS.length],
    status: 'completed',
    promptPreview: `prompt ${i}`,
    createdAt: new Date(baseMs - i * 1000).toISOString(),
  }));
}

describe('OIDC request list pagination with owner filtering', { skip: DATABASE_URL ? false : '需要 STUDIO_TEST_DATABASE_URL' }, () => {
  const requests = mixedRequests(250);
  let fixture: Fixture;

  before(async () => {
    fixture = await bootFixture(requests, [
      ...USER1_AGGS.map((agg): [string, string] => ['user-1', agg]),
      ['user-2', USER2_AGG],
    ]);
  });

  after(async () => {
    await fixture.stop();
  });

  test('paginating a mixed/sparse list returns every owned entry exactly once', async () => {
    const user1Owned = new Set(USER1_AGGS);
    const expected = requests.filter((r) => user1Owned.has(r.aggregateId)).map((r) => r.id);
    const seen = await fixture.walk('token-user-1', user1Owned, 5);

    assert.equal(seen.length, expected.length, 'no owned entry may be skipped');
    for (const id of expected) assert.ok(seen.includes(id), `missing owned entry ${id}`);
  });

  test('second user only sees their own entries on the same endpoint', async () => {
    const user2Owned = new Set([USER2_AGG]);
    const expected = requests.filter((r) => r.aggregateId === USER2_AGG).map((r) => r.id);
    const seen = await fixture.walk('token-user-2', user2Owned, 5);

    assert.equal(seen.length, expected.length);
    for (const id of expected) assert.ok(seen.includes(id), `missing owned entry ${id}`);
    assert.ok(expected.length > 0);
  });

  test('malformed cursors are rejected with 400', async () => {
    const bad = await fixture.request('/api/v1/requests?limit=5&cursor=not-base64!!!', { token: 'token-user-1' });
    assert.equal(bad.status, 400);

    // 旧版 offset 游标 / 未知字段 / marker 不成对，都属于无法识别的游标。
    const oldShape = Buffer.from(JSON.stringify({ v: null, s: 0 }), 'utf8').toString('base64url');
    assert.equal((await fixture.request(`/api/v1/requests?limit=5&cursor=${oldShape}`, { token: 'token-user-1' })).status, 400);
    const unknown = Buffer.from(JSON.stringify({ foo: 'bar' }), 'utf8').toString('base64url');
    assert.equal((await fixture.request(`/api/v1/requests?limit=5&cursor=${unknown}`, { token: 'token-user-1' })).status, 400);
    const unpaired = Buffer.from(JSON.stringify({ v: null, id: 'req-1', t: null }), 'utf8').toString('base64url');
    assert.equal((await fixture.request(`/api/v1/requests?limit=5&cursor=${unpaired}`, { token: 'token-user-1' })).status, 400);
  });
});

describe('OIDC request list pagination under mutation', { skip: DATABASE_URL ? false : '需要 STUDIO_TEST_DATABASE_URL' }, () => {
  test('new requests inserted between page loads do not duplicate or skip original owned items', async () => {
    const baseMs = Date.parse('2030-01-02T00:00:00Z');
    const requests = mixedRequests(250, baseMs);
    const fixture = await bootFixture(requests, [
      ...USER1_AGGS.map((agg): [string, string] => ['user-1', agg]),
      ['user-2', USER2_AGG],
    ]);
    try {
      const user1Owned = new Set(USER1_AGGS);
      const first = await fixture.request('/api/v1/requests?limit=5', { token: 'token-user-1' });
      assert.equal(first.status, 200);
      assert.equal(first.body.items.length, 5);
      assert.ok(first.body.nextCursor);

      const seen: string[] = first.body.items.map((item: FakeRequest) => item.id);
      // 两次翻页之间，在前端插入一条「更新」的归属请求。
      requests.splice(0, 0, {
        id: 'req-front',
        agentId: 'agent-a',
        aggregateId: USER1_AGGS[0],
        status: 'completed',
        promptPreview: 'front',
        createdAt: new Date(baseMs + 60 * 1000).toISOString(),
      });

      let cursor: string | null = first.body.nextCursor;
      let pages = 0;
      while (cursor) {
        const res = await fixture.request(
          `/api/v1/requests?limit=5&cursor=${encodeURIComponent(cursor)}`,
          { token: 'token-user-1' },
        );
        assert.equal(res.status, 200);
        for (const item of res.body.items as FakeRequest[]) {
          assert.ok(!seen.includes(item.id), `duplicate item: ${item.id}`);
          seen.push(item.id);
        }
        cursor = res.body.nextCursor;
        pages += 1;
        assert.ok(pages < 1000, 'pagination must terminate');
      }

      // 原列表里所有归属条目都被不重不漏地返回。
      const expected = requests.filter((r) => r.id !== 'req-front' && user1Owned.has(r.aggregateId)).map((r) => r.id);
      assert.equal(seen.length, expected.length, 'no original owned entry may be skipped');
      for (const id of expected) assert.ok(seen.includes(id), `missing owned entry ${id}`);
      // 插入在前端的更新条目比当前游标更新，不应出现在继续向后翻页的结果里（不重复也不干扰），
      // 重新拉取第一页时自然可见。
      assert.ok(!seen.includes('req-front'));
      const fresh = await fixture.request('/api/v1/requests?limit=100', { token: 'token-user-1' });
      assert.ok((fresh.body.items as FakeRequest[]).some((item) => item.id === 'req-front'));
    } finally {
      await fixture.stop();
    }
  });

  test('status change dropping an entry before the marker never skips a not-yet-returned item', async () => {
    const baseMs = Date.parse('2030-01-03T00:00:00Z');
    const at = (offsetSec: number) => new Date(baseMs - offsetSec * 1000).toISOString();
    const requests: FakeRequest[] = [
      { id: 'p0', agentId: 'agent-a', aggregateId: USER1_AGGS[0], status: 'completed', promptPreview: 'p0', createdAt: at(0) },
      // 未归属的 completed 条目，稍后会因 status 变化从过滤结果里消失。
      { id: 'q1', agentId: 'agent-a', aggregateId: USER2_AGG, status: 'completed', promptPreview: 'q1', createdAt: at(1) },
      { id: 'p2', agentId: 'agent-a', aggregateId: USER1_AGGS[1], status: 'completed', promptPreview: 'p2', createdAt: at(2) },
      { id: 'p3', agentId: 'agent-a', aggregateId: USER1_AGGS[2], status: 'completed', promptPreview: 'p3', createdAt: at(3) },
      { id: 'p4', agentId: 'agent-a', aggregateId: USER1_AGGS[0], status: 'completed', promptPreview: 'p4', createdAt: at(4) },
    ];
    const fixture = await bootFixture(requests, [
      ...USER1_AGGS.map((agg): [string, string] => ['user-1', agg]),
      ['user-2', USER2_AGG],
    ]);
    try {
      const first = await fixture.request('/api/v1/requests?limit=2&status=completed', { token: 'token-user-1' });
      assert.equal(first.status, 200);
      assert.deepEqual(first.body.items.map((item: FakeRequest) => item.id), ['p0', 'p2']);
      assert.ok(first.body.nextCursor);

      // marker 之前的未归属条目 q1 状态变化，从 status=completed 的结果里消失。
      requests.find((r) => r.id === 'q1')!.status = 'failed';

      const next = await fixture.request(
        `/api/v1/requests?limit=2&status=completed&cursor=${encodeURIComponent(first.body.nextCursor)}`,
        { token: 'token-user-1' },
      );
      assert.equal(next.status, 200);
      assert.deepEqual(
        next.body.items.map((item: FakeRequest) => item.id),
        ['p3', 'p4'],
        'an entry dropping out before the marker must not cause p3 to be skipped',
      );
    } finally {
      await fixture.stop();
    }
  });
});