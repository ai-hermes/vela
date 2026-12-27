import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { createServer, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { after, before, test } from 'node:test';
import { openDb, type Db } from '../../server/db.ts';
import { createApp } from '../../server/app.ts';
import { createOidc, type OidcOptions } from '../../server/oidc.ts';
import { claimAggregate } from '../../server/ownership.ts';

const DATABASE_URL = process.env.STUDIO_TEST_DATABASE_URL ?? process.env.DATABASE_URL;
const options: OidcOptions = {
  issuer: 'https://identity.example.test/dex', clientId: 'studio', clientSecret: 'test-secret',
  publicUrl: 'https://studio.example.test', tenantId: 'test-tenant',
  allowedEmails: ['member@example.test'], allowedGroups: [],
};
const hash = (value: string) => createHash('sha256').update(value).digest('hex');
const artifact = {
  artifact: { id: 'art-1', name: 'report.txt', mediaType: 'text/plain', size: 14,
    uri: 'vela-artifact://artifacts/test-tenant/art-1', state: 'uploaded' },
  ref: { uri: 'vela-artifact://artifacts/test-tenant/art-1', name: 'report.txt', size: 14 },
};
const quota = {
  effective: { maxConcurrent: 16, rpm: 60, dailyTokens: 10_000_000 },
  usage: { concurrent: 3, rpm: 7, dailyTokens: 1_520_033, day: '2026-12-27' },
};
const calls: Array<{ path: string; auth: string | null; cookie: string | null }> = [];
const fetchImpl = (async (input: RequestInfo | URL, init?: RequestInit) => {
  const url = new URL(typeof input === 'string' ? input : input instanceof URL ? input.href : input.url);
  const headers = new Headers(init?.headers);
  calls.push({ path: url.pathname, auth: headers.get('authorization'), cookie: headers.get('cookie') });
  const json = (status: number, body: unknown) => Response.json(body, { status });
  if (url.pathname === '/v1/quota') return json(200, quota);
  if (url.pathname === '/v1/requests' && url.searchParams.get('aggregateId') === 'agg-u1') {
    return json(200, { items: [{ id: 'req-1', aggregateId: 'agg-u1', status: 'completed' }], nextCursor: null });
  }
  if (url.pathname === '/v1/requests/req-1') {
    return json(200, { request: { id: 'req-1', aggregateId: 'agg-u1', agentId: 'agent-a', status: 'completed', producedArtifacts: [artifact] } });
  }
  if (url.pathname === '/v1/artifacts/art-1/download-url') {
    return json(200, { download: { url: '/v1/artifacts/download/token-1' } });
  }
  if (url.pathname === '/v1/artifacts/download/token-1') {
    return new Response('hello artifact', { headers: {
      'content-type': 'text/plain', 'content-disposition': 'attachment; filename="report.txt"',
    } });
  }
  return json(404, { error: 'not found' });
}) as typeof fetch;

let db: Db;
let server: Server;
let base: string;
let schema = '';

async function request(path: string, token?: string) {
  const headers = new Headers(token ? { cookie: `studio_session=${token}` } : undefined);
  const response = await fetch(`${base}${path}`, { headers, redirect: 'manual' });
  const text = await response.text();
  const body = text.startsWith('{') ? (JSON.parse(text) as unknown) : undefined;
  return { status: response.status, headers: response.headers, text, body };
}

before(async () => {
  schema = `studio_produced_artifacts_test_${Date.now().toString(36)}`;
  db = await openDb({ connectionString: DATABASE_URL!, schema });
  const oidc = createOidc(db, options);
  await claimAggregate(db, 'user-1', { aggregateId: 'agg-u1' });
  const app = createApp({ db, oidc, velaBase: 'http://vela.test', velaKey: 'server-only-tenant-key', fetchImpl });
  server = createServer((req, res) => void app(req, res));
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  await db.query(
    `INSERT INTO oidc_sessions(token_hash,subject,issuer,display_name,email,tenant_id,csrf_token,expires_at) VALUES
     ($1,$2,$3,$4,$5,$6,$7,now()+interval '1 hour'),($8,$9,$10,$11,$12,$13,$14,now()+interval '1 hour')`,
    [hash('token-user-1'), 'user-1', options.issuer, 'user-1', 'user-1@example.test', 'test-tenant', 'csrf-1',
      hash('token-user-2'), 'user-2', options.issuer, 'user-2', 'user-2@example.test', 'test-tenant', 'csrf-2'],
  );
});

after(async () => {
  server.closeAllConnections();
  await new Promise<void>((resolve) => server.close(() => resolve()));
  await db.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`); await db.close();
});

test('OIDC quota, history access and produced artifact download', { skip: DATABASE_URL ? false : '需要 STUDIO_TEST_DATABASE_URL' }, async () => {
  const quotaResponse = await request('/api/v1/quota', 'token-user-1');
  assert.equal(quotaResponse.status, 200);
  assert.deepEqual(quotaResponse.body, quota);
  assert.equal(calls.find((call) => call.path === '/v1/quota')?.auth, 'Bearer server-only-tenant-key');
  assert.equal((await request('/api/v1/quota')).status, 401);
  const history = await request('/api/v1/requests?aggregateId=agg-u1', 'token-user-1');
  assert.equal(history.status, 200);
  assert.equal((await request('/api/v1/requests?aggregateId=agg-u1', 'token-user-2')).status, 404);
  assert.equal((await request('/api/v1/requests/req-1', 'token-user-2')).status, 404);
  const intentCalls = () => calls.filter((call) => call.path === '/v1/artifacts/art-1/download-url').length;
  const beforeIntent = intentCalls();
  assert.equal((await request('/api/studio/artifacts/produced/req-1/art-1/download', 'token-user-2')).status, 404);
  assert.equal(intentCalls(), beforeIntent);

  const download = await request('/api/studio/artifacts/produced/req-1/art-1/download', 'token-user-1');
  assert.equal(download.status, 200);
  assert.equal(download.text, 'hello artifact');
  assert.match(download.headers.get('content-disposition') ?? '', /report\.txt/);
  assert.equal(download.headers.get('location'), null);
  assert.equal(JSON.stringify([...download.headers]).includes('token-1'), false);
  assert.equal(calls.find((call) => call.path === '/v1/artifacts/art-1/download-url')?.auth, 'Bearer server-only-tenant-key');
  assert.equal((await request('/api/studio/artifacts/produced/req-1/art-other/download', 'token-user-1')).status, 404);
});
