import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { test } from 'node:test';
import { openDb } from '../../server/db.ts';
import { createApp } from '../../server/app.ts';
import { allowedIdentity, createOidc, type OidcOptions } from '../../server/oidc.ts';

const options: OidcOptions = {issuer: 'https://identity.example.test/dex', clientId: 'studio', clientSecret: 'test-secret',
  publicUrl: 'https://studio.example.test', tenantId: 'test-tenant', allowedEmails: ['member@example.test'], allowedGroups: ['studio-users']};

test('OIDC access is deny by default and email admission requires verification', () => {
  assert.equal(allowedIdentity({}, options), false);
  assert.equal(allowedIdentity({email:'member@example.test'}, options), false);
  assert.equal(allowedIdentity({email:'member@example.test', email_verified:true}, options), true);
  assert.equal(allowedIdentity({groups:['studio-users']}, options), true);
  assert.equal(allowedIdentity({groups:['administrators']}, options), false);
  assert.equal(allowedIdentity({email:'member@example.test', email_verified:true}, {...options, allowedEmails:[]}), false);
});

test('non-loopback plaintext issuer is rejected', () => {
  assert.throws(() => createOidc({} as never, {...options, issuer:'http://identity.example.test/dex'}), /HTTPS/);
  assert.throws(() => createOidc({} as never, {...options, issuer:'http://identity.example.test/dex', allowHttpLoopback:true}), /HTTPS/);
});

const databaseUrl=process.env.STUDIO_TEST_DATABASE_URL;
test('OIDC gate: revocable session, CSRF, tenant bridge, admin isolation and callback binding', {skip:!databaseUrl}, async () => {
  const schema=`studio_oidc_test_${Date.now().toString(36)}`;
  const db=await openDb({connectionString:databaseUrl!,schema});
  const oidc=createOidc(db,options);
  let captured: RequestInit | undefined;
  const fetchImpl=(async (_url: unknown, init?:RequestInit) => {
    captured=init;
    return new Response(JSON.stringify({agents:[]}),{headers:{'content-type':'application/json'}});
  }) as typeof fetch;
  const app=createApp({db,oidc,velaBase:'https://vela.example.test',velaKey:'server-only-tenant-key',fetchImpl});
  const server=createServer((req,res)=>void app(req,res));
  await new Promise<void>(resolve=>server.listen(0,'127.0.0.1',resolve));
  const base=`http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  const token='test-browser-session';
  const tokenHash=createHash('sha256').update(token).digest('hex');
  const cookie=`studio_session=${token}`;
  const request=(path:string, init:RequestInit={})=>fetch(`${base}${path}`,{...init,redirect:'manual'});
  try {
    const unauth=await request('/api/v1/agents');assert.equal(unauth.status,401);
    const initial=await (await request('/api/auth/session')).json();assert.equal(initial.authentication,'oidc');assert.equal(initial.tenant,null);
    assert.equal((await request('/api/auth/tenant/login',{method:'POST',body:'{}'})).status,401);
    assert.equal((await request('/api/auth/oidc/callback?state=unknown&code=bad')).status,400);
    await db.query('INSERT INTO oidc_sessions(token_hash,subject,issuer,display_name,email,tenant_id,csrf_token,expires_at) VALUES($1,$2,$3,$4,$5,$6,$7,now()+interval \'1 hour\')',
      [tokenHash,'user-1',options.issuer,'Member','member@example.test','test-tenant','browser-csrf']);
    const sessionResponse=await request('/api/auth/session',{headers:{cookie}});
    const session=await sessionResponse.json();assert.equal(session.user.displayName,'Member');assert.equal(session.tenant.tenantId,'test-tenant');assert.equal(session.admin,null);
    assert.equal(JSON.stringify(session).includes('server-only-tenant-key'),false);
    assert.equal((await request('/api/studio/skills',{headers:{cookie}})).status,200);
    assert.equal((await request('/api/studio/skills',{method:'POST',headers:{cookie},body:'{}'})).status,403);
    assert.equal((await request('/api/v1/agents/a/requests',{method:'POST',headers:{cookie,'x-csrf-token':'browser-csrf',origin:'https://attacker.example.test'},body:'{}'})).status,403);
    const proxied=await request('/api/v1/agents',{headers:{cookie,authorization:'Bearer attacker-supplied'}});assert.equal(proxied.status,200);
    assert.equal(new Headers(captured?.headers).get('authorization'),'Bearer server-only-tenant-key');
    assert.equal(new Headers(captured?.headers).has('cookie'),false);
    assert.equal((await request('/api/admin/v1/tenants',{headers:{cookie}})).status,404);
    const logout=await request('/api/auth/logout',{method:'POST',headers:{cookie,'x-csrf-token':'browser-csrf',origin:options.publicUrl}});
    assert.equal(logout.status,204);assert.match(logout.headers.get('set-cookie')??'',/Max-Age=0/);
    assert.equal((await request('/api/v1/agents',{headers:{cookie}})).status,401);
    assert.equal(await db.one('SELECT * FROM oidc_sessions WHERE token_hash=$1',[tokenHash]),null);
  } finally {
    server.closeAllConnections();await new Promise<void>(resolve=>server.close(()=>resolve()));
    await db.query(`DROP SCHEMA ${schema} CASCADE`);await db.close();
  }
});
