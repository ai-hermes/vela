import { createHash, randomBytes, timingSafeEqual } from 'node:crypto';
import type { IncomingMessage, ServerResponse } from 'node:http';
import * as oidc from 'openid-client';
import type { Db } from './db.ts';
import { HttpError, sendJson } from './http.ts';

export interface OidcOptions {
  issuer: string;
  clientId: string;
  clientSecret: string;
  publicUrl: string;
  tenantId: string;
  allowedEmails: string[];
  allowedGroups: string[];
  allowHttpLoopback?: boolean;
}
export interface StudioIdentity {
  subject: string;
  displayName: string;
  email?: string;
  tenantId: string;
  csrfToken: string;
  expiresAt: string;
}
const SESSION = 'studio_session';
const FLOW = 'studio_login';
const hash = (value: string) => createHash('sha256').update(value).digest('hex');
const token = () => randomBytes(32).toString('base64url');
const loopback = (url: URL) => ['localhost', '127.0.0.1', '[::1]'].includes(url.hostname);
function cookie(req: IncomingMessage, name: string): string {
  return (req.headers.cookie ?? '').split(';').map((part) => part.trim()).find((part) => part.startsWith(`${name}=`))?.slice(name.length + 1) ?? '';
}
export function allowedIdentity(claims: {email?: unknown; email_verified?: unknown; groups?: unknown}, options: Pick<OidcOptions, 'allowedEmails' | 'allowedGroups'>): boolean {
  const email = typeof claims.email === 'string' ? claims.email.toLowerCase() : '';
  const groups = Array.isArray(claims.groups) ? claims.groups.filter((value): value is string => typeof value === 'string') : [];
  return (claims.email_verified === true && options.allowedEmails.some((value) => value.toLowerCase() === email))
    || groups.some((group) => options.allowedGroups.includes(group));
}

export function createOidc(db: Db, options: OidcOptions) {
  const publicUrl = new URL(options.publicUrl);
  const issuer = new URL(options.issuer);
  const insecure = options.allowHttpLoopback === true && loopback(publicUrl) && loopback(issuer);
  if ((publicUrl.protocol !== 'https:' || issuer.protocol !== 'https:') && !insecure) {
    throw new Error('OIDC requires HTTPS (HTTP is allowed only for explicitly configured loopback development)');
  }
  if (!options.clientSecret || !options.clientId || !options.tenantId) throw new Error('Incomplete OIDC configuration');
  const secure = publicUrl.protocol === 'https:';
  const setCookie = (res: ServerResponse, name: string, value: string, maxAge: number) => {
    res.setHeader('Set-Cookie', `${name}=${value}; Path=/; HttpOnly; SameSite=Lax; Max-Age=${maxAge}${secure ? '; Secure' : ''}`);
  };
  let configPromise: Promise<oidc.Configuration> | undefined;
  const config = () => configPromise ??= oidc.discovery(issuer, options.clientId, options.clientSecret, undefined,
    insecure ? {execute: [oidc.allowInsecureRequests]} : undefined).catch((error: unknown) => {configPromise = undefined; throw error;});
  const callback = new URL('/api/auth/oidc/callback', publicUrl).href;

  const identity = async (req: IncomingMessage): Promise<StudioIdentity | null> => {
    const value = cookie(req, SESSION);
    if (!value) return null;
    const row = await db.one<{subject: string; display_name: string; email: string | null; tenant_id: string; csrf_token: string; expires_at: Date}>(
      'SELECT * FROM oidc_sessions WHERE token_hash=$1 AND expires_at > now()', [hash(value)]);
    return row ? {subject: row.subject, displayName: row.display_name, email: row.email ?? undefined,
      tenantId: row.tenant_id, csrfToken: row.csrf_token, expiresAt: row.expires_at.toISOString()} : null;
  };
  const assertWrite = (req: IncomingMessage, user: StudioIdentity) => {
    if (['GET', 'HEAD', 'OPTIONS'].includes(req.method ?? 'GET')) return;
    const origin = req.headers.origin;
    if (origin && origin !== publicUrl.origin) throw new HttpError(403, 'invalid origin');
    const supplied = req.headers['x-csrf-token'];
    if (typeof supplied !== 'string' || Buffer.byteLength(supplied) !== Buffer.byteLength(user.csrfToken)
      || !timingSafeEqual(Buffer.from(supplied), Buffer.from(user.csrfToken))) throw new HttpError(403, 'invalid csrf token');
  };
  const routes = async (req: IncomingMessage, res: ServerResponse, path: string, query: URLSearchParams): Promise<boolean> => {
    if (path === '/api/auth/oidc/login') {
      if (req.method !== 'GET') throw new HttpError(405, 'method not allowed');
      const state = oidc.randomState(), nonce = oidc.randomNonce(), verifier = oidc.randomPKCECodeVerifier(), binding = token();
      await db.query('DELETE FROM oidc_login_flows WHERE expires_at < now()');
      await db.query('DELETE FROM oidc_sessions WHERE expires_at < now()');
      await db.query('INSERT INTO oidc_login_flows(state,binding_hash,verifier,nonce,expires_at) VALUES($1,$2,$3,$4,now()+interval \'10 minutes\')',
        [state, hash(binding), verifier, nonce]);
      const authorization = oidc.buildAuthorizationUrl(await config(), {redirect_uri: callback, scope: 'openid profile email groups', state, nonce,
        code_challenge: await oidc.calculatePKCECodeChallenge(verifier), code_challenge_method: 'S256'});
      setCookie(res, FLOW, binding, 600);
      res.writeHead(302, {Location: authorization.href, 'Cache-Control': 'no-store'}); res.end(); return true;
    }
    if (path === '/api/auth/oidc/callback') {
      if (req.method !== 'GET') throw new HttpError(405, 'method not allowed');
      const state = query.get('state') ?? '', binding = cookie(req, FLOW);
      const flow = await db.one<{verifier: string; nonce: string}>(
        'DELETE FROM oidc_login_flows WHERE state=$1 AND binding_hash=$2 AND expires_at>now() RETURNING verifier,nonce', [state, hash(binding)]);
      if (!flow || !binding) throw new HttpError(400, 'invalid or expired login flow');
      const tokens = await oidc.authorizationCodeGrant(await config(), new URL(`/api/auth/oidc/callback?${query}`, publicUrl),
        {pkceCodeVerifier: flow.verifier, expectedState: state, expectedNonce: flow.nonce, idTokenExpected: true});
      const claims = tokens.claims();
      if (!claims || !allowedIdentity({email: claims.email, email_verified: claims.email_verified, groups: claims.groups}, options)) throw new HttpError(403, 'account is not allowed to access Studio');
      const value = token(), csrf = token();
      const expiry = new Date(Date.now() + 8 * 60 * 60 * 1000);
      await db.query('INSERT INTO oidc_sessions(token_hash,subject,issuer,display_name,email,tenant_id,csrf_token,expires_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8)',
        [hash(value), claims.sub, issuer.href.replace(/\/$/, ''), typeof claims.name === 'string' ? claims.name : claims.sub,
          typeof claims.email === 'string' ? claims.email : null, options.tenantId, csrf, expiry.toISOString()]);
      res.setHeader('Set-Cookie', [`${FLOW}=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0${secure ? '; Secure' : ''}`,
        `${SESSION}=${value}; Path=/; HttpOnly; SameSite=Lax; Max-Age=28800${secure ? '; Secure' : ''}`]);
      res.writeHead(302, {Location: '/', 'Cache-Control': 'no-store'}); res.end(); return true;
    }
    if (path === '/api/auth/session') {
      if (req.method !== 'GET') throw new HttpError(405, 'method not allowed');
      const user = await identity(req);
      sendJson(res, 200, {tenant: user ? {tenantId: user.tenantId, csrfToken: user.csrfToken, expiresAt: user.expiresAt} : null,
        admin: null, user, authentication: 'oidc', loginUrl: '/api/auth/oidc/login'}, {'Cache-Control': 'no-store'});
      return true;
    }
    if (path === '/api/auth/logout') {
      if (req.method !== 'POST') throw new HttpError(405, 'method not allowed');
      const user = await identity(req); if (user) assertWrite(req, user);
      await db.query('DELETE FROM oidc_sessions WHERE token_hash=$1', [hash(cookie(req, SESSION))]);
      setCookie(res, SESSION, '', 0); res.writeHead(204); res.end(); return true;
    }
    return false;
  };
  return {identity, assertWrite, routes};
}
export type StudioOidc = ReturnType<typeof createOidc>;
