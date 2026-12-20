import assert from 'node:assert/strict';
import { createServer, type Server } from 'node:http';
import { mkdtemp, mkdir, rm, writeFile } from 'node:fs/promises';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, before, describe, test } from 'node:test';
import { createApp } from '../../server/app.ts';
import type { Db } from '../../server/db.ts';

const INDEX_HTML = '<!doctype html><html><body><div id="root">SPA</div></body></html>';
const APP_JS = 'console.log("app");';
const STYLE_CSS = 'body{color:red}';

/** 静态托管不碰 db，给个最小桩即可。 */
const dbStub = { schema: 'static_test' } as unknown as Db;

interface Started {
  server: Server;
  base: string;
  close: () => Promise<void>;
}

async function start(options: Parameters<typeof createApp>[0], fetchImpl?: typeof fetch): Promise<Started> {
  const app = createApp({ ...options, ...(fetchImpl ? { fetchImpl } : {}) });
  const server = createServer((req, res) => {
    void app(req, res);
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  return {
    server,
    base,
    close: () =>
      new Promise<void>((resolve) => {
        server.closeAllConnections();
        server.close(() => resolve());
      }),
  };
}

describe('Studio static SPA hosting', () => {
  let dir: string;
  let started: Started;
  const proxyCalls: string[] = [];

  const velaStub = (async (input: RequestInfo | URL) => {
    const url = new URL(typeof input === 'string' ? input : input instanceof URL ? input.href : input.url);
    proxyCalls.push(url.pathname);
    return new Response(JSON.stringify({ proxied: url.pathname }), {
      status: 404,
      headers: { 'content-type': 'application/json' },
    });
  }) as typeof fetch;

  before(async () => {
    dir = await mkdtemp(join(tmpdir(), 'studio-static-'));
    await mkdir(join(dir, 'assets'), { recursive: true });
    await writeFile(join(dir, 'index.html'), INDEX_HTML);
    await writeFile(join(dir, 'assets', 'app-a1b2c3d4.js'), APP_JS);
    await writeFile(join(dir, 'assets', 'style-12345678.css'), STYLE_CSS);
    await writeFile(join(dir, 'robots.txt'), 'User-agent: *\n');
    started = await start({ db: dbStub, velaBase: 'http://vela.test', staticDir: dir }, velaStub);
  });

  after(async () => {
    await started.close();
    await rm(dir, { recursive: true, force: true });
  });

  test('serves index.html at / with no-cache', async () => {
    const response = await fetch(`${started.base}/`);
    assert.equal(response.status, 200);
    assert.match(response.headers.get('content-type') ?? '', /text\/html/);
    assert.equal(response.headers.get('cache-control'), 'no-cache');
    assert.equal(await response.text(), INDEX_HTML);
  });

  test('serves hashed assets with correct type and immutable cache', async () => {
    const js = await fetch(`${started.base}/assets/app-a1b2c3d4.js`);
    assert.equal(js.status, 200);
    assert.match(js.headers.get('content-type') ?? '', /text\/javascript/);
    assert.match(js.headers.get('cache-control') ?? '', /immutable/);
    assert.equal(await js.text(), APP_JS);

    const css = await fetch(`${started.base}/assets/style-12345678.css`);
    assert.match(css.headers.get('content-type') ?? '', /text\/css/);
    assert.match(css.headers.get('cache-control') ?? '', /immutable/);
  });

  test('serves .txt with text/plain and no-cache (non-hashed)', async () => {
    const response = await fetch(`${started.base}/robots.txt`);
    assert.equal(response.status, 200);
    assert.match(response.headers.get('content-type') ?? '', /text\/plain/);
    assert.equal(response.headers.get('cache-control'), 'no-cache');
  });

  test('falls back to index.html for extensionless SPA routes', async () => {
    const response = await fetch(`${started.base}/scheduled/detail/42`);
    assert.equal(response.status, 200);
    assert.match(response.headers.get('content-type') ?? '', /text\/html/);
    assert.equal(await response.text(), INDEX_HTML);
  });

  test('HEAD / returns headers without a body', async () => {
    const response = await fetch(`${started.base}/`, { method: 'HEAD' });
    assert.equal(response.status, 200);
    assert.equal(response.headers.get('content-length'), String(Buffer.byteLength(INDEX_HTML)));
    assert.equal(await response.text(), '');
  });

  test('rejects path traversal (encoded and plain)', async () => {
    for (const path of [
      '/../server/config.ts',
      '/%2e%2e%2f%2e%2e%2fetc%2fpasswd',
      '/assets/%2e%2e%2f%2e%2e%2fpackage.json',
      '/assets/%252e%252e/package.json',
      '/..%5c..%5cetc',
    ]) {
      const response = await fetch(`${started.base}${path}`);
      assert.notEqual(response.status, 200, `traversal must not be served: ${path}`);
      assert.doesNotMatch(await response.text(), /vela-studio|"name"/);
    }
  });

  test('missing assets with a file extension return 404, not index.html', async () => {
    const response = await fetch(`${started.base}/assets/missing-deadbeef.js`);
    assert.equal(response.status, 404);
    assert.doesNotMatch(response.headers.get('content-type') ?? '', /text\/html/);
  });

  test('non-GET/HEAD methods on SPA paths are 405', async () => {
    const response = await fetch(`${started.base}/scheduled`, { method: 'POST', body: '{}' });
    assert.equal(response.status, 405);
    assert.equal(response.headers.get('allow'), 'GET, HEAD');
  });

  test('does not intercept /healthz, /api/* or /studio/*', async () => {
    const health = await fetch(`${started.base}/healthz`);
    assert.equal(health.status, 200);
    assert.equal((await health.json() as { schema: string }).schema, 'static_test');

    const proxied = await fetch(`${started.base}/api/v1/agents`);
    assert.equal(proxied.status, 404);
    assert.equal((await proxied.json() as { proxied: string }).proxied, '/v1/agents');
    assert.ok(proxyCalls.includes('/v1/agents'));

    const studio = await fetch(`${started.base}/studio/nope`);
    assert.equal(studio.status, 404);
    assert.match(studio.headers.get('content-type') ?? '', /application\/json/);
    assert.match((await studio.json() as { error: string }).error, /not found/);
  });
});

describe('Studio without STUDIO_STATIC_DIR keeps legacy behavior', () => {
  test('unknown non-API path is proxied to the control plane, not served HTML', async () => {
    const calls: string[] = [];
    const stub = (async (input: RequestInfo | URL) => {
      const url = new URL(typeof input === 'string' ? input : input instanceof URL ? input.href : input.url);
      calls.push(url.pathname);
      return new Response(JSON.stringify({ proxied: true }), {
        status: 404,
        headers: { 'content-type': 'application/json' },
      });
    }) as typeof fetch;
    const started = await start({ db: dbStub, velaBase: 'http://vela.test' }, stub);
    try {
      const response = await fetch(`${started.base}/`);
      assert.equal(response.status, 404);
      assert.match(response.headers.get('content-type') ?? '', /application\/json/);
      assert.deepEqual(calls, ['/']);
    } finally {
      await started.close();
    }
  });
});

describe('Studio static handler fails fast on a misconfigured directory', () => {
  test('missing index.html throws at app creation', async () => {
    const empty = await mkdtemp(join(tmpdir(), 'studio-static-empty-'));
    try {
      assert.throws(() => createApp({ db: dbStub, velaBase: 'http://vela.test', staticDir: empty }), /index\.html/);
    } finally {
      await rm(empty, { recursive: true, force: true });
    }
  });
});
