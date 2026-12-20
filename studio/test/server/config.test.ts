import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, before, describe, test } from 'node:test';
import { applyConfigBundle } from '../../server/config.ts';

describe('Studio config bundle', () => {
  let dir: string;
  let fileA: string;
  let fileB: string;

  before(async () => {
    dir = await mkdtemp(join(tmpdir(), 'studio-config-'));
    fileA = join(dir, 'a.json');
    fileB = join(dir, 'b.json');
    await writeFile(
      fileA,
      JSON.stringify({
        STUDIO_OIDC_ISSUER: 'https://dex.example.test',
        VELA_TENANT_KEY: 'from-bundle',
        VELA_CONTROL_URL: 'http://control-plane:8080',
        STUDIO_REQUIRE_AUTH: true,
        STUDIO_OIDC_ALLOW_HTTP_LOOPBACK: false,
        VELA_PROXY_MAX_BYTES: 2097152,
      }),
    );
    await writeFile(
      fileB,
      JSON.stringify({ VELA_TENANT_KEY: 'from-second', STUDIO_VELA_TENANT_ID: 'tenant-42' }),
    );
  });

  after(async () => {
    await rm(dir, { recursive: true, force: true });
  });

  test('is a no-op when no bundle is configured', () => {
    const env: NodeJS.ProcessEnv = {};
    const result = applyConfigBundle(env);
    assert.deepEqual(result, { files: [], applied: [], skipped: [] });
    assert.deepEqual(env, {});
  });

  test('loads a single JSON file and coerces scalars to env strings', () => {
    const env: NodeJS.ProcessEnv = { STUDIO_CONFIG_FILE: fileA };
    const result = applyConfigBundle(env);
    assert.deepEqual(result.files, [fileA]);
    assert.equal(env.STUDIO_OIDC_ISSUER, 'https://dex.example.test');
    assert.equal(env.VELA_TENANT_KEY, 'from-bundle');
    assert.equal(env.VELA_CONTROL_URL, 'http://control-plane:8080');
    assert.equal(env.STUDIO_REQUIRE_AUTH, 'true');
    assert.equal(env.STUDIO_OIDC_ALLOW_HTTP_LOOPBACK, 'false');
    assert.equal(env.VELA_PROXY_MAX_BYTES, '2097152');
    assert.equal(result.applied.length, 6);
  });

  test('merges STUDIO_CONFIG_FILES in order, later files win', () => {
    const env: NodeJS.ProcessEnv = { STUDIO_CONFIG_FILES: `${fileA}, ${fileB}` };
    const result = applyConfigBundle(env);
    assert.deepEqual(result.files, [fileA, fileB]);
    assert.equal(env.VELA_TENANT_KEY, 'from-second');
    assert.equal(env.STUDIO_VELA_TENANT_ID, 'tenant-42');
    assert.equal(env.STUDIO_OIDC_ISSUER, 'https://dex.example.test');
  });

  test('explicit process env wins over the bundle (bundle only fills gaps)', () => {
    const env: NodeJS.ProcessEnv = {
      STUDIO_CONFIG_FILE: fileA,
      VELA_TENANT_KEY: 'explicit-env',
      STUDIO_OIDC_ISSUER: '',
    };
    const result = applyConfigBundle(env);
    assert.equal(env.VELA_TENANT_KEY, 'explicit-env');
    assert.equal(env.STUDIO_OIDC_ISSUER, '');
    assert.deepEqual(result.skipped.sort(), ['STUDIO_OIDC_ISSUER', 'VELA_TENANT_KEY']);
    assert.equal(result.applied.length, 4);
  });

  test('rejects invalid JSON with a clear, value-free error', async () => {
    const broken = join(dir, 'broken.json');
    await writeFile(broken, '{ "VELA_TENANT_KEY": "top-secret" ');
    assert.throws(
      () => applyConfigBundle({ STUDIO_CONFIG_FILE: broken }),
      (error: unknown) => error instanceof Error && /invalid JSON/.test(error.message) && !/top-secret/.test(error.message),
    );
  });

  test('rejects non-flat objects (arrays, nested objects, null values)', async () => {
    const cases: Record<string, unknown> = {
      'array.json': [],
      'nested.json': { VELA_TENANT_KEY: { secret: 'top-secret' } },
      'null.json': { STUDIO_OIDC_ISSUER: null },
      'list.json': { STUDIO_OIDC_ALLOWED_EMAILS: ['a@example.test'] },
    };
    for (const [name, content] of Object.entries(cases)) {
      const file = join(dir, name);
      await writeFile(file, JSON.stringify(content));
      assert.throws(
        () => applyConfigBundle({ STUDIO_CONFIG_FILE: file }),
        (error: unknown) => error instanceof Error && !/top-secret/.test(error.message),
        `${name} must be rejected without leaking values`,
      );
    }
  });

  test('rejects relative paths and missing files', () => {
    assert.throws(() => applyConfigBundle({ STUDIO_CONFIG_FILE: 'relative.json' }), /absolute/);
    assert.throws(() => applyConfigBundle({ STUDIO_CONFIG_FILE: join(dir, 'missing.json') }), /cannot read/);
  });

  test('does not mutate the environment when a bundle is invalid', () => {
    const env: NodeJS.ProcessEnv = { STUDIO_CONFIG_FILES: `${fileA},relative.json` };
    assert.throws(() => applyConfigBundle(env), /absolute/);
    assert.equal(env.VELA_TENANT_KEY, undefined);
  });
});
