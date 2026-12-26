import assert from 'node:assert/strict';
import test from 'node:test';
import type { ProducedArtifact } from '../src/api/types.ts';
import {
  artifactDisplayName,
  artifactExpired,
  formatArtifactSize,
  isArtifactDownloadable,
  resolveArtifactDownloadURL,
  triggerArtifactDownload,
  type ArtifactDownloadAnchor,
} from '../src/lib/artifacts.ts';

function produced(overrides: Partial<ProducedArtifact['artifact']> = {}): ProducedArtifact {
  return {
    artifact: {
      id: 'art-1',
      tenantId: 'tenant-a',
      uri: 'vela-artifact://artifacts/tenant-a/art-1',
      state: 'uploaded',
      source: 'agent',
      createdAt: '2026-12-26T00:00:00Z',
      updatedAt: '2026-12-26T00:00:00Z',
      uploadExpiresAt: '2026-12-26T00:00:00Z',
      ...overrides,
    },
    ref: { uri: 'vela-artifact://artifacts/tenant-a/art-1' },
  };
}

test('formatArtifactSize renders bytes and binary units', () => {
  assert.equal(formatArtifactSize(undefined), '—');
  assert.equal(formatArtifactSize(0), '0 B');
  assert.equal(formatArtifactSize(1023), '1023 B');
  assert.equal(formatArtifactSize(1024), '1.0 KiB');
  assert.equal(formatArtifactSize(10 * 1024 * 1024), '10 MiB');
});

test('resolveArtifactDownloadURL prefixes the console proxy and rejects other paths', () => {
  assert.equal(
    resolveArtifactDownloadURL('/v1/artifacts/download/token-123'),
    '/api/v1/artifacts/download/token-123',
  );
  for (const invalid of [
    '/v1/requests/req-1',
    'https://evil.example/v1/artifacts/download/token',
    '/v1/artifacts/download/../secrets',
    '',
  ]) {
    assert.throws(() => resolveArtifactDownloadURL(invalid), /invalid/);
  }
});

test('artifactDisplayName prefers artifact name, then ref name, then id', () => {
  assert.equal(artifactDisplayName(produced({ name: 'report.pdf' })), 'report.pdf');
  const withRefName = produced();
  withRefName.ref.name = 'ref-name.txt';
  assert.equal(artifactDisplayName(withRefName), 'ref-name.txt');
  assert.equal(artifactDisplayName(produced()), 'art-1');
});

type FakeDownloadAnchor = ArtifactDownloadAnchor & { clicked: boolean; removed: boolean };

function fakeDownloadAnchor(): FakeDownloadAnchor {
  return {
    href: '',
    download: '',
    rel: '',
    clicked: false,
    removed: false,
    click() {
      this.clicked = true;
    },
    remove() {
      this.removed = true;
    },
  };
}

test('triggerArtifactDownload fetches once and saves a blob with the UTF-8 response filename', async (t) => {
  const fetch = t.mock.method(globalThis, 'fetch', async () =>
    new Response('report contents', {
      headers: { 'Content-Disposition': `attachment; filename="report.pdf"; filename*=UTF-8''%E6%8A%A5%E5%91%8A.pdf` },
    }),
  );
  const createObjectURL = t.mock.method(URL, 'createObjectURL', () => 'blob:report');
  const revokeObjectURL = t.mock.method(URL, 'revokeObjectURL', () => {});
  t.mock.timers.enable({ apis: ['setTimeout'] });
  let anchor: FakeDownloadAnchor | undefined;
  await triggerArtifactDownload('/v1/artifacts/download/token-123', 'snapshot.pdf', () => {
    anchor = fakeDownloadAnchor();
    return anchor;
  });

  assert.equal(fetch.mock.callCount(), 1);
  assert.deepEqual(fetch.mock.calls[0].arguments, ['/api/v1/artifacts/download/token-123', { cache: 'no-store' }]);
  const [blob] = createObjectURL.mock.calls[0].arguments;
  assert.ok(blob instanceof Blob);
  assert.equal(await blob.text(), 'report contents');
  assert.equal(anchor?.href, 'blob:report');
  assert.equal(anchor?.download, '报告.pdf');
  assert.equal(anchor?.rel, 'noopener noreferrer');
  assert.equal(anchor?.clicked, true);
  assert.equal(anchor?.removed, true);
  assert.equal(revokeObjectURL.mock.callCount(), 0);
  t.mock.timers.runAll();
  assert.deepEqual(revokeObjectURL.mock.calls[0].arguments, ['blob:report']);
});

test('triggerArtifactDownload rejects invalid links before fetching or creating an anchor', async (t) => {
  const fetch = t.mock.method(globalThis, 'fetch', async () => new Response());
  const createAnchor = t.mock.fn(fakeDownloadAnchor);
  await assert.rejects(
    () =>
      triggerArtifactDownload('https://evil.example/v1/artifacts/download/token', 'report.pdf', createAnchor),
    /invalid/,
  );
  assert.equal(fetch.mock.callCount(), 0);
  assert.equal(createAnchor.mock.callCount(), 0);
});

test('triggerArtifactDownload reports a failed presigned GET without creating a save link', async (t) => {
  t.mock.method(globalThis, 'fetch', async () =>
    Response.json({ error: 'artifact has expired' }, { status: 410 }),
  );
  const createObjectURL = t.mock.method(URL, 'createObjectURL');
  const createAnchor = t.mock.fn(fakeDownloadAnchor);
  await assert.rejects(
    () => triggerArtifactDownload('/v1/artifacts/download/token-123', 'report.pdf', createAnchor),
    { message: 'HTTP 410（artifact has expired）' },
  );
  assert.equal(createObjectURL.mock.callCount(), 0);
  assert.equal(createAnchor.mock.callCount(), 0);
});

test('triggerArtifactDownload propagates click failures and cleans up the anchor and URL', async (t) => {
  t.mock.method(globalThis, 'fetch', async () => new Response('report contents'));
  const revokeObjectURL = t.mock.method(URL, 'revokeObjectURL');
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const anchor = fakeDownloadAnchor();
  anchor.click = () => {
    throw new Error('download blocked');
  };
  await assert.rejects(
    () => triggerArtifactDownload('/v1/artifacts/download/token-123', 'report.pdf', () => anchor),
    /download blocked/,
  );
  assert.equal(anchor.download, 'report.pdf');
  assert.equal(anchor.removed, true);
  t.mock.timers.runAll();
  assert.deepEqual(revokeObjectURL.mock.calls[0].arguments, [anchor.href]);
});

test('isArtifactDownloadable only accepts uploaded, unexpired snapshots', () => {
  const now = Date.parse('2026-12-26T00:00:00Z');
  assert.equal(isArtifactDownloadable(produced(), now), true);
  assert.equal(isArtifactDownloadable(produced({ state: 'deleting' }), now), false);
  assert.equal(isArtifactDownloadable(produced({ state: 'deleted' }), now), false);
  assert.equal(
    isArtifactDownloadable(produced({ expiresAt: '2026-12-25T00:00:00Z' }), now),
    false,
  );
  assert.equal(
    isArtifactDownloadable(produced({ expiresAt: '2026-12-27T00:00:00Z' }), now),
    true,
  );
});

test('artifactExpired uses the known TTL without mutating the snapshot', () => {
  const now = Date.parse('2026-12-26T00:00:00Z');
  const expired = produced({ expiresAt: '2026-12-25T00:00:00Z' });
  assert.equal(artifactExpired(expired, now), true);
  assert.equal(expired.artifact.expiresAt, '2026-12-25T00:00:00Z');
  assert.equal(artifactExpired(produced(), now), false);
});
