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

test('triggerArtifactDownload uses a temporary same-origin anchor with safe rel', () => {
  let anchor: FakeDownloadAnchor | undefined;
  triggerArtifactDownload('/v1/artifacts/download/token-123', 'report.pdf', () => {
    anchor = fakeDownloadAnchor();
    return anchor;
  });

  assert.equal(anchor?.href, '/api/v1/artifacts/download/token-123');
  assert.equal(anchor?.download, 'report.pdf');
  assert.equal(anchor?.rel, 'noopener noreferrer');
  assert.equal(anchor?.clicked, true);
  assert.equal(anchor?.removed, true);
});

test('triggerArtifactDownload rejects invalid links before creating an anchor', () => {
  let created = false;
  assert.throws(
    () =>
      triggerArtifactDownload('https://evil.example/v1/artifacts/download/token', 'report.pdf', () => {
        created = true;
        return fakeDownloadAnchor();
      }),
    /invalid/,
  );
  assert.equal(created, false);
});

test('triggerArtifactDownload propagates click failures after cleanup', () => {
  const anchor = fakeDownloadAnchor();
  anchor.click = () => {
    throw new Error('download blocked');
  };
  assert.throws(
    () => triggerArtifactDownload('/v1/artifacts/download/token-123', 'report.pdf', () => anchor),
    /download blocked/,
  );
  assert.equal(anchor.removed, true);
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
