import assert from 'node:assert/strict';
import { afterEach, test } from 'node:test';
import { artifactEmptyTitle, shouldShowArtifactLoadMore } from '../src/data/artifacts.ts';
import { useStudio } from '../src/stores/studio.ts';

const originalFetch = globalThis.fetch;

const artifact = {
  id: 'art-1',
  name: 'report.txt',
  mediaType: 'text/plain',
  size: 5,
  digest: null,
  uri: null,
  state: 'uploaded',
  createdAt: null,
  updatedAt: null,
  uploadExpiresAt: null,
  uploadedAt: null,
};

afterEach(() => {
  globalThis.fetch = originalFetch;
  useStudio.setState({ artifacts: [], artifactsCursor: null, busy: false, error: null });
});

test('artifact pagination stays available when an owned-filtered page is empty', () => {
  assert.equal(shouldShowArtifactLoadMore('cursor-1', ''), true);
  assert.equal(shouldShowArtifactLoadMore('cursor-1', '  '), true);
  assert.equal(shouldShowArtifactLoadMore('cursor-1', 'report'), false);
  assert.equal(shouldShowArtifactLoadMore(null, ''), false);

  assert.match(artifactEmptyTitle({ query: '', nextCursor: 'cursor-1', loadedCount: 0 }), /继续加载/);
  assert.match(artifactEmptyTitle({ query: '', nextCursor: null, loadedCount: 0 }), /Studio 上传的产物/);
  assert.equal(artifactEmptyTitle({ query: 'x', nextCursor: 'cursor-1', loadedCount: 0 }), '没有符合筛选条件的产物');
});

test('empty first page keeps nextCursor so load-more scans onward', async () => {
  const calls: string[] = [];
  globalThis.fetch = (async (input: RequestInfo | URL) => {
    const url = typeof input === 'string' ? input : input instanceof URL ? input.href : input.url;
    calls.push(url);
    const body = calls.length === 1 ? { items: [], nextCursor: 'cursor-1' } : { items: [artifact], nextCursor: null };
    return new Response(JSON.stringify(body), {
      status: 200,
      headers: { 'content-type': 'application/json' },
    });
  }) as typeof fetch;

  await useStudio.getState().loadArtifacts({ limit: 20 });
  assert.deepEqual(useStudio.getState().artifacts, []);
  assert.equal(useStudio.getState().artifactsCursor, 'cursor-1');
  assert.equal(
    shouldShowArtifactLoadMore(useStudio.getState().artifactsCursor, ''),
    true,
  );

  await useStudio.getState().loadArtifacts({ limit: 20 }, { append: true });
  assert.equal(calls[0], '/api/studio/artifacts?limit=20');
  assert.equal(calls[1], '/api/studio/artifacts?limit=20&cursor=cursor-1');
  assert.deepEqual(useStudio.getState().artifacts.map((item) => item.id), ['art-1']);
  assert.equal(useStudio.getState().artifactsCursor, null);
});
