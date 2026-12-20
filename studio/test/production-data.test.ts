import assert from 'node:assert/strict';
import { readdirSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { test } from 'node:test';

function files(dir: string): string[] {
  return readdirSync(dir, { withFileTypes: true }).flatMap((entry) =>
    entry.isDirectory() ? files(join(dir, entry.name)) : [join(dir, entry.name)],
  );
}

test('production entry points cannot import fake data, test fixtures or startup seeds', () => {
  for (const path of [...files('src'), ...files('server')].filter((path) => /\.tsx?$/.test(path))) {
    const source = readFileSync(path, 'utf8');
    assert.doesNotMatch(source, /from\s+['"][^'"]*(?:data\/mock|data\/stream|test\/fixtures|server\/seed)[^'"]*['"]/, path);
    assert.doesNotMatch(source, /\b(?:mockStream|INITIAL_SESSIONS|seedIfEmpty)\b/, path);
  }
});
